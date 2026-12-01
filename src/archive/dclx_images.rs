// SPDX-License-Identifier: Apache-2.0

//! Image member extraction, header dimension sniffing, and `Document`
//! embedding for `.dclx` (`DocLang`) archives.
//!
//! Nothing here decodes pixel buffers or writes to disk: stored bytes move
//! straight into `ImageRef.data` verbatim (`docling-core` #1080), and header
//! dimensions are read from the first bytes of PNG, JPEG, and WebP streams
//! when present.

use std::collections::BTreeMap;

use crate::document::v1 as doc;

/// One image member inflated from a `.dclx` archive.
#[derive(Debug, Clone)]
pub(super) struct StoredImage {
    /// Declared MIME type inferred from the archive member extension.
    pub mimetype: &'static str,
    /// Unmodified compressed image bytes stored in the archive.
    pub bytes: Vec<u8>,
    /// Pixel `(width, height)` parsed from the image header when recognizable.
    pub dimensions: Option<(f64, f64)>,
}

/// Archive image members indexed for `.dclx` parsing and `Document` embedding.
#[derive(Debug, Default)]
pub(super) struct ArchiveImages {
    /// Canonical member path (`pages/1.png`) for each 1-based archive page.
    pub page_members: BTreeMap<u32, String>,
    /// Inflated page images keyed by 1-based archive page number.
    pub pages: BTreeMap<u32, StoredImage>,
    /// Inflated asset images keyed by normalized archive-relative path.
    pub assets: BTreeMap<String, StoredImage>,
}

/// Normalize an archive-relative path (`./assets/a.png` -> `assets/a.png`),
/// rejecting parent traversal or rooted paths.
pub(super) fn clean_archive_rel(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_start_matches("./");
    if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.contains('\\') {
        return None;
    }
    if trimmed
        .split('/')
        .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return None;
    }
    Some(trimmed.to_owned())
}

/// Parse `pages/<n>.<ext>` into `(page_no, mimetype)` when `<n>` is a positive
/// ASCII integer (`>= 1`) and `<ext>` is a supported `DocLang` archive image.
pub(super) fn parse_page_member_name(path: &str) -> Option<(u32, &'static str)> {
    let file = path.strip_prefix("pages/")?;
    if file.contains('/') {
        return None;
    }
    let (stem, ext) = file.rsplit_once('.')?;
    if stem.is_empty() || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let page_no: u32 = stem.parse().ok()?;
    if page_no < 1 {
        return None;
    }
    let mime = supported_archive_image_mime(ext)?;
    Some((page_no, mime))
}

/// Supported image extensions declared in a `.dclx` `[Content_Types].xml`.
pub(super) fn supported_archive_image_mime(ext: &str) -> Option<&'static str> {
    match ext.to_ascii_lowercase().as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "webp" => Some("image/webp"),
        _ => None,
    }
}

/// MIME type from any relative image path's extension.
pub(super) fn mime_from_path(path: &str) -> &'static str {
    let ext = path.rsplit_once('.').map_or("", |(_, e)| e);
    if let Some(mime) = supported_archive_image_mime(ext) {
        return mime;
    }
    match ext.to_ascii_lowercase().as_str() {
        "gif" => "image/gif",
        "svg" => "image/svg+xml",
        "tif" | "tiff" => "image/tiff",
        "bmp" => "image/bmp",
        _ => "application/octet-stream",
    }
}

/// Sniff `(width, height)` in pixels from PNG, JPEG, or WebP headers without
/// decoding pixel data.
pub(super) fn image_dimensions(bytes: &[u8]) -> Option<(f64, f64)> {
    png_dimensions(bytes)
        .or_else(|| jpeg_dimensions(bytes))
        .or_else(|| webp_dimensions(bytes))
}

fn png_dimensions(bytes: &[u8]) -> Option<(f64, f64)> {
    if bytes.len() < 24 || &bytes[..8] != b"\x89PNG\r\n\x1a\n" || &bytes[12..16] != b"IHDR" {
        return None;
    }
    let w = u32::from_be_bytes(bytes[16..20].try_into().ok()?);
    let h = u32::from_be_bytes(bytes[20..24].try_into().ok()?);
    (w > 0 && h > 0).then_some((f64::from(w), f64::from(h)))
}

fn jpeg_dimensions(bytes: &[u8]) -> Option<(f64, f64)> {
    if bytes.len() < 4 || bytes[0] != 0xff || bytes[1] != 0xd8 {
        return None;
    }
    let mut i = 2usize;
    while i + 4 <= bytes.len() {
        if bytes[i] != 0xff {
            return None;
        }
        while i < bytes.len() && bytes[i] == 0xff {
            i += 1;
        }
        if i >= bytes.len() {
            return None;
        }
        let marker = bytes[i];
        i += 1;
        if marker == 0xd9 || marker == 0xda {
            break;
        }
        if matches!(marker, 0x01 | 0xd0..=0xd8) {
            continue;
        }
        if i + 2 > bytes.len() {
            return None;
        }
        let len = usize::from(u16::from_be_bytes([bytes[i], bytes[i + 1]]));
        if len < 2 || i + len > bytes.len() {
            return None;
        }
        if matches!(marker, 0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf) && len >= 7 {
            let h = u16::from_be_bytes([bytes[i + 3], bytes[i + 4]]);
            let w = u16::from_be_bytes([bytes[i + 5], bytes[i + 6]]);
            return (w > 0 && h > 0).then_some((f64::from(w), f64::from(h)));
        }
        i += len;
    }
    None
}

fn webp_dimensions(bytes: &[u8]) -> Option<(f64, f64)> {
    if bytes.len() < 30 || &bytes[..4] != b"RIFF" || &bytes[8..12] != b"WEBP" {
        return None;
    }
    match &bytes[12..16] {
        b"VP8 " if bytes.len() >= 30 && &bytes[23..26] == b"\x9d\x01\x2a" => {
            let w = u16::from_le_bytes([bytes[26], bytes[27]]) & 0x3fff;
            let h = u16::from_le_bytes([bytes[28], bytes[29]]) & 0x3fff;
            (w > 0 && h > 0).then_some((f64::from(w), f64::from(h)))
        }
        b"VP8L" if bytes.len() >= 25 && bytes[20] == 0x2f => {
            let bits = u32::from_le_bytes(bytes[21..25].try_into().ok()?);
            let w = (bits & 0x3fff) + 1;
            let h = ((bits >> 14) & 0x3fff) + 1;
            Some((f64::from(w), f64::from(h)))
        }
        b"VP8X" if bytes.len() >= 30 => {
            let w = u32::from_le_bytes([bytes[24], bytes[25], bytes[26], 0]) + 1;
            let h = u32::from_le_bytes([bytes[27], bytes[28], bytes[29], 0]) + 1;
            Some((f64::from(w), f64::from(h)))
        }
        _ => None,
    }
}

/// Attach inflated `pages/{n}.*` and `assets/*` bytes onto `doc` in memory
/// (`ImageRef.data`), matching `docling-core` #1080 and #993.
pub(super) fn embed_archive_images(doc: &mut doc::Document, images: &mut ArchiveImages) {
    for (&page_no, page) in &mut doc.pages {
        let Ok(key) = u32::try_from(page_no) else {
            continue;
        };
        let Some(stored) = images.pages.remove(&key) else {
            continue;
        };
        let size = stored
            .dimensions
            .map(|(width, height)| doc::Size { width, height });
        if page.size.is_none() && size.is_some() {
            page.size = size;
            if page.unit.is_none() {
                page.unit = Some("px".to_owned());
            }
        }
        page.image = Some(doc::ImageRef {
            mimetype: stored.mimetype.to_owned(),
            dpi: 72,
            size,
            uri: String::new(),
            data: Some(stored.bytes),
            ..doc::ImageRef::default()
        });
    }

    for picture in &mut doc.pictures {
        embed_item_image(&mut picture.image, &images.assets);
    }
    for table in &mut doc.tables {
        embed_item_image(&mut table.image, &images.assets);
    }
    for kv in &mut doc.key_value_items {
        embed_item_image(&mut kv.image, &images.assets);
    }
    for form in &mut doc.form_items {
        embed_item_image(&mut form.image, &images.assets);
    }
}

fn embed_item_image(slot: &mut Option<doc::ImageRef>, assets: &BTreeMap<String, StoredImage>) {
    let Some(image) = slot.as_mut() else {
        return;
    };
    if image.data.is_some() || image.uri.is_empty() {
        return;
    }
    let Some(cleaned) = clean_archive_rel(&image.uri) else {
        return;
    };
    let Some(stored) = assets.get(&cleaned) else {
        return;
    };
    stored.mimetype.clone_into(&mut image.mimetype);
    if image.dpi == 0 {
        image.dpi = 72;
    }
    if image.size.is_none() {
        image.size = stored
            .dimensions
            .map(|(width, height)| doc::Size { width, height });
    }
    image.uri.clear();
    image.data = Some(stored.bytes.clone());
}
