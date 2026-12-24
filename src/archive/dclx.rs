// SPDX-License-Identifier: Apache-2.0

//! The `DocLang` archive (`.dclx`) driver: locate `document.xml` in the
//! ZIP, inflate it (and, when folding a `Document`, its `pages/` and
//! `assets/` images) under the request byte budget, and run the streaming
//! XML driver over it with the `DocLang` mapping.

use std::io::{self, BufRead};

use super::dclx_images::{
    ArchiveImages, StoredImage, clean_archive_rel, embed_archive_images, image_dimensions,
    mime_from_path, parse_page_member_name,
};
use super::{budget_for, read_inflated, stream_error, zip_error_message};
use crate::document_fold::DocumentFold;
use crate::parse::{self, EmitFn, InputStats, ParseConfig, ParseError};
use crate::proto::v1 as pb;
use crate::sniff::{Dialect, Evidence};

/// True when `document.xml` contains a `<page_break` or `<page-break` start tag.
fn has_doclang_page_break(xml: &[u8]) -> bool {
    xml.windows(b"<page_break".len())
        .any(|w| w == b"<page_break" || w == b"<page-break")
}

/// Index `pages/{n}.*` names from the ZIP central directory, and inflate
/// `pages/` + `assets/` members under `budget` when `emit_document` is set.
fn collect_archive_images<R: io::Read + io::Seek>(
    archive: &mut zip::ZipArchive<R>,
    budget: &mut u64,
    input: &InputStats,
    emit_document: bool,
) -> Result<ArchiveImages, ParseError> {
    let mut names: Vec<String> = archive
        .file_names()
        .filter_map(|r| r.ok().map(std::borrow::Cow::into_owned))
        .collect();
    names.sort();
    let mut out = ArchiveImages::default();
    for raw_name in names {
        let Some(clean) = clean_archive_rel(&raw_name) else {
            continue;
        };
        if let Some((page_no, mime)) = parse_page_member_name(&clean) {
            out.page_members
                .entry(page_no)
                .or_insert_with(|| clean.clone());
            if emit_document && !out.pages.contains_key(&page_no) {
                let member = archive.by_name(&raw_name).map_err(|e| {
                    ParseError::Malformed(format!(
                        "unreadable ZIP archive: {}",
                        zip_error_message(&e)
                    ))
                })?;
                if member.is_file() {
                    let bytes = read_inflated(member, budget, input, true)?;
                    let dimensions = image_dimensions(&bytes);
                    out.pages.insert(
                        page_no,
                        StoredImage {
                            mimetype: mime,
                            bytes,
                            dimensions,
                        },
                    );
                }
            }
            continue;
        }
        if emit_document && clean.starts_with("assets/") {
            let member = archive.by_name(&raw_name).map_err(|e| {
                ParseError::Malformed(format!("unreadable ZIP archive: {}", zip_error_message(&e)))
            })?;
            if member.is_file() {
                let bytes = read_inflated(member, budget, input, true)?;
                let dimensions = image_dimensions(&bytes);
                out.assets.insert(
                    clean.clone(),
                    StoredImage {
                        mimetype: mime_from_path(&clean),
                        bytes,
                        dimensions,
                    },
                );
            }
        }
    }
    Ok(out)
}

// --------------------------------------------------------------------- dclx

/// Parse a `DocLang` archive: locate `document.xml`, inflate it under the
/// budget, and run the streaming XML driver over it with the `DocLang`
/// mapping and in-memory archive image embedding (`docling-core` #1080, #993).
pub(super) fn parse<R: BufRead>(
    reader: R,
    config: &ParseConfig,
    input: &InputStats,
    emit: EmitFn<'_>,
    evidence: Evidence,
    requested: bool,
) -> Result<Dialect, ParseError> {
    let mut compressed = Vec::new();
    if let Err(e) = { reader }.read_to_end(&mut compressed) {
        return Err(stream_error(&e, input));
    }
    let mut budget = budget_for(input);
    let mut archive = zip::ZipArchive::new(io::Cursor::new(compressed))
        .map_err(|e| ParseError::Malformed(format!("not a readable ZIP archive: {e}")))?;
    let document = {
        let member = match archive.by_name("document.xml") {
            Ok(member) => member,
            Err(zip::result::ZipError::FileNotFound) => {
                return Err(if requested {
                    ParseError::Malformed(
                        "the ZIP archive has no document.xml member; a DocLang archive (.dclx) \
                         carries its document there"
                            .to_owned(),
                    )
                } else {
                    ParseError::Unsupported(
                        "the ZIP archive has no document.xml member, so it is not a DocLang \
                         archive (.dclx); this service does not map arbitrary archives"
                            .to_owned(),
                    )
                });
            }
            Err(e) => {
                return Err(ParseError::Malformed(format!(
                    "unreadable ZIP archive: {}",
                    zip_error_message(&e)
                )));
            }
        };
        read_inflated(member, &mut budget, input, true)?
    };
    let mut images =
        collect_archive_images(&mut archive, &mut budget, input, config.emit_document)?;
    drop(archive);

    let paged = !images.page_members.is_empty() || has_doclang_page_break(&document);
    let inner_config = ParseConfig {
        emit_document: false,
        ..config.clone()
    };
    let mut fold = config.emit_document.then(DocumentFold::new);
    // Pixels per grid step on the page being read, once its image states how
    // large it is: the page is then measured in pixels, and so are its boxes.
    let mut scale: Option<(f64, f64)> = None;
    let mut wrapped_emit = |mut event: pb::ParseXmlResponse| {
        if let Some(pb::parse_xml_response::Event::Page(page)) = event.event.as_mut() {
            if let Some(member) = images.page_members.get(&page.page_no) {
                page.member = Some(member.clone());
            }
            let dimensions = images.pages.get(&page.page_no).and_then(|s| s.dimensions);
            scale = dimensions
                .zip(page.width.zip(page.height))
                .map(|(image, grid)| (image.0 / grid.0, image.1 / grid.1));
            if let Some(dims) = dimensions {
                page.width = Some(dims.0);
                page.height = Some(dims.1);
                "px".clone_into(&mut page.unit);
            }
        }
        if let (Some((x, y)), Some(pb::parse_xml_response::Event::TextItem(item))) =
            (scale, event.event.as_mut())
            && let Some(bbox) = item.bbox.as_mut()
        {
            bbox.left *= x;
            bbox.right *= x;
            bbox.top *= y;
            bbox.bottom *= y;
        }
        if let Some(fold) = fold.as_mut() {
            fold.consume(&event);
            if matches!(event.event, Some(pb::parse_xml_response::Event::Status(_))) {
                let mut doc = fold.take();
                embed_archive_images(&mut doc, &mut images);
                let doc_event = pb::ParseXmlResponse {
                    event: Some(pb::parse_xml_response::Event::Document(doc)),
                };
                if !emit(doc_event) {
                    return false;
                }
            }
        }
        emit(event)
    };
    parse::parse_xml_paged(
        io::Cursor::new(document),
        &inner_config,
        input,
        &mut wrapped_emit,
        Some((Dialect::Dclx, evidence)),
        paged,
    )
}
