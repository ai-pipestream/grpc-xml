// SPDX-License-Identifier: Apache-2.0

//! The Google Books METS export driver: inflate the tar under the budget,
//! find the `PROFILE="gbs"` manifest, walk it into a page map, then walk
//! each page's `coordOCR` hOCR member and emit one text item per
//! `ocr_line` span, in manifest order. Events stream per line as each page
//! is walked — nothing waits for the last page.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::io::{self, BufRead};

use flate2::read::GzDecoder;
use quick_xml::events::Event;
use quick_xml::name::ResolveResult;
use quick_xml::reader::NsReader;

use super::{Metered, NS_METS, read_inflated, stream_error};
use crate::dialect::Attrs;
use crate::parse::{
    self, EmitFn, InputStats, ParseConfig, ParseError, collapse, collapse_positions,
    collapsed_range,
};
use crate::proto::v1 as pb;
use crate::security;
use crate::sniff::{Dialect, Evidence};
use crate::{COLLECTOR, VERSION};

/// Upper bound on archive members processed in one parse. A tar minting
/// members costs the server work per member even when every one is empty,
/// so a real export's page count fits and a member mill does not.
const MAX_ARCHIVE_MEMBERS: usize = 1000;

/// The unit hOCR measures in. The format counts pixels of the page image,
/// so every box and every page extent is in image pixels.
const HOCR_UNIT: &str = "px";

/// What a METS `fileGrp` uses its files for. Only the three uses a Google
/// Books export carries text in are modelled; a group with any other `USE`
/// is ignored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileUse {
    /// `USE="image"`: the page scan. Never decoded here.
    Image,
    /// `USE="OCR"`: plain OCR text. Unused, as upstream leaves it unused.
    Ocr,
    /// `USE="coordOCR"`: hOCR with coordinates, the text source.
    CoordOcr,
}

impl FileUse {
    fn from_attr(value: &str) -> Option<Self> {
        match value {
            "image" => Some(Self::Image),
            "OCR" => Some(Self::Ocr),
            "coordOCR" => Some(Self::CoordOcr),
            _ => None,
        }
    }
}

/// One `mets:file` entry: where it is in the tar and what it is for.
#[derive(Debug, Clone)]
struct FileInfo {
    path: String,
    use_type: FileUse,
}

/// Parse a Google Books METS export.
///
/// One pass inflates the tar under the budget, keeping only the members that
/// can carry text (`.xml`, `.html`, `.htm`); a second pass over the kept
/// manifest builds the page map; then each page's hOCR is walked in manifest
/// order. Events stream per line as each page is walked — nothing waits for
/// the last page.
pub(super) fn parse<R: BufRead>(
    reader: R,
    config: &ParseConfig,
    input: &InputStats,
    emit: EmitFn<'_>,
    evidence: Evidence,
    requested: bool,
) -> Result<Dialect, ParseError> {
    let members = read_tar_members(reader, input, requested)?;

    let Some((manifest_name, manifest)) = find_mets_manifest(&members) else {
        return Err(if requested {
            ParseError::Malformed(
                "the tar.gz archive has no METS manifest with PROFILE=\"gbs\"; a Google Books \
                 export carries one *.mets.xml member"
                    .to_owned(),
            )
        } else {
            ParseError::Unsupported(
                "the tar.gz archive has no METS manifest with PROFILE=\"gbs\", so it is not a \
                 Google Books export; this service does not map arbitrary archives"
                    .to_owned(),
            )
        });
    };

    let mut driver = MetsDriver {
        config,
        input,
        emit,
        started: std::time::Instant::now(),
        source: pb::CollectorSource {
            collector: COLLECTOR.to_owned(),
            model: Some(Dialect::MetsGbs.model().to_owned()),
            version: Some(VERSION.to_owned()),
            confidence: None,
        },
        index: 0,
        counts: pb::ParseCounts::default(),
        warnings: BTreeMap::new(),
    };
    driver.run(&members, manifest_name, manifest, evidence)?;
    Ok(Dialect::MetsGbs)
}

/// Inflate the tar, keeping the members that can carry text.
///
/// Every byte out of the decompressor is charged against the budget, headers
/// and skipped entries included, so an image-shaped bomb is caught exactly
/// like a text-shaped one and a header-shaped one like either.
fn read_tar_members<R: BufRead>(
    reader: R,
    input: &InputStats,
    requested: bool,
) -> Result<BTreeMap<String, Vec<u8>>, ParseError> {
    let mut archive = tar::Archive::new(Metered::new(GzDecoder::new(reader), input));
    let mut members = BTreeMap::new();
    let entries = match archive.entries() {
        Ok(entries) => entries,
        Err(e) => return Err(not_a_tar(&e, input, requested)),
    };
    let mut member_count = 0usize;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(e) => return Err(not_a_tar(&e, input, requested)),
        };
        // Every entry costs a header's worth of work, so directories, links
        // and devices count toward the bound as files do.
        member_count += 1;
        if member_count > MAX_ARCHIVE_MEMBERS {
            return Err(ParseError::Malformed(format!(
                "the archive has more than {MAX_ARCHIVE_MEMBERS} members"
            )));
        }
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let name = entry
            .path()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_default();
        let keep = wants_member(&name);
        // The decompressor is already metered, so the member's own read is
        // not charged a second time.
        let mut unmetered = u64::MAX;
        let bytes = read_inflated(entry, &mut unmetered, input, keep)?;
        if keep {
            members.insert(name, bytes);
        }
    }
    Ok(members)
}

/// True for member names whose bytes this driver may need: the manifest and
/// the hOCR pages. Everything else — scans, plain OCR text, checksums — is
/// inflated for the budget and dropped.
fn wants_member(name: &str) -> bool {
    std::path::Path::new(name).extension().is_some_and(|ext| {
        ext.eq_ignore_ascii_case("xml")
            || ext.eq_ignore_ascii_case("html")
            || ext.eq_ignore_ascii_case("htm")
    })
}

/// Why a gzip payload failed to read as a tar.
///
/// A stated dialect makes wrong content the caller's error; a sniffed gzip
/// that is not a tar at all is merely a payload this service does not map.
fn not_a_tar(error: &io::Error, input: &InputStats, requested: bool) -> ParseError {
    let converted = stream_error(error, input);
    if !requested && matches!(converted, ParseError::Malformed(_)) {
        return ParseError::Unsupported(format!(
            "the gzip payload is not a readable tar archive ({error}); this service maps \
             gzip only as a Google Books METS export"
        ));
    }
    converted
}

/// Find the METS manifest among the kept members: try every `.xml` member
/// and accept the first whose root element is `{{{NS_METS}}}mets` with
/// `PROFILE="gbs"`.
fn find_mets_manifest(members: &BTreeMap<String, Vec<u8>>) -> Option<(&str, &[u8])> {
    members
        .iter()
        .filter(|(name, _)| {
            std::path::Path::new(name)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("xml"))
        })
        .find(|(_, bytes)| is_gbs_mets(bytes))
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
}

/// True when the document's root element is a METS `mets` with
/// `PROFILE="gbs"`. Reads only as far as the root start tag.
fn is_gbs_mets(bytes: &[u8]) -> bool {
    let Ok(decoding) = parse::decoding_reader(bytes, &InputStats::default()) else {
        return false;
    };
    let mut xml = NsReader::from_reader(decoding);
    xml.config_mut().expand_empty_elements = true;
    let mut buf = Vec::new();
    loop {
        match xml.read_resolved_event_into(&mut buf) {
            Ok((resolved, Event::Start(start))) => {
                let ns_matches =
                    matches!(&resolved, ResolveResult::Bound(ns) if ns.as_ref() == NS_METS);
                let local_matches = start.local_name().as_ref() == "mets";
                let profile = start.try_get_attribute("PROFILE").ok().flatten();
                return ns_matches
                    && local_matches
                    && profile.is_some_and(|a| a.value.as_ref() == "gbs");
            }
            Ok((
                _,
                Event::Decl(_)
                | Event::Comment(_)
                | Event::PI(_)
                | Event::DocType(_)
                | Event::Text(_),
            )) => {}
            _ => return false,
        }
        buf.clear();
    }
}

/// The page map a manifest describes: for each 1-based `ORDER`, the files
/// its `fptr` elements reference, by use.
#[derive(Debug, Default)]
struct PageFiles {
    image: Option<FileInfo>,
    ocr: Option<FileInfo>,
    coord_ocr: Option<FileInfo>,
}

/// What one manifest walk produces.
#[derive(Debug, Default)]
struct Manifest {
    xml_version: Option<String>,
    encoding: Option<String>,
    root_namespace: String,
    root_local_name: String,
    /// The `mets:mets` element's own attributes: `PROFILE`, `LABEL`, `TYPE`
    /// and whatever else the export stamps on its manifest.
    root_attributes: Vec<pb::Attribute>,
    namespaces: Vec<pb::NamespaceBinding>,
    schema_locations: Vec<pb::SchemaLocation>,
    language: Option<String>,
    pages: BTreeMap<u32, PageFiles>,
    elements_visited: u64,
    /// The labelled divisions of the `structMap`, in document order: the
    /// volume's own table of contents.
    outline: Vec<pb::OutlineItem>,
    /// The descriptive records of the `dmdSec`s, in document order.
    descriptive: Vec<pb::MetaItem>,
    /// Outline entries and descriptive records past
    /// [`MAX_MANIFEST_RECORDS`], counted so the trailer says what was not
    /// kept.
    records_past_cap: u64,
}

/// Upper bound on structMap entries and descriptive records kept from one
/// manifest. A real volume's contents page is tens of entries; a manifest
/// minting a million labelled divisions is not one, and the fold holds them
/// all in memory at once.
const MAX_MANIFEST_RECORDS: usize = 4096;

/// The descriptive field one leaf element states, or `None` when the element
/// is not one this service reads.
///
/// Dublin Core and MODS are the two records a METS `dmdSec` carries, and
/// they agree on the names that matter. The normalization is the smallest
/// one that makes them agree (a MODS `namePart` is a `creator`); going
/// further would be guessing at what a cataloguer meant.
fn descriptive_field(local: &str) -> Option<&'static str> {
    match local {
        "title" => Some("title"),
        "creator" | "namePart" => Some("creator"),
        "contributor" => Some("contributor"),
        "subject" | "topic" => Some("subject"),
        "publisher" => Some("publisher"),
        "description" | "abstract" => Some("description"),
        "language" | "languageTerm" => Some("language"),
        "rights" | "accessCondition" => Some("rights"),
        "date" | "dateIssued" => Some("date"),
        "identifier" => Some("identifier"),
        // The Dublin Core elements with no MODS counterpart of the same name.
        // Dropping them lost a record's relations and resource type.
        "type" => Some("type"),
        "source" => Some("source"),
        "format" => Some("format"),
        "coverage" => Some("coverage"),
        "relation" => Some("relation"),
        _ => None,
    }
}

/// A descriptive element being read: where it opened, what it states, the
/// scheme it names itself with, and the text so far.
#[derive(Debug)]
struct OpenDescriptive {
    depth: usize,
    field: &'static str,
    kind: Option<String>,
    language: Option<String>,
    text: String,
}

/// A date as its calendar parts, when the value is one the source wrote out
/// in full or in part: `1876`, `1876-05`, `1876-05-04`.
///
/// Anything looser is prose about a date rather than a date, and it stays a
/// descriptive statement instead of being coerced into numbers.
fn parse_date_parts(value: &str) -> Option<pb::MetaDate> {
    let mut parts = value.trim().split('-');
    let year = digits(parts.next()?, 4)?;
    let month = match parts.next() {
        Some(part) => Some(digits(part, 2)?),
        None => None,
    };
    let day = match parts.next() {
        Some(part) => Some(digits(part, 2)?),
        None => None,
    };
    if parts.next().is_some() || month.is_some_and(|m| !(1..=12).contains(&m)) {
        return None;
    }
    if day.is_some_and(|d| !(1..=31).contains(&d)) {
        return None;
    }
    Some(pb::MetaDate {
        // A dmdSec date is the publication date of the work the manifest
        // describes, which is what the fold reads `pub` as.
        kind: "pub".to_owned(),
        year: Some(year),
        month,
        day,
        iso_date: (month.is_some() && day.is_some()).then(|| value.trim().to_owned()),
        kind_enum: Some(pb::MetaDateKind::Pub as i32),
    })
}

/// A zero-padded decimal field of exactly `width` digits.
fn digits(text: &str, width: usize) -> Option<u32> {
    (text.len() == width && text.bytes().all(|b| b.is_ascii_digit()))
        .then(|| text.parse().ok())
        .flatten()
}

/// The element-tracking state of one manifest walk.
#[derive(Debug, Default)]
struct ManifestWalk {
    files_by_id: HashMap<String, FileInfo>,
    /// One entry per open `fileGrp`, so nested groups inherit or override
    /// the `USE` of the group around them.
    grp_uses: Vec<Option<FileUse>>,
    depth: usize,
    /// The page `div` currently open, as (its depth, its `ORDER`).
    open_page: Option<(usize, u32)>,
    /// The `ID` of the `file` element currently open.
    open_file: Option<String>,
    /// Depth at which the `structMap` opened, so a `div` elsewhere in the
    /// manifest is not mistaken for a division of the volume.
    struct_map: Option<usize>,
    /// How many `div` elements are open inside the `structMap`, which is the
    /// level a labelled division sits at.
    div_depth: usize,
    /// Depth at which a `dmdSec` opened.
    dmd_sec: Option<usize>,
    /// The descriptive element being read, innermost first: a MODS
    /// `titleInfo` holds a `title`, and the inner one is the statement.
    open_descriptive: Option<OpenDescriptive>,
}

impl ManifestWalk {
    fn on_start(&mut self, start: &quick_xml::events::BytesStart<'_>, manifest: &mut Manifest) {
        self.depth += 1;
        manifest.elements_visited += 1;
        let local = start.local_name().as_ref().to_owned();
        if manifest.root_local_name.is_empty() {
            manifest.root_local_name.clone_from(&local);
            NS_METS.clone_into(&mut manifest.root_namespace);
            let attrs = attrs_of(start);
            manifest.root_attributes = parse::root_attributes(&attrs);
            manifest.namespaces = parse::namespace_bindings(&attrs);
            manifest.schema_locations = parse::schema_locations(&attrs);
            manifest.language = attrs.get("lang").map(str::to_owned);
        }
        match local.as_str() {
            "fileGrp" => {
                let use_type = attr(start, "USE").and_then(|v| FileUse::from_attr(&v));
                self.grp_uses.push(use_type);
            }
            "file" => {
                self.open_file = attr(start, "ID");
            }
            "FLocat" => {
                if let (Some(id), Some(href)) = (self.open_file.clone(), attr(start, "href"))
                    && let Some(use_type) = self.grp_uses.iter().rev().find_map(|u| *u)
                {
                    self.files_by_id.insert(
                        id,
                        FileInfo {
                            path: href,
                            use_type,
                        },
                    );
                }
            }
            "structMap" => self.struct_map = Some(self.depth),
            "dmdSec" => self.dmd_sec = Some(self.depth),
            "div" => {
                let kind = attr(start, "TYPE");
                if kind.as_deref() == Some("page")
                    && let Some(order) = attr(start, "ORDER").and_then(|v| v.parse::<u32>().ok())
                {
                    manifest.pages.entry(order).or_default();
                    self.open_page = Some((self.depth, order));
                }
                if self.struct_map.is_none() {
                    return;
                }
                self.div_depth += 1;
                // A division the cataloguer labelled is an entry of the
                // volume's contents; one they did not label is structure
                // holding the labelled ones, and inventing a title for it
                // would put a name in the contents page the book never had.
                let Some(title) = attr(start, "LABEL").map(|label| collapse(&label)) else {
                    return;
                };
                if title.is_empty() {
                    return;
                }
                if manifest.outline.len() >= MAX_MANIFEST_RECORDS {
                    manifest.records_past_cap += 1;
                    return;
                }
                manifest.outline.push(pb::OutlineItem {
                    level: u32::try_from(self.div_depth).unwrap_or(u32::MAX),
                    title,
                    page_no: attr(start, "ORDER").and_then(|v| v.parse::<u32>().ok()),
                    kind: kind.unwrap_or_default(),
                    element_id: attr(start, "ID"),
                    source: None,
                });
            }
            "fptr" => {
                if let Some((_, order)) = self.open_page
                    && let Some(info) =
                        attr(start, "FILEID").and_then(|id| self.files_by_id.get(&id))
                    && let Some(page) = manifest.pages.get_mut(&order)
                {
                    let slot = match info.use_type {
                        FileUse::Image => &mut page.image,
                        FileUse::Ocr => &mut page.ocr,
                        FileUse::CoordOcr => &mut page.coord_ocr,
                    };
                    *slot = Some(info.clone());
                }
            }
            other => {
                // A descriptive statement is the innermost element that
                // names one: MODS wraps a `title` in a `titleInfo` and a
                // `topic` in a `subject`, and the outer one is a container
                // rather than a second statement of the same thing.
                if self.dmd_sec.is_some()
                    && let Some(field) = descriptive_field(other)
                {
                    self.open_descriptive = Some(OpenDescriptive {
                        depth: self.depth,
                        field,
                        kind: attr(start, "type"),
                        language: attr(start, "lang"),
                        text: String::new(),
                    });
                }
            }
        }
    }

    /// Accumulate character data into the descriptive statement being read.
    fn on_text(&mut self, text: &str) {
        if let Some(open) = self.open_descriptive.as_mut() {
            open.text.push_str(text);
        }
    }

    fn on_end(&mut self, end: &quick_xml::events::BytesEnd<'_>, manifest: &mut Manifest) {
        let local = end.local_name().as_ref().to_owned();
        if local == "fileGrp" {
            self.grp_uses.pop();
        }
        if local == "file" {
            self.open_file = None;
        }
        if let Some((page_depth, _)) = self.open_page
            && self.depth == page_depth
        {
            self.open_page = None;
        }
        if self
            .open_descriptive
            .as_ref()
            .is_some_and(|open| open.depth == self.depth)
            && let Some(open) = self.open_descriptive.take()
        {
            Self::finish_descriptive(open, manifest);
        }
        if self.struct_map.is_some_and(|depth| depth == self.depth) {
            self.struct_map = None;
        } else if self.struct_map.is_some() && local == "div" {
            self.div_depth = self.div_depth.saturating_sub(1);
        }
        if self.dmd_sec.is_some_and(|depth| depth == self.depth) {
            self.dmd_sec = None;
        }
        self.depth = self.depth.saturating_sub(1);
    }

    /// Route one finished descriptive statement into the typed shape that
    /// already exists for it, and only into `MetaDescriptive` when none
    /// does.
    fn finish_descriptive(open: OpenDescriptive, manifest: &mut Manifest) {
        let value = collapse(&open.text);
        if value.is_empty() {
            return;
        }
        if manifest.descriptive.len() >= MAX_MANIFEST_RECORDS {
            manifest.records_past_cap += 1;
            return;
        }
        let shape = match open.field {
            // A date the source wrote as a calendar date is a date, and
            // MetaDate is where a date goes; one written as prose stays a
            // statement rather than being coerced into numbers.
            "date" => match parse_date_parts(&value) {
                Some(date) => pb::meta_item::Value::Date(date),
                None => descriptive(&open, value),
            },
            "identifier" => {
                let kind = open.kind.unwrap_or_else(|| "identifier".to_owned());
                let kind_enum =
                    crate::parse::meta::meta_identifier_kind(&kind.to_ascii_lowercase())
                        .map(|typed| typed as i32);
                pb::meta_item::Value::Identifier(pb::MetaIdentifier {
                    kind,
                    value,
                    scope: None,
                    kind_enum,
                })
            }
            "rights" => pb::meta_item::Value::License(pb::MetaLicense {
                type_uri: None,
                statement: Some(value),
                copyright_statement: None,
                copyright_year: None,
                copyright_holder: None,
                // A Dublin Core rights statement is one value, not paragraphs.
                paragraphs: Vec::new(),
            }),
            _ => descriptive(&open, value),
        };
        manifest.descriptive.push(pb::MetaItem {
            // One parse spans many member documents, so the path names the
            // record rather than an element path into one file.
            path: format!("/dmdSec/{}", open.field),
            value: Some(shape),
            source: None,
        });
    }
}

/// One statement that has no typed shape of its own.
fn descriptive(open: &OpenDescriptive, value: String) -> pb::meta_item::Value {
    pb::meta_item::Value::Descriptive(pb::MetaDescriptive {
        field: open.field.to_owned(),
        value,
        scheme: open.kind.clone(),
        language: open.language.clone(),
    })
}

/// One OCR line lifted from an hOCR page.
struct OcrLine {
    text: String,
    element_id: Option<String>,
    /// The line's own `x_wconf`, scaled to 0.0..=1.0, or `None` when the
    /// source stated none it could be read from.
    confidence: Option<f64>,
    /// The line's box, in the page's pixel coordinates, or `None` when the
    /// source states none that can be read. The line's text is kept either
    /// way: losing the geometry is no reason to lose the words.
    bbox: Option<pb::BoundingBox>,
    attributes: Vec<pb::Attribute>,
    /// The boxes of the words inside the line, in reading order.
    words: Vec<pb::WordBox>,
}

/// An `ocr_line` span being captured, with the nesting count that finds its
/// matching end tag through the `ocrx_word` spans inside it.
struct OcrCapture {
    text: String,
    /// Code points appended to `text` so far, so a word boundary costs a
    /// read rather than a walk of the whole line.
    chars: usize,
    span_depth: usize,
    element_id: Option<String>,
    confidence: Option<f64>,
    bbox: Option<pb::BoundingBox>,
    attributes: Vec<pb::Attribute>,
    /// Words closed so far, measured against the raw captured text.
    words: Vec<WordBuild>,
    /// The word currently open, if any.
    open_word: Option<WordBuild>,
}

/// One `ocrx_word` being measured against the line's growing raw text.
///
/// The offsets are into the raw string, because that is the one the driver
/// is appending to; they are translated onto the collapsed text the item
/// carries when the line closes, exactly as an inline run is.
struct WordBuild {
    start: usize,
    end: usize,
    bbox: pb::BoundingBox,
    confidence: Option<f64>,
}

impl OcrCapture {
    /// Append text to the line, keeping the code point count beside it.
    fn push(&mut self, text: &str) {
        self.text.push_str(text);
        self.chars += text.chars().count();
    }
}

/// Translate the word runs recorded against the raw captured line onto the
/// collapsed text the item carries.
///
/// A word whose characters all collapsed away has no position in the text a
/// consumer receives, so it carries no box either: a box pointing at nothing
/// is worse than the absence of one.
fn finish_words(words: &[WordBuild], map: &[Option<u32>]) -> Vec<pb::WordBox> {
    words
        .iter()
        .filter_map(|word| {
            Some(pb::WordBox {
                range: Some(collapsed_range(map, word.start, word.end)?),
                bbox: Some(word.bbox),
                confidence: word.confidence,
            })
        })
        .collect()
}

/// One hOCR page: its lines and, when the `ocr_page` element states it, the
/// page's own extent.
struct HocrPage {
    lines: Vec<OcrLine>,
    bbox: Option<pb::BoundingBox>,
}

/// The METS driver: the same emit machinery [`crate::parse`]'s driver has,
/// for a parse whose input is many small documents instead of one stream.
struct MetsDriver<'a> {
    config: &'a ParseConfig,
    input: &'a InputStats,
    emit: EmitFn<'a>,
    started: std::time::Instant,
    source: pb::CollectorSource,
    index: u64,
    counts: pb::ParseCounts,
    warnings: BTreeMap<(i32, String), u64>,
}

impl MetsDriver<'_> {
    /// Manifest, then pages in order, then the trailer.
    fn run(
        &mut self,
        members: &BTreeMap<String, Vec<u8>>,
        manifest_name: &str,
        manifest_bytes: &[u8],
        evidence: Evidence,
    ) -> Result<(), ParseError> {
        let manifest = self.read_manifest(manifest_name, manifest_bytes)?;
        self.counts.elements_visited += manifest.elements_visited;
        if manifest.records_past_cap > 0 {
            let message = format!(
                "the METS manifest {manifest_name} holds more than {MAX_MANIFEST_RECORDS} \
                 contents entries or descriptive records of one kind: the rest were not read"
            );
            for _ in 0..manifest.records_past_cap {
                self.warn(pb::WarningCode::LimitReached, &message);
            }
        }

        let info = pb::XmlInfo {
            dialect: Dialect::MetsGbs.to_proto() as i32,
            evidence: evidence.to_proto() as i32,
            root_namespace: manifest.root_namespace.clone(),
            root_local_name: manifest.root_local_name.clone(),
            doctype_name: None,
            public_id: None,
            system_id: None,
            title: None,
            encoding: manifest.encoding.clone(),
            xml_version: manifest.xml_version.clone(),
            root_attributes: manifest.root_attributes.clone(),
            namespaces: manifest.namespaces.clone(),
            schema_locations: manifest.schema_locations.clone(),
            language: manifest.language.clone(),
        };
        self.send(pb::parse_xml_response::Event::Info(info))?;

        // The manifest is fully read before the first page is, so the
        // volume's own contents page and its catalogue record are known
        // before any line of it: they go out first, where a reader can title
        // the view with them.
        for entry in manifest.outline.clone() {
            self.counts.outline_items += 1;
            self.send(pb::parse_xml_response::Event::OutlineItem(
                pb::OutlineItem {
                    source: Some(self.source.clone()),
                    ..entry
                },
            ))?;
        }
        if self.config.emit_source_metadata {
            for record in manifest.descriptive.clone() {
                self.counts.meta_items += 1;
                self.send(pb::parse_xml_response::Event::MetaItem(pb::MetaItem {
                    source: Some(self.source.clone()),
                    ..record
                }))?;
            }
        } else if !manifest.descriptive.is_empty() {
            self.warn(
                pb::WarningCode::UnmappedElement,
                "the manifest carries a descriptive metadata record that was not decoded; set \
                 emit_source_metadata to receive it",
            );
        }

        for (order, files) in &manifest.pages {
            self.counts.pages += 1;
            let Some(coord) = files.coord_ocr.as_ref() else {
                self.warn(
                    pb::WarningCode::ArchiveMemberIgnored,
                    "a manifest page has no coordOCR file and was skipped",
                );
                continue;
            };
            let Some(bytes) = member_by_href(members, &coord.path) else {
                self.warn(
                    pb::WarningCode::ArchiveMemberIgnored,
                    "the manifest references a coordOCR member the archive does not contain",
                );
                continue;
            };
            self.emit_page(*order, &coord.path, bytes)?;
            if files.image.is_some() {
                self.warn(
                    pb::WarningCode::ArchiveMemberIgnored,
                    "page image members are not decoded",
                );
            }
            if files.ocr.is_some() {
                self.warn(
                    pb::WarningCode::ArchiveMemberIgnored,
                    "plain OCR text members are not mapped; text comes from coordOCR",
                );
            }
        }

        self.emit_status()
    }

    /// Walk the manifest into a page map.
    ///
    /// The walk accepts `fileGrp`, `file` and `FLocat` at any depth rather
    /// than requiring one exact element nesting, because the manifest is
    /// already validated as a GBS METS and looser matching maps the same
    /// documents.
    fn read_manifest(&mut self, name: &str, bytes: &[u8]) -> Result<Manifest, ParseError> {
        let mut manifest = Manifest::default();
        let mut walk = ManifestWalk::default();
        let mut xml = NsReader::from_reader(parse::decoding_reader(bytes, self.input)?);
        xml.config_mut().expand_empty_elements = true;
        let mut buf = Vec::new();
        loop {
            self.input.check()?;
            let event = xml
                .read_event_into(&mut buf)
                .map_err(|e| ParseError::Malformed(format!("METS manifest {name}: {e}")))?;
            match event {
                Event::Start(start) => walk.on_start(&start, &mut manifest),
                Event::End(end) => walk.on_end(&end, &mut manifest),
                Event::Text(text) => walk.on_text(&text.xml10_content()),
                Event::CData(cdata) => walk.on_text(cdata.as_ref()),
                Event::GeneralRef(reference) => {
                    let name = reference.into_inner().into_owned();
                    walk.on_text(&self.reference_text(&name));
                }
                Event::Decl(decl) => {
                    manifest.xml_version = decl.version().ok().map(Cow::into_owned);
                    manifest.encoding = decl.encoding().and_then(Result::ok).map(Cow::into_owned);
                }
                Event::DocType(doctype) => self.check_doctype(&doctype, name)?,
                Event::Eof => break,
                _ => {}
            }
            buf.clear();
        }
        Ok(manifest)
    }

    /// Walk one hOCR page, announce the page, and emit a text item per
    /// `ocr_line` span.
    ///
    /// Every line with text is emitted. Its box is carried when the `title`
    /// states one: `METS_GBS` is the one dialect in this service with real
    /// page coordinates. A line whose box is missing keeps its text with no
    /// box, and one whose box is unreadable does too and is reported, so a
    /// broken coordinate never costs the words on the line.
    fn emit_page(&mut self, order: u32, member: &str, bytes: &[u8]) -> Result<(), ParseError> {
        let page = self.read_hocr(member, bytes)?;
        let extent = page.bbox.as_ref();
        self.send(pb::parse_xml_response::Event::Page(pb::Page {
            page_no: order,
            // The page box starts at the origin in every hOCR file, so its
            // far corner is the extent.
            width: extent.map(|b| b.right),
            height: extent.map(|b| b.bottom),
            unit: HOCR_UNIT.to_owned(),
            member: Some(member.to_owned()),
            source: Some(self.source.clone()),
        }))?;
        for (n, line) in page.lines.into_iter().enumerate() {
            let mut source = self.source.clone();
            source.confidence = line.confidence;
            let item = pb::TextItem {
                index: self.next_index(),
                label: pb::XmlItemLabel::Text as i32,
                role: "ocr-line".to_owned(),
                text: line.text,
                level: None,
                ordinal: None,
                // One parse spans many member documents, so the path is
                // synthetic: the page's manifest ORDER and the line's
                // position on it, not an element path into one file.
                path: format!("/page[{order}]/line[{}]", n + 1),
                element_id: line.element_id,
                attributes: line.attributes,
                source: Some(source),
                // hOCR marks words and their boxes, not emphasis: an OCR
                // line has no inline markup to record.
                spans: Vec::new(),
                bbox: line.bbox,
                page_no: Some(order),
                // hOCR writes a line as a `span`, in HTML's namespace or in
                // none at all depending on how the file was serialized; the
                // class is what says it is a line, and that is already in
                // `role`.
                element_name: "span".to_owned(),
                namespace: String::new(),
                // One parse spans many member documents, so an offset into
                // the payload the caller uploaded would name a byte in a
                // different file.
                byte_start: None,
                byte_end: None,
                from_cdata: false,
                // An OCR line is a line on a page, not an item of a list.
                list_depth: None,
                enumerated: false,
                words: line.words,
                alt_text: None,
            };
            self.counts.text_items += 1;
            self.send(pb::parse_xml_response::Event::TextItem(item))?;
        }
        Ok(())
    }

    /// Pull the `ocr_line` spans out of one hOCR document.
    ///
    /// hOCR is HTML: the reader keeps quick-xml's empty-element expansion
    /// but drops end-name checking, and elements other than `span` are not
    /// tracked at all, so an HTML void element that never closes cannot
    /// derail the line capture the way it would derail a depth count.
    fn read_hocr(&mut self, member: &str, bytes: &[u8]) -> Result<HocrPage, ParseError> {
        let mut xml = NsReader::from_reader(parse::decoding_reader(bytes, self.input)?);
        xml.config_mut().expand_empty_elements = true;
        xml.config_mut().check_end_names = false;
        xml.config_mut().allow_unmatched_ends = true;

        let mut page = HocrPage {
            lines: Vec::new(),
            bbox: None,
        };
        let mut capture: Option<OcrCapture> = None;
        let mut buf = Vec::new();
        loop {
            self.input.check()?;
            let event = xml
                .read_event_into(&mut buf)
                .map_err(|e| ParseError::Malformed(format!("hOCR member {member}: {e}")))?;
            match event {
                Event::Start(start) => {
                    self.counts.elements_visited += 1;
                    if has_class(&start, "ocr_page") && page.bbox.is_none() {
                        // The page element states the image's extent, which
                        // is the frame every line box on it is measured in.
                        let title = attr(&start, "title").unwrap_or_default();
                        page.bbox = self.stated_bbox(member, "ocr_page", &title);
                    }
                    if start.local_name().as_ref() != "span" {
                        buf.clear();
                        continue;
                    }
                    self.open_hocr_span(member, &start, &mut capture);
                }
                Event::End(end) => {
                    if end.local_name().as_ref() != "span" {
                        buf.clear();
                        continue;
                    }
                    close_hocr_span(&mut capture, &mut page);
                }
                Event::Text(text) => {
                    if let Some(capture) = capture.as_mut() {
                        capture.push(&text.xml10_content());
                    }
                }
                Event::CData(cdata) => {
                    if let Some(capture) = capture.as_mut() {
                        capture.push(&cdata);
                    }
                }
                Event::GeneralRef(reference) => {
                    let name = reference.into_inner().into_owned();
                    self.push_reference(capture.as_mut(), &name);
                }
                Event::DocType(doctype) => self.check_doctype(&doctype, member)?,
                Event::Eof => break,
                _ => {}
            }
            buf.clear();
        }
        Ok(page)
    }

    /// Take one opening `span` in an hOCR page: a word or nested span while
    /// a line is being captured, or the start of a new line capture.
    fn open_hocr_span(
        &mut self,
        member: &str,
        start: &quick_xml::events::BytesStart<'_>,
        capture: &mut Option<OcrCapture>,
    ) {
        if let Some(open) = capture.as_mut() {
            // A word span sits directly inside the line; the deeper ones
            // hOCR nests inside a word are the engine's own subdivisions,
            // not words.
            if open.span_depth == 0
                && open.open_word.is_none()
                && has_class(start, "ocrx_word")
                && open.words.len() < parse::MAX_INLINE_SPANS
            {
                let title = attr(start, "title").unwrap_or_default();
                // A word box exists to carry geometry: a word that states
                // none is not one, and its text stays in the line.
                let confidence = self.stated_confidence(member, &title);
                open.open_word =
                    self.stated_bbox(member, "ocrx_word", &title)
                        .map(|bbox| WordBuild {
                            start: open.chars,
                            end: open.chars,
                            bbox,
                            confidence,
                        });
            } else if open.span_depth == 0
                && open.open_word.is_none()
                && has_class(start, "ocrx_word")
            {
                self.warn(
                    pb::WarningCode::LimitReached,
                    &format!(
                        "hOCR member {member}: a line held more than {} words: the text of the \
                         rest is kept and their boxes are not recorded",
                        parse::MAX_INLINE_SPANS
                    ),
                );
            }
            open.span_depth += 1;
        } else if has_class(start, "ocr_line") {
            let title = attr(start, "title").unwrap_or_default();
            let attributes = if self.config.include_attributes {
                attributes_except(start, &["class", "title", "id"])
            } else {
                Vec::new()
            };
            *capture = Some(OcrCapture {
                text: String::new(),
                chars: 0,
                span_depth: 0,
                element_id: attr(start, "id"),
                confidence: self.stated_confidence(member, &title),
                bbox: self.stated_bbox(member, "ocr_line", &title),
                attributes,
                words: Vec::new(),
                open_word: None,
            });
        }
    }

    /// Fold one general entity reference into the open capture, resolving
    /// only what the XML specification fixes — character references and the
    /// five predefined entities — and preserving anything else verbatim with
    /// a warning, exactly as the XML driver treats content references.
    fn push_reference(&mut self, capture: Option<&mut OcrCapture>, name: &str) {
        let text = self.reference_text(name);
        if let Some(capture) = capture {
            capture.push(&text);
        }
    }

    /// The text one general entity reference stands for: its replacement
    /// when the XML specification fixes one, and otherwise the reference as
    /// written, with a warning. The manifest and the hOCR pages share it.
    fn reference_text(&mut self, name: &str) -> String {
        if let Some(text) = parse::resolve_reference(name) {
            return text;
        }
        self.warn(
            pb::WarningCode::UnexpandedEntity,
            &format!(
                "entity reference &{name}; was preserved verbatim; this parser declares \
                 and expands no entities"
            ),
        );
        format!("&{name};")
    }

    /// Apply the security policy to a DOCTYPE found inside an archive
    /// member, exactly as the XML driver applies it to a plain document.
    fn check_doctype(
        &mut self,
        doctype: &quick_xml::events::BytesText<'_>,
        member: &str,
    ) -> Result<(), ParseError> {
        let parsed = security::parse_doctype(doctype);
        security::check_doctype(&parsed).map_err(|refusal| {
            ParseError::Refused(format!("archive member {member}: {refusal}"))
        })?;
        if parsed.system_id.is_some() || parsed.public_id.is_some() {
            self.warn(
                pb::WarningCode::ExternalIdIgnored,
                "DOCTYPE external identifier recorded and not dereferenced",
            );
        }
        Ok(())
    }

    /// The `x_wconf` a `title` attribute states, scaled to 0.0..=1.0, or
    /// `None` when it states none. A value that is present and unreadable is
    /// `None` too, and is reported, because leaving it unset silently would
    /// look the same as an engine that never measured.
    fn stated_confidence(&mut self, member: &str, title: &str) -> Option<f64> {
        x_wconf(title).unwrap_or_else(|()| {
            self.warn(
                pb::WarningCode::MalformedValue,
                &format!(
                    "hOCR member {member}: an x_wconf that is not a number from 0 to 100 \
                     was left unset"
                ),
            );
            None
        })
    }

    /// The `bbox` a `title` attribute states, or `None` when it states none.
    /// A clause that is present and is not four integers is `None` too, and
    /// is reported: the element it belongs to is still emitted, without
    /// geometry, rather than dropped with its text.
    fn stated_bbox(&mut self, member: &str, class: &str, title: &str) -> Option<pb::BoundingBox> {
        parse_bbox(title).unwrap_or_else(|()| {
            self.warn(
                pb::WarningCode::MalformedValue,
                &format!(
                    "hOCR member {member}: an {class} bbox that is not four integers was left \
                     unset; the element was kept without a box"
                ),
            );
            None
        })
    }

    fn next_index(&mut self) -> u64 {
        let index = self.index;
        self.index += 1;
        index
    }

    fn warn(&mut self, code: pb::WarningCode, message: &str) {
        parse::record_warning(&mut self.warnings, code, message);
    }

    fn send(&mut self, event: pb::parse_xml_response::Event) -> Result<(), ParseError> {
        if (self.emit)(pb::ParseXmlResponse { event: Some(event) }) {
            Ok(())
        } else {
            Err(ParseError::ConsumerGone)
        }
    }

    fn emit_status(&mut self) -> Result<(), ParseError> {
        let warnings = self
            .warnings
            .iter()
            .map(|((code, message), count)| pb::ParseWarning {
                code: *code,
                message: message.clone(),
                count: *count,
            })
            .collect();
        let status = pb::ParseStatus {
            dialect: Dialect::MetsGbs.to_proto() as i32,
            counts: Some(self.counts),
            warnings,
            bytes_consumed: self.input.bytes(),
            elapsed_millis: u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
        };
        self.send(pb::parse_xml_response::Event::Status(status))
    }
}

/// Take one closing `span` in an hOCR page: close the open word when its
/// own end tag arrives, or finish the line when the capture's does.
fn close_hocr_span(capture: &mut Option<OcrCapture>, page: &mut HocrPage) {
    let Some(open) = capture.as_mut() else {
        return;
    };
    if open.span_depth > 0 {
        open.span_depth -= 1;
        if open.span_depth == 0
            && let Some(mut word) = open.open_word.take()
        {
            word.end = open.chars;
            open.words.push(word);
        }
    } else if let Some(done) = capture.take() {
        let (text, positions) = collapse_positions(&done.text);
        debug_assert_eq!(text, collapse(&done.text));
        if !text.is_empty() {
            page.lines.push(OcrLine {
                words: finish_words(&done.words, &positions),
                text,
                element_id: done.element_id,
                confidence: done.confidence,
                bbox: done.bbox,
                attributes: done.attributes,
            });
        }
    }
}

/// Look a manifest `href` up among the tar members. Exact name first, then
/// with a leading `./` stripped or added, then as a suffix under any single
/// leading directory — real exports nest their members under a barcode
/// directory the hrefs do not repeat.
fn member_by_href<'a>(members: &'a BTreeMap<String, Vec<u8>>, href: &str) -> Option<&'a [u8]> {
    if let Some(bytes) = members.get(href) {
        return Some(bytes);
    }
    let bare = href.strip_prefix("./").unwrap_or(href);
    if let Some(bytes) = members.get(bare) {
        return Some(bytes);
    }
    let suffix = format!("/{bare}");
    members
        .iter()
        .find(|(name, _)| name.ends_with(&suffix))
        .map(|(_, bytes)| bytes.as_slice())
}

/// A start tag's attributes in the shape the shared decoders expect.
fn attrs_of(start: &quick_xml::events::BytesStart<'_>) -> Attrs {
    Attrs(
        start
            .attributes()
            .filter_map(Result::ok)
            .map(|a| (a.key.as_ref().to_owned(), a.value.as_ref().to_owned()))
            .collect(),
    )
}

/// An attribute's value by local name, as written. hOCR and METS both
/// prefix attributes (`xlink:href`), and the prefix never matters here.
fn attr(start: &quick_xml::events::BytesStart<'_>, local: &str) -> Option<String> {
    start.attributes().filter_map(Result::ok).find_map(|a| {
        let key = a.key.as_ref();
        let key_local = key.rsplit(':').next().unwrap_or(key);
        (key_local == local).then(|| a.value.as_ref().to_owned())
    })
}

/// The attributes of a start tag except the ones the mapping consumed.
fn attributes_except(
    start: &quick_xml::events::BytesStart<'_>,
    consumed: &[&str],
) -> Vec<pb::Attribute> {
    start
        .attributes()
        .filter_map(Result::ok)
        .filter_map(|a| {
            let name = a.key.as_ref().to_owned();
            (!consumed.contains(&name.as_str()) && name != "xmlns" && !name.starts_with("xmlns:"))
                .then(|| pb::Attribute {
                    name,
                    value: a.value.as_ref().to_owned(),
                })
        })
        .collect()
}

/// True when a start tag's `class` attribute names this hOCR class.
fn has_class(start: &quick_xml::events::BytesStart<'_>, class: &str) -> bool {
    attr(start, "class").is_some_and(|c| c.split_whitespace().any(|token| token == class))
}

/// The `bbox` clause of an hOCR `title` attribute.
///
/// The format writes four integers in image pixels, left top right bottom:
/// `Ok(None)` when the title states no box, `Err` when the clause is there
/// with any other shape.
fn parse_bbox(title: &str) -> Result<Option<pb::BoundingBox>, ()> {
    let Some(coords) = title.split(';').find_map(|part| {
        part.trim()
            .strip_prefix("bbox")
            .filter(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace))
    }) else {
        return Ok(None);
    };
    let mut values = [0i64; 4];
    let mut seen = 0usize;
    for token in coords.split_whitespace() {
        let value = token.parse::<i64>().map_err(|_| ())?;
        *values.get_mut(seen).ok_or(())? = value;
        seen += 1;
    }
    if seen != 4 {
        return Err(());
    }
    Ok(Some(pb::BoundingBox {
        #[allow(clippy::cast_precision_loss)]
        left: values[0] as f64,
        #[allow(clippy::cast_precision_loss)]
        top: values[1] as f64,
        #[allow(clippy::cast_precision_loss)]
        right: values[2] as f64,
        #[allow(clippy::cast_precision_loss)]
        bottom: values[3] as f64,
    }))
}

/// The `x_wconf` confidence a `title` attribute states, scaled to
/// 0.0..=1.0: `Ok(None)` when it states none, `Err` when the clause is there
/// and is not a number from 0 to 100.
///
/// Neither a line nor a word with no `x_wconf` has a confidence: claiming
/// certainty for it would be inventing a measurement the engine did not make.
fn x_wconf(title: &str) -> Result<Option<f64>, ()> {
    let Some(value) = title
        .split(';')
        .find_map(|part| part.trim().strip_prefix("x_wconf"))
    else {
        return Ok(None);
    };
    match value.trim().parse::<f64>() {
        Ok(parsed) if (0.0..=100.0).contains(&parsed) => Ok(Some(parsed / 100.0)),
        _ => Err(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hocr_title_clauses_parse_as_the_format_defines_them() {
        let bbox = parse_bbox("bbox 279 177 306 214; x_wconf 97")
            .expect("four integers is a box")
            .expect("stated");
        assert!((bbox.left - 279.0).abs() < f64::EPSILON);
        assert!((bbox.top - 177.0).abs() < f64::EPSILON);
        assert!((bbox.right - 306.0).abs() < f64::EPSILON);
        assert!((bbox.bottom - 214.0).abs() < f64::EPSILON);
        assert_eq!(parse_bbox("x_wconf 97"), Ok(None), "absent is not a box");
        assert_eq!(parse_bbox("bbox 1 2 3"), Err(()));
        assert_eq!(parse_bbox("bbox 1 2 3 4 5"), Err(()), "five is not a box");
        assert_eq!(parse_bbox("bbox one two three four"), Err(()));
        assert_eq!(parse_bbox("bbox"), Err(()), "an empty clause is not a box");
        let confidence = x_wconf("bbox 1 2 3 4; x_wconf 97").expect("a number");
        assert!((confidence.expect("stated") - 0.97).abs() < f64::EPSILON);
        assert_eq!(x_wconf("bbox 1 2 3 4"), Ok(None), "absent is not 1.0");
        assert_eq!(x_wconf("bbox 1 2 3 4; x_wconf high"), Err(()));
        assert_eq!(
            x_wconf("x_wconf 140"),
            Err(()),
            "past 100 is not a percentage"
        );
    }

    #[test]
    fn hrefs_resolve_exact_dotted_and_nested_member_names() {
        let mut members = BTreeMap::new();
        members.insert("plain.html".to_owned(), b"a".to_vec());
        members.insert("./dotted.html".to_owned(), b"b".to_vec());
        members.insert("barcode/nested.html".to_owned(), b"c".to_vec());
        assert_eq!(member_by_href(&members, "plain.html"), Some(&b"a"[..]));
        assert_eq!(member_by_href(&members, "dotted.html"), Some(&b"b"[..]));
        assert_eq!(member_by_href(&members, "nested.html"), Some(&b"c"[..]));
        assert_eq!(member_by_href(&members, "absent.html"), None);
    }
}
