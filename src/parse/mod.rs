// SPDX-License-Identifier: Apache-2.0

//! The streaming parse driver: XML events in, protobuf events out.
//!
//! This is where "live stream is the product" is actually implemented. The
//! driver is a single forward pass over a pull parser reading from a
//! [`BufRead`] that is still being filled by the request stream. It holds
//! exactly one item at a time — the text of the element it is currently
//! inside — and hands each finished item to `emit` the moment its end tag is
//! read. The generic rules are the one variation: an open element may hold
//! the run of its own text that a child start tag interrupted, and that run
//! goes out the moment the child begins. A caption, the number of a heading,
//! the pictures of a JATS figure and the head of a `DocLang` document wait for
//! what they belong to, no longer than the element around them is open. There
//! is no document and no tree, which is what makes the batch-regression test in
//! `tests/live_stream.rs` mechanical rather than aspirational.
//!
//! The other half of the design is that the driver knows no dialects. Every
//! family-specific decision is a call into [`crate::dialect`], and the two
//! shapes that are not element mappings at all — XBRL instances and XHTML
//! islands — are explicit branches here rather than mapping rules.

use std::collections::{BTreeMap, HashMap};
use std::io::{self, BufRead, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use quick_xml::events::attributes::Attribute as XmlAttribute;
use quick_xml::reader::NsReader;

use crate::dialect::{self, Attrs};
use crate::document_fold::DocumentFold;
use crate::proto::v1 as pb;
use crate::sniff::{self, Dialect};

mod doclang;
mod driver;
mod encoding;
mod held;
mod island;
mod jats;
pub(crate) mod meta;
mod repair;
mod table;
mod xbrl;

pub(crate) use doclang::bbox_of;
pub(crate) use driver::{namespace_bindings, root_attributes, schema_locations};
pub(crate) use encoding::decoding_reader;

use doclang::{Corners, Geometry};
use island::Island;
use repair::{RepairReader, RepairTally};
use table::Table;
use xbrl::PendingFact;

/// Upper bound on distinct aggregated warnings kept for one parse.
///
/// Warnings aggregate by (code, message), so a normal document produces a
/// handful. A hostile one could mint a distinct message per element, which is
/// unbounded memory on the trailer; past this many the driver stops adding
/// new kinds and keeps counting the ones it has. The archive driver applies
/// the same bound to its own warning map.
pub(crate) const MAX_WARNING_KINDS: usize = 64;

/// Count one warning in a parse's aggregated warning map.
///
/// Past [`MAX_WARNING_KINDS`] distinct kinds a new kind is not listed, but
/// it is still counted, under one `WARNING_CODE_LIMIT_REACHED` entry whose
/// slot is reserved, so the trailer never under-reports how many warnings a
/// document raised.
pub(crate) fn record_warning(
    warnings: &mut BTreeMap<(i32, String), u64>,
    code: pb::WarningCode,
    message: &str,
) {
    let key = (code as i32, message.to_owned());
    if let Some(count) = warnings.get_mut(&key) {
        *count += 1;
    } else if warnings.len() < MAX_WARNING_KINDS - 1 {
        warnings.insert(key, 1);
    } else {
        let overflow = (
            pb::WarningCode::LimitReached as i32,
            format!(
                "more than {} kinds of warning: the kinds past that are counted here and not \
                 listed",
                MAX_WARNING_KINDS - 1
            ),
        );
        *warnings.entry(overflow).or_insert(0) += 1;
    }
}

/// Upper bound on inline runs recorded inside one captured element.
///
/// The runs are recorded while the capture is open, so a paragraph made of a
/// million empty `<b/>` elements would otherwise be unbounded memory for one
/// item. Real prose is orders of magnitude below this; past it the driver
/// keeps flattening and stops recording.
pub(crate) const MAX_INLINE_SPANS: usize = 512;

/// Deepest element nesting a document may have.
///
/// Every open element costs a frame, and a run of `<x>` start tags is three
/// bytes a level, so without a bound the open-element stack is the cheapest
/// memory amplifier in the parser. Real documents nest tens of levels; this
/// is four times the 256 levels libxml2 accepts by default.
pub(crate) const MAX_DEPTH: usize = 1024;

/// How many of the innermost open elements a truncation error names.
pub(crate) const MAX_OPEN_ELEMENTS_SHOWN: usize = 16;

/// Consumer of parse events; returns `false` when the client is gone and the
/// parse should stop.
pub type EmitFn<'a> = &'a mut dyn FnMut(pb::ParseXmlResponse) -> bool;

/// Settings for one parse.
///
/// The switches are independent request options that mirror `ParseOptions`
/// field for field, so they stay separate booleans rather than collapsing
/// into a mode enum: a caller may set any subset, and the proto is where
/// their meaning is documented.
#[derive(Debug, Clone, Default)]
#[allow(clippy::struct_excessive_bools)]
pub struct ParseConfig {
    /// Dialect the caller asked for, or `None` to sniff.
    pub dialect: Option<Dialect>,
    /// Emit XHTML subtrees as islands instead of flattening them.
    pub emit_html_islands: bool,
    /// Record the inline markup inside captured elements as spans.
    pub emit_inline_spans: bool,
    /// Decode the structured metadata subtrees the item mapping skips.
    pub emit_source_metadata: bool,
    /// Attach unconsumed source attributes to every item.
    pub include_attributes: bool,
    /// True when the caller sent taxonomy bytes, which v1 does not use.
    pub taxonomy_supplied: bool,
    /// Repair text a generator forgot to escape instead of refusing the
    /// document. The private `repair` module documents what that covers and
    /// why it cannot weaken the security policy.
    pub repair_unescaped_text: bool,
    /// Fold the parse events into a `Document` and emit it ahead of `Status`.
    pub emit_document: bool,
}

/// Shared view of how much input the parse has taken and whether the byte cap
/// tripped.
///
/// The cap is enforced by the reader rather than by the driver, so it fires
/// on the byte that crosses the line instead of after the upload finishes.
/// The driver only needs to tell a capped read apart from a real I/O failure
/// when quick-xml hands it back an `Error::Io`, and to report the byte count
/// on the trailer.
#[derive(Debug, Default, Clone)]
pub struct InputStats {
    /// Bytes handed to the parser so far.
    pub consumed: Arc<AtomicU64>,
    /// Set by the reader when the byte cap was exceeded.
    pub capped: Arc<AtomicBool>,
    /// The cap that was in force, in bytes.
    pub limit_bytes: u64,
    /// Set when the client went away, so work nobody will read stops.
    pub cancelled: Arc<AtomicBool>,
    /// When the caller's deadline passes, if it stated one.
    pub deadline: Option<Instant>,
}

impl InputStats {
    /// A meter for a parse with the given cap.
    #[must_use]
    pub fn with_limit(limit_bytes: u64) -> Self {
        Self {
            consumed: Arc::new(AtomicU64::new(0)),
            capped: Arc::new(AtomicBool::new(false)),
            limit_bytes,
            cancelled: Arc::new(AtomicBool::new(false)),
            deadline: None,
        }
    }

    /// Bytes handed to the parser so far.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.consumed.load(Ordering::Relaxed)
    }

    /// Tell the parse its client is gone.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Relaxed);
    }

    /// Why the parse must stop now, if it must.
    ///
    /// The phases that never emit an event (skipping a subtree, inflating an
    /// archive, walking a manifest) call this as they go, because nothing
    /// else would tell them the client left or the deadline passed.
    ///
    /// # Errors
    ///
    /// [`ParseError::ConsumerGone`] once the client is gone, and
    /// [`ParseError::DeadlineExceeded`] once the stated deadline has passed.
    pub fn check(&self) -> Result<(), ParseError> {
        if self.cancelled.load(Ordering::Relaxed) {
            return Err(ParseError::ConsumerGone);
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(ParseError::DeadlineExceeded(
                "the request deadline passed before the parse finished".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Why a parse ended early.
///
/// The variants are the gRPC status codes the fleet rules fix, named for the
/// cause rather than the code so the mapping in [`crate::service`] is the
/// only place that knows about gRPC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    /// The bytes are not well-formed XML. `INVALID_ARGUMENT`.
    Malformed(String),
    /// The document ended inside an open element. `INVALID_ARGUMENT`.
    Truncated(String),
    /// The document asks for something the security policy refuses.
    /// `INVALID_ARGUMENT`.
    Refused(String),
    /// Sniffing found two signals that disagree. `INVALID_ARGUMENT`.
    Ambiguous(String),
    /// The document is not one of the mapped families. `UNIMPLEMENTED`.
    Unsupported(String),
    /// The document exceeded the byte cap. `RESOURCE_EXHAUSTED`.
    TooLarge {
        /// The cap that was exceeded, in bytes.
        limit_bytes: u64,
    },
    /// The input stream failed for a reason that is not the caller's fault.
    /// `INTERNAL`.
    Io(String),
    /// The caller's deadline passed, or the client went quiet for longer than
    /// the server waits. `DEADLINE_EXCEEDED`.
    DeadlineExceeded(String),
    /// The client stopped reading. No status is sent.
    ConsumerGone,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(m) => write!(f, "malformed XML: {m}"),
            Self::Truncated(m) => write!(f, "truncated XML: {m}"),
            Self::Refused(m) => write!(f, "refused: {m}"),
            Self::Ambiguous(m) | Self::Unsupported(m) | Self::DeadlineExceeded(m) => f.write_str(m),
            Self::TooLarge { limit_bytes } => {
                write!(
                    f,
                    "document exceeds the {limit_bytes} byte cap for this request"
                )
            }
            Self::Io(m) => write!(f, "input stream failed: {m}"),
            Self::ConsumerGone => f.write_str("client stopped reading"),
        }
    }
}

/// Parse one document, emitting events as they are produced.
///
/// The payload's first bytes decide the path before any XML is read: ZIP or
/// gzip magic routes to the archive drivers in [`crate::archive`], anything
/// else to the XML driver. An explicit request still wins — it selects the
/// path, and a payload whose magic contradicts it fails closed instead of
/// being re-sniffed.
///
/// # Errors
///
/// Any [`ParseError`]. A parse that returns `Ok` has already emitted its
/// `ParseStatus` trailer; a parse that returns `Err` has emitted none.
pub fn parse<R: BufRead>(
    reader: R,
    config: &ParseConfig,
    input: &InputStats,
    emit: EmitFn<'_>,
) -> Result<Dialect, ParseError> {
    let mut reader = reader;
    let head = peek_bytes(&mut reader, input, 4)?;
    let magic = crate::archive::sniff_magic(&head);
    let reader = io::Cursor::new(head).chain(reader);
    if let Some(crate::archive::ArchiveKind::Zip) = magic {
        return match config.dialect {
            None => crate::archive::parse(
                crate::archive::ArchiveKind::Zip,
                reader,
                config,
                input,
                emit,
                false,
            ),
            Some(Dialect::Dclx) => crate::archive::parse(
                crate::archive::ArchiveKind::Zip,
                reader,
                config,
                input,
                emit,
                true,
            ),
            Some(requested) => Err(ParseError::Ambiguous(format!(
                "the request states dialect {} but the payload begins with ZIP archive magic, \
                 which means dclx; omit the dialect or state the one the payload is",
                requested.model(),
            ))),
        };
    }
    let mut fold = config.emit_document.then(DocumentFold::new);
    let mut emit_folded = |event: pb::ParseXmlResponse| {
        if let Some(fold) = fold.as_mut() {
            fold.consume(&event);
            if matches!(event.event, Some(pb::parse_xml_response::Event::Status(_))) {
                let doc_event = pb::ParseXmlResponse {
                    event: Some(pb::parse_xml_response::Event::Document(fold.take())),
                };
                if !emit(doc_event) {
                    return false;
                }
            }
        }
        emit(event)
    };
    let emit: EmitFn<'_> = &mut emit_folded;
    match magic {
        Some(archive) => match config.dialect {
            None => crate::archive::parse(archive, reader, config, input, emit, false),
            Some(requested) if requested == archive.dialect() => {
                crate::archive::parse(archive, reader, config, input, emit, true)
            }
            Some(requested) => Err(ParseError::Ambiguous(format!(
                "the request states dialect {} but the payload begins with {} magic, which \
                 means {}; omit the dialect or state the one the payload is",
                requested.model(),
                archive.magic_name(),
                archive.dialect().model()
            ))),
        },
        None => match config.dialect {
            Some(requested) if requested.is_archive() => Err(ParseError::Malformed(format!(
                "dialect {} names an archive format and the payload does not begin with its \
                 magic bytes; it is not one",
                requested.model()
            ))),
            _ => parse_xml(reader, config, input, emit, None),
        },
    }
}

/// Read up to `want` bytes from the front of the stream, for sniffing.
///
/// Fewer come back only when the stream itself is shorter; the caller
/// chains what was taken back in front of the reader, so the parse still
/// sees every byte.
fn peek_bytes<R: BufRead>(
    reader: &mut R,
    input: &InputStats,
    want: usize,
) -> Result<Vec<u8>, ParseError> {
    let mut head = vec![0u8; want];
    let mut filled = 0;
    while filled < head.len() {
        match reader.read(&mut head[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => {
                input.check()?;
                if input.capped.load(Ordering::Relaxed) || e.to_string().contains(CAP_MARKER) {
                    return Err(ParseError::TooLarge {
                        limit_bytes: input.limit_bytes,
                    });
                }
                return Err(ParseError::Io(e.to_string()));
            }
        }
    }
    head.truncate(filled);
    Ok(head)
}

/// Parse one XML document with the streaming driver.
///
/// `forced` carries a resolution the caller already made — an archive driver
/// knows the dialect from the archive, not from the document inside it — and
/// skips the sniff entirely; `None` sniffs as [`crate::sniff`] specifies.
pub(crate) fn parse_xml<R: BufRead>(
    reader: R,
    config: &ParseConfig,
    input: &InputStats,
    emit: EmitFn<'_>,
    forced: Option<(Dialect, sniff::Evidence)>,
) -> Result<Dialect, ParseError> {
    parse_xml_paged(reader, config, input, emit, forced, false)
}

/// Like [`parse_xml`], seeding 1-based page tracking from the start of the
/// document when `paged` is set (`.dclx` archives with `pages/` or
/// `<page_break/>`).
pub(crate) fn parse_xml_paged<R: BufRead>(
    reader: R,
    config: &ParseConfig,
    input: &InputStats,
    emit: EmitFn<'_>,
    forced: Option<(Dialect, sniff::Evidence)>,
    paged: bool,
) -> Result<Dialect, ParseError> {
    let started = std::time::Instant::now();
    let decoded = decoding_reader(reader, input)?;
    if config.repair_unescaped_text {
        // The filter sits after the transcoder, so it only ever sees UTF-8,
        // and before the reader, which would already have failed on what it
        // repairs.
        let tally = RepairTally::default();
        let repaired = RepairReader::new(decoded, tally.clone());
        drive(
            repaired,
            config,
            input,
            emit,
            forced,
            started,
            Some(tally),
            paged,
        )
    } else {
        drive(decoded, config, input, emit, forced, started, None, paged)
    }
}

/// Run the driver over a byte source that is ready to parse.
#[allow(clippy::too_many_arguments)]
fn drive<R: BufRead>(
    source: R,
    config: &ParseConfig,
    input: &InputStats,
    emit: EmitFn<'_>,
    forced: Option<(Dialect, sniff::Evidence)>,
    started: Instant,
    repairs: Option<RepairTally>,
    paged: bool,
) -> Result<Dialect, ParseError> {
    let mut xml = NsReader::from_reader(source);
    // A bare `&` is read back as text rather than refused, but only when the
    // caller opted in to repair; the driver counts each one.
    xml.config_mut().allow_dangling_amp = repairs.is_some();
    // Empty elements are expanded into a Start/End pair so the driver has one
    // shape to reason about; every depth comparison in it depends on that.
    xml.config_mut().expand_empty_elements = true;
    // Mismatched and unmatched end tags are errors rather than warnings: a
    // collector that silently repairs structure produces a Document nobody
    // can trace back to the source.
    xml.config_mut().check_end_names = true;
    xml.config_mut().allow_unmatched_ends = false;

    let mut driver = Driver {
        xml,
        buf: Vec::with_capacity(8 * 1024),
        config,
        input,
        emit,
        started,
        forced,
        dialect: Dialect::Jats,
        source: pb::CollectorSource::default(),
        index: 0,
        counts: pb::ParseCounts::default(),
        warnings: BTreeMap::new(),
        stack: Vec::new(),
        open_elements: 0,
        event_start: 0,
        capture: None,
        table: None,
        island: None,
        pending_caption: None,
        figures: Vec::new(),
        pending_label: None,
        fact: None,
        contexts: HashMap::new(),
        units: HashMap::new(),
        repairs,
        geometry: Geometry::new(paged),
    };
    driver.run()
}

/// One element of the open-element stack.
struct Frame {
    /// Local name, what the mapping rules match on.
    local: String,
    /// Name as written, what the positional path shows.
    qname: String,
    /// Position among preceding siblings with the same name, 1-based.
    position: usize,
    /// How many children of each name have been seen, for their positions.
    children: HashMap<String, usize>,
    /// `Some(ordered)` when this element opens a list. Counting these gives
    /// a list item its nesting depth, and the innermost one says whether its
    /// list is numbered.
    list: Option<bool>,
    /// The element's own character data being collected, for a dialect that
    /// maps it through [`dialect::own_text`]. `None` for every other element.
    own: Option<Box<OwnText>>,
    /// True for a block other than a section that has a heading, which
    /// makes the headings inside it one level deeper.
    headed: bool,
}

/// The character data an element holds directly, between its child
/// elements, under the generic rules.
///
/// Text is collected in runs: a run ends at the next child start tag or at
/// the element's own end tag, and each non-blank run is emitted as one item
/// right there. That keeps reading order across mixed content and keeps the
/// buffered text bounded by one run rather than by the element.
struct OwnText {
    spec: dialect::Capture,
    text: String,
    /// True once any part of the current run came from a CDATA section.
    from_cdata: bool,
    /// Offset the current run's byte range starts at: the element's start
    /// tag for the first run, the first text event after a child for later
    /// ones. `None` between a child start tag and the next text.
    run_start: Option<u64>,
    element_id: Option<String>,
    namespace: String,
    /// Reported on the element's first item only, so a mixed-content element
    /// does not repeat its attributes on every run.
    attributes: Vec<pb::Attribute>,
    /// Offset of the element's start tag, where an attribute item's byte
    /// range begins.
    element_start: u64,
    /// True once any item of this element has been sent.
    emitted: bool,
    /// The element's attributes rendered as text, sent as the element's one
    /// item when it closes without having sent any text of its own. `None`
    /// when it has no attributes but namespace declarations.
    attribute_text: Option<String>,
}

impl dialect::Ancestors for Vec<Frame> {
    fn innermost(&self) -> Option<&str> {
        self.last().map(|frame| frame.local.as_str())
    }

    fn contains(&self, name: &str) -> bool {
        self.iter().any(|frame| frame.local == name)
    }

    fn depth(&self) -> usize {
        self.len()
    }
}

/// A text capture in progress.
struct Capture {
    /// Stack length at which the capture started; it closes when the end tag
    /// at that depth arrives.
    depth: usize,
    spec: dialect::Capture,
    text: String,
    /// Code points appended to `text` so far, kept alongside it so a span
    /// boundary costs a read rather than a walk of the whole string.
    chars: usize,
    path: String,
    element_id: Option<String>,
    /// Qualified name and resolved namespace of the element being captured.
    element_name: String,
    namespace: String,
    /// Offset of the first byte of the element's start tag in the stream the
    /// parser read.
    byte_start: u64,
    /// True once any part of `text` has come from a CDATA section.
    from_cdata: bool,
    attributes: Vec<pb::Attribute>,
    /// The box a `DocLang` item states at its head.
    corners: Option<Box<Corners>>,
    /// Inline runs recognized inside this capture, in the order they opened.
    spans: Vec<SpanBuild>,
    /// The runs of the text it started with (see [`jats::Lead`]).
    lead_spans: Vec<pb::InlineSpan>,
    /// The block it heads once it has a text (see [`jats::Lead`]).
    heads: Option<usize>,
    /// The number it started with, as an item (see [`jats::Lead`]).
    number: Option<Box<pb::TextItem>>,
    /// The list this item belongs to, read off the open-element stack when
    /// the capture opens; only a list item ever has one.
    list: Option<ListPlacement>,
    /// Where the finished text goes: the stream, a pending caption, or the
    /// enclosing figure's alternative text.
    kind: CaptureKind,
    /// True when the previous child event was an element end, which is where
    /// a word boundary between two sibling elements belongs.
    after_child: bool,
}

/// Destination of a finished capture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CaptureKind {
    /// A normal streamed item.
    Item,
    /// A caption waiting for the table or figure that follows it.
    Caption,
    /// JATS `alt-text` attached to the enclosing figure.
    AltText,
    /// The number of a heading, waiting for its title.
    Label,
}

/// Where a list item sits: the nesting depth of its list and whether that
/// list is ordered. Depth starts at 1 for a list that is not inside another.
#[derive(Debug, Clone, Copy)]
struct ListPlacement {
    depth: u32,
    ordered: bool,
}

/// One inline run being measured against the capture's growing text.
///
/// Offsets are into the *raw* captured string, because that is the one the
/// driver is appending to; [`finish_capture`](Driver::finish_capture)
/// translates them onto the collapsed text the item actually carries.
struct SpanBuild {
    /// Stack length of the element that opened the run, so its own end tag
    /// closes it and a descendant's does not.
    depth: usize,
    start: usize,
    end: Option<usize>,
    inline: dialect::Inline,
    element_name: String,
    namespace: String,
    attributes: Vec<pb::Attribute>,
}

/// A caption seen before its table.
struct PendingCaption {
    text: String,
    path: String,
    element_id: Option<String>,
    element_name: String,
    namespace: String,
    byte_start: u64,
    byte_end: u64,
    from_cdata: bool,
    bbox: Option<pb::BoundingBox>,
    spans: Vec<pb::InlineSpan>,
    /// Stack length of the wrapper element; an unconsumed caption is emitted
    /// on its own when that wrapper closes.
    wrapper_depth: usize,
}

/// A JATS `fig` whose pictures wait for the figure to close.
///
/// Alternative text can sit on the figure or on its graphic, and either can
/// follow the `graphic` start tag, so the picture is not complete until
/// `</fig>`. Holding one figure is bounded; holding the document is not.
struct PendingFigure {
    /// Stack length of the `fig` element.
    depth: usize,
    /// Direct `alt-text` children of the figure, in document order.
    fig_alts: Vec<String>,
    /// Every `graphic` / `inline-graphic` seen under this figure, including
    /// ones that named no href and so produced no picture.
    graphics: Vec<PendingGraphic>,
    /// The credit lines, which come after the pictures they are for.
    credits: Vec<pb::TextItem>,
}

/// One graphic inside an open figure.
struct PendingGraphic {
    /// True when the graphic is a direct child of the `fig`.
    direct: bool,
    /// Direct `alt-text` children of this graphic.
    alts: Vec<String>,
    /// The picture event, held until the figure closes. Absent when the
    /// graphic named no href.
    item: Option<pb::TextItem>,
}

/// One materialized XML event.
///
/// quick-xml borrows both the reader and the scratch buffer for the lifetime
/// of an `Event`, so nothing else on the driver can be touched while one is
/// alive. Copying each event into owned data first costs allocations on a
/// hot path but buys a driver that reads like the state machine it is; the
/// alternative is threading two borrows through every branch below.
enum Step {
    Start {
        namespace: String,
        local: String,
        qname: String,
        attrs: Attrs,
    },
    End,
    Text(String),
    /// Character data the source wrapped in a CDATA section. The text is
    /// ordinary text; only the source's exemption from markup differs, and
    /// only the item mapping records it.
    CData(String),
    GeneralRef {
        /// The reference as written, without `&` and `;`.
        name: String,
        /// The character it resolves to, for character references and the
        /// five predefined entities. `None` for everything else, which is
        /// never expanded.
        resolved: Option<String>,
    },
    Declaration {
        version: Option<String>,
        encoding: Option<String>,
    },
    DocType(String),
    /// A comment: consumed, never mapped, and not worth a warning either.
    /// A comment is an author's note to another author.
    Ignorable,
    /// A processing instruction, carrying its target and the rest verbatim.
    /// An instruction is addressed to an application this service is not,
    /// so it is not acted on, but it is content the source put there and
    /// dropping it silently is what `WARNING_CODE_UNMAPPED_ELEMENT` exists
    /// to stop.
    ProcessingInstruction(String),
    Eof,
}

struct Driver<'a, R: BufRead> {
    xml: NsReader<R>,
    buf: Vec<u8>,
    config: &'a ParseConfig,
    input: &'a InputStats,
    emit: EmitFn<'a>,
    started: std::time::Instant,
    /// A resolution made before the XML was read, from an archive's magic;
    /// it replaces the sniff, not merely the request.
    forced: Option<(Dialect, sniff::Evidence)>,
    dialect: Dialect,
    source: pb::CollectorSource,
    index: u64,
    counts: pb::ParseCounts,
    warnings: BTreeMap<(i32, String), u64>,
    stack: Vec<Frame>,
    /// Start tags read and not yet closed, whichever loop read them.
    open_elements: usize,
    /// Offset of the first byte of the event [`Driver::next_step`] most
    /// recently read. The reader reports where it has got *to*, so the
    /// position is taken before the read to get where an event starts.
    event_start: u64,
    capture: Option<Capture>,
    table: Option<Table>,
    island: Option<Island>,
    pending_caption: Option<PendingCaption>,
    /// Open JATS figures, innermost last. A picture inside a `fig` is held
    /// until the figure closes so its `alt-text` can be attached.
    figures: Vec<PendingFigure>,
    /// The number of the heading that comes next, as the item it becomes
    /// when no title follows it.
    pending_label: Option<pb::TextItem>,
    fact: Option<PendingFact>,
    contexts: HashMap<String, pb::XbrlContext>,
    units: HashMap<String, pb::XbrlUnit>,
    /// Repairs made to the input, when the caller opted in to them.
    repairs: Option<RepairTally>,
    /// Pages and boxes of a `DocLang` / `.dclx` parse.
    geometry: Geometry,
}

/// Marker an `io::Error` carries when the byte cap tripped.
///
/// The cap is enforced inside the reader, which can only fail an
/// `io::Read`; quick-xml wraps that in `Error::Io`, and this is how the
/// driver tells it apart from a genuine transport failure.
pub const CAP_MARKER: &str = "grpc-xml: document byte cap exceeded";

/// Turn a quick-xml failure into the fleet's error taxonomy.
fn convert_error(error: &quick_xml::Error, input: &InputStats) -> ParseError {
    if let Err(stopped) = input.check() {
        return stopped;
    }
    if input.capped.load(Ordering::Relaxed) {
        return ParseError::TooLarge {
            limit_bytes: input.limit_bytes,
        };
    }
    match error {
        quick_xml::Error::Io(io) => {
            if io.to_string().contains(CAP_MARKER) {
                ParseError::TooLarge {
                    limit_bytes: input.limit_bytes,
                }
            } else {
                ParseError::Io(io.to_string())
            }
        }
        // Everything else quick-xml reports is a statement about the bytes:
        // bad syntax, an unbalanced tree, a bad attribute, an undecodable
        // sequence. All of them are the caller's input being wrong.
        other => ParseError::Malformed(other.to_string()),
    }
}

/// Whether a reference stands for a blank. An unresolved one does not.
fn is_blank(resolved: Option<&str>) -> bool {
    resolved.is_some_and(|text| text.trim().is_empty())
}

/// Resolve a reference that is safe to resolve.
///
/// Character references are arithmetic and the five predefined entities are
/// fixed by the XML specification, so both are resolved. A named reference to
/// anything else needs a declaration, this parser has none, and manufacturing
/// one is precisely the entity-expansion vulnerability — so it returns
/// `None` and the caller preserves the reference verbatim.
pub(crate) fn resolve_reference(name: &str) -> Option<String> {
    if name.starts_with('#') {
        return quick_xml::events::BytesRef::new(name)
            .resolve_char_ref()
            .ok()
            .flatten()
            .map(|c| c.to_string());
    }
    quick_xml::escape::resolve_predefined_entity(name).map(str::to_owned)
}

/// Attribute value with predefined and character references resolved.
///
/// A value naming an undeclared entity does not fail: normalization errors
/// out on it, and the raw text is kept instead, matching what happens to an
/// unexpandable reference in content.
fn attribute_value(attribute: &XmlAttribute<'_>) -> String {
    attribute
        .normalized_value(quick_xml::XmlVersion::Implicit1_0)
        .map_or_else(
            |_| attribute.value.as_ref().to_owned(),
            std::borrow::Cow::into_owned,
        )
}

/// Collapse XML whitespace: every run becomes one space, ends are trimmed.
///
/// XML has no opinion about how much whitespace an element's content carries,
/// and pretty-printed source carries a great deal of it. The Document plane
/// wants the words.
#[must_use]
pub fn collapse(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut pending_space = false;
    for ch in text.chars() {
        if ch.is_whitespace() {
            pending_space = !out.is_empty();
        } else {
            if pending_space {
                out.push(' ');
                pending_space = false;
            }
            out.push(ch);
        }
    }
    out
}

/// Collapse, and record where each source code point landed.
///
/// The returned map has one entry per code point of `text`: the position it
/// occupies in the collapsed string, or `None` when it was whitespace that
/// collapsed away. It is the bridge between the offsets an inline run was
/// measured at — into the raw captured string — and the offsets a consumer
/// can use against the `text` it receives.
pub(crate) fn collapse_positions(text: &str) -> (String, Vec<Option<u32>>) {
    let mut out = String::with_capacity(text.len());
    let mut map = Vec::new();
    let mut pending_space = false;
    let mut count = 0u32;
    for ch in text.chars() {
        if ch.is_whitespace() {
            pending_space = count > 0;
            map.push(None);
        } else {
            if pending_space {
                out.push(' ');
                count += 1;
                pending_space = false;
            }
            out.push(ch);
            map.push(Some(count));
            count += 1;
        }
    }
    (out, map)
}

/// Translate a raw code-point range onto the collapsed text.
///
/// The run shrinks to the characters that survived: it starts at the first
/// surviving code point at or after `start` and ends after the last one
/// before `end`. A run that was nothing but whitespace has no position in
/// the collapsed string and returns `None`.
pub(crate) fn collapsed_range(
    map: &[Option<u32>],
    start: usize,
    end: usize,
) -> Option<pb::IntRange> {
    let end = end.min(map.len());
    if start >= end {
        return None;
    }
    let mut kept = map[start..end].iter().flatten().copied();
    let first = kept.next()?;
    let last = kept.next_back().unwrap_or(first);
    Some(pb::IntRange {
        start: first,
        end: last + 1,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collapse_normalizes_pretty_printed_source() {
        assert_eq!(collapse("  a \n\t b  "), "a b");
        assert_eq!(collapse("\n   \n"), "");
        assert_eq!(collapse("single"), "single");
    }

    #[test]
    fn predefined_and_character_references_resolve_but_named_ones_do_not() {
        assert_eq!(resolve_reference("amp").as_deref(), Some("&"));
        assert_eq!(resolve_reference("lt").as_deref(), Some("<"));
        assert_eq!(resolve_reference("#x41").as_deref(), Some("A"));
        assert_eq!(resolve_reference("#65").as_deref(), Some("A"));
        // The whole point: no lookup table, so nothing to blow up.
        assert_eq!(resolve_reference("lol9"), None);
        assert_eq!(resolve_reference("xxe"), None);
    }

    #[test]
    fn the_position_map_agrees_with_the_collapse_it_mirrors() {
        // Two implementations of one rule is a drift risk; this is the check
        // that keeps them honest.
        for sample in [
            "  a \n\t b  ",
            "\n   \n",
            "single",
            "",
            "a  b  c",
            "\u{e9}l\u{e8}ve  na\u{ef}f",
        ] {
            let (collapsed, map) = collapse_positions(sample);
            assert_eq!(collapsed, collapse(sample), "sample {sample:?}");
            assert_eq!(map.len(), sample.chars().count(), "sample {sample:?}");
            for (raw, position) in map.iter().enumerate() {
                let Some(position) = position else { continue };
                let source = sample.chars().nth(raw).expect("in range");
                let landed = collapsed
                    .chars()
                    .nth(*position as usize)
                    .expect("the map points inside the collapsed text");
                assert_eq!(source, landed, "sample {sample:?} at {raw}");
            }
        }
    }

    #[test]
    fn a_run_maps_onto_the_characters_that_survived_collapsing() {
        let raw = "  bold  and  plain ";
        let (collapsed, map) = collapse_positions(raw);
        assert_eq!(collapsed, "bold and plain");
        // The leading whitespace is not part of the run the source marked.
        let range = collapsed_range(&map, 0, 8).expect("the run has text");
        assert_eq!((range.start, range.end), (0, 4));
        let word: String = collapsed
            .chars()
            .skip(range.start as usize)
            .take((range.end - range.start) as usize)
            .collect();
        assert_eq!(word, "bold");
        // A run that is only whitespace has no position of its own.
        assert_eq!(collapsed_range(&map, 6, 8), None);
        assert_eq!(collapsed_range(&map, 3, 3), None);
    }
}
