// SPDX-License-Identifier: Apache-2.0

//! Per-dialect mapping rules: what each element means in the Document plane.
//!
//! The driver in [`crate::parse`] knows how to walk XML and how to emit
//! protobuf; it knows nothing about JATS or patents. Everything family
//! specific is a pure function from "an element just started, here is its
//! name and its ancestors" to an [`Action`]. That keeps the streaming machine
//! honest — it cannot special-case a dialect by buffering — and it keeps the
//! mappings reviewable next to the specifications they follow.
//!
//! Mappings follow Docling's declarative backends rather than the XML tree:
//! the goal is a Document that merges cleanly with a PDF collector's parse of
//! the same paper, not a lossless XML clone. What does not survive the
//! mapping is still visible on the wire — `role` carries the source's own
//! vocabulary, `path` carries the element's position, and
//! `ParseOptions.include_attributes` carries every attribute the rule did not
//! consume.
//!
//! The generic dialect is the one family that is not a vocabulary. Its rule
//! descends into everything and answers a different question, asked by
//! [`own_text`]: what the character data an element holds directly becomes.
//! Every element with any becomes a paragraph whose role is the element's own
//! name, so a document nobody wrote rules for still loses no text.

use crate::proto::v1 as pb;
use crate::sniff::{Dialect, NS_XBRL_INSTANCE, NS_XBRL_LINKBASE};

/// Attributes of one start tag, as written.
///
/// Keys keep their prefix (`xlink:href`) because that is what the document
/// said and what `Attribute` puts on the wire; [`Attrs::get`] also matches on
/// the local part, so a rule can ask for `href` without caring which prefix a
/// particular producer bound `XLink` to.
#[derive(Debug, Default, Clone)]
pub struct Attrs(pub Vec<(String, String)>);

impl Attrs {
    /// Look up an attribute by qualified name, falling back to local name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(key, _)| key == name)
            .or_else(|| {
                self.0
                    .iter()
                    .find(|(key, _)| key.rsplit(':').next() == Some(name))
            })
            .map(|(_, value)| value.as_str())
    }

    /// Look up an attribute and parse it as an unsigned ordinal, tolerating
    /// the zero-padded forms patents use (`00001`) and trailing punctuation.
    #[must_use]
    pub fn ordinal(&self, name: &str) -> Option<u64> {
        let raw = self.get(name)?;
        let digits: String = raw.chars().filter(char::is_ascii_digit).collect();
        digits.parse().ok()
    }
}

/// What the driver should do with an element it has just entered.
#[derive(Debug, Clone)]
pub enum Action {
    /// Nothing to emit here; keep walking into the children.
    Descend,
    /// Skip this element and everything under it. Used for metadata that
    /// would otherwise arrive as unlabelled text noise.
    Skip,
    /// Collect this element's descendant text and emit it as one `TextItem`
    /// when the element closes. Inline markup inside it is flattened, and
    /// nested rules do not fire until the capture closes.
    Capture(Capture),
    /// Emit a `TextItem` whose text is one of the element's own attributes.
    /// Used for elements that reference content instead of containing it,
    /// such as a JATS `graphic` or a patent drawing `img`.
    AttrText(AttrText),
    /// Collect this element's text as the caption of the table that follows
    /// it inside the same wrapper. Unconsumed captions are emitted as
    /// ordinary `CAPTION` items when the wrapper closes.
    Caption,
    /// Open a table: emit `TableStart`, then a `TableRow` per source row,
    /// then `TableEnd`.
    Table,
    /// Advance to the next 1-based `DocLang` page (`<page_break/>`).
    PageBreak,
    /// Read this element's subtree as one structured metadata record and
    /// emit it as a `MetaItem`. Skipped, with a warning, unless the caller
    /// set `ParseOptions.emit_source_metadata`.
    Meta(MetaShape),
}

/// Which metadata shape a subtree decodes into.
///
/// The rule names the shape; the decoder in [`crate::parse`] knows how each
/// dialect spells it. A shape covers one leaf record — one date, one code,
/// one award — rather than a whole metadata block, so every subtree read is
/// bounded by the record and the decoders stay flat.
#[derive(Debug, Clone, Copy)]
pub enum MetaShape {
    /// A publication or history date.
    Date,
    /// An identifier of the document or its container. The string is the
    /// scheme to fall back on when the source does not name one.
    Identifier(&'static str),
    /// A classification code. The string names the scheme.
    Classification(&'static str),
    /// Licence and copyright terms.
    License,
    /// A funding award or statement.
    Funding,
    /// One entry of a cited-reference block.
    Citation,
}

/// A text capture and the labelling to apply when it closes.
#[derive(Debug, Clone)]
pub struct Capture {
    /// Structural label for the item.
    pub label: pb::XmlItemLabel,
    /// Dialect vocabulary refinement, or empty.
    pub role: String,
    /// Explicit heading level from the source. `None` lets the driver count
    /// section ancestors instead.
    pub level: Option<u32>,
    /// Explicit ordinal from the source, such as a claim number.
    pub ordinal: Option<u64>,
}

impl Capture {
    /// A capture with no level and no ordinal.
    #[must_use]
    pub fn new(label: pb::XmlItemLabel, role: &str) -> Self {
        Self {
            label,
            role: role.to_owned(),
            level: None,
            ordinal: None,
        }
    }

    /// Attach an ordinal read from the source.
    #[must_use]
    pub fn with_ordinal(mut self, ordinal: Option<u64>) -> Self {
        self.ordinal = ordinal;
        self
    }

    /// Attach a heading level read from the source.
    #[must_use]
    pub fn with_level(mut self, level: Option<u32>) -> Self {
        self.level = level;
        self
    }
}

/// An item whose text comes from an attribute rather than from content.
#[derive(Debug, Clone)]
pub struct AttrText {
    /// Structural label for the item.
    pub label: pb::XmlItemLabel,
    /// Dialect vocabulary refinement.
    pub role: String,
    /// Attribute to read, by local name.
    pub attr: &'static str,
}

/// What an element inside an open capture contributes beyond its text.
///
/// A capture flattens its descendants into one string, which is the right
/// shape for the Document plane and the wrong shape for everything the
/// markup said about *where* in that string something happened. An `Inline`
/// is that missing half: the driver keeps flattening and records a parallel
/// run for every element a dialect recognizes here.
#[derive(Debug, Default, Clone)]
pub struct Inline {
    /// Character styles the element applies to its run.
    pub styles: Vec<pb::SpanStyle>,
    /// External link target read from an attribute.
    pub hyperlink: Option<String>,
    /// Scheme to prefix the run's own text with when the element carries no
    /// link attribute, because the address *is* the text: `""` for a bare
    /// URI, `"mailto:"` for an email address.
    pub link_from_text: Option<&'static str>,
    /// Identifiers inside this document the element points at. A source may
    /// name several in one reference, which is why this is a list.
    pub references: Vec<String>,
    /// What `references` points at, as the source states it.
    pub reference_kind: pb::ReferenceKind,
}

impl Inline {
    /// A run that only carries styles.
    fn styled(style: pb::SpanStyle) -> Self {
        Self {
            styles: vec![style],
            ..Self::default()
        }
    }

    /// A run that links out, reading the target from the first attribute
    /// that carries one and falling back to the run's own text.
    fn link(attrs: &Attrs, names: &[&str], scheme: &'static str) -> Self {
        Self {
            hyperlink: names
                .iter()
                .find_map(|name| attrs.get(name))
                .and_then(accepted_hyperlink),
            link_from_text: Some(scheme),
            ..Self::default()
        }
    }

    /// A run that links out only when the source states a usable href.
    /// Missing, empty and malformed hrefs leave the run as plain text.
    fn explicit_link(attrs: &Attrs, names: &[&str]) -> Self {
        Self {
            hyperlink: names
                .iter()
                .find_map(|name| attrs.get(name))
                .and_then(accepted_hyperlink),
            ..Self::default()
        }
    }

    /// A run that points at other items of the same document. Whitespace
    /// separates the identifiers, as both JATS and USPTO write them.
    fn reference(attrs: &Attrs, attr: &str, kind: pb::ReferenceKind) -> Self {
        Self {
            references: attrs
                .get(attr)
                .map(|raw| raw.split_whitespace().map(str::to_owned).collect())
                .unwrap_or_default(),
            reference_kind: kind,
            ..Self::default()
        }
    }
}

/// Decide what an element inside an open capture contributes, or `None` when
/// it contributes only its text.
///
/// This is the counterpart to [`action`] for the elements that rule never
/// sees: once a capture is open the driver flattens everything under it, so
/// the inline vocabulary of every dialect lives here instead.
#[must_use]
pub fn inline(dialect: Dialect, ctx: &ElementCtx<'_>) -> Option<Inline> {
    match dialect {
        Dialect::Jats => jats_inline(ctx),
        Dialect::Uspto => uspto_inline(ctx),
        Dialect::Doclang | Dialect::Dclx => doclang_inline(ctx),
        // An XBRL instance has no prose, and a METS export's hOCR is walked
        // by the archive driver rather than by a capture. The generic rules
        // open no capture, so nothing is ever inside one.
        Dialect::Xbrl | Dialect::MetsGbs | Dialect::Generic => None,
    }
}

/// JATS inline vocabulary: emphasis, `ext-link`, `uri`, `email` and the
/// `xref` cross-reference graph.
fn jats_inline(ctx: &ElementCtx<'_>) -> Option<Inline> {
    match ctx.local {
        "bold" => Some(Inline::styled(pb::SpanStyle::Bold)),
        "italic" | "em" => Some(Inline::styled(pb::SpanStyle::Italic)),
        "underline" => Some(Inline::styled(pb::SpanStyle::Underline)),
        "strike" => Some(Inline::styled(pb::SpanStyle::Strikethrough)),
        "monospace" => Some(Inline::styled(pb::SpanStyle::Monospace)),
        "sc" => Some(Inline::styled(pb::SpanStyle::SmallCaps)),
        "sup" => Some(Inline::styled(pb::SpanStyle::Superscript)),
        "sub" => Some(Inline::styled(pb::SpanStyle::Subscript)),
        // Nested inside a captured paragraph these cannot become their own
        // FORMULA item, so the run says the text is notation instead.
        "inline-formula" | "tex-math" | "math" => Some(Inline::styled(pb::SpanStyle::Math)),
        // A JATS `uri` or `ext-link` is a link only when the source states a
        // usable href. Missing or invalid hrefs stay plain text: the run's
        // own words are not a destination.
        "ext-link" | "self-uri" | "uri" => Some(Inline::explicit_link(ctx.attrs, &["href"])),
        "email" => Some(Inline::link(ctx.attrs, &["href"], "mailto:")),
        "xref" => Some(Inline::reference(
            ctx.attrs,
            "rid",
            jats_reference_kind(ctx.attrs.get("ref-type")),
        )),
        _ => None,
    }
}

/// The JATS `ref-type` vocabulary, as the source states it.
fn jats_reference_kind(ref_type: Option<&str>) -> pb::ReferenceKind {
    match ref_type {
        Some("bibr") => pb::ReferenceKind::Citation,
        Some("fn") => pb::ReferenceKind::Footnote,
        Some("fig") => pb::ReferenceKind::Figure,
        Some("table") => pb::ReferenceKind::Table,
        Some("disp-formula") => pb::ReferenceKind::Equation,
        Some("sec") => pb::ReferenceKind::Section,
        _ => pb::ReferenceKind::CrossRef,
    }
}

/// USPTO inline vocabulary. `claim-ref` is the one that matters most: claim
/// dependency is the defining structure of a patent's claim set, and it is
/// stated nowhere else in the document.
fn uspto_inline(ctx: &ElementCtx<'_>) -> Option<Inline> {
    match ctx.local {
        "b" => Some(Inline::styled(pb::SpanStyle::Bold)),
        "i" => Some(Inline::styled(pb::SpanStyle::Italic)),
        "u" => Some(Inline::styled(pb::SpanStyle::Underline)),
        "smallcaps" => Some(Inline::styled(pb::SpanStyle::SmallCaps)),
        "sup" | "sup2" => Some(Inline::styled(pb::SpanStyle::Superscript)),
        "sub" | "sub2" => Some(Inline::styled(pb::SpanStyle::Subscript)),
        "maths" | "math" => Some(Inline::styled(pb::SpanStyle::Math)),
        "claim-ref" | "ClaimReference" => Some(Inline::reference(
            ctx.attrs,
            "idref",
            pb::ReferenceKind::Claim,
        )),
        "figref" => Some(Inline::reference(
            ctx.attrs,
            "idref",
            pb::ReferenceKind::Figure,
        )),
        "crossref" => Some(Inline::reference(
            ctx.attrs,
            "idref",
            pb::ReferenceKind::CrossRef,
        )),
        _ => None,
    }
}

/// `DocLang` inline vocabulary. The element names mirror the labels, so an
/// element that would be its own item at the top level becomes a styled run
/// when it appears inside one.
fn doclang_inline(ctx: &ElementCtx<'_>) -> Option<Inline> {
    match ctx.local {
        "bold" | "b" | "strong" => Some(Inline::styled(pb::SpanStyle::Bold)),
        "italic" | "i" | "em" => Some(Inline::styled(pb::SpanStyle::Italic)),
        "underline" | "u" => Some(Inline::styled(pb::SpanStyle::Underline)),
        // The reference serializer spells these out (`strikethrough`,
        // `superscript`, `subscript`); the short forms are what an XML
        // author writes.
        "strikethrough" | "strike" | "s" => Some(Inline::styled(pb::SpanStyle::Strikethrough)),
        "code" | "monospace" => Some(Inline::styled(pb::SpanStyle::Monospace)),
        "superscript" | "sup" => Some(Inline::styled(pb::SpanStyle::Superscript)),
        "subscript" | "sub" => Some(Inline::styled(pb::SpanStyle::Subscript)),
        "formula" | "math" => Some(Inline::styled(pb::SpanStyle::Math)),
        "link" | "a" => Some(Inline::link(ctx.attrs, &["href", "uri"], "")),
        "ref" | "xref" => Some(Inline::reference(
            ctx.attrs,
            "target",
            pb::ReferenceKind::CrossRef,
        )),
        _ => None,
    }
}

/// Context passed to a mapping rule.
pub struct ElementCtx<'a> {
    /// Resolved namespace URI, empty when the element is unqualified.
    pub namespace: &'a str,
    /// Element local name.
    pub local: &'a str,
    /// The open ancestors, excluding this element.
    pub ancestors: &'a dyn Ancestors,
    /// Attributes of this start tag.
    pub attrs: &'a Attrs,
}

impl ElementCtx<'_> {
    /// Local name of the immediate parent, or empty at the root.
    #[must_use]
    pub fn parent(&self) -> &str {
        self.ancestors.innermost().unwrap_or("")
    }

    /// True when any ancestor has this local name.
    #[must_use]
    pub fn inside(&self, name: &str) -> bool {
        self.ancestors.contains(name)
    }
}

/// The local names of an element's open ancestors, root first.
///
/// A trait rather than a slice of names so the driver can lend its
/// open-element stack as it stands: copying every ancestor name for every
/// start tag made a deeply nested document quadratic.
pub trait Ancestors {
    /// Local name of the innermost ancestor, or `None` at the root.
    fn innermost(&self) -> Option<&str>;
    /// True when any ancestor has this local name.
    fn contains(&self, name: &str) -> bool;
    /// How many ancestors are open: 0 at the root, 1 for its children.
    fn depth(&self) -> usize;
}

impl Ancestors for Vec<String> {
    fn innermost(&self) -> Option<&str> {
        self.last().map(String::as_str)
    }

    fn depth(&self) -> usize {
        self.len()
    }

    fn contains(&self, name: &str) -> bool {
        self.iter().any(|a| a == name)
    }
}

/// Element local names that open a table row, across all dialects.
///
/// The name sets are shared rather than per dialect because the two table
/// grammars in play (XHTML-style in JATS and `DocLang`, CALS in patent XML) do
/// not collide: no dialect uses `row` to mean something other than a table
/// row, so a union costs nothing and one table walker serves all four.
pub const ROW_ELEMENTS: &[&str] = &["tr", "row"];

/// Element local names that open a table cell.
pub const CELL_ELEMENTS: &[&str] = &["td", "th", "entry", "cell"];

/// Cell element names that are always header cells.
pub const HEADER_CELL_ELEMENTS: &[&str] = &["th"];

/// Element local names whose rows are header rows.
pub const HEADER_SECTION_ELEMENTS: &[&str] = &["thead"];

/// Element local names that declare one column's geometry rather than any
/// cell in it: the CALS `colspec` and the XHTML `col`.
pub const COLUMN_SPEC_ELEMENTS: &[&str] = &["colspec", "col"];

/// Element local names that may hold a caption for a table that follows.
const CAPTION_WRAPPERS: &[&str] = &["table-wrap", "fig", "figure", "table-container"];

/// Whether this element opens a list, and if so whether the list is ordered.
///
/// A list is declared by its container, not by its items: a JATS
/// `list/@list-type` and an `ol` element both say "the items under me are
/// numbered" without any item saying so. Counting the open containers is
/// also what gives an item its nesting depth, which is why one function
/// answers both questions.
#[must_use]
pub fn list_container(dialect: Dialect, ctx: &ElementCtx<'_>) -> Option<bool> {
    match dialect {
        // JATS spells the kind in `@list-type`, whose ordered values all
        // begin `order` (`order`, `order-alpha-lower`, ...). A description
        // list is a list whose items are not numbered.
        Dialect::Jats => match ctx.local {
            "list" => Some(
                ctx.attrs
                    .get("list-type")
                    .is_some_and(|kind| kind.trim().starts_with("order")),
            ),
            "def-list" => Some(false),
            _ => None,
        },
        Dialect::Uspto => match ctx.local {
            "ol" => Some(true),
            "ul" => Some(false),
            _ => None,
        },
        Dialect::Doclang | Dialect::Dclx => match ctx.local {
            "ol" => Some(true),
            "ul" => Some(false),
            "list" => Some(
                ctx.attrs
                    .get("ordered")
                    .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
                    || ctx
                        .attrs
                        .get("type")
                        .is_some_and(|kind| kind.trim().starts_with("order")),
            ),
            _ => None,
        },
        // An XBRL instance has no prose, and a METS export's hOCR is lines
        // on a page rather than a document tree. The generic rules know no
        // element names, so they cannot know which ones are lists.
        Dialect::Xbrl | Dialect::MetsGbs | Dialect::Generic => None,
    }
}

/// Element local names that nest to imply a heading level.
#[must_use]
pub const fn section_containers(dialect: Dialect) -> &'static [&'static str] {
    match dialect {
        Dialect::Jats => &["sec"],
        Dialect::Uspto => &["description", "section"],
        Dialect::Xbrl | Dialect::MetsGbs | Dialect::Generic => &[],
        Dialect::Doclang | Dialect::Dclx => &["section", "group"],
    }
}

/// A hyperlink the source stated, or `None` when the address is missing or
/// not a usable target.
///
/// Matches Docling's `parse_hyperlink`: an empty address is nothing, an
/// address without a scheme is kept as a path, and an address whose scheme
/// names a URL that cannot be parsed is dropped so the link text stays
/// plain. The original spelling is kept; this function only decides whether
/// the address is usable.
#[must_use]
pub(crate) fn accepted_hyperlink(raw: &str) -> Option<String> {
    let address = raw.trim();
    if address.is_empty() {
        return None;
    }
    match url_scheme(address) {
        UrlScheme::None => Some(address.to_owned()),
        UrlScheme::Named => usable_url(address).then(|| address.to_owned()),
    }
}

/// How an address states its scheme, as `urllib.parse.urlparse` reports it.
enum UrlScheme {
    /// No scheme, or a one-letter scheme that is a Windows drive.
    None,
    /// A scheme longer than one letter.
    Named,
}

/// Read the scheme of `address` without accepting or rejecting the rest.
fn url_scheme(address: &str) -> UrlScheme {
    let Some((scheme, _)) = address.split_once(':') else {
        return UrlScheme::None;
    };
    if scheme.is_empty() {
        return UrlScheme::None;
    }
    // A one-letter scheme is a Windows drive, as in `C:\docs\page.html`.
    if scheme.len() == 1 {
        return UrlScheme::None;
    }
    if !scheme
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        || !scheme.starts_with(|c: char| c.is_ascii_alphabetic())
    {
        // `urlparse` treats a non-scheme prefix as no scheme, so the whole
        // string is a path.
        return UrlScheme::None;
    }
    UrlScheme::Named
}

/// True when `address` is a URL a consumer can follow.
///
/// This is a conservative stand-in for a full URL parser: a named scheme, a
/// non-empty remainder, and none of the characters that make Docling's
/// `AnyUrl` reject the JATS regression (`{port}`, spaces, broken IPv6).
fn usable_url(address: &str) -> bool {
    if address.chars().any(|c| {
        c.is_whitespace() || matches!(c, '{' | '}' | '<' | '>' | '"' | '|' | '\\' | '^' | '`')
    }) {
        return false;
    }
    let Some((_, rest)) = address.split_once(':') else {
        return false;
    };
    if rest.is_empty() {
        return false;
    }
    if let Some(after) = rest.strip_prefix("//") {
        let authority = after.split(['/', '?', '#']).next().unwrap_or("");
        if authority.is_empty() {
            return false;
        }
        if authority.contains('[') && !authority.contains(']') {
            return false;
        }
        if authority.contains(']') && !authority.contains('[') {
            return false;
        }
    }
    true
}

/// Decide what an element means. The whole of the family-specific mapping.
#[must_use]
pub fn action(dialect: Dialect, ctx: &ElementCtx<'_>) -> Action {
    match dialect {
        Dialect::Jats => jats(ctx),
        Dialect::Uspto => uspto(ctx),
        // None of these is element-mapped. An XBRL instance is contexts,
        // units and facts, which the driver reads directly; a METS-GBS
        // export is read whole by the archive driver in `crate::archive`,
        // which never consults these rules; the generic rules walk the whole
        // tree and map each element's own text through `own_text`, so
        // nothing is captured or skipped.
        Dialect::Xbrl | Dialect::MetsGbs | Dialect::Generic => Action::Descend,
        // A DocLang archive's `document.xml` member is a DocLang document,
        // so the archive dialect maps with the same rules.
        Dialect::Doclang | Dialect::Dclx => doclang(ctx),
    }
}

/// An element's attributes as text, for the generic rule's item of an
/// element that holds no text: `name="value"` pairs in document order,
/// separated by single spaces, names with their prefixes as written and
/// values as decoded. Namespace declarations are not attributes of the
/// content and are left out; `None` when nothing else is left.
#[must_use]
pub fn attribute_text(attrs: &Attrs) -> Option<String> {
    let mut out = String::new();
    for (name, value) in &attrs.0 {
        if name == "xmlns" || name.starts_with("xmlns:") {
            continue;
        }
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(name);
        out.push_str("=\"");
        out.push_str(value);
        out.push('"');
    }
    (!out.is_empty()).then_some(out)
}

/// What the character data an element holds directly becomes, or `None`
/// when the dialect maps elements through [`action`] instead.
///
/// Only [`Dialect::Generic`] answers. Its rule knows no vocabulary, so it
/// keeps everything and names it: each element whose own text is not blank
/// becomes a paragraph with `role` set to the element's local name, which is
/// the only thing the document says about what the text is. Text a child
/// element holds belongs to that child's item, not to its parent's, so
/// nested markup splits into one item per element instead of flattening
/// into the outermost one. A `title` element directly under the root is the
/// one name with an obvious meaning, and it becomes the title. An element
/// that closes without any text of its own yields one paragraph of its
/// [`attribute_text`] instead, when it has attributes.
#[must_use]
pub fn own_text(dialect: Dialect, ctx: &ElementCtx<'_>) -> Option<Capture> {
    if dialect != Dialect::Generic {
        return None;
    }
    let label = if ctx.ancestors.depth() == 1 && ctx.local.eq_ignore_ascii_case("title") {
        pb::XmlItemLabel::Title
    } else {
        pb::XmlItemLabel::Paragraph
    };
    Some(Capture::new(label, ctx.local))
}

/// True when this element is an XBRL structural element rather than a fact.
#[must_use]
pub fn is_xbrl_infrastructure(namespace: &str) -> bool {
    namespace == NS_XBRL_INSTANCE || namespace == NS_XBRL_LINKBASE
}

/// NISO JATS: title, contributors, abstract, sections, paragraphs, tables,
/// figures, formulas and the reference list.
fn jats(ctx: &ElementCtx<'_>) -> Action {
    match ctx.local {
        // ---- front matter -------------------------------------------------
        "article-title" if ctx.inside("title-group") => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Title, ""))
        }
        "article-title" => Action::Capture(Capture::new(pb::XmlItemLabel::Text, "cited-title")),
        "subtitle" => Action::Capture(Capture::new(pb::XmlItemLabel::Text, "subtitle")),
        "contrib" => {
            let role = ctx
                .attrs
                .get("contrib-type")
                .unwrap_or("contributor")
                .to_owned();
            Action::Capture(Capture {
                label: pb::XmlItemLabel::Text,
                role,
                level: None,
                ordinal: None,
            })
        }
        "aff" => Action::Capture(Capture::new(pb::XmlItemLabel::Text, "affiliation")),
        "journal-title" => Action::Capture(Capture::new(pb::XmlItemLabel::Text, "journal-title")),
        "publisher-name" => Action::Capture(Capture::new(pb::XmlItemLabel::Text, "publisher")),
        "article-id" => {
            let kind = ctx.attrs.get("pub-id-type").unwrap_or("id");
            Action::Capture(Capture::new(
                pb::XmlItemLabel::Text,
                &format!("article-id:{kind}"),
            ))
        }
        "kwd" => Action::Capture(Capture::new(pb::XmlItemLabel::Text, "keyword")),
        // Structured metadata: a record whose meaning is in its element
        // names, which flattening into text destroys. Each of these decodes
        // into a typed `MetaItem`; the containers around them are walked
        // through so the records inside are reached one at a time.
        "pub-date" => Action::Meta(MetaShape::Date),
        "date" if ctx.inside("history") => Action::Meta(MetaShape::Date),
        "permissions" => Action::Meta(MetaShape::License),
        "award-group" | "funding-statement" => Action::Meta(MetaShape::Funding),
        "subject" if ctx.inside("article-categories") => {
            Action::Meta(MetaShape::Classification("jats-subject"))
        }
        "issn" => Action::Meta(MetaShape::Identifier("issn")),
        "journal-id" => Action::Meta(MetaShape::Identifier("journal-id")),
        // `history`, `funding-group` and `article-categories` are the
        // containers around those records; they fall through to `Descend`
        // below, so each record inside is reached on its own.
        // Element tallies and author notes are about the file rather than
        // about the work, and neither has a shape worth decoding.
        "counts" | "author-notes" => Action::Skip,

        // ---- body ---------------------------------------------------------
        "title" if ctx.parent() == "sec" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::SectionHeader, ""))
        }
        // Inside a figure or table wrapper, the title and the caption both
        // caption whatever follows; the bare `label` there is the "Table 1"
        // ordinal, which the Document plane numbers for itself.
        "title" | "caption" if CAPTION_WRAPPERS.contains(&ctx.parent()) => Action::Caption,
        "label" if CAPTION_WRAPPERS.contains(&ctx.parent()) => Action::Skip,
        "caption" => Action::Capture(Capture::new(pb::XmlItemLabel::Caption, "")),
        "list-item" => Action::Capture(Capture::new(pb::XmlItemLabel::ListItem, "")),
        "p" if ctx.inside("abstract") => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "abstract"))
        }
        "p" => Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "")),
        // Figure alternative text is metadata of the picture, not a
        // paragraph of the body. Captured so the driver can attach it when
        // the enclosing `fig` closes.
        "alt-text" if ctx.inside("fig") => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Text, "alt-text"))
        }
        "disp-quote" => Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "quote")),
        "disp-formula" | "inline-formula" | "tex-math" | "mml:math" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Formula, ""))
        }
        "code" | "preformat" => Action::Capture(Capture::new(pb::XmlItemLabel::Code, "")),
        "fn" => Action::Capture(Capture::new(pb::XmlItemLabel::Footnote, "")),
        "graphic" | "inline-graphic" => Action::AttrText(AttrText {
            label: pb::XmlItemLabel::Picture,
            role: "graphic".to_owned(),
            attr: "href",
        }),
        "table" => Action::Table,

        // ---- back matter ---------------------------------------------------
        "ref" if ctx.inside("ref-list") => Action::Capture(
            Capture::new(pb::XmlItemLabel::Reference, "").with_ordinal(ctx.attrs.ordinal("id")),
        ),
        _ => Action::Descend,
    }
}

/// USPTO ST.36 / ST.96 grants and applications: bibliographic identity,
/// abstract, numbered claims, description and drawings.
fn uspto(ctx: &ElementCtx<'_>) -> Action {
    match ctx.local {
        // ST.96 spells element names in UpperCamelCase; both are matched so
        // one mapper covers the grant families Docling already handles.
        "invention-title" | "InventionTitle" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Title, ""))
        }
        "inventor" | "Inventor" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Text, "inventor"))
        }
        "applicant" | "Applicant" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Text, "applicant"))
        }
        "assignee" | "Assignee" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Text, "assignee"))
        }
        "doc-number" | "DocumentNumber" => {
            let role = if ctx.inside("application-reference") {
                "application-number"
            } else {
                "document-number"
            };
            Action::Capture(Capture::new(pb::XmlItemLabel::Text, role))
        }
        // Classification codes and the references-cited block are among the
        // most valuable fields a patent carries, and each is a record whose
        // meaning is in its element names.
        "classification-cpc" => Action::Meta(MetaShape::Classification("cpc")),
        "classification-ipcr" => Action::Meta(MetaShape::Classification("ipcr")),
        "classification-national" => Action::Meta(MetaShape::Classification("national")),
        "citation" if ctx.inside("us-references-cited") => Action::Meta(MetaShape::Citation),
        // The blocks around those records (`classifications-cpc`,
        // `classifications-ipcr`, `us-references-cited`) fall through to
        // `Descend` below, so each record inside is reached on its own.
        // Correspondence blocks are addresses, and dates, country codes and
        // kind codes are codes rather than prose; all of them flatten into
        // digit soup and none has a record shape of its own.
        "agent"
        | "correspondence-address"
        | "date"
        | "country"
        | "kind"
        | "us-related-documents"
        | "us-field-of-classification-search"
        | "citation" => Action::Skip,

        "claim" | "Claim" => Action::Capture(
            Capture::new(pb::XmlItemLabel::Text, "claim").with_ordinal(ctx.attrs.ordinal("num")),
        ),
        "heading" => Action::Capture(
            Capture::new(pb::XmlItemLabel::SectionHeader, "")
                .with_level(ctx.attrs.get("level").and_then(|l| l.parse().ok())),
        ),
        "p" if ctx.inside("abstract") => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "abstract"))
        }
        "p" if ctx.inside("description-of-drawings") => Action::Capture(Capture::new(
            pb::XmlItemLabel::Paragraph,
            "drawing-description",
        )),
        "p" if ctx.inside("description") => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "description"))
        }
        "p" => Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "")),
        "img" => Action::AttrText(AttrText {
            label: pb::XmlItemLabel::Picture,
            role: "drawing".to_owned(),
            attr: "file",
        }),
        "table" => Action::Table,
        _ => Action::Descend,
    }
}

/// `DocLang`: a document tree that is already shaped like the Document plane,
/// so the mapping is a typed decode rather than an interpretation.
///
/// Two spellings are accepted. An element named for its label (`paragraph`,
/// `section-header`) carries the label in its name; a generic `item` carries
/// it in a `label` attribute holding a `DocItemLabel` short name
/// (`section_header`). The attribute form wins where both are present,
/// because it is the one a serializer emits mechanically.
///
/// The reference serializer's element names (`text`, `heading`, `footnote`,
/// `page_header`, `page_footer`) are among the label-named ones. Its
/// head tags inside an item (`location`, `layer`) carry no text, so a capture
/// passes over them; the boxes they state are not read.
fn doclang(ctx: &ElementCtx<'_>) -> Action {
    if let Some(raw) = ctx.attrs.get("label")
        && let Some(label) = label_from_raw(raw)
    {
        return Action::Capture(
            Capture::new(label, "")
                .with_level(ctx.attrs.get("level").and_then(|l| l.parse().ok()))
                .with_ordinal(ctx.attrs.ordinal("ordinal")),
        );
    }
    match ctx.local {
        "title" | "doc-title" => Action::Capture(Capture::new(pb::XmlItemLabel::Title, "")),
        "section-header" | "heading" => Action::Capture(
            Capture::new(pb::XmlItemLabel::SectionHeader, "")
                .with_level(ctx.attrs.get("level").and_then(|l| l.parse().ok())),
        ),
        "paragraph" | "p" | "text" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, ""))
        }
        "list-item" | "li" => Action::Capture(
            Capture::new(pb::XmlItemLabel::ListItem, "").with_ordinal(ctx.attrs.ordinal("ordinal")),
        ),
        "caption" => Action::Caption,
        "code" => Action::Capture(Capture::new(pb::XmlItemLabel::Code, "")),
        "formula" => Action::Capture(Capture::new(pb::XmlItemLabel::Formula, "")),
        "footnote" => Action::Capture(Capture::new(pb::XmlItemLabel::Footnote, "")),
        // Page chrome. Captured whole like any other item, so text before,
        // between and after its formatting runs all stays in it, and the
        // label is what keeps it out of the body.
        "page_header" | "page-header" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::PageHeader, ""))
        }
        "page_footer" | "page-footer" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::PageFooter, ""))
        }
        "reference" => Action::Capture(Capture::new(pb::XmlItemLabel::Reference, "")),
        "picture" | "figure" => Action::AttrText(AttrText {
            label: pb::XmlItemLabel::Picture,
            role: "picture".to_owned(),
            attr: "uri",
        }),
        "src" if matches!(ctx.ancestors.innermost(), Some("picture" | "figure")) => {
            Action::AttrText(AttrText {
                label: pb::XmlItemLabel::Picture,
                role: "picture".to_owned(),
                attr: "uri",
            })
        }
        "page_break" | "page-break" => Action::PageBreak,
        "table" => Action::Table,
        "metadata" | "provenance" => Action::Skip,
        _ => Action::Descend,
    }
}

/// Decode a `DocItemLabel` short name as `DocLang` writes it.
///
/// Both the `snake_case` form a Python serializer produces and the `kebab-case`
/// form an XML author would write are accepted, because the `DocLang` schema is
/// not pinned by a published DTD this service can point at.
#[must_use]
pub fn label_from_raw(raw: &str) -> Option<pb::XmlItemLabel> {
    let normalized = raw.trim().to_ascii_lowercase().replace('-', "_");
    Some(match normalized.as_str() {
        "title" | "document_title" => pb::XmlItemLabel::Title,
        "section_header" | "heading" => pb::XmlItemLabel::SectionHeader,
        "paragraph" => pb::XmlItemLabel::Paragraph,
        "text" => pb::XmlItemLabel::Text,
        "list_item" => pb::XmlItemLabel::ListItem,
        "caption" => pb::XmlItemLabel::Caption,
        "reference" => pb::XmlItemLabel::Reference,
        "footnote" => pb::XmlItemLabel::Footnote,
        "code" => pb::XmlItemLabel::Code,
        "formula" => pb::XmlItemLabel::Formula,
        "picture" => pb::XmlItemLabel::Picture,
        "page_header" => pb::XmlItemLabel::PageHeader,
        "page_footer" => pb::XmlItemLabel::PageFooter,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx<'a>(local: &'a str, ancestors: &'a Vec<String>, attrs: &'a Attrs) -> ElementCtx<'a> {
        ElementCtx {
            namespace: "",
            local,
            ancestors,
            attrs,
        }
    }

    fn path(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| (*n).to_owned()).collect()
    }

    #[test]
    fn attrs_match_on_prefix_or_local_name() {
        let attrs = Attrs(vec![("xlink:href".to_owned(), "fig1.png".to_owned())]);
        assert_eq!(attrs.get("xlink:href"), Some("fig1.png"));
        assert_eq!(attrs.get("href"), Some("fig1.png"));
        assert_eq!(attrs.get("src"), None);
    }

    #[test]
    fn zero_padded_claim_numbers_parse() {
        let attrs = Attrs(vec![("num".to_owned(), "00012".to_owned())]);
        assert_eq!(attrs.ordinal("num"), Some(12));
    }

    #[test]
    fn jats_abstract_paragraphs_are_role_tagged() {
        let ancestors = path(&["article", "front", "article-meta", "abstract"]);
        let attrs = Attrs::default();
        let Action::Capture(capture) = jats(&ctx("p", &ancestors, &attrs)) else {
            panic!("abstract p must be captured");
        };
        assert_eq!(capture.label, pb::XmlItemLabel::Paragraph);
        assert_eq!(capture.role, "abstract");
    }

    #[test]
    fn jats_body_paragraphs_have_no_role() {
        let ancestors = path(&["article", "body", "sec"]);
        let attrs = Attrs::default();
        let Action::Capture(capture) = jats(&ctx("p", &ancestors, &attrs)) else {
            panic!("body p must be captured");
        };
        assert_eq!(capture.role, "");
    }

    #[test]
    fn uspto_claims_carry_their_number() {
        let ancestors = path(&["us-patent-grant", "claims"]);
        let attrs = Attrs(vec![("num".to_owned(), "00003".to_owned())]);
        let Action::Capture(capture) = uspto(&ctx("claim", &ancestors, &attrs)) else {
            panic!("claim must be captured");
        };
        assert_eq!(capture.ordinal, Some(3));
        assert_eq!(capture.role, "claim");
    }

    #[test]
    fn accepted_hyperlink_keeps_paths_and_drops_malformed_urls() {
        assert_eq!(
            accepted_hyperlink("https://example.org/spec").as_deref(),
            Some("https://example.org/spec")
        );
        assert_eq!(accepted_hyperlink("  ").as_deref(), None);
        assert_eq!(accepted_hyperlink("").as_deref(), None);
        assert_eq!(
            accepted_hyperlink("https://api.example.org:{port}/v1").as_deref(),
            None
        );
        assert_eq!(
            accepted_hyperlink("sub/page.html").as_deref(),
            Some("sub/page.html")
        );
    }

    #[test]
    fn a_jats_link_yields_its_href_and_a_jats_xref_its_targets() {
        let ancestors = path(&["article", "body", "sec", "p"]);
        let attrs = Attrs(vec![(
            "xlink:href".to_owned(),
            "https://example.org/spec".to_owned(),
        )]);
        let link = jats_inline(&ctx("ext-link", &ancestors, &attrs)).expect("a link is inline");
        assert_eq!(link.hyperlink.as_deref(), Some("https://example.org/spec"));
        assert!(
            link.link_from_text.is_none(),
            "JATS links do not invent a target from the run text"
        );
        assert!(link.references.is_empty(), "{:?}", link.references);

        let missing =
            jats_inline(&ctx("uri", &ancestors, &Attrs::default())).expect("uri is inline");
        assert!(missing.hyperlink.is_none());
        assert!(missing.link_from_text.is_none());

        let malformed = Attrs(vec![(
            "xlink:href".to_owned(),
            "https://api.example.org:{port}/v1".to_owned(),
        )]);
        let bad = jats_inline(&ctx("ext-link", &ancestors, &malformed)).expect("a link is inline");
        assert!(bad.hyperlink.is_none());

        // A JATS xref may name several targets in one attribute, and each is
        // its own edge of the reference graph.
        let attrs = Attrs(vec![
            ("ref-type".to_owned(), "bibr".to_owned()),
            ("rid".to_owned(), "b1 b2".to_owned()),
        ]);
        let xref = jats_inline(&ctx("xref", &ancestors, &attrs)).expect("an xref is inline");
        assert_eq!(xref.references, ["b1", "b2"]);
        assert_eq!(xref.reference_kind, pb::ReferenceKind::Citation);
    }

    #[test]
    fn an_unmarked_jats_xref_is_a_cross_reference_not_a_guess() {
        let ancestors = path(&["article", "body", "sec", "p"]);
        let attrs = Attrs(vec![("rid".to_owned(), "s2".to_owned())]);
        let xref = jats_inline(&ctx("xref", &ancestors, &attrs)).expect("an xref is inline");
        assert_eq!(xref.reference_kind, pb::ReferenceKind::CrossRef);
    }

    #[test]
    fn a_uspto_claim_reference_carries_the_claim_it_depends_on() {
        let ancestors = path(&["us-patent-grant", "claims", "claim", "claim-text"]);
        let attrs = Attrs(vec![("idref".to_owned(), "CLM-00001".to_owned())]);
        let inline =
            uspto_inline(&ctx("claim-ref", &ancestors, &attrs)).expect("a claim-ref is inline");
        assert_eq!(inline.references, ["CLM-00001"]);
        assert_eq!(inline.reference_kind, pb::ReferenceKind::Claim);
    }

    #[test]
    fn emphasis_maps_to_styles_and_ordinary_elements_stay_invisible() {
        let ancestors = path(&["article", "body", "sec", "p"]);
        let attrs = Attrs::default();
        let italic = jats_inline(&ctx("italic", &ancestors, &attrs)).expect("italic is inline");
        assert_eq!(italic.styles, [pb::SpanStyle::Italic]);
        assert!(jats_inline(&ctx("named-content", &ancestors, &attrs)).is_none());
        // An XBRL instance has no prose, so nothing in it is an inline run.
        assert!(inline(Dialect::Xbrl, &ctx("italic", &ancestors, &attrs)).is_none());
    }

    #[test]
    fn generic_elements_descend_and_name_their_own_text() {
        let ancestors = path(&["Properties"]);
        let attrs = Attrs::default();
        let element = ctx("Application", &ancestors, &attrs);
        assert!(matches!(
            action(Dialect::Generic, &element),
            Action::Descend
        ));
        let capture = own_text(Dialect::Generic, &element).expect("generic maps own text");
        assert_eq!(capture.label, pb::XmlItemLabel::Paragraph);
        assert_eq!(capture.role, "Application");
        // The other dialects map through `action` and never answer here.
        assert!(own_text(Dialect::Jats, &element).is_none());
        assert!(inline(Dialect::Generic, &element).is_none());
        assert!(list_container(Dialect::Generic, &element).is_none());
    }

    #[test]
    fn attribute_text_renders_pairs_in_order_without_namespace_declarations() {
        let attrs = Attrs(vec![
            (
                "xmlns:menu".to_owned(),
                "http://openoffice.org/2001/menu".to_owned(),
            ),
            ("menu:id".to_owned(), ".uno:Cut".to_owned()),
            ("menu:label".to_owned(), "Cu~t".to_owned()),
        ]);
        assert_eq!(
            attribute_text(&attrs).as_deref(),
            Some(r#"menu:id=".uno:Cut" menu:label="Cu~t""#)
        );
        let only_namespaces = Attrs(vec![("xmlns".to_owned(), "urn:x".to_owned())]);
        assert_eq!(attribute_text(&only_namespaces), None);
        assert_eq!(attribute_text(&Attrs::default()), None);
    }

    #[test]
    fn a_generic_title_counts_only_directly_under_the_root() {
        let attrs = Attrs::default();
        let top = path(&["book"]);
        let capture = own_text(Dialect::Generic, &ctx("title", &top, &attrs)).unwrap();
        assert_eq!(capture.label, pb::XmlItemLabel::Title);
        assert_eq!(capture.role, "title");

        let nested = path(&["book", "chapter"]);
        let capture = own_text(Dialect::Generic, &ctx("title", &nested, &attrs)).unwrap();
        assert_eq!(capture.label, pb::XmlItemLabel::Paragraph);

        // The root itself is not under the root.
        let root = Vec::new();
        let capture = own_text(Dialect::Generic, &ctx("title", &root, &attrs)).unwrap();
        assert_eq!(capture.label, pb::XmlItemLabel::Paragraph);
    }

    #[test]
    fn doclang_label_attribute_beats_the_element_name() {
        let ancestors = path(&["doclang"]);
        let attrs = Attrs(vec![("label".to_owned(), "section_header".to_owned())]);
        let Action::Capture(capture) = doclang(&ctx("item", &ancestors, &attrs)) else {
            panic!("labelled item must be captured");
        };
        assert_eq!(capture.label, pb::XmlItemLabel::SectionHeader);
    }
}
