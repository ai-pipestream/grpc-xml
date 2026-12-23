// SPDX-License-Identifier: Apache-2.0

//! The JATS mapping rules: which elements become items, and what the inline
//! markup inside them says.

use super::{Action, AttrText, CAPTION_WRAPPERS, Capture, ElementCtx, Inline, MetaShape};
use crate::proto::v1 as pb;

/// Elements other than `sec` whose `title` is a heading of the article: the
/// abstract, the parts of the back matter and a box. The element's name is
/// the heading's role.
///
/// Such an element ends what its heading covers. A `sec` needs no entry
/// here, because in a `sec` nothing but further sections may follow one.
pub(crate) const HEADED_BLOCKS: &[&str] = &[
    "abstract",
    "trans-abstract",
    "kwd-group",
    "ack",
    "app",
    "app-group",
    "back",
    "fn-group",
    "glossary",
    "notes",
    "ref-list",
    "boxed-text",
];

/// Elements whose `title` and `label` are lines of the text, not headings.
const NAMED_BLOCKS: &[&str] = &[
    "bio",
    "def-item",
    "def-list",
    "disp-formula-group",
    "fig-group",
    "list",
    "media",
    "statement",
    "supplementary-material",
    "verse-group",
];

/// A capture that becomes a `TEXT` item with this role.
fn text(role: &str) -> Action {
    Action::Capture(Capture::new(pb::XmlItemLabel::Text, role))
}

/// JATS inline vocabulary: emphasis, `ext-link`, `uri`, `email` and the
/// `xref` cross-reference graph.
pub(super) fn jats_inline(ctx: &ElementCtx<'_>) -> Option<Inline> {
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

/// Words that a box's `caption` holds outside its title and paragraphs are
/// a caption like those. Every other element maps through [`jats`].
pub(super) fn jats_own_text(ctx: &ElementCtx<'_>) -> Option<Capture> {
    (ctx.local == "caption" && ctx.parent() == "boxed-text")
        .then(|| Capture::new(pb::XmlItemLabel::Caption, ""))
}

/// NISO JATS: title, contributors, abstract, sections, paragraphs, tables,
/// figures, formulas and the reference list.
pub(super) fn jats(ctx: &ElementCtx<'_>) -> Action {
    match ctx.local {
        // ---- front matter -------------------------------------------------
        "article-title" if ctx.inside("title-group") => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Title, ""))
        }
        "article-title" => Action::Capture(Capture::new(pb::XmlItemLabel::Text, "cited-title")),
        // Texts that say what they are in their element's name: further
        // titles, the words of a definition list, and who speaks.
        "subtitle" | "trans-title" | "trans-subtitle" | "alt-title" | "term" | "term-head"
        | "def-head" | "speaker" => text(ctx.local),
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
        // The notes under a table are not a part of the article.
        "title" | "label" if ctx.inside("table-wrap-foot") => text(ctx.local),
        "title" if ctx.parent() == "sec" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::SectionHeader, ""))
        }
        "title" if HEADED_BLOCKS.contains(&ctx.parent()) => {
            Action::Capture(Capture::new(pb::XmlItemLabel::SectionHeader, ctx.parent()))
        }
        // The only `caption` that is walked into is that of a `boxed-text`.
        "caption" if ctx.parent() == "boxed-text" => Action::Descend,
        "title" if ctx.parent() == "caption" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::SectionHeader, "boxed-text"))
        }
        "label" if ctx.parent() == "caption" => Action::Label,
        // Paragraphs, and markup that stands there without one.
        _ if ctx.parent() == "caption" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Caption, ""))
        }
        // Inside a figure or table wrapper, the title and the caption both
        // caption whatever follows; the bare `label` there is the "Table 1"
        // ordinal, which the Document plane numbers for itself.
        "title" | "caption" if CAPTION_WRAPPERS.contains(&ctx.parent()) => Action::Caption,
        "label" if CAPTION_WRAPPERS.contains(&ctx.parent()) => Action::Skip,
        "caption" => Action::Capture(Capture::new(pb::XmlItemLabel::Caption, "")),
        "label" if ctx.parent() == "sec" || HEADED_BLOCKS.contains(&ctx.parent()) => Action::Label,
        // A theorem's or a poem's title and label name a few lines of the
        // text around it rather than a part of the article.
        "title" | "label" if NAMED_BLOCKS.contains(&ctx.parent()) => text(ctx.local),
        "list-item" => Action::Capture(Capture::new(pb::XmlItemLabel::ListItem, "")),
        "p" if ctx.inside("abstract") => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "abstract"))
        }
        "p" if ctx.inside("trans-abstract") => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "trans-abstract"))
        }
        "p" if ctx.parent() == "def" => {
            Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "definition"))
        }
        "p" => Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "")),
        "verse-line" => Action::Capture(Capture::new(pb::XmlItemLabel::Paragraph, "verse")),
        // The source line of a poem, a box or a figure. The one of a
        // `disp-quote` stays in the quote, which is captured whole.
        "attrib" => text("attribution"),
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
