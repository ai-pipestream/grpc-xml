// SPDX-License-Identifier: Apache-2.0

//! JATS headings outside `sec`, the numbers in front of headings, and the
//! texts that name what follows them: terms, labels, attributions.

mod common;

use common::text_items;
use grpc_xml::document::v1 as doc;
use grpc_xml::document_fold::{DocumentFold, integrity_errors};
use grpc_xml::parse::{InputStats, ParseConfig, ParseError};
use grpc_xml::proto::v1 as pb;
use grpc_xml::sniff::Dialect;
use pb::XmlItemLabel as Label;
use pb::XmlItemLabel::{Caption, Footnote, ListItem, Paragraph, Reference, SectionHeader, Text};

/// An article with this metadata, body and back matter.
fn article(meta: &str, body: &str, back: &str) -> String {
    format!(
        r#"<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/">
  <front><article-meta>
    <title-group><article-title>Trial</article-title></title-group>{meta}
  </article-meta></front>
  <body>{body}</body>
  <back>{back}</back>
</article>"#
    )
}

fn parse_with(document: &str, config: &ParseConfig) -> Vec<pb::ParseXmlResponse> {
    let stats = InputStats::with_limit(1024 * 1024);
    let mut events = Vec::new();
    let mut emit = |event: pb::ParseXmlResponse| {
        events.push(event);
        true
    };
    grpc_xml::parse::parse(document.as_bytes(), config, &stats, &mut emit)
        .expect("the fixture parses");
    events
}

fn parse(document: &str) -> Vec<pb::ParseXmlResponse> {
    parse_with(document, &ParseConfig::default())
}

/// Label, role, level and text of every item after the article's title.
fn items(events: &[pb::ParseXmlResponse]) -> Vec<(Label, &str, Option<u32>, &str)> {
    text_items(events)
        .into_iter()
        .skip(1)
        .map(|item| {
            let label = Label::try_from(item.label).expect("a known label");
            (label, item.role.as_str(), item.level, item.text.as_str())
        })
        .collect()
}

/// Messages of the trailer's warnings.
fn warnings(events: &[pb::ParseXmlResponse]) -> Vec<&str> {
    let Some(pb::parse_xml_response::Event::Status(status)) =
        events.last().and_then(|event| event.event.as_ref())
    else {
        panic!("the stream ends with a status");
    };
    status.warnings.iter().map(|w| w.message.as_str()).collect()
}

/// The folded document, checked for integrity.
fn fold(events: &[pb::ParseXmlResponse]) -> doc::Document {
    let mut fold = DocumentFold::new();
    for event in events {
        fold.consume(event);
    }
    let folded = fold.take();
    let errors = integrity_errors(&folded);
    assert!(errors.is_empty(), "integrity: {errors:?}");
    folded
}

/// Each text of the folded document with the text of the heading it is
/// placed under, or `-` for the body itself.
fn placed(events: &[pb::ParseXmlResponse]) -> Vec<(String, String)> {
    let folded = fold(events);
    let bases: Vec<&doc::TextItemBase> = folded.texts.iter().map(base).collect();
    bases
        .iter()
        .map(|item| {
            let parent = &item.parent.as_ref().expect("a parent").r#ref;
            let above = bases
                .iter()
                .find(|other| other.self_ref == *parent)
                .map_or("-", |other| other.text.as_str());
            (item.text.clone(), above.to_owned())
        })
        .collect()
}

fn base(item: &doc::BaseTextItem) -> &doc::TextItemBase {
    match item.item.as_ref().expect("a variant is set") {
        doc::base_text_item::Item::Title(i) => i.base.as_ref(),
        doc::base_text_item::Item::SectionHeader(i) => i.base.as_ref(),
        doc::base_text_item::Item::ListItem(i) => i.base.as_ref(),
        doc::base_text_item::Item::Text(i) => i.base.as_ref(),
        _ => panic!("the fixtures hold no other item"),
    }
    .expect("the base is set")
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(text, above)| ((*text).to_owned(), (*above).to_owned()))
        .collect()
}

#[test]
fn every_part_of_the_article_keeps_its_heading() {
    let events = parse(&article(
        "<abstract><title>Abstract</title><p>Short.</p></abstract>
         <trans-abstract><title>Resumen</title><p>Corto.</p></trans-abstract>
         <kwd-group><title>Keywords</title><kwd>xml</kwd></kwd-group>",
        "<sec><title>Scope</title><p>Text.</p></sec>",
        "<ack><title>Acknowledgements</title><p>Thanks.</p></ack>
         <app-group><title>Appendices</title>
           <app><title>Data</title><p>Rows.</p><sec><title>Units</title><p>Metres.</p></sec></app>
           <app><title>Code</title><p>Lines.</p></app>
         </app-group>
         <glossary><title>Glossary</title><p>Words.</p></glossary>
         <notes><title>Notes</title><p>Funding.</p></notes>
         <fn-group><title>Footnotes</title><fn><p>One.</p></fn></fn-group>
         <ref-list><title>References</title><ref id=\"r1\">Rivera 2026</ref></ref-list>",
    ));
    assert_eq!(
        items(&events),
        [
            (SectionHeader, "abstract", Some(1), "Abstract"),
            (Paragraph, "abstract", None, "Short."),
            (SectionHeader, "trans-abstract", Some(1), "Resumen"),
            (Paragraph, "trans-abstract", None, "Corto."),
            (SectionHeader, "kwd-group", Some(1), "Keywords"),
            (Text, "keyword", None, "xml"),
            (SectionHeader, "", Some(1), "Scope"),
            (Paragraph, "", None, "Text."),
            (SectionHeader, "ack", Some(1), "Acknowledgements"),
            (Paragraph, "", None, "Thanks."),
            (SectionHeader, "app-group", Some(1), "Appendices"),
            (SectionHeader, "app", Some(2), "Data"),
            (Paragraph, "", None, "Rows."),
            (SectionHeader, "", Some(3), "Units"),
            (Paragraph, "", None, "Metres."),
            (SectionHeader, "app", Some(2), "Code"),
            (Paragraph, "", None, "Lines."),
            (SectionHeader, "glossary", Some(1), "Glossary"),
            (Paragraph, "", None, "Words."),
            (SectionHeader, "notes", Some(1), "Notes"),
            (Paragraph, "", None, "Funding."),
            (SectionHeader, "fn-group", Some(1), "Footnotes"),
            (Footnote, "", None, "One."),
            (SectionHeader, "ref-list", Some(1), "References"),
            (Reference, "", None, "Rivera 2026"),
        ]
    );
    assert_eq!(warnings(&events), Vec::<&str>::new());
}

#[test]
fn the_document_places_text_under_the_heading_of_its_part() {
    // The body has no section, so its text must not end up in the abstract.
    let events = parse(&article(
        "<abstract><title>Abstract</title><sec><title>Aim</title><p>Short.</p></sec></abstract>",
        "<p>Dear editor.</p>",
        "<title>Endings</title>
         <ack><title>Thanks</title><p>To all.</p></ack>
         <app><title>Data</title><p>Rows.</p></app>",
    ));
    assert_eq!(
        placed(&events),
        pairs(&[
            ("Trial", "-"),
            ("Abstract", "-"),
            ("Aim", "Abstract"),
            ("Short.", "Aim"),
            ("Dear editor.", "-"),
            ("Endings", "-"),
            ("Thanks", "Endings"),
            ("To all.", "Thanks"),
            ("Data", "Endings"),
            ("Rows.", "Data"),
        ])
    );
}

#[test]
fn the_heading_of_an_abstract_is_not_part_of_the_summary() {
    let events = parse(&article(
        "<abstract><title>Abstract</title><p>Short.</p></abstract>",
        "<p>Text.</p>",
        "",
    ));
    let mut fold = DocumentFold::new();
    for event in &events {
        fold.consume(event);
    }
    let summary = fold
        .take()
        .body
        .and_then(|b| b.meta)
        .and_then(|m| m.summary);
    assert_eq!(summary.expect("a summary").text, "Short.");
}

#[test]
fn a_box_ends_what_its_heading_covers() {
    let events = parse(&article(
        "",
        "<sec><title>Methods</title><p>Before.</p>
           <boxed-text><label>Box 1</label><caption><title>Key points</title><p>In short.</p></caption>
             <p>Inside.</p><attrib>From the trial.</attrib></boxed-text>
           <boxed-text><caption><p>Untitled.</p></caption><p>Also inside.</p></boxed-text>
           <p>After.</p></sec>",
        "",
    ));
    assert_eq!(
        items(&events),
        [
            (SectionHeader, "", Some(1), "Methods"),
            (Paragraph, "", None, "Before."),
            (SectionHeader, "boxed-text", Some(2), "Box 1 Key points"),
            (Caption, "", None, "In short."),
            (Paragraph, "", None, "Inside."),
            (Text, "attribution", None, "From the trial."),
            (Caption, "", None, "Untitled."),
            (Paragraph, "", None, "Also inside."),
            (Paragraph, "", None, "After."),
        ]
    );
    let placed = placed(&events);
    assert_eq!(
        placed[2..],
        pairs(&[
            ("Before.", "Methods"),
            ("Box 1 Key points", "Methods"),
            ("In short.", "Box 1 Key points"),
            ("Inside.", "Box 1 Key points"),
            ("From the trial.", "Box 1 Key points"),
            ("Untitled.", "Methods"),
            ("Also inside.", "Methods"),
            ("After.", "Methods"),
        ])
    );
}

/// A box's caption may hold words without a paragraph around them.
#[test]
fn a_box_keeps_every_word_of_its_caption() {
    let events = parse(&article(
        "",
        "<sec><title>S</title>
           <boxed-text><label>Box 1</label><caption id=\"c\">Bare <bold>words</bold> here</caption><p>In.</p></boxed-text>
           <boxed-text><caption><label>Box 2</label><title>Key</title><p>Text.</p></caption></boxed-text>
           <boxed-text><caption content-type=\"x\"/><p>Out.</p></boxed-text></sec>",
        "",
    ));
    assert_eq!(
        items(&events)[1..],
        [
            (SectionHeader, "boxed-text", Some(2), "Box 1"),
            (Caption, "", None, "Bare"),
            (Caption, "", None, "words"),
            (Caption, "", None, "here"),
            (Paragraph, "", None, "In."),
            (SectionHeader, "boxed-text", Some(2), "Box 2 Key"),
            (Caption, "", None, "Text."),
            (Paragraph, "", None, "Out."),
        ]
    );
    assert_eq!(warnings(&events), [""; 0]);
}

/// The list after a block is not the list in it.
#[test]
fn a_block_ends_its_list() {
    let list = |text: &str| format!("<list><list-item><p>{text}</p></list-item></list>");
    let events = parse(&article(
        &format!("<abstract><title>Abstract</title>{}</abstract>", list("a")),
        &format!(
            "{}<sec><title>Methods</title><boxed-text><caption><title>Key</title></caption>{}</boxed-text>{}</sec>",
            list("b"),
            list("in the box"),
            list("after the box"),
        ),
        "",
    ));
    let document = fold(&events);
    let mut parents = Vec::new();
    for group in &document.groups {
        let parent = group.parent.as_ref().expect("a parent").r#ref.clone();
        let heading = document
            .texts
            .iter()
            .map(base)
            .find(|text| text.self_ref == parent)
            .map_or("-", |text| text.text.as_str());
        parents.push(heading);
    }
    assert_eq!(parents, ["Abstract", "-", "Key", "Methods"]);
}

#[test]
fn a_credit_line_follows_its_picture() {
    let events = parse(&article(
        "",
        "<sec><title>S</title><fig><label>Figure 1</label><caption><p>Cells.</p></caption>
           <graphic href=\"a.png\"/><attrib>Courtesy of the lab.</attrib></fig><p>After.</p></sec>
         <sec><title>T</title><fig><verse-group><verse-line>Line.</verse-line>
           <attrib>A poet.</attrib></verse-group><graphic href=\"b.png\"/></fig></sec>",
        "",
    ));
    let items = items(&events);
    assert_eq!(
        items[1..],
        [
            (Label::Picture, "graphic", None, "a.png"),
            (Text, "attribution", None, "Courtesy of the lab."),
            (Caption, "", None, "Cells."),
            (Paragraph, "", None, "After."),
            (SectionHeader, "", Some(1), "T"),
            (Paragraph, "verse", None, "Line."),
            (Text, "attribution", None, "A poet."),
            (Label::Picture, "graphic", None, "b.png"),
        ]
    );
    let indexes: Vec<u64> = text_items(&events).iter().map(|item| item.index).collect();
    assert!(indexes.is_sorted_by(|a, b| a < b), "in order: {indexes:?}");
}

/// The notes under a table are not a part of the article.
#[test]
fn a_title_under_a_table_is_not_a_heading() {
    let events = parse(&article(
        "",
        "<sec><title>S</title><table-wrap><table><tr><td>1</td></tr></table>
           <table-wrap-foot><fn-group><title>Notes</title><fn><p>One.</p></fn></fn-group></table-wrap-foot>
           </table-wrap><p>After.</p></sec>",
        "",
    ));
    assert_eq!(
        items(&events)[1..],
        [
            (Text, "title", None, "Notes"),
            (Footnote, "", None, "One."),
            (Paragraph, "", None, "After."),
        ]
    );
}

/// Only a heading that has a text puts what follows it one level deeper.
#[test]
fn an_empty_title_heads_nothing() {
    for empty in ["<title/>", "<label> </label>", "<label/><title> </title>"] {
        let events = parse(&article(
            "",
            "<p>B.</p>",
            &format!("<app>{empty}<sec><title>U</title><p>M.</p></sec></app>"),
        ));
        assert_eq!(
            items(&events)[1..],
            [
                (SectionHeader, "", Some(1), "U"),
                (Paragraph, "", None, "M."),
            ],
            "{empty}"
        );
    }
}

#[test]
fn a_heading_keeps_its_number() {
    let body = "<sec><label>2</label><title>Method</title>
           <sec><label> 2.1 </label><title>The <italic>first</italic> step</title><p>Do.</p></sec>
           <sec><label>2.2</label><p>No title.</p></sec>
           <sec><label>2.3</label></sec>
           <sec><label>2.4</label><title/><p>Empty title.</p></sec>
           <sec><title>No number</title></sec></sec>";
    let back = "<app><label>Appendix A</label><title>Data</title><p>Rows.</p></app>
         <app><label>Appendix <italic>B</italic></label><title><bold>Raw</bold></title></app>
         <app><label>Appendix C</label><p>More.</p></app>";
    let config = ParseConfig {
        emit_inline_spans: true,
        ..ParseConfig::default()
    };
    let events = parse_with(&article("", body, back), &config);
    assert_eq!(
        items(&events),
        [
            (SectionHeader, "", Some(1), "2 Method"),
            (SectionHeader, "", Some(2), "2.1 The first step"),
            (Paragraph, "", None, "Do."),
            (SectionHeader, "", Some(2), "2.2"),
            (Paragraph, "", None, "No title."),
            (SectionHeader, "", Some(2), "2.3"),
            (SectionHeader, "", Some(2), "2.4"),
            (Paragraph, "", None, "Empty title."),
            (SectionHeader, "", Some(2), "No number"),
            (SectionHeader, "app", Some(1), "Appendix A Data"),
            (Paragraph, "", None, "Rows."),
            (SectionHeader, "app", Some(1), "Appendix B Raw"),
            (SectionHeader, "app", Some(1), "Appendix C"),
            (Paragraph, "", None, "More."),
        ]
    );
    let texts = text_items(&events);
    let indexes: Vec<u64> = texts.iter().map(|item| item.index).collect();
    assert!(indexes.is_sorted_by(|a, b| a < b), "in order: {indexes:?}");
    // A run is measured in the text with the number in it.
    let step = texts[2];
    let range = step.spans[0].range.as_ref().expect("a range");
    assert_eq!((range.start, range.end), (8, 13), "{:?}", step.text);
    assert_eq!(step.element_name, "title");
    let raw = texts.iter().find(|item| item.text == "Appendix B Raw");
    let runs: Vec<_> = raw
        .expect("the second appendix")
        .spans
        .iter()
        .map(|span| span.range.as_ref().map(|range| (range.start, range.end)))
        .collect();
    assert_eq!(runs, [Some((9, 10)), Some((11, 14))]);
}

#[test]
fn a_definition_list_keeps_its_terms() {
    let events = parse(&article(
        "",
        "",
        "<glossary><title>Terms</title><def-list>
           <term-head>Word</term-head><def-head>Meaning</def-head>
           <def-item><term>DOM</term><def><p>A tree.</p></def></def-item>
           <def-item><term>SAX</term><def><p>A stream.</p></def></def-item>
         </def-list></glossary>",
    ));
    assert_eq!(
        items(&events),
        [
            (SectionHeader, "glossary", Some(1), "Terms"),
            (Text, "term-head", None, "Word"),
            (Text, "def-head", None, "Meaning"),
            (Text, "term", None, "DOM"),
            (Paragraph, "definition", None, "A tree."),
            (Text, "term", None, "SAX"),
            (Paragraph, "definition", None, "A stream."),
        ]
    );
    assert_eq!(warnings(&events), Vec::<&str>::new());
}

#[test]
fn other_titles_labels_and_attributions_are_texts() {
    let events = parse(
        &article(
            "",
            "<p>First.</p>
             <statement><label>Theorem 1</label><title>Bounds</title><p>It holds.</p></statement>
             <verse-group><title>Song</title><verse-line>A line</verse-line><attrib>A poet</attrib></verse-group>
             <speech><speaker>Ana</speaker><p>Hello.</p></speech>
             <disp-quote><p>Quoted.</p><attrib>Someone</attrib></disp-quote>
             <list><list-item><label>a)</label><p>An item</p></list-item></list>",
            "",
        )
        .replace(
            "</title-group>",
            "<alt-title>Short</alt-title><trans-title-group><trans-title>Ensayo</trans-title>\
             <trans-subtitle>Uno</trans-subtitle></trans-title-group></title-group>",
        ),
    );
    assert_eq!(
        items(&events),
        [
            (Text, "alt-title", None, "Short"),
            (Text, "trans-title", None, "Ensayo"),
            (Text, "trans-subtitle", None, "Uno"),
            (Paragraph, "", None, "First."),
            (Text, "label", None, "Theorem 1"),
            (Text, "title", None, "Bounds"),
            (Paragraph, "", None, "It holds."),
            (Text, "title", None, "Song"),
            (Paragraph, "verse", None, "A line"),
            (Text, "attribution", None, "A poet"),
            (Text, "speaker", None, "Ana"),
            (Paragraph, "", None, "Hello."),
            (Paragraph, "quote", None, "Quoted. Someone"),
            (ListItem, "", None, "a) An item"),
        ]
    );
    assert_eq!(warnings(&events), Vec::<&str>::new());
}

#[tokio::test]
async fn an_article_that_breaks_off_delivers_what_was_read_to_its_end() {
    let client = common::client().await;
    for (body, expected) in [
        (
            "<fig-group><caption><p>c</p></caption>",
            vec![(Caption, "c")],
        ),
        ("<sec><label>1</label>", vec![(SectionHeader, "1")]),
        (
            "<sec><label>1</label><title>unfin",
            vec![(SectionHeader, "1")],
        ),
        (
            "<fig><graphic xlink:href=\"a.png\"/><caption><p>c</p></caption>",
            vec![(Label::Picture, "a.png"), (Caption, "c")],
        ),
        // The text of an open element is not whole.
        ("<p>a</p><p>b", vec![(Paragraph, "a")]),
    ] {
        let document =
            format!("<article xmlns:xlink=\"http://www.w3.org/1999/xlink\"><body>{body}");
        let mut options = common::options();
        options.dialect = pb::XmlDialect::Jats as i32;
        let (events, error) = common::parse_cut_off(&client, &document, options).await;
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{body}");
        let items: Vec<_> = text_items(&events)
            .into_iter()
            .map(|item| (item.label(), item.text.as_str()))
            .collect();
        assert_eq!(items, expected, "{body}");
    }
}

/// Every try waits for as long as the server waits for a client, with the
/// parse slot taken.
#[test]
fn nothing_held_back_is_tried_on_a_client_that_has_gone() {
    let xml = "<article xmlns:xlink=\"http://www.w3.org/1999/xlink\"><body><sec><label>1</label>\
               <fig><graphic xlink:href=\"a.png\"/><caption><p>c</p></caption><table-wrap><table>\
               <tr><td>x</td></tr></table></table-wrap></fig></sec></body></article>";
    let config = ParseConfig {
        dialect: Some(Dialect::Jats),
        ..ParseConfig::default()
    };
    let parse = |taken: usize| {
        let mut tries = 0;
        let ended = grpc_xml::parse::parse(
            std::io::Cursor::new(xml.as_bytes()),
            &config,
            &InputStats::with_limit(1024 * 1024),
            &mut |_| {
                tries += 1;
                tries <= taken
            },
        );
        (tries, ended.err())
    };
    let (all, ended) = parse(usize::MAX);
    assert_eq!(ended, None);
    for taken in 0..all {
        assert_eq!(parse(taken), (taken + 1, Some(ParseError::ConsumerGone)));
    }
}
