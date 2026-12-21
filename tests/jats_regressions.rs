// SPDX-License-Identifier: Apache-2.0

//! Regression tests for the 2026-12-21 Docling JATS fixes.
//!
//! Each test is named for the upstream issue it pins: figure `alt-text`
//! (#5907), grouped table footnotes (#5905), `uri` / `ext-link` hrefs
//! (#5967), and nested abstract sections (#5916).

mod common;

use common::text_items;
use grpc_xml::document::v1 as doc;
use grpc_xml::document_fold::{DocumentFold, integrity_errors};
use grpc_xml::parse::{InputStats, ParseConfig};
use grpc_xml::proto::v1 as pb;

/// Wrap a body fragment in a minimal JATS article the sniffer claims.
fn article(body: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/"
         xmlns:xlink="http://www.w3.org/1999/xlink">
  <front>
    <article-meta>
      <title-group><article-title>Regression</article-title></title-group>
    </article-meta>
  </front>
  <body>
    {body}
  </body>
</article>
"#
    )
}

/// Wrap front-matter content, used by the nested-abstract fixture.
fn article_meta(meta: &str, body: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/"
         xmlns:xlink="http://www.w3.org/1999/xlink">
  <front>
    <article-meta>
      <title-group><article-title>Trial</article-title></title-group>
      {meta}
    </article-meta>
  </front>
  <body>
    {body}
  </body>
</article>
"#
    )
}

/// Parse a document with the real driver.
fn parse(document: &str, config: &ParseConfig) -> Vec<pb::ParseXmlResponse> {
    let stats = InputStats::with_limit(64 * 1024 * 1024);
    let mut events = Vec::new();
    let mut emit = |event: pb::ParseXmlResponse| {
        events.push(event);
        true
    };
    grpc_xml::parse::parse(
        std::io::BufReader::new(document.as_bytes()),
        config,
        &stats,
        &mut emit,
    )
    .expect("the fixture parses");
    events
}

/// Parse and fold with the default options.
fn fold(document: &str) -> (Vec<pb::ParseXmlResponse>, doc::Document) {
    fold_with(document, &ParseConfig::default())
}

/// Parse and fold with inline runs switched on.
fn fold_spans(document: &str) -> (Vec<pb::ParseXmlResponse>, doc::Document) {
    fold_with(
        document,
        &ParseConfig {
            emit_inline_spans: true,
            ..ParseConfig::default()
        },
    )
}

fn fold_with(document: &str, config: &ParseConfig) -> (Vec<pb::ParseXmlResponse>, doc::Document) {
    let events = parse(document, config);
    let mut fold = DocumentFold::new();
    for event in &events {
        fold.consume(event);
    }
    let folded = fold.take();
    let errors = integrity_errors(&folded);
    assert!(errors.is_empty(), "integrity: {errors:?}");
    (events, folded)
}

/// The shared base of a text item that has one.
fn base(item: &doc::BaseTextItem) -> &doc::TextItemBase {
    match item.item.as_ref().expect("a variant is set") {
        doc::base_text_item::Item::Title(i) => i.base.as_ref(),
        doc::base_text_item::Item::SectionHeader(i) => i.base.as_ref(),
        doc::base_text_item::Item::ListItem(i) => i.base.as_ref(),
        doc::base_text_item::Item::Formula(i) => i.base.as_ref(),
        doc::base_text_item::Item::Text(i) => i.base.as_ref(),
        doc::base_text_item::Item::FieldHeading(i) => i.base.as_ref(),
        doc::base_text_item::Item::FieldValue(i) => i.base.as_ref(),
        doc::base_text_item::Item::Code(_) => panic!("CodeItem has no base"),
    }
    .expect("the base is set")
}

fn description_of(picture: &doc::PictureItem) -> Option<&str> {
    picture
        .meta
        .as_ref()
        .and_then(|meta| meta.description.as_ref())
        .map(|field| field.text.as_str())
}

fn alt_of(picture: &doc::PictureItem) -> Option<&str> {
    picture
        .meta
        .as_ref()
        .and_then(|meta| meta.alt_text.as_deref())
}

/// The folded text item whose text is `name`.
fn named<'a>(document: &'a doc::Document, name: &str) -> &'a doc::TextItemBase {
    document
        .texts
        .iter()
        .find(|item| base(item).text == name)
        .map_or_else(|| panic!("missing item {name:?}"), base)
}

fn parent_of(item: &doc::TextItemBase) -> Option<&str> {
    item.parent.as_ref().map(|parent| parent.r#ref.as_str())
}

// ------------------------------------------------------------------- #5907

#[test]
fn issue_5907_jats_figure_alt_text_lands_on_picture_meta() {
    let document = article(
        r#"
    <sec><title>Results</title>
      <fig id="f1">
        <caption><p>Study flow.</p></caption>
        <alt-text>  Eight records
 excluded after review. </alt-text>
        <graphic xlink:href="flow.png"/>
      </fig>
      <fig id="f2">
        <caption><p>Outcome chart.</p></caption>
        <graphic xlink:href="chart.png">
          <alt-text>  A steady
 decline. </alt-text>
        </graphic>
      </fig>
      <fig id="f3">
        <alt-text>Figure text.</alt-text>
        <graphic xlink:href="panel.png">
          <alt-text>Graphic text.</alt-text>
        </graphic>
      </fig>
      <p>Following paragraph.</p>
    </sec>
"#,
    );
    let (events, folded) = fold(&document);

    let pictures: Vec<_> = text_items(&events)
        .into_iter()
        .filter(|item| item.label == pb::XmlItemLabel::Picture as i32)
        .collect();
    assert_eq!(pictures.len(), 3);
    assert_eq!(
        pictures[0].alt_text.as_deref(),
        Some("Eight records excluded after review.")
    );
    assert_eq!(pictures[1].alt_text.as_deref(), Some("A steady decline."));
    assert_eq!(pictures[2].alt_text.as_deref(), Some("Figure text."));
    assert!(
        text_items(&events)
            .iter()
            .all(|item| item.role != "alt-text"),
        "alternative text is picture metadata, not a body item"
    );

    assert_eq!(folded.pictures.len(), 3);
    assert_eq!(
        description_of(&folded.pictures[0]),
        Some("Eight records excluded after review.")
    );
    assert_eq!(
        alt_of(&folded.pictures[0]),
        Some("Eight records excluded after review.")
    );
    assert_eq!(
        description_of(&folded.pictures[1]),
        Some("A steady decline.")
    );
    assert_eq!(description_of(&folded.pictures[2]), Some("Figure text."));
}

#[test]
fn issue_5907_jats_figure_does_not_choose_among_alternatives() {
    let document = article(
        r#"
    <fig>
      <alt-text xml:lang="en">English.</alt-text>
      <alt-text xml:lang="fr">French.</alt-text>
      <graphic xlink:href="chart.png">
        <alt-text>Do not choose this instead.</alt-text>
      </graphic>
    </fig>
    <table-wrap>
      <label>Table 1</label>
      <alt-text>Table text.</alt-text>
      <graphic xlink:href="table.png">
        <alt-text>Graphic text.</alt-text>
      </graphic>
    </table-wrap>
"#,
    );
    let (events, folded) = fold(&document);
    let pictures: Vec<_> = text_items(&events)
        .into_iter()
        .filter(|item| item.label == pb::XmlItemLabel::Picture as i32)
        .collect();
    assert_eq!(pictures.len(), 2);
    assert!(pictures[0].alt_text.is_none());
    assert!(pictures[1].alt_text.is_none());
    assert!(folded.pictures[0].meta.is_none());
    assert!(folded.pictures[1].meta.is_none());
}

// ------------------------------------------------------------------- #5905

#[test]
fn issue_5905_jats_grouped_table_footnotes_attach_to_the_table() {
    let document = article(
        r#"
    <table-wrap id="t1">
      <caption><p>Grouped notes.</p></caption>
      <table>
        <thead><tr><th>Sample</th><th>Value</th></tr></thead>
        <tbody><tr><td>Alpha</td><td>7</td></tr></tbody>
      </table>
      <table-wrap-foot>
        <fn-group>
          <fn id="g1"><label>QUALIFIER:</label>
            <p>counts exclude <italic>withdrawn</italic> observations.</p></fn>
          <fn id="g2"><label>SOURCE:</label>
            <p>see the synthetic method.</p></fn>
        </fn-group>
      </table-wrap-foot>
    </table-wrap>
    <p>AFTER: not a table note.</p>
    <fn-group>
      <fn><p>Article note, not a table note.</p></fn>
    </fn-group>
"#,
    );
    let (events, folded) = fold(&document);

    let notes: Vec<_> = text_items(&events)
        .into_iter()
        .filter(|item| item.label == pb::XmlItemLabel::Footnote as i32)
        .collect();
    assert_eq!(notes.len(), 3);
    assert!(notes[0].text.contains("QUALIFIER:"));
    assert!(notes[0].text.contains("withdrawn"));
    assert!(notes[1].text.contains("SOURCE:"));
    assert!(notes[0].path.contains("/table-wrap-foot/"));
    assert!(notes[1].path.contains("/fn-group/"));

    assert_eq!(folded.tables.len(), 1);
    let table = &folded.tables[0];
    assert_eq!(table.footnotes.len(), 2);
    let footnote_texts: Vec<&str> = table
        .footnotes
        .iter()
        .map(|reference| {
            let item = folded
                .texts
                .iter()
                .find(|item| base(item).self_ref == reference.r#ref)
                .expect("the footnote ref names a text item");
            let item_base = base(item);
            assert_eq!(item_base.label, doc::DocItemLabel::Footnote as i32);
            assert_eq!(
                item_base
                    .parent
                    .as_ref()
                    .map(|parent| parent.r#ref.as_str()),
                Some(table.self_ref.as_str()),
                "a table footnote is parented to the table"
            );
            item_base.text.as_str()
        })
        .collect();
    assert!(footnote_texts[0].contains("QUALIFIER:"));
    assert!(footnote_texts[1].contains("SOURCE:"));

    let after = folded
        .texts
        .iter()
        .map(base)
        .find(|item| item.text == "AFTER: not a table note.")
        .expect("the following paragraph");
    assert_ne!(
        after.parent.as_ref().map(|parent| parent.r#ref.as_str()),
        Some(table.self_ref.as_str())
    );

    let article_note = folded
        .texts
        .iter()
        .map(base)
        .find(|item| item.text.contains("Article note"))
        .expect("the article-level footnote");
    assert_ne!(
        article_note
            .parent
            .as_ref()
            .map(|parent| parent.r#ref.as_str()),
        Some(table.self_ref.as_str()),
        "an article-level footnote is not attached to the table"
    );
    assert!(
        !table
            .footnotes
            .iter()
            .any(|reference| reference.r#ref == article_note.self_ref)
    );
}

#[test]
fn issue_5905_mixed_direct_and_grouped_notes_keep_source_order() {
    let document = article(
        r#"
    <table-wrap id="t1">
      <table>
        <tbody><tr><td>Alpha</td></tr></tbody>
      </table>
      <table-wrap-foot>
        <fn><p>Note A.</p></fn>
        <fn-group>
          <fn><p>Note B.</p></fn>
          <fn><p>Note C.</p></fn>
        </fn-group>
        <fn><p>Note D.</p></fn>
      </table-wrap-foot>
    </table-wrap>
    <table-wrap id="t2">
      <table>
        <tbody><tr><td>Beta</td></tr></tbody>
      </table>
      <table-wrap-foot>
        <fn-group><fn><p>Note F.</p></fn></fn-group>
      </table-wrap-foot>
    </table-wrap>
"#,
    );
    let (_, folded) = fold(&document);
    assert_eq!(folded.tables.len(), 2);
    let texts_of = |table: &doc::TableItem| -> Vec<String> {
        table
            .footnotes
            .iter()
            .map(|reference| {
                folded
                    .texts
                    .iter()
                    .find(|item| base(item).self_ref == reference.r#ref)
                    .map(|item| base(item).text.clone())
                    .expect("footnote")
            })
            .collect()
    };
    assert_eq!(
        texts_of(&folded.tables[0]),
        ["Note A.", "Note B.", "Note C.", "Note D."]
    );
    assert_eq!(texts_of(&folded.tables[1]), ["Note F."]);
}

// ------------------------------------------------------------------- #5967

#[test]
fn issue_5967_jats_uri_keeps_an_explicit_href() {
    let document = article(
        r#"<p>Data: <uri xlink:href="https://example.org/dataset?version=2#excluded-records">https://example.org/dataset</uri>. Check exclusions.</p>"#,
    );
    let (events, folded) = fold_spans(&document);
    let paragraph = text_items(&events)
        .into_iter()
        .find(|item| item.text.starts_with("Data:"))
        .expect("the paragraph");
    let link = paragraph
        .spans
        .iter()
        .find(|span| span.hyperlink.is_some())
        .expect("the uri becomes a hyperlink run");
    assert_eq!(
        link.hyperlink.as_deref(),
        Some("https://example.org/dataset?version=2#excluded-records")
    );

    let folded_paragraph = folded
        .texts
        .iter()
        .map(base)
        .find(|item| item.text.starts_with("Data:"))
        .expect("the folded paragraph");
    assert!(
        folded_paragraph
            .spans
            .iter()
            .any(|span| span.hyperlink.as_deref()
                == Some("https://example.org/dataset?version=2#excluded-records"))
    );
}

#[test]
fn issue_5967_jats_uri_without_valid_href_stays_plain_text() {
    for attribute in [
        "",
        r#" xlink:href="""#,
        r#" xlink:href="   ""#,
        r#" xlink:href="https://api.example.org:{port}/v1""#,
    ] {
        let document = article(&format!(
            "<p>Before <uri{attribute}>https://example.org/data</uri> after.</p>\
             <p>Before <ext-link{attribute}>https://example.org/data</ext-link> after.</p>"
        ));
        let (events, folded) = fold_spans(&document);
        for item in text_items(&events) {
            assert!(
                item.spans.iter().all(|span| span.hyperlink.is_none()),
                "missing or invalid href must not become a hyperlink: {:?}",
                item.spans
            );
            if item.text.contains("https://example.org/data") {
                assert_eq!(item.text, "Before https://example.org/data after.");
            }
        }
        for item in folded.texts.iter().map(base) {
            assert!(
                item.spans.iter().all(|span| span.hyperlink.is_none()),
                "the fold must not invent a hyperlink from the run text"
            );
        }
    }
}

// ------------------------------------------------------------------- #5916

#[test]
fn issue_5916_jats_nested_abstract_sections_keep_their_structure() {
    let document = article_meta(
        r"
      <abstract>
        <sec>
          <title>Methods</title>
          <sec><title>Recruitment</title><p>Seven enrolled.</p></sec>
          <sec><title>Empty</title></sec>
        </sec>
        <sec><title>Results</title><p>Five completed.</p></sec>
      </abstract>
",
        "<p>Article text.</p>",
    );
    let (events, folded) = fold(&document);

    let headers: Vec<_> = text_items(&events)
        .into_iter()
        .filter(|item| item.label == pb::XmlItemLabel::SectionHeader as i32)
        .collect();
    assert_eq!(
        headers
            .iter()
            .map(|item| (item.text.as_str(), item.level))
            .collect::<Vec<_>>(),
        [
            ("Methods", Some(1)),
            ("Recruitment", Some(2)),
            ("Empty", Some(2)),
            ("Results", Some(1))
        ]
    );

    let enrolled = text_items(&events)
        .into_iter()
        .find(|item| item.text == "Seven enrolled.")
        .expect("the nested abstract paragraph");
    assert_eq!(enrolled.role, "abstract");
    assert_eq!(enrolled.label, pb::XmlItemLabel::Paragraph as i32);

    let methods = named(&folded, "Methods");
    let recruitment = named(&folded, "Recruitment");
    let seven = named(&folded, "Seven enrolled.");
    let empty = named(&folded, "Empty");
    let results = named(&folded, "Results");
    let five = named(&folded, "Five completed.");

    assert_eq!(parent_of(recruitment), Some(methods.self_ref.as_str()));
    assert_eq!(parent_of(seven), Some(recruitment.self_ref.as_str()));
    assert_eq!(parent_of(empty), Some(methods.self_ref.as_str()));
    assert!(
        empty.children.is_empty(),
        "an empty nested section keeps its heading and no children"
    );
    assert_eq!(parent_of(five), Some(results.self_ref.as_str()));
    assert_eq!(parent_of(results), Some("#/body"));
    assert_eq!(named(&folded, "Article text.").text, "Article text.");
}

#[test]
fn issue_5916_deep_abstract_keeps_the_last_paragraph_and_body() {
    let sections = "<sec><title>Section</title>".repeat(101);
    let closes = "</sec>".repeat(101);
    let document = article_meta(
        &format!("<abstract>{sections}<p>Deep text.</p>{closes}</abstract>"),
        "<p>Article text.</p>",
    );
    let (events, _) = fold(&document);
    let texts: Vec<&str> = text_items(&events)
        .into_iter()
        .map(|item| item.text.as_str())
        .collect();
    assert!(texts.contains(&"Deep text."));
    assert!(texts.contains(&"Article text."));
    let deep = texts
        .iter()
        .position(|text| *text == "Deep text.")
        .expect("deep");
    let article = texts
        .iter()
        .position(|text| *text == "Article text.")
        .expect("article");
    assert!(deep < article);
}
