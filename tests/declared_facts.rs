// SPDX-License-Identifier: Apache-2.0

//! What a source declares about itself and its facts, in the Document.

mod common;

use common::USPTO;
use grpc_xml::document::v1 as doc;
use grpc_xml::document_fold::{DocumentFold, integrity_errors};
use grpc_xml::parse::{InputStats, ParseConfig, parse};

/// Parse with the real driver and fold every event it produced.
fn fold(source: &str) -> doc::Document {
    let stats = InputStats::with_limit(1024 * 1024);
    let mut fold = DocumentFold::new();
    parse(
        source.as_bytes(),
        &ParseConfig::default(),
        &stats,
        &mut |event| {
            fold.consume(&event);
            true
        },
    )
    .expect("the source parses");
    let document = fold.take();
    assert_eq!(integrity_errors(&document), Vec::<String>::new());
    document
}

/// The same axis and member say one thing in a context's segment and another
/// in its scenario, so the Document has to tell the two apart.
#[test]
fn an_axis_says_which_part_of_the_context_it_stands_in() {
    use doc::XbrlContextPart::{Scenario, Segment};

    const MEMBER: &str = r#"<xbrldi:explicitMember dimension="t:Axis">t:M</xbrldi:explicitMember>"#;
    let source = format!(
        r#"<xbrl xmlns="http://www.xbrl.org/2003/instance" xmlns:xbrldi="http://xbrl.org/2006/xbrldi" xmlns:t="urn:t">
<context id="c"><entity><identifier scheme="urn:s">E</identifier><segment>{MEMBER}</segment></entity>
<period><instant>2025-12-31</instant></period>
<scenario>{MEMBER}<xbrldi:typedMember dimension="t:Typed"> <t:v>7</t:v> </xbrldi:typedMember>
<xbrldi:typedMember dimension="t:Parts"><t:v><t:identifier>x</t:identifier><t:instant>y z</t:instant></t:v></xbrldi:typedMember>{MEMBER}</scenario></context>
<t:Cash contextRef="c" decimals="0">5</t:Cash></xbrl>"#
    );
    let document = fold(&source);
    let fact = &document.tables[0].data.as_ref().expect("facts").grid[1].cells;
    assert!(
        fact.iter().any(|cell| cell.text == "2025-12-31"),
        "{fact:?}"
    );
    assert!(fact.iter().any(|cell| cell.text.contains('E')), "{fact:?}");
    let graph = document.key_value_items[0].graph.as_ref().expect("axes");
    let cells: Vec<_> = graph
        .cells
        .iter()
        .map(|cell| (cell.text.as_str(), cell.xbrl_context_part()))
        .collect();
    assert_eq!(
        cells,
        [
            ("t:Axis", Segment),
            ("t:M", Segment),
            ("t:Axis", Scenario),
            ("t:M", Scenario),
            ("t:Typed", Scenario),
            ("7", Scenario),
            ("t:Parts", Scenario),
            ("x y z", Scenario),
            ("t:Axis", Scenario),
            ("t:M", Scenario),
        ]
    );
}

#[test]
fn the_prolog_is_in_the_document() {
    let prolog = |source: &str| {
        let document = fold(source);
        let xml = document.source_meta.and_then(|meta| meta.xml);
        let xml = xml.expect("the document says what XML it is");
        (xml.doctype_name, xml.public_id, xml.system_id, xml.encoding)
    };
    let some = |text: &str| Some(text.to_owned());
    assert_eq!(
        prolog(USPTO),
        (
            some("us-patent-grant"),
            some("-//USPTO//DTD ICE Patent Grant V4.5 2014//EN"),
            some("us-patent-grant-v45-2014-04-03.dtd"),
            some("UTF-8"),
        )
    );
    // What the source does not declare is absent, not empty.
    assert_eq!(
        prolog(r#"<!DOCTYPE article SYSTEM "a.dtd"><article><body><p>x</p></body></article>"#),
        (some("article"), None, some("a.dtd"), None)
    );
    assert_eq!(
        prolog("<article><body><p>x</p></body></article>"),
        (None, None, None, None)
    );
}
