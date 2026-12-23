// SPDX-License-Identifier: Apache-2.0

//! Golden tests for the four dialect mappings, over a real server.
//!
//! Following the fleet rule, these compare labels, roles, text and ordering
//! rather than whole protobuf messages: the wire model will gain fields, and
//! a test that fails when it does is testing the schema instead of the
//! mapping.

mod common;

use common::{
    DOCLANG, DOCLANG_NESTED_LISTS, JATS, JATS_CALS_TABLE, JATS_WITH_ISLAND, USPTO, XBRL, client,
    facts, info, islands, items_labelled, items_with_role, options, parse_ok, run_of, status,
    table_ends, table_rows, text_items, texts, warned,
};
use grpc_xml::proto::v1 as pb;

/// Default options plus the inline-span switch.
fn with_spans() -> pb::ParseOptions {
    pb::ParseOptions {
        emit_inline_spans: true,
        ..options()
    }
}

/// Default options plus the structured-metadata switch.
fn with_metadata() -> pb::ParseOptions {
    pb::ParseOptions {
        emit_source_metadata: true,
        ..options()
    }
}

// ------------------------------------------------------------------- JATS

#[tokio::test]
async fn jats_maps_title_authors_abstract_and_sections() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;

    let info = info(&events);
    assert_eq!(info.dialect, pb::XmlDialect::Jats as i32);
    assert_eq!(info.evidence, pb::DialectEvidence::RootNamespace as i32);
    assert_eq!(info.root_local_name, "article");
    assert_eq!(info.xml_version.as_deref(), Some("1.0"));
    assert_eq!(info.encoding.as_deref(), Some("UTF-8"));

    assert_eq!(
        texts(&items_labelled(&events, pb::XmlItemLabel::Title)),
        ["Streaming XML Without a DOM"]
    );
    // Inline element siblings inside one capture become separate words, not
    // one run-on token.
    assert_eq!(
        texts(&items_with_role(&events, "author")),
        ["Rivera Ana", "Okafor Chidi"]
    );
    assert_eq!(
        texts(&items_with_role(&events, "abstract")),
        ["A collector need not build a tree to produce a document."]
    );
    assert_eq!(
        texts(&items_with_role(&events, "keyword")),
        ["streaming", "xml"]
    );
    assert_eq!(
        texts(&items_with_role(&events, "affiliation")),
        ["Institute for Pull Parsing"]
    );
    assert_eq!(
        texts(&items_with_role(&events, "article-id:doi")),
        ["10.1234/jsp.2026.001"]
    );
}

#[tokio::test]
async fn jats_section_headers_carry_their_nesting_depth() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;
    let headers: Vec<(String, Option<u32>)> =
        items_labelled(&events, pb::XmlItemLabel::SectionHeader)
            .iter()
            .map(|i| (i.text.clone(), i.level))
            .collect();
    assert_eq!(
        headers,
        [
            ("Introduction".to_owned(), Some(1)),
            ("Scope".to_owned(), Some(2)),
            ("Results".to_owned(), Some(1)),
        ]
    );
}

#[tokio::test]
async fn jats_items_carry_provenance_and_a_positional_path() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;
    let items = text_items(&events);
    assert!(!items.is_empty(), "is empty");
    for item in &items {
        let source = item.source.as_ref().expect("every item is attributed");
        assert_eq!(source.collector, "xml");
        assert_eq!(source.model.as_deref(), Some("jats"));
        assert_eq!(source.version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
        assert!(item.path.starts_with("/article"), "path {}", item.path);
    }
    // The second paragraph of the first section is addressed by position; the
    // first is not, so a path is stable and readable at the same time.
    let second = items
        .iter()
        .find(|i| i.text.starts_with("Each item is forwarded"))
        .expect("second body paragraph");
    assert_eq!(second.path, "/article/body/sec/p[2]");
    let first_section_title = items
        .iter()
        .find(|i| i.text == "Introduction")
        .expect("first section title");
    assert_eq!(first_section_title.path, "/article/body/sec/title");
}

#[tokio::test]
async fn jats_tables_stream_as_start_rows_end_with_the_caption_on_the_start() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;

    let starts: Vec<&pb::TableStart> = events
        .iter()
        .filter_map(|e| match e.event.as_ref() {
            Some(pb::parse_xml_response::Event::TableStart(s)) => Some(s),
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 1);
    assert_eq!(starts[0].caption.as_deref(), Some("Throughput by dialect."));
    // The id in JATS lives on the `table-wrap`, not the `table`, so the id
    // field is empty and the path is what locates the table in the source.
    assert_eq!(starts[0].element_id, None);
    assert_eq!(starts[0].path, "/article/body/sec[2]/table-wrap/table");

    let rows = table_rows(&events);
    assert_eq!(rows.len(), 3);
    assert!(rows[0].is_header, "the thead row is a header row");
    assert!(!rows[1].is_header);
    assert_eq!(
        rows[0]
            .cells
            .iter()
            .map(|c| c.text.clone())
            .collect::<Vec<_>>(),
        ["Dialect", "MB/s"]
    );
    assert_eq!(
        rows[2]
            .cells
            .iter()
            .map(|c| c.text.clone())
            .collect::<Vec<_>>(),
        ["XBRL", "240"]
    );
    assert_eq!(rows[1].row_index, 1);

    let ends: Vec<&pb::TableEnd> = events
        .iter()
        .filter_map(|e| match e.event.as_ref() {
            Some(pb::parse_xml_response::Event::TableEnd(end)) => Some(end),
            _ => None,
        })
        .collect();
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].row_count, 3);
    assert_eq!(ends[0].column_count, 2);
    assert_eq!(ends[0].table_ref, starts[0].table_ref);
}

#[tokio::test]
async fn jats_figures_and_references_survive_the_mapping() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;
    assert_eq!(
        texts(&items_labelled(&events, pb::XmlItemLabel::Picture)),
        ["pipeline.png"]
    );
    // A figure caption has no table to attach to, so it arrives on its own.
    assert!(
        texts(&items_labelled(&events, pb::XmlItemLabel::Caption))
            .contains(&"The event pipeline.".to_owned())
    );
    assert_eq!(
        texts(&items_labelled(&events, pb::XmlItemLabel::Reference)),
        ["Rivera A. Parsers. 2025.", "Okafor C. Streams. 2026."]
    );
}

#[tokio::test]
async fn jats_inline_markup_is_flattened_into_one_paragraph() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;
    let paragraphs = texts(&items_labelled(&events, pb::XmlItemLabel::Paragraph));
    assert!(
        paragraphs.contains(&"Throughput scales with the number of concurrent streams.".to_owned()),
        "inline markup must not split or duplicate the paragraph: {paragraphs:?}"
    );
}

#[tokio::test]
async fn inline_spans_are_off_by_default_and_never_change_the_flat_text() {
    let client = client().await;
    let default_events = parse_ok(&client, JATS, options()).await;
    assert!(
        text_items(&default_events)
            .iter()
            .all(|i| i.spans.is_empty()),
        "inline spans are opt-in"
    );

    let events = parse_ok(&client, JATS, with_spans()).await;
    assert!(
        text_items(&events).iter().any(|i| !i.spans.is_empty()),
        "asking for spans must produce some"
    );
    // The flattening is unchanged: spans describe the same string, they do
    // not rewrite it.
    assert_eq!(
        texts(&text_items(&default_events)),
        texts(&text_items(&events)),
        "the flat text is identical with and without spans"
    );
}

#[tokio::test]
async fn jats_link_and_citation_runs_survive_the_flattening() {
    let client = client().await;
    let events = parse_ok(&client, JATS, with_spans()).await;
    let paragraph = text_items(&events)
        .into_iter()
        .find(|i| i.text.starts_with("See Rivera"))
        .expect("the paragraph that links and cites");
    assert_eq!(paragraph.text, "See Rivera and the specification.");
    assert_eq!(paragraph.spans.len(), 2);

    let citation = &paragraph.spans[0];
    assert_eq!(common::span_text(paragraph, citation), "Rivera");
    assert_eq!(citation.references, ["b1"]);
    assert_eq!(
        citation.reference_kind,
        pb::ReferenceKind::Citation as i32,
        "ref-type=bibr is a citation, not a bare cross-reference"
    );
    assert_eq!(citation.element_name, "xref");

    let link = &paragraph.spans[1];
    assert_eq!(common::span_text(paragraph, link), "specification");
    assert_eq!(
        link.hyperlink.as_deref(),
        Some("https://example.org/spec"),
        "the xlink:href of an ext-link is the whole point"
    );
    assert!(link.references.is_empty(), "{:?}", link.references);
}

#[tokio::test]
async fn jats_emphasis_lands_on_the_exact_word_it_marked() {
    let client = client().await;
    let events = parse_ok(&client, JATS, with_spans()).await;
    let paragraph = text_items(&events)
        .into_iter()
        .find(|i| i.text.starts_with("Throughput scales"))
        .expect("the paragraph with emphasis");
    let italic = paragraph.spans.first().expect("one italic run");
    assert_eq!(italic.styles, [pb::SpanStyle::Italic as i32]);
    // Offsets are into the collapsed text the item actually carries, which
    // is the property that makes them usable without re-parsing the source.
    assert_eq!(common::span_text(paragraph, italic), "concurrent");
}

#[tokio::test]
async fn uspto_claim_dependencies_reach_the_wire() {
    let client = client().await;
    let events = parse_ok(&client, USPTO, with_spans()).await;
    let claims = items_with_role(&events, "claim");
    assert!(claims[0].spans.is_empty(), "claim 1 depends on nothing");
    let dependency = claims[1]
        .spans
        .first()
        .expect("claim 2 depends on claim 1 and says so");
    assert_eq!(common::span_text(claims[1], dependency), "claim 1");
    assert_eq!(dependency.references, ["CLM-00001"]);
    assert_eq!(dependency.reference_kind, pb::ReferenceKind::Claim as i32);
    assert!(claims[2].spans.is_empty() || !claims[2].spans[0].references.is_empty());
}

#[tokio::test]
async fn span_attributes_follow_the_attribute_option() {
    let client = client().await;
    let events = parse_ok(&client, JATS, with_spans()).await;
    let paragraph = text_items(&events)
        .into_iter()
        .find(|i| i.text.starts_with("See Rivera"))
        .expect("the paragraph that links and cites");
    assert!(
        paragraph.spans.iter().all(|s| s.attributes.is_empty()),
        "span attributes ride include_attributes like every other attribute"
    );

    let events = parse_ok(
        &client,
        JATS,
        pb::ParseOptions {
            include_attributes: true,
            ..with_spans()
        },
    )
    .await;
    let paragraph = text_items(&events)
        .into_iter()
        .find(|i| i.text.starts_with("See Rivera"))
        .expect("the paragraph that links and cites");
    let names: Vec<&str> = paragraph.spans[0]
        .attributes
        .iter()
        .map(|a| a.name.as_str())
        .collect();
    assert_eq!(names, ["ref-type", "rid"]);
}

#[tokio::test]
async fn attributes_are_off_by_default_and_exclude_namespace_declarations() {
    let client = client().await;
    let default_events = parse_ok(&client, JATS, options()).await;
    assert!(
        text_items(&default_events)
            .iter()
            .all(|i| i.attributes.is_empty()),
        "attributes must be opt-in"
    );

    let events = parse_ok(
        &client,
        JATS,
        pb::ParseOptions {
            include_attributes: true,
            ..options()
        },
    )
    .await;
    let with_attrs = text_items(&events);
    let doi = with_attrs
        .iter()
        .find(|i| i.role == "article-id:doi")
        .expect("doi item");
    assert_eq!(
        doi.attributes
            .iter()
            .map(|a| (a.name.as_str(), a.value.as_str()))
            .collect::<Vec<_>>(),
        [("pub-id-type", "doi")]
    );
    assert!(
        with_attrs
            .iter()
            .all(|i| i.attributes.iter().all(|a| !a.name.starts_with("xmlns"))),
        "namespace declarations are not content"
    );
}

#[tokio::test]
async fn the_root_element_attributes_reach_the_wire_without_being_asked_for() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;
    let info = info(&events);
    let attrs: Vec<(&str, &str)> = info
        .root_attributes
        .iter()
        .map(|a| (a.name.as_str(), a.value.as_str()))
        .collect();
    assert!(
        attrs.contains(&("article-type", "research-article")),
        "{attrs:?}"
    );
    assert!(attrs.contains(&("dtd-version", "1.3")), "{attrs:?}");
    assert!(
        attrs.iter().all(|(name, _)| !name.starts_with("xmlns")),
        "namespace declarations are bindings, not attributes: {attrs:?}"
    );
    assert_eq!(info.language.as_deref(), Some("en"));
}

#[tokio::test]
async fn the_modern_schema_signal_is_decoded_into_pairs() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;
    let locations: Vec<(&str, &str)> = info(&events)
        .schema_locations
        .iter()
        .map(|l| (l.namespace.as_str(), l.location.as_str()))
        .collect();
    assert_eq!(
        locations,
        [(
            "http://jats.nlm.nih.gov/ns/archiving/1.3/",
            "JATS-archivearticle1.xsd"
        )],
        "xsi:schemaLocation is alternating namespaces and locations, not one string"
    );
}

#[tokio::test]
async fn namespace_bindings_make_a_prefixed_path_resolvable() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;
    let bindings: Vec<(&str, &str)> = info(&events)
        .namespaces
        .iter()
        .map(|n| (n.prefix.as_str(), n.uri.as_str()))
        .collect();
    assert!(
        bindings.contains(&("", "http://jats.nlm.nih.gov/ns/archiving/1.3/")),
        "the default binding is the one with the empty prefix: {bindings:?}"
    );
    assert!(
        bindings.contains(&("xlink", "http://www.w3.org/1999/xlink")),
        "{bindings:?}"
    );
}

#[tokio::test]
async fn a_malformed_schema_location_drops_the_unpaired_tail() {
    // An odd token count means the last namespace names no document; a
    // fabricated empty location would be worse than reporting nothing.
    let article = JATS.replace(
        r#"xsi:schemaLocation="http://jats.nlm.nih.gov/ns/archiving/1.3/ JATS-archivearticle1.xsd""#,
        r#"xsi:schemaLocation="urn:a a.xsd urn:b""#,
    );
    let client = client().await;
    let events = parse_ok(&client, &article, options()).await;
    let locations: Vec<(&str, &str)> = info(&events)
        .schema_locations
        .iter()
        .map(|l| (l.namespace.as_str(), l.location.as_str()))
        .collect();
    assert_eq!(locations, [("urn:a", "a.xsd")]);
}

// ------------------------------------------------------- structured metadata

#[tokio::test]
async fn a_skipped_subtree_says_so_on_the_trailer() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;
    assert!(
        warned(&events, pb::WarningCode::UnmappedElement),
        "the code is documented as meaning exactly this; the skip used to be silent"
    );
    let skipped: Vec<&str> = status(&events)
        .warnings
        .iter()
        .filter(|w| w.code == pb::WarningCode::UnmappedElement as i32)
        .map(|w| w.message.as_str())
        .collect();
    assert!(
        skipped.iter().any(|m| m.contains("<pub-date>")),
        "the warning names the element so the trailer says which mapping is missing: {skipped:?}"
    );
}

#[tokio::test]
async fn jats_dates_licences_and_funding_are_decoded_rather_than_dropped() {
    let client = client().await;
    let events = parse_ok(&client, JATS, with_metadata()).await;
    let items = common::meta_items(&events);
    assert!(!items.is_empty(), "is empty");

    let dates: Vec<&pb::MetaDate> = items
        .iter()
        .filter_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::Date(date)) => Some(date),
            _ => None,
        })
        .collect();
    let published = dates.iter().find(|d| d.kind == "epub").expect("a pub-date");
    assert_eq!(published.kind_enum, Some(pb::MetaDateKind::Epub as i32));
    assert_eq!((published.year, published.month), (Some(2026), Some(2)));
    assert_eq!(
        published.iso_date, None,
        "a pub-date with no day states no day; a fabricated first of the month would be a lie"
    );
    let revised = dates
        .iter()
        .find(|d| d.kind == "revised")
        .expect("a history date");
    assert_eq!(revised.kind_enum, Some(pb::MetaDateKind::Revised as i32));
    assert_eq!(revised.iso_date.as_deref(), Some("2026-03-04"));

    let license = items
        .iter()
        .find_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::License(license)) => Some(license),
            _ => None,
        })
        .expect("the permissions block");
    assert_eq!(
        license.type_uri.as_deref(),
        Some("https://creativecommons.org/licenses/by/4.0/")
    );
    assert_eq!(license.copyright_year.as_deref(), Some("2026"));
    assert_eq!(
        license.statement.as_deref(),
        Some("Distributed under CC BY 4.0.")
    );

    let funding = items
        .iter()
        .find_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::Funding(funding)) => Some(funding),
            _ => None,
        })
        .expect("the funding group");
    assert_eq!(
        funding.funder.as_deref(),
        Some("National Science Foundation")
    );
    assert_eq!(funding.award_id.as_deref(), Some("NSF-1234567"));

    let identifier_items: Vec<&pb::MetaIdentifier> = items
        .iter()
        .filter_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::Identifier(id)) => Some(id),
            _ => None,
        })
        .collect();
    let issn = identifier_items
        .iter()
        .find(|id| id.kind == "issn" && id.value == "1234-5678")
        .expect("issn identifier");
    assert_eq!(issn.kind_enum, Some(pb::MetaIdentifierKind::Issn as i32));
    let nlm = identifier_items
        .iter()
        .find(|id| id.kind == "nlm-ta" && id.value == "J Stream Parse")
        .expect("the source names the scheme in journal-id-type");
    assert_eq!(nlm.kind_enum, Some(pb::MetaIdentifierKind::NlmTa as i32));

    let subject = items
        .iter()
        .find_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::Classification(c)) => Some(c),
            _ => None,
        })
        .expect("the article category");
    assert_eq!(subject.scheme, "jats-subject");
    assert_eq!(subject.code, "Research Article");
}

#[tokio::test]
async fn uspto_classification_codes_and_cited_references_are_decoded() {
    let client = client().await;
    let events = parse_ok(&client, USPTO, with_metadata()).await;
    let items = common::meta_items(&events);

    let cpc = items
        .iter()
        .find_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::Classification(c)) if c.scheme == "cpc" => Some(c),
            _ => None,
        })
        .expect("the CPC classification");
    assert_eq!(
        cpc.code, "G06F16/93",
        "the code is joined in its own notation, not left as digit soup"
    );

    let citation = items
        .iter()
        .find_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::Citation(c)) => Some(c),
            _ => None,
        })
        .expect("the references-cited entry");
    assert_eq!(citation.element_id.as_deref(), Some("cit-0001"));
    assert!(citation.text.contains("9876543"), "{}", citation.text);
}

#[tokio::test]
async fn source_metadata_is_off_by_default_and_counted_when_on() {
    let client = client().await;
    let off = parse_ok(&client, JATS, options()).await;
    assert!(common::meta_items(&off).is_empty(), "metadata is opt-in");
    assert_eq!(status(&off).counts.unwrap().meta_items, 0);

    let on = parse_ok(&client, JATS, with_metadata()).await;
    let counted = status(&on).counts.unwrap().meta_items;
    assert_eq!(
        counted,
        common::meta_items(&on).len() as u64,
        "the trailer counts what the stream carried"
    );
    assert!(counted > 0);
    // Metadata is not content: the item stream is the same either way.
    assert_eq!(texts(&text_items(&off)), texts(&text_items(&on)));
}

// ------------------------------------------------------------------ USPTO

#[tokio::test]
async fn uspto_is_sniffed_from_its_doctype_and_maps_the_grant() {
    let client = client().await;
    let events = parse_ok(&client, USPTO, options()).await;

    let info = info(&events);
    assert_eq!(info.dialect, pb::XmlDialect::Uspto as i32);
    assert_eq!(info.evidence, pb::DialectEvidence::PublicId as i32);
    assert_eq!(info.doctype_name.as_deref(), Some("us-patent-grant"));
    assert_eq!(
        info.public_id.as_deref(),
        Some("-//USPTO//DTD ICE Patent Grant V4.5 2014//EN")
    );
    assert_eq!(
        info.system_id.as_deref(),
        Some("us-patent-grant-v45-2014-04-03.dtd"),
        "a relative DTD name is recorded, never fetched"
    );
    assert!(
        warned(&events, pb::WarningCode::ExternalIdIgnored),
        "recording an external identifier is reported, not silent"
    );

    assert_eq!(
        texts(&items_labelled(&events, pb::XmlItemLabel::Title)),
        ["Method for streaming structured documents"]
    );
    assert_eq!(texts(&items_with_role(&events, "inventor")), ["Rivera Ana"]);
    assert_eq!(
        texts(&items_with_role(&events, "assignee")),
        ["Acme Streaming Corp"]
    );
    assert_eq!(
        texts(&items_with_role(&events, "document-number")),
        ["11999999"]
    );
    assert_eq!(
        texts(&items_with_role(&events, "application-number")),
        ["17123456"]
    );
}

#[tokio::test]
async fn uspto_claims_stream_in_order_with_their_numbers() {
    let client = client().await;
    let events = parse_ok(&client, USPTO, options()).await;
    let claims = items_with_role(&events, "claim");
    assert_eq!(claims.len(), 3);
    assert_eq!(
        claims.iter().map(|c| c.ordinal).collect::<Vec<_>>(),
        [Some(1), Some(2), Some(3)],
        "zero-padded claim numbers become ordinals"
    );
    assert!(claims[0].text.starts_with("1. A method comprising"));
    // Claims arrive in document order, and their stream indexes say so.
    assert!(claims[0].index < claims[1].index && claims[1].index < claims[2].index);
}

#[tokio::test]
async fn uspto_separates_description_abstract_and_drawing_prose() {
    let client = client().await;
    let events = parse_ok(&client, USPTO, options()).await;
    assert_eq!(
        texts(&items_with_role(&events, "abstract")),
        ["A method streams document items as they are parsed."]
    );
    assert_eq!(
        texts(&items_with_role(&events, "drawing-description")),
        ["FIG. 1 is a block diagram of the pipeline."]
    );
    assert_eq!(
        texts(&items_with_role(&events, "description")),
        [
            "Prior systems buffered the entire document before emitting it.",
            "The parser emits an event per completed element.",
        ]
    );
    assert_eq!(
        texts(&items_labelled(&events, pb::XmlItemLabel::SectionHeader)),
        ["BACKGROUND", "DETAILED DESCRIPTION"]
    );
    assert_eq!(
        texts(&items_labelled(&events, pb::XmlItemLabel::Picture)),
        ["US11999999-20260210-D00001.TIF"]
    );
}

// ------------------------------------------------------------------- XBRL

#[tokio::test]
async fn xbrl_streams_facts_with_their_contexts_and_units_resolved() {
    let client = client().await;
    let events = parse_ok(&client, XBRL, options()).await;

    assert_eq!(info(&events).dialect, pb::XmlDialect::Xbrl as i32);
    let counts = status(&events).counts.as_ref().unwrap();
    assert_eq!(counts.contexts, 3);
    assert_eq!(counts.units, 2);
    assert_eq!(counts.facts, 4);

    let facts = facts(&events);
    assert_eq!(facts.len(), 4);

    let assets = facts[0];
    assert_eq!(assets.concept_local_name, "Assets");
    assert_eq!(assets.concept_prefix, "us-gaap");
    assert_eq!(assets.concept_namespace, "http://fasb.org/us-gaap/2026");
    assert_eq!(assets.label, "Assets", "v1 labels are local names");
    assert_eq!(assets.value, "1234000000");
    assert_eq!(assets.decimals.as_deref(), Some("-6"));
    let context = assets.context.as_ref().expect("context resolved inline");
    assert_eq!(context.id, "I2026");
    assert_eq!(context.entity_identifier.as_deref(), Some("0000123456"));
    assert_eq!(
        context.entity_scheme.as_deref(),
        Some("http://www.sec.gov/CIK")
    );
    assert_eq!(
        context.period.as_ref().unwrap().instant.as_deref(),
        Some("2026-12-31")
    );
    let unit = assets.unit.as_ref().expect("unit resolved inline");
    assert_eq!(unit.measures, ["iso4217:USD"]);

    let duration = facts[1].context.as_ref().unwrap().period.as_ref().unwrap();
    assert_eq!(duration.start_date.as_deref(), Some("2026-01-01"));
    assert_eq!(duration.end_date.as_deref(), Some("2026-12-31"));
}

#[tokio::test]
async fn xbrl_carries_dimensions_divide_units_and_nil_facts() {
    let client = client().await;
    let events = parse_ok(&client, XBRL, options()).await;
    let facts = facts(&events);

    let dimensioned = facts[2].context.as_ref().unwrap();
    assert_eq!(dimensioned.dimensions.len(), 1);
    assert_eq!(
        dimensioned.dimensions[0].dimension,
        "us-gaap:StatementGeographicalAxis"
    );
    assert_eq!(
        dimensioned.dimensions[0].member.as_deref(),
        Some("us-gaap:NorthAmericaMember")
    );
    assert!(
        !dimensioned.dimensions[0].is_scenario,
        "this one is a segment"
    );

    let per_share = facts[3];
    assert!(
        per_share.is_nil,
        "xsi:nil is decoded, not guessed from an empty value"
    );
    assert_eq!(per_share.value, "");
    let unit = per_share.unit.as_ref().expect("divide unit resolved");
    assert!(unit.measures.is_empty(), "{:?}", unit.measures);
    assert_eq!(unit.numerator_measures, ["iso4217:USD"]);
    assert_eq!(unit.denominator_measures, ["xbrli:shares"]);
}

#[tokio::test]
async fn xbrl_without_a_taxonomy_still_returns_facts_and_says_so_when_given_one() {
    let client = client().await;
    let without = parse_ok(&client, XBRL, options()).await;
    assert_eq!(facts(&without).len(), 4);
    assert!(!warned(&without, pb::WarningCode::TaxonomyIgnored));

    let with = parse_ok(
        &client,
        XBRL,
        pb::ParseOptions {
            taxonomy: b"PK\x03\x04 not really a taxonomy package".to_vec(),
            ..options()
        },
    )
    .await;
    assert_eq!(facts(&with).len(), 4, "a taxonomy never costs facts");
    assert!(
        warned(&with, pb::WarningCode::TaxonomyIgnored),
        "v1 must admit it ignored the taxonomy rather than imply it used it"
    );
    assert!(
        facts(&with).iter().all(|f| f.label == f.concept_local_name),
        "labels stay local names"
    );
}

#[tokio::test]
async fn xbrl_footnotes_are_content_and_reach_the_wire_attached_to_their_fact() {
    let client = client().await;
    let events = parse_ok(&client, XBRL, options()).await;
    let notes = common::xbrl_notes(&events);
    assert_eq!(notes.len(), 1, "the footnote linkbase used to be consumed");
    let note = notes[0];
    assert_eq!(note.kind, pb::XbrlNoteKind::Footnote as i32);
    assert_eq!(note.text, "Includes restricted cash of 12 million.");
    assert_eq!(note.language.as_deref(), Some("en"));
    assert_eq!(
        note.role.as_deref(),
        Some("http://www.xbrl.org/2003/role/footnote")
    );
    assert_eq!(
        note.targets,
        ["#f-assets"],
        "the arc resolves the locator to the fact the footnote annotates"
    );
    assert_eq!(status(&events).counts.unwrap().xbrl_notes, 1);

    // The fact carries the anchor the note points at.
    let assets = facts(&events)[0];
    assert_eq!(assets.element_id.as_deref(), Some("f-assets"));
}

#[tokio::test]
async fn references_in_jats_metadata_are_kept_like_references_in_body_text() {
    // A reference is an event of its own, between the text on either side of
    // it. The metadata readers used to keep one only when it resolved and
    // drop it otherwise, so a name written with a DTD entity lost a letter
    // and nothing said so.
    let document = r#"<?xml version="1.0"?>
<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/"
         xmlns:xlink="http://www.w3.org/1999/xlink">
  <front><article-meta>
    <title-group><article-title>T</article-title></title-group>
    <permissions>
      <copyright-statement>&#169; 2026 Garc&iacute;a &amp; Sons</copyright-statement>
      <license xlink:href="https://creativecommons.org/licenses/by/4.0/">
        <license-p>Free to read &amp; share.</license-p>
      </license>
    </permissions>
  </article-meta></front>
  <body><sec><title>S</title><p>x</p></sec></body>
</article>"#;
    let client = client().await;
    let events = parse_ok(&client, document, with_metadata()).await;
    let items = common::meta_items(&events);
    let license = items
        .iter()
        .find_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::License(license)) => Some(license),
            _ => None,
        })
        .expect("the permissions block");
    assert_eq!(
        license.copyright_statement.as_deref(),
        Some("\u{a9} 2026 Garc&iacute;a & Sons"),
        "what the specification resolves is resolved; a DTD entity stays as written"
    );
    assert_eq!(license.statement.as_deref(), Some("Free to read & share."));
    assert!(
        warned(&events, pb::WarningCode::UnexpandedEntity),
        "a reference kept verbatim is reported, as it is in body text"
    );
}

#[tokio::test]
async fn references_in_an_xbrl_footnote_are_kept() {
    let instance = XBRL.replace(
        "Includes restricted cash of 12 million.",
        "Cash &amp; equivalents of &euro;12 million.",
    );
    assert_ne!(instance, XBRL, "the fixture still holds the footnote");
    let client = client().await;
    let events = parse_ok(&client, &instance, options()).await;
    let notes = common::xbrl_notes(&events);
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].text, "Cash & equivalents of &euro;12 million.");
    assert!(warned(&events, pb::WarningCode::UnexpandedEntity));
}

#[tokio::test]
async fn xbrl_records_the_schema_reference_without_fetching_it() {
    let client = client().await;
    let events = parse_ok(&client, XBRL, options()).await;
    assert!(warned(&events, pb::WarningCode::ExternalIdIgnored));
}

// ---------------------------------------------------------------- DocLang

#[tokio::test]
async fn doclang_decodes_both_element_named_and_label_attributed_items() {
    let client = client().await;
    let events = parse_ok(&client, DOCLANG, options()).await;

    assert_eq!(info(&events).dialect, pb::XmlDialect::Doclang as i32);
    assert_eq!(
        texts(&items_labelled(&events, pb::XmlItemLabel::Title)),
        ["Quarterly Operations Review"]
    );
    let headers: Vec<(String, Option<u32>)> =
        items_labelled(&events, pb::XmlItemLabel::SectionHeader)
            .iter()
            .map(|i| (i.text.clone(), i.level))
            .collect();
    assert_eq!(
        headers,
        [
            ("Summary".to_owned(), Some(1)),
            // No level attribute here, so nesting supplies it.
            ("Outlook".to_owned(), Some(2)),
        ]
    );
    let list = items_labelled(&events, pb::XmlItemLabel::ListItem);
    assert_eq!(
        list.iter().map(|i| i.ordinal).collect::<Vec<_>>(),
        [Some(1), Some(2)]
    );
    assert_eq!(
        texts(&items_labelled(&events, pb::XmlItemLabel::Footnote)),
        ["Figures are unaudited."],
        "the generic `item` form is decoded from its label attribute"
    );
    // `metadata` is skipped, so its text never reaches the stream.
    assert!(
        !text_items(&events)
            .iter()
            .any(|i| i.text.contains("quarterly.pdf")),
        "skipped subtrees produce nothing"
    );
}

#[tokio::test]
async fn doclang_tables_use_the_cals_style_row_and_cell_names() {
    let client = client().await;
    let events = parse_ok(&client, DOCLANG, options()).await;
    let rows = table_rows(&events);
    assert_eq!(rows.len(), 3);
    assert_eq!(
        rows[0]
            .cells
            .iter()
            .map(|c| c.text.clone())
            .collect::<Vec<_>>(),
        ["Region", "Delta"]
    );
    let starts: Vec<&pb::TableStart> = events
        .iter()
        .filter_map(|e| match e.event.as_ref() {
            Some(pb::parse_xml_response::Event::TableStart(s)) => Some(s),
            _ => None,
        })
        .collect();
    assert_eq!(starts[0].caption.as_deref(), Some("Regional throughput."));
}

// ---------------------------------------------------------------- islands

#[tokio::test]
async fn xhtml_is_flattened_by_default_and_handed_off_on_request() {
    let client = client().await;

    let flattened = parse_ok(&client, JATS_WITH_ISLAND, options()).await;
    assert!(islands(&flattened).is_empty(), "islands are opt-in");

    let events = parse_ok(
        &client,
        JATS_WITH_ISLAND,
        pb::ParseOptions {
            emit_html_islands: true,
            ..options()
        },
    )
    .await;
    let islands = islands(&events);
    assert_eq!(islands.len(), 1);
    let island = islands[0];
    assert_eq!(island.namespace, "http://www.w3.org/1999/xhtml");
    assert_eq!(island.element_id.as_deref(), Some("widget"));
    let html = String::from_utf8(island.html.clone()).expect("islands are UTF-8");
    assert!(html.starts_with("<xhtml:div"), "{html}");
    assert!(html.contains("<xhtml:em>HTML</xhtml:em>"), "{html}");
    // The character data, whitespace collapsed and entities decoded. The
    // space after `HTML` is the tradeoff stated in the field's comment: this
    // parser does not know which XHTML elements are inline, so it separates
    // at every boundary rather than risk joining two words into one that
    // does not exist. A no-break space collapses like any other, which is
    // what `collapse` does for every item in this collector.
    assert_eq!(
        island.text,
        "Rendu par le collecteur HTML . Fin de l\u{2019}encart : \u{3bb}."
    );
    assert!(html.ends_with("</xhtml:div>"), "{html}");
    assert_eq!(island.source.as_ref().unwrap().collector, "xml");

    // The island replaces the flattening; the paragraphs around it are
    // untouched.
    let paragraphs = texts(&items_labelled(&events, pb::XmlItemLabel::Paragraph));
    assert_eq!(
        paragraphs,
        ["Text before the island.", "Text after the island."]
    );
}

// ----------------------------------------------------------- service info

#[tokio::test]
async fn service_info_reports_the_policy_that_is_compiled_in() {
    let mut client = client().await;
    let info = client
        .get_service_info(pb::GetServiceInfoRequest {})
        .await
        .expect("service info")
        .into_inner();
    assert_eq!(info.service, "grpc-xml");
    assert_eq!(info.version, env!("CARGO_PKG_VERSION"));
    assert!(info.parser.starts_with("quick-xml"));
    assert_eq!(
        info.dialects,
        [
            pb::XmlDialect::Jats as i32,
            pb::XmlDialect::Uspto as i32,
            pb::XmlDialect::Xbrl as i32,
            pb::XmlDialect::Doclang as i32,
            pb::XmlDialect::Dclx as i32,
            pb::XmlDialect::MetsGbs as i32,
            pb::XmlDialect::Generic as i32,
        ]
    );
    assert!(info.entity_expansion_disabled);
    assert!(info.default_max_document_mib > 0);
    assert!(info.ceiling_max_document_mib >= info.default_max_document_mib);
    assert!(info.max_concurrent_parses > 0);
    assert_eq!(info.max_chunk_bytes, 1024 * 1024);
    assert_eq!(info.event_queue_bytes, 4 * 1024 * 1024);
    let ui = info.ui.expect("ui advertisement");
    assert_eq!(ui.title, "XML");
    assert_eq!(ui.path, "/ui/xml");
    assert_eq!(
        ui.description,
        "Declarative XML to the gRParse Document data plane"
    );
}

#[tokio::test]
async fn a_table_cell_keeps_the_markup_inside_it_as_runs() {
    let client = client().await;
    let events = parse_ok(&client, JATS_CALS_TABLE, with_spans()).await;
    let rows = table_rows(&events);
    assert_eq!(rows.len(), 3, "one header row and two body rows");

    // The emphasized run covers the Greek word and nothing around it. The
    // range counts code points, so slicing by them is the only way this
    // assertion holds for a cell whose text is not ASCII.
    let emphasized = &rows[1].cells[0];
    assert_eq!(emphasized.text, "Für λόγος gemessen");
    assert_eq!(emphasized.spans.len(), 1, "{:?}", emphasized.spans);
    let run = &emphasized.spans[0];
    assert_eq!(run_of(&emphasized.text, run), "λόγος");
    assert_eq!(run.styles, [pb::SpanStyle::Italic as i32]);
    assert_eq!(run.element_name, "italic");
    let range = run.range.as_ref().expect("a run states its range");
    assert!(
        emphasized.text.len() > range.end as usize,
        "the byte length exceeds the code point one, so the two cannot be confused"
    );

    // A cross-reference inside a cell is the same reference graph a
    // paragraph's is: the key survives, and so does what it points at.
    let citing = &rows[2].cells[0];
    assert_eq!(citing.text, "Wie Rivera für μ zeigt");
    assert_eq!(citing.spans.len(), 1);
    assert_eq!(run_of(&citing.text, &citing.spans[0]), "Rivera");
    assert_eq!(citing.spans[0].references, ["b1"]);
    assert_eq!(
        citing.spans[0].reference_kind,
        pb::ReferenceKind::Citation as i32
    );

    // A cell with no markup says nothing extra about itself.
    assert!(
        rows[1].cells[1].spans.is_empty(),
        "{:?}",
        rows[1].cells[1].spans
    );
}

#[tokio::test]
async fn clearing_the_span_switch_leaves_a_cell_flat() {
    let client = client().await;
    let events = parse_ok(&client, JATS_CALS_TABLE, options()).await;
    let rows = table_rows(&events);
    assert_eq!(rows[1].cells[0].text, "Für λόγος gemessen");
    for row in &rows {
        for cell in &row.cells {
            assert!(cell.spans.is_empty(), "spans are gated by the option");
        }
    }
}

#[tokio::test]
async fn a_cals_colspec_reaches_the_closing_event_with_the_cell_alignments() {
    let client = client().await;
    let events = parse_ok(&client, JATS_CALS_TABLE, options()).await;
    let ends = table_ends(&events);
    assert_eq!(ends.len(), 1);
    let columns = &ends[0].columns;
    assert_eq!(columns.len(), 2, "one entry per declared column");
    assert_eq!(columns[0].name, "dialekt");
    assert_eq!(columns[0].width, "2*", "a proportional width is verbatim");
    assert_eq!(columns[0].align, pb::Alignment::Left as i32);
    assert_eq!(
        columns[0].valign,
        pb::VerticalAlignment::Unspecified as i32,
        "the source declared no vertical alignment for this column"
    );
    assert_eq!(columns[1].name, "wert");
    assert_eq!(columns[1].align, pb::Alignment::Right as i32);
    assert_eq!(columns[1].valign, pb::VerticalAlignment::Bottom as i32);

    // A cell states its own alignment, which overrides the column's.
    let rows = table_rows(&events);
    assert_eq!(rows[1].cells[0].align, pb::Alignment::Center as i32);
    assert_eq!(rows[2].cells[1].valign, pb::VerticalAlignment::Top as i32);
    assert_eq!(
        rows[1].cells[1].align,
        pb::Alignment::Unspecified as i32,
        "a cell that declares nothing declares nothing"
    );
}

#[tokio::test]
async fn an_item_names_the_element_and_the_bytes_it_was_read_from() {
    let client = client().await;
    let events = parse_ok(&client, JATS, options()).await;
    let title = items_labelled(&events, pb::XmlItemLabel::Title)
        .first()
        .copied()
        .expect("the article title");
    assert_eq!(title.element_name, "article-title");
    assert_eq!(
        title.namespace, "http://jats.nlm.nih.gov/ns/archiving/1.3/",
        "the resolved namespace, not the prefix the document happened to bind"
    );
    let start = usize::try_from(title.byte_start.expect("a byte range")).expect("fits in memory");
    let end = usize::try_from(title.byte_end.expect("a byte range")).expect("fits in memory");
    assert_eq!(
        &JATS[start..end],
        "<article-title>Streaming XML Without a DOM</article-title>",
        "the range is the element, start tag through end tag"
    );
    assert!(!title.from_cdata);

    // A picture's text is an attribute value, so the element is named and no
    // byte range is claimed for a run of bytes the text is not in.
    let picture = items_labelled(&events, pb::XmlItemLabel::Picture)
        .first()
        .copied()
        .expect("the figure");
    assert_eq!(picture.element_name, "graphic");
    assert_eq!(picture.byte_start, None);
    assert_eq!(picture.byte_end, None);
}

#[tokio::test]
async fn a_cdata_section_is_marked_and_a_foreign_namespace_is_named() {
    let source = r#"<?xml version="1.0"?>
<doclang xmlns="http://docling-project.org/ns/doclang/v1"
         xmlns:mml="http://www.w3.org/1998/Math/MathML">
  <paragraph><![CDATA[if a < b && b > c then « oui »]]></paragraph>
  <mml:formula>α + β</mml:formula>
</doclang>
"#;
    let client = client().await;
    let events = parse_ok(&client, source, options()).await;

    let paragraph = items_labelled(&events, pb::XmlItemLabel::Paragraph)
        .first()
        .copied()
        .expect("the paragraph");
    assert_eq!(paragraph.text, "if a < b && b > c then « oui »");
    assert!(
        paragraph.from_cdata,
        "the source declared the text exempt from markup"
    );

    let formula = items_labelled(&events, pb::XmlItemLabel::Formula)
        .first()
        .copied()
        .expect("the formula");
    assert_eq!(formula.text, "α + β");
    assert_eq!(formula.element_name, "mml:formula");
    assert_eq!(formula.namespace, "http://www.w3.org/1998/Math/MathML");
    assert!(!formula.from_cdata);
}

#[tokio::test]
async fn a_processing_instruction_is_warned_about_rather_than_dropped_in_silence() {
    let source = r#"<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="render.xsl"?>
<doclang xmlns="http://docling-project.org/ns/doclang/v1">
  <?acme-renderer page-break?>
  <paragraph>Text the instruction sits beside.</paragraph>
  <?acme-renderer page-break?>
</doclang>
"#;
    let client = client().await;
    let events = parse_ok(&client, source, options()).await;
    // The instruction is not acted on and the text around it is untouched.
    assert_eq!(
        texts(&items_labelled(&events, pb::XmlItemLabel::Paragraph)),
        ["Text the instruction sits beside."]
    );

    let warnings: Vec<&pb::ParseWarning> = status(&events)
        .warnings
        .iter()
        .filter(|w| w.message.contains("processing instruction"))
        .collect();
    assert_eq!(
        warnings.len(),
        2,
        "one warning kind per target, not one per occurrence: {warnings:?}"
    );
    let stylesheet = warnings
        .iter()
        .find(|w| w.message.contains("xml-stylesheet"))
        .expect("the prolog instruction is warned about too");
    assert_eq!(stylesheet.code, pb::WarningCode::UnmappedElement as i32);
    assert_eq!(stylesheet.count, 1);
    let renderer = warnings
        .iter()
        .find(|w| w.message.contains("acme-renderer"))
        .expect("the body instructions are warned about");
    assert_eq!(renderer.count, 2, "aggregated per (code, message)");
}

#[tokio::test]
async fn a_comment_stays_silent_because_it_is_a_note_to_an_author() {
    let source = r#"<?xml version="1.0"?>
<doclang xmlns="http://docling-project.org/ns/doclang/v1">
  <!-- reviewed 2026-08-25 -->
  <paragraph>Body text.</paragraph>
</doclang>
"#;
    let client = client().await;
    let events = parse_ok(&client, source, options()).await;
    assert!(
        !status(&events)
            .warnings
            .iter()
            .any(|w| w.message.contains("processing instruction")),
        "a comment is not a processing instruction"
    );
}

#[tokio::test]
async fn a_list_item_reports_the_depth_and_the_kind_of_the_list_it_is_in() {
    let client = client().await;
    let events = parse_ok(&client, DOCLANG_NESTED_LISTS, options()).await;
    let items: Vec<(String, Option<u32>, bool)> =
        items_labelled(&events, pb::XmlItemLabel::ListItem)
            .iter()
            .map(|i| (i.text.clone(), i.list_depth, i.enumerated))
            .collect();
    assert_eq!(
        items,
        [
            ("Erste Stufe".to_owned(), Some(1), true),
            ("Zweite Stufe".to_owned(), Some(1), true),
            // The inner list is a container of its own, so its items are one
            // level deeper, and it inherits nothing about being ordered.
            ("Untereintrag α".to_owned(), Some(2), false),
            ("Untereintrag β".to_owned(), Some(2), false),
            ("Dritte Stufe".to_owned(), Some(1), true),
            ("Ein zweiter Lauf".to_owned(), Some(1), false),
        ]
    );
}

#[tokio::test]
async fn a_paragraph_is_never_in_a_list_even_when_one_is_open() {
    let client = client().await;
    let events = parse_ok(&client, DOCLANG_NESTED_LISTS, options()).await;
    for item in items_labelled(&events, pb::XmlItemLabel::Paragraph) {
        assert_eq!(item.list_depth, None, "{}", item.text);
        assert!(!item.enumerated, "{}", item.text);
    }
}

#[tokio::test]
async fn a_jats_list_declares_its_own_kind_rather_than_leaving_it_to_the_items() {
    let source = r#"<?xml version="1.0"?>
<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/">
  <front><article-meta><title-group><article-title>Listen</article-title></title-group></article-meta></front>
  <body><sec id="s1"><title>Schritte</title>
    <list list-type="order-alpha-lower">
      <list-item>Erster Schritt</list-item>
    </list>
    <list list-type="bullet">
      <list-item>Ein Punkt</list-item>
    </list>
  </sec></body>
</article>
"#;
    let client = client().await;
    let events = parse_ok(&client, source, options()).await;
    let items = items_labelled(&events, pb::XmlItemLabel::ListItem);
    assert_eq!(
        items
            .iter()
            .map(|i| (i.text.clone(), i.enumerated))
            .collect::<Vec<_>>(),
        [
            // No item here carries an ordinal, so before the list said so
            // there was nothing to read the kind off at all.
            ("Erster Schritt".to_owned(), true),
            ("Ein Punkt".to_owned(), false),
        ]
    );
    assert!(items.iter().all(|i| i.ordinal.is_none()));
}

/// An extended link has a cap on the elements read from it. Past the cap the
/// notes and arcs used to vanish with a clean trailer; the trailer now says
/// how many elements were not read.
#[tokio::test]
async fn an_xbrl_footnote_link_past_its_cap_says_how_much_it_did_not_read() {
    use std::fmt::Write as _;

    const NOTES: usize = 2000;
    let mut link = String::new();
    for n in 0..NOTES {
        // Three elements per note: a locator, an arc and the footnote.
        write!(
            link,
            "    <link:loc xlink:type=\"locator\" xlink:href=\"#f-{n}\" xlink:label=\"fact-{n}\"/>\n\
             <link:footnoteArc xlink:type=\"arc\" xlink:from=\"fact-{n}\" xlink:to=\"fn-{n}\"/>\n\
             <link:footnote xlink:type=\"resource\" xlink:label=\"fn-{n}\" xml:lang=\"en\">Note {n}.</link:footnote>\n"
        )
        .expect("writing to a String cannot fail");
    }
    let start = common::XBRL
        .find("  <link:footnoteLink")
        .expect("the fixture has a footnote link");
    let end = common::XBRL
        .find("  </link:footnoteLink>")
        .expect("and its end");
    let body_start = common::XBRL[start..].find('\n').expect("one line") + start + 1;
    let document = format!(
        "{}{}{}",
        &common::XBRL[..body_start],
        link,
        &common::XBRL[end..]
    );

    let client = client().await;
    let events = parse_ok(&client, &document, options()).await;
    let read = common::xbrl_notes(&events).len();
    assert!(
        read < NOTES,
        "the cap is below {NOTES} notes, so this exercises it"
    );
    let limit: Vec<&pb::ParseWarning> = status(&events)
        .warnings
        .iter()
        .filter(|warning| warning.code == pb::WarningCode::LimitReached as i32)
        .collect();
    assert_eq!(limit.len(), 1, "{:?}", status(&events).warnings);
    // The cap is 4096 elements: every element past it is counted, and no
    // more.
    assert_eq!(limit[0].count, (3 * NOTES - 4096) as u64);
    assert!(limit[0].message.contains("4096"), "{}", limit[0].message);
}

#[tokio::test]
async fn every_award_licence_paragraph_and_statement_word_is_kept() {
    // An award group naming two funders and two awards, a funding statement
    // whose prose wraps a marked-up institution, and a licence of two
    // paragraphs with inline markup. The decoders kept the first award and
    // the first paragraph, dropped a statement's prose whenever it had a
    // child element, and lost the text inside inline markup.
    let document = r#"<?xml version="1.0"?>
<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/"
         xmlns:xlink="http://www.w3.org/1999/xlink">
  <front><article-meta>
    <title-group><article-title>T</article-title></title-group>
    <permissions>
      <license xlink:href="https://creativecommons.org/licenses/by/4.0/">
        <license-p>Distributed under <ext-link>CC BY 4.0</ext-link>.</license-p>
        <license-p>Second paragraph.</license-p>
      </license>
    </permissions>
    <funding-group>
      <award-group>
        <funding-source><institution>National Science Foundation</institution></funding-source>
        <funding-source><institution>Wellcome Trust</institution></funding-source>
        <award-id>NSF-1</award-id>
        <award-id>WT-2</award-id>
      </award-group>
      <funding-statement>Supported by <institution>NIH</institution> grant R01-77.</funding-statement>
    </funding-group>
  </article-meta></front>
  <body><sec><title>S</title><p>x</p></sec></body>
</article>"#;
    let client = client().await;
    let events = parse_ok(&client, document, with_metadata()).await;
    let items = common::meta_items(&events);

    let license = items
        .iter()
        .find_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::License(license)) => Some(license),
            _ => None,
        })
        .expect("the permissions block");
    assert_eq!(
        license.paragraphs,
        ["Distributed under CC BY 4.0.", "Second paragraph."],
        "every paragraph, with the text inside its inline markup"
    );
    assert_eq!(
        license.statement.as_deref(),
        Some("Distributed under CC BY 4.0.\n\nSecond paragraph.")
    );

    let funding: Vec<&pb::MetaFunding> = items
        .iter()
        .filter_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::Funding(funding)) => Some(funding),
            _ => None,
        })
        .collect();
    assert_eq!(funding.len(), 2, "{funding:?}");
    assert_eq!(
        funding[0].funders,
        ["National Science Foundation", "Wellcome Trust"]
    );
    assert_eq!(funding[0].award_ids, ["NSF-1", "WT-2"]);
    assert_eq!(funding[1].funders, ["NIH"]);
    assert_eq!(
        funding[1].statement.as_deref(),
        Some("Supported by NIH grant R01-77."),
        "a statement with a marked-up funder keeps its prose"
    );
}

/// The `WARNING_CODE_LIMIT_REACHED` entries of a parse's trailer.
fn limits(events: &[pb::ParseXmlResponse]) -> Vec<&pb::ParseWarning> {
    status(events)
        .warnings
        .iter()
        .filter(|warning| warning.code == pb::WarningCode::LimitReached as i32)
        .collect()
}

#[tokio::test]
async fn warnings_past_the_kinds_cap_are_counted_not_discarded() {
    // Seventy processing instructions, each with its own target, mint
    // seventy distinct warnings. The trailer keeps 64 kinds; the ones past
    // that used to vanish, so the trailer under-reported exactly when a
    // document was worst.
    use std::fmt::Write as _;
    let mut pis = String::new();
    for n in 0..70 {
        write!(pis, "<?target{n} x?>").expect("a String takes any write");
    }
    let document = format!(
        r#"<?xml version="1.0"?>
<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/">
  <front><article-meta><title-group><article-title>T</article-title></title-group></article-meta></front>
  <body><sec><title>S</title><p>x</p>{pis}</sec></body>
</article>"#
    );
    let client = client().await;
    let events = parse_ok(&client, &document, options()).await;
    let warnings = &status(&events).warnings;
    assert!(
        warnings.len() <= 64,
        "the cap still holds: {}",
        warnings.len()
    );
    let total: u64 = warnings
        .iter()
        .filter(|w| w.code == pb::WarningCode::UnmappedElement as i32)
        .map(|w| w.count)
        .sum();
    let overflow = limits(&events);
    assert_eq!(overflow.len(), 1, "{warnings:?}");
    assert_eq!(
        total + overflow[0].count,
        70,
        "every warning is counted, listed or not"
    );
}

#[tokio::test]
async fn a_paragraph_past_the_inline_span_cap_says_so() {
    use std::fmt::Write as _;
    let mut runs = String::new();
    for n in 0..600 {
        write!(runs, "<bold>w{n}</bold> ").expect("a String takes any write");
    }
    let document = format!(
        r#"<?xml version="1.0"?>
<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/">
  <front><article-meta><title-group><article-title>T</article-title></title-group></article-meta></front>
  <body><sec><title>S</title><p>{runs}</p></sec></body>
</article>"#
    );
    let client = client().await;
    let events = parse_ok(&client, &document, with_spans()).await;
    let paragraph = text_items(&events)
        .into_iter()
        .find(|item| item.text.starts_with("w0 "))
        .expect("the paragraph");
    assert_eq!(paragraph.spans.len(), 512);
    assert!(paragraph.text.ends_with("w599"), "the text is all there");
    let limit = limits(&events);
    assert_eq!(limit.len(), 1, "{:?}", status(&events).warnings);
    assert_eq!(limit[0].count, 600 - 512, "one per run not recorded");
    assert!(limit[0].message.contains("512"), "{}", limit[0].message);
}

#[tokio::test]
async fn a_metadata_record_past_its_element_cap_keeps_its_own_text_and_says_so() {
    // A copyright statement holding 300 inline elements. The 257th start
    // was not recorded but its end tag still closed a recorded element: the
    // statement closed early, its own words after that point fell out of
    // it, and nothing said so.
    let marks: String = (0..300).map(|_| "<italic>a</italic>").collect();
    let document = format!(
        r#"<?xml version="1.0"?>
<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/">
  <front><article-meta>
    <title-group><article-title>T</article-title></title-group>
    <permissions>
      <copyright-statement>Owned {marks} by the tail</copyright-statement>
    </permissions>
  </article-meta></front>
  <body><sec><title>S</title><p>x</p></sec></body>
</article>"#
    );
    let client = client().await;
    let events = parse_ok(&client, &document, with_metadata()).await;
    let license = common::meta_items(&events)
        .iter()
        .find_map(|i| match i.value.as_ref() {
            Some(pb::meta_item::Value::License(license)) => Some(license.clone()),
            _ => None,
        })
        .expect("the permissions block");
    let statement = license.copyright_statement.expect("the statement");
    assert!(statement.starts_with("Owned"), "{statement}");
    assert!(statement.ends_with("by the tail"), "{statement}");
    let limit = limits(&events);
    assert_eq!(limit.len(), 1, "{:?}", status(&events).warnings);
    assert!(limit[0].message.contains("256"), "{}", limit[0].message);
}

#[tokio::test]
async fn cells_with_no_row_around_them_keep_their_text() {
    // Loosely authored fragments put cells straight under the table or its
    // body. Each such cell closed with no row to join and its text was
    // dropped without a word.
    let document = r#"<?xml version="1.0"?>
<article xmlns="http://jats.nlm.nih.gov/ns/archiving/1.3/">
  <front><article-meta><title-group><article-title>T</article-title></title-group></article-meta></front>
  <body><sec><title>S</title>
    <table-wrap><table>
      <tbody>
        <td>loose a</td><td>loose b</td>
        <tr><td>row c</td><td>row d</td></tr>
        <td>tail e</td>
      </tbody>
    </table></table-wrap>
  </sec></body>
</article>"#;
    let client = client().await;
    let events = parse_ok(&client, document, options()).await;
    let rows: Vec<Vec<&str>> = table_rows(&events)
        .iter()
        .map(|row| row.cells.iter().map(|c| c.text.as_str()).collect())
        .collect();
    assert_eq!(
        rows,
        [
            vec!["loose a", "loose b"],
            vec!["row c", "row d"],
            vec!["tail e"]
        ]
    );
    let row_indexes: Vec<u32> = table_rows(&events).iter().map(|r| r.row_index).collect();
    assert_eq!(row_indexes, [0, 1, 2]);
    assert_eq!(table_ends(&events)[0].row_count, 3);
}
