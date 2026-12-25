// SPDX-License-Identifier: Apache-2.0

//! Where a `DocLang` item sits: the pages, the boxes, and the coordinates
//! both are counted in, on the wire and in the Document.

mod common;

use std::fmt::Write as _;
use std::io::Write as _;

use common::{client, options, parse_bytes_ok, parse_ok, status, text_items, warned};
use grpc_xml::document::v1 as doc;
use grpc_xml::document_fold::integrity_errors;
use grpc_xml::proto::v1 as pb;
use grpc_xml::proto::v1::xml_parse_service_client::XmlParseServiceClient;
use pb::parse_xml_response::Event;
use tonic::transport::Channel;

type Corners = (f64, f64, f64, f64);

fn with_document() -> pb::ParseOptions {
    pb::ParseOptions {
        emit_document: true,
        ..options()
    }
}

fn doclang(body: &str) -> String {
    format!("<doclang version=\"0.7\">{body}</doclang>")
}

/// The head of an item: its four locations.
fn at(corners: [u32; 4]) -> String {
    corners.iter().fold(String::new(), |mut head, value| {
        let _ = write!(head, "<location value=\"{value}\"/>");
        head
    })
}

fn corners(bbox: Option<&pb::BoundingBox>) -> Option<Corners> {
    bbox.map(|b| (b.left, b.top, b.right, b.bottom))
}

/// Text, page and box of every item, in order.
fn placed(events: &[pb::ParseXmlResponse]) -> Vec<(&str, Option<u32>, Option<Corners>)> {
    text_items(events)
        .into_iter()
        .map(|item| {
            (
                item.text.as_str(),
                item.page_no,
                corners(item.bbox.as_ref()),
            )
        })
        .collect()
}

/// Number, extent and unit of every page announced, in order.
fn pages(events: &[pb::ParseXmlResponse]) -> Vec<(u32, Option<f64>, Option<f64>, &str)> {
    events
        .iter()
        .filter_map(|event| match event.event.as_ref() {
            Some(Event::Page(page)) => {
                Some((page.page_no, page.width, page.height, page.unit.as_str()))
            }
            _ => None,
        })
        .collect()
}

fn grid(page_no: u32) -> (u32, Option<f64>, Option<f64>, &'static str) {
    (page_no, Some(512.0), Some(512.0), "grid")
}

fn document(events: &[pb::ParseXmlResponse]) -> &doc::Document {
    let document = events
        .iter()
        .find_map(|event| match event.event.as_ref() {
            Some(Event::Document(document)) => Some(document),
            _ => None,
        })
        .expect("emit_document produces a Document event");
    let errors = integrity_errors(document);
    assert!(errors.is_empty(), "integrity: {errors:?}");
    document
}

fn prov_of(item: &doc::BaseTextItem) -> &[doc::ProvenanceItem] {
    use doc::base_text_item::Item;
    match item.item.as_ref().expect("variant") {
        Item::Text(item) => &item.base.as_ref().expect("base").prov,
        Item::SectionHeader(item) => &item.base.as_ref().expect("base").prov,
        other => panic!("not a text: {other:?}"),
    }
}

fn prov_corners(prov: &doc::ProvenanceItem) -> Option<Corners> {
    prov.bbox.as_ref().map(|b| (b.l, b.t, b.r, b.b))
}

fn png(width: u32, height: u32) -> Vec<u8> {
    let mut out = Vec::from(b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR".as_slice());
    out.extend_from_slice(&width.to_be_bytes());
    out.extend_from_slice(&height.to_be_bytes());
    out.extend_from_slice(&[8, 2, 0, 0, 0]);
    out
}

fn dclx(xml: &str, images: &[(&str, &[u8])]) -> Vec<u8> {
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, bytes) in [("document.xml", xml.as_bytes())]
        .iter()
        .chain(images.iter())
    {
        writer
            .start_file(*name, zip::write::SimpleFileOptions::default())
            .expect("start zip member");
        writer.write_all(bytes).expect("write zip member");
    }
    writer.finish().expect("finish zip").into_inner()
}

#[tokio::test]
async fn items_keep_their_page_and_their_box() {
    let client = client().await;
    let events = parse_ok(
        &client,
        &doclang(&format!(
            "<heading level=\"1\">{}Title</heading><text>{}One <bold>two</bold></text>\
             <page_break/><footnote>{}Note</footnote><text>No box</text>",
            at([10, 20, 30, 40]),
            at([87, 417, 387, 426]),
            at([1, 2, 3, 4]),
        )),
        with_document(),
    )
    .await;
    assert_eq!(pages(&events), [grid(1), grid(2)]);
    assert_eq!(status(&events).counts.expect("counts").pages, 2);
    assert_eq!(
        placed(&events),
        [
            ("Title", Some(1), Some((10.0, 20.0, 30.0, 40.0))),
            ("One two", Some(1), Some((87.0, 417.0, 387.0, 426.0))),
            ("Note", Some(2), Some((1.0, 2.0, 3.0, 4.0))),
            ("No box", Some(2), None),
        ]
    );
    // A page comes before the first item on it.
    let order: Vec<&str> = events
        .iter()
        .filter_map(|event| match event.event.as_ref()? {
            Event::Page(_) => Some("page"),
            Event::TextItem(_) => Some("item"),
            _ => None,
        })
        .collect();
    assert_eq!(order, ["page", "item", "item", "page", "item", "item"]);

    let document = document(&events);
    assert_eq!(document.pages.len(), 2);
    assert_eq!(document.pages[&1].unit.as_deref(), Some("grid"));
    assert_eq!(
        document.pages[&1].size,
        Some(doc::Size {
            width: 512.0,
            height: 512.0
        })
    );
    let second = prov_of(&document.texts[1]);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].page_no, 1);
    assert_eq!(prov_corners(&second[0]), Some((87.0, 417.0, 387.0, 426.0)));
    assert_eq!(second[0].charspan, Some(doc::IntSpan { start: 0, end: 7 }));
    // The box is added to what located the item before, not put in its place.
    let bytes = second[0].byte_range.expect("the element's own bytes");
    assert!(bytes.end > bytes.start);
    assert_eq!(prov_corners(&prov_of(&document.texts[3])[0]), None);
}

#[tokio::test]
async fn a_document_without_locations_or_breaks_claims_no_page() {
    let client = client().await;
    let events = parse_ok(
        &client,
        &doclang(
            "<head><default_resolution width=\"400\" height=\"800\"/></head>\
             <text>a</text><picture uri=\"x.png\"/><picture/>",
        ),
        with_document(),
    )
    .await;
    assert_eq!(pages(&events), []);
    assert_eq!(placed(&events), [("a", None, None), ("x.png", None, None)]);
    assert!(document(&events).pages.is_empty());
}

#[tokio::test]
async fn the_document_states_the_grid() {
    let client = client().await;
    let events = parse_ok(
        &client,
        &doclang(&format!(
            "<head><default_resolution width=\"400\" height=\"800\"/></head>\
             <text>{}a</text>\
             <text><location value=\"50\" resolution=\"100\"/>\
             <location value=\"50\" resolution=\"100\"/>\
             <location value=\"100\"/><location value=\"700\"/>b</text>",
            at([300, 600, 100, 500]),
        )),
        options(),
    )
    .await;
    assert_eq!(pages(&events), [(1, Some(400.0), Some(800.0), "grid")]);
    assert_eq!(
        placed(&events),
        [
            // Corners written the wrong way round still make a box.
            ("a", Some(1), Some((100.0, 500.0, 300.0, 600.0))),
            // A location on a grid of its own is counted on the page's.
            ("b", Some(1), Some((100.0, 400.0, 200.0, 700.0))),
        ]
    );
}

#[tokio::test]
async fn only_the_head_of_an_item_states_its_box() {
    let client = client().await;
    let box_of = at([1, 2, 3, 4]);
    let events = parse_ok(
        &client,
        &doclang(&format!(
            "<text>late {box_of}</text>\
             <text><inline>{box_of}</inline>nested</text>\
             <text>\n  <layer value=\"body\"/>\n  {box_of}\n  indented</text>\
             <group>{box_of}</group><text>after</text>",
        )),
        options(),
    )
    .await;
    assert_eq!(
        placed(&events),
        [
            ("late", None, None),
            ("nested", None, None),
            ("indented", Some(1), Some((1.0, 2.0, 3.0, 4.0))),
            ("after", Some(1), None),
        ]
    );
    assert!(!warned(&events, pb::WarningCode::MalformedValue));
}

#[tokio::test]
async fn locations_that_are_not_four_numbers_make_no_box_and_say_so() {
    let client = client().await;
    for head in [
        "<location value=\"1\"/><location value=\"2\"/><location value=\"3\"/>".to_owned(),
        format!("{}<location value=\"5\"/>", at([1, 2, 3, 4])),
        "<location value=\"1\"/><location value=\"x\"/>\
         <location value=\"3\"/><location value=\"4\"/>"
            .to_owned(),
        "<location/><location value=\"2\"/><location value=\"3\"/><location value=\"4\"/>"
            .to_owned(),
        "<location value=\"1\" resolution=\"0\"/><location value=\"2\"/>\
         <location value=\"3\"/><location value=\"4\"/>"
            .to_owned(),
    ] {
        for body in [
            format!("<text>{head}a</text>"),
            format!("<text>a</text><picture>{head}</picture>"),
        ] {
            let events = parse_ok(&client, &doclang(&body), options()).await;
            let items = placed(&events);
            assert_eq!(items.len(), 1, "{body}");
            assert_eq!(items[0].2, None, "{body}");
            assert!(warned(&events, pb::WarningCode::MalformedValue), "{body}");
        }
        // An item without a text is dropped, but not what is wrong with it.
        let body = format!("<text>{head}</text>");
        let events = parse_ok(&client, &doclang(&body), options()).await;
        assert!(placed(&events).is_empty(), "{body}");
        assert!(warned(&events, pb::WarningCode::MalformedValue), "{body}");
    }
    let events = parse_ok(
        &client,
        &doclang("<head><default_resolution width=\"0\" height=\"9\"/></head><page_break/>"),
        options(),
    )
    .await;
    // Each axis has a default of its own.
    let page = |page_no| (page_no, Some(512.0), Some(9.0), "grid");
    assert_eq!(pages(&events), [page(1), page(2)]);
    assert!(warned(&events, pb::WarningCode::MalformedValue));
}

#[tokio::test]
async fn an_axis_the_document_leaves_out_has_512_steps() {
    let client = client().await;
    let events = parse_ok(
        &client,
        &doclang(&format!(
            "<head><default_resolution width=\"1000\"/></head><text>{}a</text>",
            at([900, 20, 950, 40])
        )),
        options(),
    )
    .await;
    assert_eq!(pages(&events), [(1, Some(1000.0), Some(512.0), "grid")]);
    assert_eq!(
        placed(&events),
        [("a", Some(1), Some((900.0, 20.0, 950.0, 40.0)))]
    );
    assert!(!warned(&events, pb::WarningCode::MalformedValue));
}

#[tokio::test]
async fn eight_locations_make_the_box_around_them_wherever_they_lie() {
    let client = client().await;
    let points = [100, -20, 600, 30, 590, 80, 90, 25]
        .map(|value| format!("<location value=\"{value}\"/>"))
        .concat();
    let events = parse_ok(
        &client,
        &doclang(&format!("<text>{points}a</text>")),
        options(),
    )
    .await;
    assert_eq!(
        placed(&events),
        [("a", Some(1), Some((90.0, -20.0, 600.0, 80.0)))]
    );
    assert!(!warned(&events, pb::WarningCode::MalformedValue));
}

/// Every location asks whether text came before it. That must not read the
/// same blanks again each time.
#[tokio::test]
async fn blanks_before_many_locations_are_read_once() {
    let client = client().await;
    let blanks = " ".repeat(500_000);
    let locations = "<location value=\"1\"/>".repeat(50_000);
    for (xml, text) in [
        (format!("<text>{blanks}{locations}b</text>"), "b"),
        (format!("<text>a{blanks}{locations}b</text>"), "a b"),
        (
            format!("<text>a{blanks}<bold>{locations}</bold>b</text>"),
            "a b",
        ),
    ] {
        let start = std::time::Instant::now();
        let events = parse_ok(&client, &doclang(&xml), options()).await;
        // Once over is well under a second, once per location about 20 s.
        assert!(
            start.elapsed() < std::time::Duration::from_secs(8),
            "{:?}",
            start.elapsed()
        );
        assert_eq!(text_items(&events)[0].text, text);
        assert_eq!(text_items(&events)[0].bbox, None);
    }
}

#[tokio::test]
async fn a_page_break_that_holds_something_says_it_was_skipped() {
    let client = client().await;
    for (inside, skipped) in [
        ("", false),
        (" <!-- c --> ", false),
        ("words", true),
        ("<text>words</text>", true),
        ("&#65;", true),
        ("&#32;", false),
        ("&unknown;", true),
        ("<x/>", true),
        ("<![CDATA[words]]>", true),
    ] {
        let xml = doclang(&format!(
            "<text>a</text><page_break>{inside}</page_break><text>b</text>"
        ));
        let events = parse_ok(&client, &xml, options()).await;
        assert_eq!(
            placed(&events),
            [("a", None, None), ("b", Some(2), None)],
            "{inside}"
        );
        assert_eq!(
            warned(&events, pb::WarningCode::UnmappedElement),
            skipped,
            "{inside}"
        );
    }
}

/// The items of a body with one picture whose box is 5, 6, 7, 8, and the
/// picture in the document.
async fn picture_case(
    client: &XmlParseServiceClient<Channel>,
    body: &str,
    expected: &[(&str, Option<u32>, Option<Corners>)],
) {
    let events = parse_ok(client, &doclang(body), with_document()).await;
    assert_eq!(placed(&events), expected, "{body}");
    let indexes: Vec<u64> = text_items(&events).iter().map(|item| item.index).collect();
    assert_eq!(
        indexes,
        (0..indexes.len() as u64).collect::<Vec<_>>(),
        "{body}"
    );
    assert_eq!(
        status(&events).counts.expect("counts").text_items,
        expected.len() as u64,
        "{body}"
    );
    let picture = &document(&events).pictures[0];
    assert_eq!(picture.prov.len(), 1, "{body}");
    assert_eq!(
        prov_corners(&picture.prov[0]),
        Some((5.0, 6.0, 7.0, 8.0)),
        "{body}"
    );
    assert_eq!(
        picture.image.is_some(),
        body.contains("png") && !expected[0].0.is_empty(),
        "a picture that names no image claims none: {body}"
    );
}

#[tokio::test]
async fn a_picture_keeps_its_box_with_and_without_an_image() {
    let client = client().await;
    let head = at([5, 6, 7, 8]);
    let boxed = Some((5.0, 6.0, 7.0, 8.0));
    for (body, expected) in [
        (
            format!("<picture uri=\"a.png\">{head}</picture>"),
            vec![("a.png", Some(1), boxed)],
        ),
        (
            format!("<picture>{head}<src uri=\"a.png\"/></picture>"),
            vec![("a.png", Some(1), boxed)],
        ),
        // The box of a picture with two references is the first one's.
        (
            format!("<picture uri=\"a.png\">{head}<src uri=\"b.png\"/></picture>"),
            vec![("a.png", Some(1), boxed), ("b.png", Some(1), None)],
        ),
        // What an element may state before its locations.
        (
            format!(
                "<picture uri=\"a.png\"><label value=\"logo\"/><thread thread_id=\"1\"/>\
                 <xref thread_id=\"1\"/><href uri=\"x\"/><layer value=\"furniture\"/>{head}</picture>"
            ),
            vec![("a.png", Some(1), boxed)],
        ),
        // A picture in a picture, which goes out first because it ends first.
        (
            format!(
                "<picture>{head}<group><picture>{head}</picture></group>\
                 <picture>{head}<src uri=\"b.png\"/></picture></picture>"
            ),
            vec![
                ("", Some(1), boxed),
                ("b.png", Some(1), boxed),
                ("", Some(1), boxed),
            ],
        ),
        (
            format!(
                "<picture>{head}<picture>{}</picture><src uri=\"a.png\"/></picture>",
                at([5, 6, 7, 8])
            ),
            vec![("", Some(1), boxed), ("a.png", Some(1), boxed)],
        ),
        (
            format!("<picture>{head}</picture>"),
            vec![("", Some(1), boxed)],
        ),
    ] {
        picture_case(&client, &body, &expected).await;
    }
}

#[tokio::test]
async fn a_pictures_box_comes_from_its_own_head_only() {
    let client = client().await;
    let head = at([5, 6, 7, 8]);
    let boxed = Some((5.0, 6.0, 7.0, 8.0));
    for (body, expected) in [
        // Only the head of the picture itself counts, and once.
        (
            format!(
                "<picture>{head}<group>{}</group><src uri=\"a.png\"/>{}</picture>",
                at([9, 9, 9, 9]),
                at([9, 9, 9, 9])
            ),
            vec![("a.png", Some(1), boxed)],
        ),
        // Its head ends with the first other child.
        (
            format!(
                "<picture>{head}<caption>Fig. 1</caption>{}</picture>",
                at([9, 9, 9, 9])
            ),
            vec![("Fig. 1", Some(1), None), ("", Some(1), boxed)],
        ),
        // And with text, but not with what a part of its head holds.
        (
            format!("<picture>{head}words{}</picture>", at([300, 300, 400, 400])),
            vec![("", Some(1), boxed)],
        ),
        (
            format!(
                "<picture uri=\"a.png\">{head}&#65;{}</picture>",
                at([300, 300, 400, 400])
            ),
            vec![("a.png", Some(1), boxed)],
        ),
        // A blank is a blank, however it is written.
        (
            format!(
                "<picture>&#13;\n{}&#32;<src uri=\"a.png\"/></picture>",
                head.replace("/>", "/>&#xD;")
            ),
            vec![("a.png", Some(1), boxed)],
        ),
        (
            format!("<picture uri=\"a.png\"><layer>furniture<x/></layer>{head}</picture>"),
            vec![("a.png", Some(1), boxed)],
        ),
        // The caption has a box of its own, and comes before its picture's
        // reference as it does in the source.
        (
            format!(
                "<picture>{head}<caption>{}Fig. 1</caption><src uri=\"a.png\"/></picture>",
                at([1, 1, 2, 2])
            ),
            vec![
                ("Fig. 1", Some(1), Some((1.0, 1.0, 2.0, 2.0))),
                ("a.png", Some(1), boxed),
            ],
        ),
    ] {
        picture_case(&client, &body, &expected).await;
    }
}

/// `layer`, `href` and `xref` are empty elements. What one holds all the same
/// comes after the picture around it, whose head is over then.
#[tokio::test]
async fn an_item_inside_a_pictures_head_comes_after_the_picture() {
    let client = client().await;
    let head = at([5, 6, 7, 8]);
    let boxed = Some((5.0, 6.0, 7.0, 8.0));
    for (inside, items) in [
        ("<text>in</text>", vec!["in"]),
        ("<caption>in</caption>", vec!["in"]),
        ("<picture uri=\"b.png\"/>", vec!["b.png"]),
        (
            "<picture uri=\"b.png\"><xref><text>in</text></xref></picture>",
            vec!["b.png", "in"],
        ),
        ("<table><fcel/>cell<nl/></table>", vec![]),
        ("<page_break/>", vec![]),
    ] {
        for (before, after, expected) in [("", &*head, None), (&*head, "", boxed)] {
            let xml = doclang(&format!(
                "<picture uri=\"a.png\">{before}<layer>{inside}</layer>{after}</picture>"
            ));
            let events = parse_ok(&client, &xml, options()).await;
            let placed = placed(&events);
            let (reference, page, place) = placed[0];
            assert_eq!((reference, place), ("a.png", expected), "{xml}");
            // None where nothing before it said that there are pages.
            assert_eq!(page.unwrap_or(1), 1, "{xml}");
            let rest: Vec<&str> = placed[1..].iter().map(|item| item.0).collect();
            assert_eq!(rest, items, "{xml}");
            let indexes: Vec<u64> = text_items(&events).iter().map(|item| item.index).collect();
            assert!(indexes.is_sorted(), "{xml}: {indexes:?}");
            // Tables too: only the document's info and its page come before.
            let first = events
                .iter()
                .find(|event| !matches!(event.event, Some(Event::Info(_) | Event::Page(_))));
            assert!(
                matches!(
                    first.and_then(|e| e.event.as_ref()),
                    Some(Event::TextItem(_))
                ),
                "{xml}"
            );
        }
    }
    // Locations after the head are nobody's, a second reference's neither.
    let xml = doclang(&format!(
        "<picture uri=\"a.png\"><layer><text>in</text></layer>{head}<src uri=\"b.png\"/></picture>"
    ));
    let events = parse_ok(&client, &xml, options()).await;
    let places: Vec<_> = placed(&events)
        .iter()
        .map(|item| (item.0, item.2))
        .collect();
    assert_eq!(places, [("a.png", None), ("in", None), ("b.png", None)]);
}

#[tokio::test]
async fn a_caption_keeps_its_page_and_its_place_before_a_picture() {
    let client = client().await;
    let xml = doclang(
        "<group><caption>last</caption><page_break/></group>\
         <group><caption>first</caption><picture uri=\"a.png\"/></group>",
    );
    let expected = [
        ("last", Some(1), None),
        ("first", Some(2), None),
        ("a.png", Some(2), None),
    ];
    let events = parse_bytes_ok(&client, &dclx(&xml, &[]), options()).await;
    assert_eq!(placed(&events), expected);
    let events = parse_ok(&client, &xml, options()).await;
    assert_eq!(placed(&events), expected);
}

#[tokio::test]
async fn an_archive_with_page_images_states_boxes_in_pixels() {
    let client = client().await;
    let item = at([128, 256, 256, 512]);
    let xml = doclang(&format!(
        "<text>{item}one</text><page_break/><picture>{item}</picture>\
         <page_break/><text>{item}three</text>"
    ));
    let (first, second) = (png(1024, 2048), png(256, 512));
    let archive = dclx(&xml, &[("pages/1.png", &first), ("pages/2.png", &second)]);
    let events = parse_bytes_ok(&client, &archive, with_document()).await;
    assert_eq!(
        pages(&events),
        [
            (1, Some(1024.0), Some(2048.0), "px"),
            (2, Some(256.0), Some(512.0), "px"),
            // No image, so the grid is all there is.
            grid(3),
        ]
    );
    assert_eq!(
        placed(&events),
        [
            ("one", Some(1), Some((256.0, 1024.0, 512.0, 2048.0))),
            ("", Some(2), Some((64.0, 256.0, 128.0, 512.0))),
            ("three", Some(3), Some((128.0, 256.0, 256.0, 512.0))),
        ]
    );
    let document = document(&events);
    assert_eq!(document.pages.len(), 3);
    assert_eq!(
        prov_corners(&prov_of(&document.texts[0])[0]),
        Some((256.0, 1024.0, 512.0, 2048.0))
    );
    assert_eq!(
        prov_corners(&document.pictures[0].prov[0]),
        Some((64.0, 256.0, 128.0, 512.0))
    );

    // Without the Document the images stay packed, and both the page and
    // its boxes are in steps of the grid.
    let events = parse_bytes_ok(&client, &archive, options()).await;
    assert_eq!(pages(&events), [grid(1), grid(2), grid(3)]);
    assert_eq!(
        placed(&events)[0],
        ("one", Some(1), Some((128.0, 256.0, 256.0, 512.0)))
    );
}

#[tokio::test]
async fn an_archive_grid_is_read_before_its_first_page() {
    let client = client().await;
    let xml = doclang(&format!(
        "<head><default_resolution width=\"100\" height=\"200\"/></head><text>{}a</text>",
        at([10, 20, 30, 40])
    ));
    let image = png(1000, 1000);
    let archive = dclx(&xml, &[("pages/1.png", &image)]);
    let events = parse_bytes_ok(&client, &archive, with_document()).await;
    assert_eq!(pages(&events), [(1, Some(1000.0), Some(1000.0), "px")]);
    assert_eq!(
        placed(&events),
        [("a", Some(1), Some((100.0, 100.0, 300.0, 200.0)))]
    );
    // A page with nothing on it is announced all the same, and counted.
    let archive = dclx(&doclang(""), &[("pages/1.png", &image)]);
    let events = parse_bytes_ok(&client, &archive, with_document()).await;
    assert_eq!(pages(&events).len(), 1);
    assert_eq!(status(&events).counts.expect("counts").pages, 1);
}

/// The specification's own example of a head has the title first.
#[tokio::test]
async fn a_title_in_the_head_waits_for_the_grid() {
    let client = client().await;
    let item = at([100, 200, 900, 950]);
    let boxed = Some((100.0, 200.0, 900.0, 950.0));
    let xml = |title: &str, resolution: &str| {
        doclang(&format!(
            "<head><title>{title}My doc</title>{resolution}</head>\
             <text>{item}a</text><page_break/><text>{item}b</text>"
        ))
    };
    let thousand = "<default_resolution width=\"1000\" height=\"1000\"/>";
    let image = png(1000, 1000);
    let archive = |xml: &str| dclx(xml, &[("pages/1.png", &image)]);

    let events = parse_bytes_ok(&client, &archive(&xml("", thousand)), with_document()).await;
    let page = |page_no, unit| (page_no, Some(1000.0), Some(1000.0), unit);
    assert_eq!(pages(&events), [page(1, "px"), page(2, "grid")]);
    assert_eq!(
        placed(&events),
        [
            ("My doc", Some(1), None),
            ("a", Some(1), boxed),
            ("b", Some(2), boxed),
        ]
    );

    // With a box of its own, in a document that is only known to have pages
    // from that box on.
    let events = parse_ok(&client, &xml(&item, thousand), options()).await;
    assert_eq!(pages(&events), [page(1, "grid"), page(2, "grid")]);
    assert_eq!(
        placed(&events),
        [
            ("My doc", Some(1), boxed),
            ("a", Some(1), boxed),
            ("b", Some(2), boxed),
        ]
    );

    // A head without a grid lets the title out when it ends.
    let events = parse_bytes_ok(&client, &dclx(&xml("", ""), &[]), options()).await;
    assert_eq!(pages(&events), [grid(1), grid(2)]);
    assert_eq!(placed(&events)[0], ("My doc", Some(1), None));
}

#[tokio::test]
async fn a_head_does_not_hold_back_without_a_bound() {
    let client = client().await;
    let titles = (0..100)
        .map(|n| format!("<title>t{n}</title>"))
        .collect::<Vec<_>>()
        .concat();
    let xml = doclang(&format!(
        "<head>{titles}<default_resolution width=\"9\" height=\"9\"/></head><page_break/>"
    ));
    let events = parse_bytes_ok(&client, &dclx(&xml, &[]), options()).await;
    // The page was out before the grid came, and the trailer says so.
    assert_eq!(pages(&events), [grid(1), grid(2)]);
    assert!(warned(&events, pb::WarningCode::MalformedValue));
    let expected: Vec<String> = (0..100).map(|n| format!("t{n}")).collect();
    let texts: Vec<&str> = placed(&events).iter().map(|item| item.0).collect();
    assert_eq!(texts, expected);
}

#[tokio::test]
async fn only_the_first_grid_in_the_head_counts() {
    let client = client().await;
    let other = "<default_resolution width=\"10\" height=\"10\"/>";
    for xml in [
        format!("<head><custom>{other}</custom></head><page_break/>"),
        format!(
            "<head><default_resolution width=\"512\" height=\"512\"/>{other}</head><page_break/>"
        ),
        format!("<text>a</text>{other}<page_break/>"),
        format!("<head></head><group>{other}</group><page_break/>"),
        format!("<head/><head>{other}</head><page_break/>"),
        format!("<group><head>{other}</head></group><page_break/>"),
        format!("<group><head/>{other}</group><page_break/>"),
        format!("<head><page_break/>{other}</head>"),
    ] {
        let events = parse_ok(&client, &doclang(&xml), options()).await;
        assert_eq!(pages(&events), [grid(1), grid(2)], "{xml}");
        assert!(warned(&events, pb::WarningCode::MalformedValue), "{xml}");
        assert!(!warned(&events, pb::WarningCode::UnmappedElement), "{xml}");
    }
}

/// Its box was counted against a grid that was not the document's.
#[tokio::test]
async fn a_box_converted_before_the_grid_is_known_is_dropped() {
    let client = client().await;
    let own = "<location value=\"5\" resolution=\"10\"/>".repeat(4);
    let grid = "<default_resolution width=\"100\" height=\"100\"/>";
    let xml = doclang(&format!("<head><title>{own}t</title>{grid}</head>"));
    let events = parse_ok(&client, &xml, options()).await;
    assert_eq!(placed(&events), [("t", Some(1), None)]);
    assert!(warned(&events, pb::WarningCode::MalformedValue));

    // A caption waits elsewhere, for what it belongs to.
    let xml = doclang(&format!("<head><caption>{own}c</caption>{grid}</head>"));
    let events = parse_ok(&client, &xml, options()).await;
    assert_eq!(placed(&events), [("c", Some(1), None)]);
    assert!(warned(&events, pb::WarningCode::MalformedValue));

    // Before the head, where only what waits like a caption may still be.
    let xml = doclang(&format!("<caption>{own}c</caption><head>{grid}</head>"));
    let events = parse_ok(&client, &xml, options()).await;
    assert_eq!(placed(&events), [("c", Some(1), None)]);
    assert!(warned(&events, pb::WarningCode::MalformedValue));

    let xml = doclang(&format!("<head>{grid}<title>{own}t</title></head>"));
    let events = parse_ok(&client, &xml, options()).await;
    assert_eq!(
        placed(&events),
        [("t", Some(1), Some((50.0, 50.0, 50.0, 50.0)))]
    );
    assert!(!warned(&events, pb::WarningCode::MalformedValue));
}

/// Whether the head is on a page shows only later in it.
#[tokio::test]
async fn an_unplaced_title_waits_for_the_page_of_its_head() {
    let client = client().await;
    let box_at = at([1, 2, 3, 4]);
    let boxed = Some((1.0, 2.0, 3.0, 4.0));
    let size = "<default_resolution width=\"100\" height=\"200\"/>";
    for head in [
        format!("<title>t</title><text>{box_at}b</text>"),
        format!("{size}<title>t</title><text>{box_at}b</text>"),
        format!("<title>t</title>{size}<text>{box_at}b</text>"),
    ] {
        let xml = doclang(&format!("<head>{head}</head><text>c</text>"));
        let events = parse_ok(&client, &xml, options()).await;
        assert_eq!(pages(&events).len(), 1, "{head}");
        let page = events
            .iter()
            .position(|event| matches!(event.event, Some(pb::parse_xml_response::Event::Page(_))));
        let first = events.iter().position(|event| {
            matches!(
                event.event,
                Some(pb::parse_xml_response::Event::TextItem(_))
            )
        });
        assert!(page < first, "{head}");
        assert_eq!(
            placed(&events),
            [
                ("t", Some(1), None),
                ("b", Some(1), boxed),
                ("c", Some(1), None)
            ],
            "{head}"
        );
    }

    // A head without a place is over before the body says anything.
    for head in ["<title>t</title>", &format!("{size}<title>t</title>")] {
        let xml = doclang(&format!("<head>{head}</head><text>{box_at}b</text>"));
        let events = parse_ok(&client, &xml, options()).await;
        assert_eq!(
            placed(&events),
            [("t", None, None), ("b", Some(1), boxed)],
            "{head}"
        );
    }
}

#[tokio::test]
async fn a_document_that_breaks_off_delivers_what_came_before() {
    let client = client().await;
    let box_at = at([1, 2, 3, 4]);
    let title = format!("<head><title>{box_at}t</title>");
    let picture = format!("<picture uri=\"a.png\">{box_at}");
    for (xml, items) in [
        (title.clone(), vec!["t"]),
        (picture.clone(), vec!["a.png"]),
        (format!("{picture}<layer><picture>"), vec!["a.png"]),
        (format!("{title}{picture}"), vec!["t", "a.png"]),
        // A caption that waits for a table, in the head and in the body.
        (format!("<head><caption>{box_at}c</caption>"), vec!["c"]),
        (format!("<group><caption>{box_at}c</caption>"), vec!["c"]),
        (
            format!("{title}<group><caption>{box_at}c</caption>"),
            vec!["t", "c"],
        ),
        // A picture that names no image.
        (format!("<picture>{box_at}"), vec![""]),
        (format!("<head><picture>{box_at}"), vec![""]),
        (
            format!("<picture>{box_at}<caption>{box_at}c</caption><custom>"),
            vec!["c", ""],
        ),
        (
            format!("{picture}<caption>{box_at}c</caption>"),
            vec!["a.png", "c"],
        ),
        // Text that is not whole is not sent.
        (format!("<text>{box_at}a</text><text>{box_at}b"), vec!["a"]),
    ] {
        let document = format!("<doclang version=\"0.7\">{xml}");
        let (seen, error) = common::parse_cut_off(&client, &document, options()).await;
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(pages(&seen), [grid(1)]);
        let expected: Vec<_> = items
            .into_iter()
            .map(|item| (item, Some(1), Some((1.0, 2.0, 3.0, 4.0))))
            .collect();
        assert_eq!(placed(&seen), expected, "{xml}");
    }
}

/// The caption of a table travels on the table's start, not as an item, and
/// has a place there as every other caption does.
#[tokio::test]
async fn a_table_says_where_its_caption_is() {
    let client = client().await;
    let table = "<table><fcel/>x<nl/></table>";
    let head = at([128, 256, 256, 512]);
    let xml = doclang(&format!(
        "<group><caption>{head}boxed</caption>{table}</group><page_break/>\
         <group><caption>bare</caption>{table}</group>{table}"
    ));
    let starts = |events: &[pb::ParseXmlResponse]| -> Vec<_> {
        events
            .iter()
            .filter_map(|event| match event.event.as_ref() {
                Some(Event::TableStart(table)) => Some((
                    table.caption.clone(),
                    table.caption_page_no,
                    corners(table.caption_bbox.as_ref()),
                )),
                _ => None,
            })
            .collect()
    };
    let expected = |boxed| {
        [
            (Some("boxed".to_owned()), Some(1), Some(boxed)),
            (Some("bare".to_owned()), Some(2), None),
            (None, None, None),
        ]
    };
    let grid_box = (128.0, 256.0, 256.0, 512.0);
    let events = parse_ok(&client, &xml, with_document()).await;
    assert_eq!(starts(&events), expected(grid_box));
    let places: Vec<_> = document(&events)
        .texts
        .iter()
        .map(|item| {
            let [prov] = prov_of(item) else {
                panic!("one place: {item:?}");
            };
            (prov.page_no, prov_corners(prov))
        })
        .collect();
    assert_eq!(places, [(1, Some(grid_box)), (2, None)]);

    // In pixels where the page has an image, on the wire and in the Document.
    let image = png(1024, 2048);
    let archive = dclx(&xml, &[("pages/1.png", &image)]);
    let events = parse_bytes_ok(&client, &archive, with_document()).await;
    let pixel_box = (256.0, 1024.0, 512.0, 2048.0);
    assert_eq!(starts(&events), expected(pixel_box));
    let first = &prov_of(&document(&events).texts[0])[0];
    assert_eq!(prov_corners(first), Some(pixel_box));

    // Broken off in the table, whose start is out by then.
    let cut =
        format!("<doclang version=\"0.7\"><group><caption>{head}boxed</caption><table><fcel/>");
    let (seen, _) = common::parse_cut_off(&client, &cut, options()).await;
    assert_eq!(starts(&seen), expected(grid_box)[..1]);
}

/// Boxes counted before the grid was known are taken back, the one of a table's
/// caption too.
#[tokio::test]
async fn a_late_grid_takes_back_the_box_of_a_table_caption() {
    let client = client().await;
    let own = "<location value=\"1\" resolution=\"64\"/>".repeat(4);
    let xml = doclang(&format!(
        "<head><group><caption>{own}c</caption><table><fcel/>x<nl/></table></group>\
         <default_resolution width=\"64\" height=\"64\"/></head>"
    ));
    let events = parse_ok(&client, &xml, options()).await;
    let start = events.iter().find_map(|event| match event.event.as_ref() {
        Some(Event::TableStart(table)) => Some(table),
        _ => None,
    });
    let start = start.expect("the table is sent");
    assert_eq!(start.caption_bbox, None);
    assert_eq!(start.caption_page_no, Some(1));
}
