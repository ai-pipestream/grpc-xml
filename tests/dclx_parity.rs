// SPDX-License-Identifier: Apache-2.0

//! `.dclx` archive parity tests against `docling-core` #1080 (`ede3b17`) and
//! #993 (`f347b36`).

mod common;

use std::io::Write as _;

use common::{client, options, parse_bytes, parse_bytes_ok};
use grpc_xml::document::v1 as doc;
use grpc_xml::document_fold::integrity_errors;
use grpc_xml::proto::v1 as pb;
use tonic::Code;

fn zip_of(members: &[(&str, &[u8])]) -> Vec<u8> {
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for (name, bytes) in members {
        writer
            .start_file(*name, zip::write::SimpleFileOptions::default())
            .expect("start zip member");
        writer.write_all(bytes).expect("write zip member");
    }
    writer.finish().expect("finish zip").into_inner()
}

/// Minimal valid PNG header (`IHDR` for `w x h`) plus distinct `tag` payload
/// bytes that any re-encoding would strip.
fn distinct_png(width: u32, height: u32, tag: &[u8]) -> Vec<u8> {
    let mut out = Vec::from(b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR".as_slice());
    out.extend_from_slice(&width.to_be_bytes());
    out.extend_from_slice(&height.to_be_bytes());
    out.extend_from_slice(&[8, 2, 0, 0, 0]);
    out.extend_from_slice(tag);
    out
}

fn with_document() -> pb::ParseOptions {
    pb::ParseOptions {
        emit_document: true,
        ..options()
    }
}

fn take_document(events: &[pb::ParseXmlResponse]) -> &doc::Document {
    let document = events
        .iter()
        .find_map(|e| match e.event.as_ref() {
            Some(pb::parse_xml_response::Event::Document(d)) => Some(d),
            _ => None,
        })
        .expect("emit_document produces a Document event");
    let errors = integrity_errors(document);
    assert!(errors.is_empty(), "integrity: {errors:?}");
    document
}

fn text_base(item: &doc::BaseTextItem) -> &doc::TextItemBase {
    match item.item.as_ref().expect("variant") {
        doc::base_text_item::Item::Text(t) => t.base.as_ref().expect("base"),
        other => panic!("expected TextItem, got {other:?}"),
    }
}

/// Build the same 4-page archive markup as `docling-core`
/// `test_doclang_archive_keeps_pages_without_content`.
fn four_page_markup(content_pages: &[u32]) -> String {
    let declared = [1u32, 2, 3, 4];
    let mut parts: Vec<String> = Vec::new();
    if content_pages.is_empty() {
        parts.extend(std::iter::repeat_n("<page_break/>".to_owned(), 3));
    } else {
        let first = content_pages[0];
        let leading = declared.partition_point(|&p| p < first);
        parts.extend(std::iter::repeat_n("<page_break/>".to_owned(), leading));
        for (idx, &page_no) in content_pages.iter().enumerate() {
            if idx > 0 {
                let prev = content_pages[idx - 1];
                let skipped = declared.partition_point(|&p| p <= page_no)
                    - declared.partition_point(|&p| p <= prev);
                parts.extend(std::iter::repeat_n(
                    "<page_break/>".to_owned(),
                    skipped.max(1),
                ));
            }
            parts.push(format!("<paragraph>text on page {page_no}</paragraph>"));
        }
        let last = *content_pages.last().unwrap();
        let trailing = 4 - declared.partition_point(|&p| p <= last);
        parts.extend(std::iter::repeat_n("<page_break/>".to_owned(), trailing));
    }
    format!(
        "<doclang xmlns=\"http://docling-project.org/ns/doclang/v1\">\n{}\n</doclang>\n",
        parts.join("\n")
    )
}

#[tokio::test]
async fn dclx_embeds_assets_and_pages_verbatim_in_memory_without_touching_external_uris() {
    let page1 = distinct_png(100, 200, b"page-one-verbatim-bytes");
    let page2 = distinct_png(120, 240, b"page-two-verbatim-bytes");
    let asset_attr = distinct_png(30, 40, b"asset-attr-verbatim");
    let asset_src = distinct_png(50, 60, b"asset-src-verbatim");

    let xml = "<doclang xmlns=\"http://docling-project.org/ns/doclang/v1\">\n\
                 <picture uri=\"assets/image_000000_attr.png\"/>\n\
                 <page_break/>\n\
                 <picture><src uri=\"assets/image_000001_src.png\"/></picture>\n\
                 <picture uri=\"figs/outside.png\"/>\n\
               </doclang>\n";
    let archive = zip_of(&[
        ("[Content_Types].xml", b"<Types/>"),
        ("_rels/.rels", b"<Relationships/>"),
        ("document.xml", xml.as_bytes()),
        ("pages/1.png", &page1),
        ("pages/2.png", &page2),
        ("assets/image_000000_attr.png", &asset_attr),
        ("assets/image_000001_src.png", &asset_src),
    ]);

    let client = client().await;
    let events = parse_bytes_ok(&client, &archive, with_document()).await;
    let doc = take_document(&events);

    assert_eq!(doc.pages.len(), 2);
    let p1 = doc.pages.get(&1).expect("page 1");
    assert_eq!(
        p1.size,
        Some(doc::Size {
            width: 100.0,
            height: 200.0
        })
    );
    let p1_img = p1.image.as_ref().expect("page 1 image");
    assert_eq!(p1_img.mimetype, "image/png");
    assert_eq!(p1_img.uri, "", "held bytes live in ImageRef.data");
    assert_eq!(p1_img.data.as_deref(), Some(page1.as_slice()));

    let p2 = doc.pages.get(&2).expect("page 2");
    assert_eq!(
        p2.size,
        Some(doc::Size {
            width: 120.0,
            height: 240.0
        })
    );
    assert_eq!(
        p2.image.as_ref().unwrap().data.as_deref(),
        Some(page2.as_slice())
    );

    assert_eq!(doc.pictures.len(), 3);
    let pic0 = &doc.pictures[0];
    assert_eq!(pic0.prov[0].page_no, 1);
    let img0 = pic0.image.as_ref().expect("pic 0 image");
    assert_eq!(img0.uri, "");
    assert_eq!(img0.mimetype, "image/png");
    assert_eq!(
        img0.size,
        Some(doc::Size {
            width: 30.0,
            height: 40.0
        })
    );
    assert_eq!(img0.data.as_deref(), Some(asset_attr.as_slice()));

    let pic1 = &doc.pictures[1];
    assert_eq!(pic1.prov[0].page_no, 2);
    let img1 = pic1
        .image
        .as_ref()
        .expect("pic 1 image from <src uri=.../>");
    assert_eq!(img1.uri, "");
    assert_eq!(img1.data.as_deref(), Some(asset_src.as_slice()));

    let pic2 = &doc.pictures[2];
    let img2 = pic2.image.as_ref().expect("external uri kept");
    assert_eq!(img2.uri, "figs/outside.png");
    assert_eq!(img2.data, None);
}

#[tokio::test]
async fn dclx_keeps_empty_content_pages_aligned_with_page_images_and_drops_gaps_on_load() {
    let client = client().await;
    let p1 = distinct_png(10, 10, b"p1");
    let p2 = distinct_png(20, 20, b"p2");
    let p3 = distinct_png(30, 30, b"p3");
    let p4 = distinct_png(40, 40, b"p4");
    let page_bytes = [&p1, &p2, &p3, &p4];

    for content_pages in [
        &[1u32, 2, 3, 4][..],
        &[1, 2, 3][..],
        &[2, 3, 4][..],
        &[1, 3, 4][..],
        &[1, 4][..],
        &[3][..],
        &[][..],
    ] {
        let xml = four_page_markup(content_pages);
        let archive = zip_of(&[
            ("document.xml", xml.as_bytes()),
            ("pages/1.png", &p1),
            ("pages/2.png", &p2),
            ("pages/3.png", &p3),
            ("pages/4.png", &p4),
        ]);
        let events = parse_bytes_ok(&client, &archive, with_document()).await;
        let doc = take_document(&events);

        assert_eq!(doc.pages.len(), 4, "case {content_pages:?}");
        for n in 1..=4i32 {
            let page = doc.pages.get(&n).expect("page present");
            assert_eq!(
                page.image.as_ref().unwrap().data.as_deref(),
                Some(page_bytes[usize::try_from(n - 1).unwrap()].as_slice()),
                "page {n} image aligned for {content_pages:?}"
            );
        }
        assert_eq!(doc.texts.len(), content_pages.len());
        for (item, &expected_page) in doc.texts.iter().zip(content_pages.iter()) {
            let base = text_base(item);
            assert_eq!(base.text, format!("text on page {expected_page}"));
            assert_eq!(base.prov[0].page_no, i32::try_from(expected_page).unwrap());
        }
    }

    // Offset/sparse archive pages: `pages/1.png` and `pages/2.png` load as 1 and 2,
    // while an out-of-range `pages/5.png` not backed by `<page_break/>` is ignored.
    let offset_xml = "<doclang xmlns=\"http://docling-project.org/ns/doclang/v1\">\n\
                        <paragraph>originally page 2</paragraph>\n\
                        <page_break/>\n\
                        <paragraph>originally page 5</paragraph>\n\
                      </doclang>\n";
    let offset_archive = zip_of(&[
        ("document.xml", offset_xml.as_bytes()),
        ("pages/1.png", &p2),
        ("pages/2.png", &p4),
        ("pages/5.png", &p1),
    ]);
    let events = parse_bytes_ok(&client, &offset_archive, with_document()).await;
    let doc = take_document(&events);
    assert_eq!(
        doc.pages.len(),
        2,
        "gaps and first page != 1 are not preserved on load"
    );
    assert_eq!(
        doc.pages[&1].image.as_ref().unwrap().data.as_deref(),
        Some(p2.as_slice())
    );
    assert_eq!(
        doc.pages[&2].image.as_ref().unwrap().data.as_deref(),
        Some(p4.as_slice())
    );
    assert_eq!(text_base(&doc.texts[0]).prov[0].page_no, 1);
    assert_eq!(text_base(&doc.texts[1]).prov[0].page_no, 2);
}

#[tokio::test]
async fn dclx_image_inflation_counts_against_the_request_byte_cap() {
    let huge_asset = vec![0u8; 2 * 1024 * 1024];
    let archive = zip_of(&[
        (
            "document.xml",
            b"<doclang><picture uri=\"assets/bomb.png\"/></doclang>",
        ),
        ("assets/bomb.png", &huge_asset),
    ]);
    assert!(
        archive.len() < 64 * 1024,
        "deflated bomb is tiny on the wire"
    );

    let client = client().await;
    let error = parse_bytes(
        &client,
        &archive,
        pb::ParseOptions {
            dialect: pb::XmlDialect::Dclx as i32,
            emit_document: true,
            max_document_mib: 1,
            ..options()
        },
    )
    .await
    .expect_err("inflated asset exceeds 1 MiB cap");
    assert_eq!(error.code(), Code::ResourceExhausted, "{error}");
}
