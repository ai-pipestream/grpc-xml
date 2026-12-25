// SPDX-License-Identifier: Apache-2.0

//! Where a `DocLang` item sits: the pages `<page_break/>` separates and the
//! boxes `<location/>` states.
//!
//! An item opens with four empty `location` elements (left, top, right and
//! bottom) or with eight, the corners of a quadrilateral. They count steps of
//! a grid laid over the page, 512 by 512 unless the head's
//! `default_resolution` says otherwise. The grid is therefore the extent of
//! the page and `grid` its unit; the real size of the page is not stated. The
//! archive driver, which has the page images, turns both into pixels.

use std::io::BufRead;

use super::{Driver, ParseError};
use crate::dialect::Attrs;
use crate::proto::v1 as pb;
use crate::sniff::Dialect;

/// Steps of the grid along each axis when the document states none.
const DEFAULT_GRID: f64 = 512.0;

/// Most events held back while the document's head has not stated its grid. A
/// head has one title and little else that is sent, and a hostile one must not
/// collect without a bound.
const MAX_HELD: usize = 64;

/// The unit of a page measured in steps of its grid.
const GRID_UNIT: &str = "grid";

/// The document's head, which may state the grid. Only the first one is the
/// document's.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Head {
    Expected,
    Open,
    /// Open, and the grid is known.
    Stated,
    Over,
}

/// What the `DocLang` mapping remembers between elements.
pub(super) struct Geometry {
    /// The current 1-based page, once the document is known to have pages.
    page: Option<u32>,
    /// True once the `Page` event of `page` is out.
    announced: bool,
    /// Steps of the grid along the width and the height.
    grid: (f64, f64),
    head: Head,
    /// True once a `location` was counted on a resolution of its own while
    /// the document could still state another grid than the one known so far.
    converted: bool,
    /// Events of the head that wait for the grid, or to know whether the head
    /// is on a page, because the page they are on goes out before them.
    held: Vec<pb::parse_xml_response::Event>,
    /// The open `picture` elements, innermost last. Their boxes follow their
    /// start tags.
    pictures: Vec<Picture>,
    /// How many of them hold an item back.
    waiting: usize,
}

impl Geometry {
    /// `paged` when the caller knows that the document has pages before the
    /// first one ends.
    pub(super) fn new(paged: bool) -> Self {
        Self {
            page: paged.then_some(1),
            announced: false,
            grid: (DEFAULT_GRID, DEFAULT_GRID),
            head: Head::Expected,
            converted: false,
            held: Vec::new(),
            pictures: Vec::new(),
            waiting: 0,
        }
    }

    /// The page an item sent now is on.
    pub(super) fn page(&self) -> Option<u32> {
        self.page
    }
}

/// The values of the `location` elements at the head of one item.
#[derive(Default)]
pub(super) struct Corners {
    values: [f64; 8],
    /// How many came, more than eight included.
    count: usize,
    /// True when one of them was not a number.
    unreadable: bool,
    /// How many bytes of the item's text were looked at for something other
    /// than blanks, so that each is looked at once however many locations
    /// there are.
    looked_at: usize,
    /// True once the item's text has begun.
    text_begun: bool,
}

/// An open `picture` element.
struct Picture {
    /// Stack length with the element on it.
    depth: usize,
    corners: Corners,
    /// The item for the reference on the element itself, held until its box
    /// is read.
    held: Option<pb::TextItem>,
    /// True once something else than its head came.
    head_over: bool,
    /// True once an item for this picture was made.
    named: bool,
    namespace: String,
    qname: String,
    attrs: Attrs,
}

impl<R: BufRead> Driver<'_, R> {
    pub(super) fn is_doclang(&self) -> bool {
        matches!(self.dialect, Dialect::Doclang | Dialect::Dclx)
    }

    /// Read what a start tag says about geometry, before the mapping rules
    /// see the element. Its own frame is not on the stack yet.
    #[inline(never)]
    pub(super) fn doclang_start(&mut self, local: &str, attrs: &Attrs) -> Result<(), ParseError> {
        let depth = self.stack.len();
        match local {
            "location" => {
                // Only the head of an item states its box: a child of the
                // item, before any of its text.
                let corners = if let Some(capture) = self.capture.as_mut() {
                    let corners: &mut Corners = capture.corners.get_or_insert_default();
                    if !corners.text_begun {
                        let new = &capture.text[corners.looked_at..];
                        corners.text_begun = !new.chars().all(char::is_whitespace);
                        corners.looked_at = capture.text.len();
                    }
                    (capture.depth == depth && !corners.text_begun).then_some(corners)
                } else {
                    self.geometry
                        .pictures
                        .last_mut()
                        .filter(|picture| picture.depth == depth && !picture.head_over)
                        .map(|picture| &mut picture.corners)
                };
                let Some(corners) = corners else {
                    return Ok(());
                };
                read_corner(corners, attrs, self.geometry.grid);
                self.geometry.converted |=
                    !self.geometry.announced && attrs.get("resolution").is_some();
                if self.geometry.page.is_none() {
                    self.geometry.page = Some(1);
                }
                Ok(())
            }
            "head" if depth == 1 => {
                let geometry = &mut self.geometry;
                let first = geometry.head == Head::Expected && !geometry.announced;
                geometry.head = if first { Head::Open } else { Head::Over };
                Ok(())
            }
            "default_resolution" if self.capture.is_none() => {
                // The first one in the head is the document's.
                if depth != 2 || self.geometry.head != Head::Open || self.geometry.announced {
                    self.warn(
                        pb::WarningCode::MalformedValue,
                        "a default_resolution that is not the first in the head, before anything \
                         on a page, was passed over",
                    );
                    return Ok(());
                }
                if self.geometry.converted {
                    self.warn(
                        pb::WarningCode::MalformedValue,
                        "a location with a resolution of its own came before default_resolution, \
                         so no item before that has a box",
                    );
                    for event in &mut self.geometry.held {
                        if let Some(bbox) = bbox_of(event) {
                            *bbox = None;
                        }
                    }
                    if let Some(caption) = &mut self.pending_caption {
                        caption.bbox = None;
                    }
                }
                self.geometry.grid = (
                    self.grid_axis(attrs, "width"),
                    self.grid_axis(attrs, "height"),
                );
                self.geometry.head = Head::Stated;
                self.announce_doclang_page()
            }
            // What a picture may state before its locations.
            "label" | "thread" | "xref" | "href" | "layer" => Ok(()),
            // Any other child ends the picture's head.
            _ if self.end_picture_head() => self.send_held_pictures(),
            _ => Ok(()),
        }
    }

    /// Something came that is not part of an item's head. True when it is in
    /// a picture itself, whose head is over with it.
    pub(super) fn end_picture_head(&mut self) -> bool {
        let depth = self.stack.len();
        let picture = self.geometry.pictures.last_mut();
        picture
            .filter(|picture| picture.depth == depth)
            .map(|picture| picture.head_over = true)
            .is_some()
    }

    /// Stray character data, or what a reference stands for. Blanks do not
    /// end a picture's head, however they are written.
    pub(super) fn end_picture_head_at(&mut self, text: &str) {
        if !text.trim().is_empty() {
            self.end_picture_head();
        }
    }

    /// The steps along one axis of the document's grid. Each axis has its own
    /// default.
    fn grid_axis(&mut self, attrs: &Attrs, name: &str) -> f64 {
        if attrs.get(name).is_none() {
            return DEFAULT_GRID;
        }
        steps(attrs, name).unwrap_or_else(|| {
            self.warn(
                pb::WarningCode::MalformedValue,
                "a default_resolution that is not a positive number was read as 512",
            );
            DEFAULT_GRID
        })
    }

    /// The head says no more: let out what waited for it, on no page when it
    /// has none.
    pub(super) fn end_doclang_head(&mut self) -> Result<(), ParseError> {
        self.geometry.head = Head::Over;
        if self.geometry.held.is_empty() {
            return Ok(());
        }
        if self.geometry.page.is_some() {
            return self.announce_doclang_page();
        }
        self.send_held()
    }

    fn send_held(&mut self) -> Result<(), ParseError> {
        for event in std::mem::take(&mut self.geometry.held) {
            self.send(event)?;
        }
        Ok(())
    }

    /// What has to happen before an event goes out. Items of open pictures
    /// that wait for their boxes were numbered before it, so they go first,
    /// with the box read so far. An event of the head is held back while the
    /// head may still state the size of its page, or that it has one. Returns
    /// whether the event has to be held.
    ///
    /// It does not take the event: one is several hundred bytes, and moving
    /// each in and out showed in the time of a parse.
    #[inline(never)]
    pub(super) fn before_event(
        &mut self,
        event: &pb::parse_xml_response::Event,
    ) -> Result<bool, ParseError> {
        if !matches!(event, pb::parse_xml_response::Event::Page(_)) {
            self.send_held_pictures()?;
        }
        let geometry = &self.geometry;
        let waits = match geometry.head {
            Head::Open => !geometry.announced,
            Head::Stated => geometry.page.is_none(),
            Head::Expected | Head::Over => false,
        };
        if !waits {
            self.announce_doclang_page()?;
        }
        Ok(waits)
    }

    /// Keep an event of the head until the head is over.
    #[inline(never)]
    pub(super) fn hold(&mut self, event: pb::parse_xml_response::Event) -> Result<(), ParseError> {
        self.geometry.held.push(event);
        if self.geometry.held.len() >= MAX_HELD {
            self.end_doclang_head()?;
        }
        Ok(())
    }

    /// A `page_break`, which `DocLang` defines as an empty element.
    pub(super) fn doclang_page_break(
        &mut self,
        local: &str,
        qname: &str,
    ) -> Result<(), ParseError> {
        self.next_doclang_page()?;
        self.count_child(local, qname);
        if self.consume_subtree()? {
            self.warn(
                pb::WarningCode::UnmappedElement,
                &format!("what a <{qname}> held was skipped: it is an empty element"),
            );
        }
        Ok(())
    }

    /// Take a picture in: `item` is what its reference made, on the element
    /// itself or on its `src` child.
    pub(super) fn doclang_picture(
        &mut self,
        local: &str,
        (namespace, qname, attrs): (&str, &str, &Attrs),
        item: Option<pb::TextItem>,
    ) -> Result<(), ParseError> {
        if local != "src" {
            self.geometry.waiting += usize::from(item.is_some());
            self.geometry.pictures.push(Picture {
                depth: self.stack.len(),
                corners: Corners::default(),
                head_over: false,
                named: item.is_some(),
                held: item,
                namespace: namespace.to_owned(),
                qname: qname.to_owned(),
                attrs: attrs.clone(),
            });
            return Ok(());
        }
        let Some(mut item) = item else {
            return Ok(());
        };
        if let Some(picture) = self.geometry.pictures.last_mut() {
            picture.named = true;
            let corners = std::mem::take(&mut picture.corners);
            item.bbox = self.finish_box(&corners);
        }
        self.send_picture(item)
    }

    /// Send the items open pictures wait with, the outermost first. Their
    /// heads are over with that.
    fn send_held_pictures(&mut self) -> Result<(), ParseError> {
        if std::mem::take(&mut self.geometry.waiting) == 0 {
            return Ok(());
        }
        let mut ready = Vec::new();
        for picture in &mut self.geometry.pictures {
            if let Some(item) = picture.held.take() {
                picture.head_over = true;
                ready.push((item, std::mem::take(&mut picture.corners)));
            }
        }
        // All of them are taken before the first is sent, because sending
        // comes back here.
        for (mut item, corners) in ready {
            item.bbox = self.finish_box(&corners);
            self.send_picture(item)?;
        }
        Ok(())
    }

    /// The end tag of the element at `depth`. A picture that names no image
    /// is still an item when it says where it is.
    #[inline(never)]
    pub(super) fn doclang_end(&mut self, depth: usize) -> Result<(), ParseError> {
        if depth == 2 && matches!(self.geometry.head, Head::Open | Head::Stated) {
            self.end_doclang_head()?;
        }
        if self
            .geometry
            .pictures
            .last()
            .is_none_or(|picture| picture.depth != depth)
        {
            return Ok(());
        }
        self.send_held_pictures()?;
        let Some(picture) = self.geometry.pictures.pop() else {
            return Ok(());
        };
        if picture.named {
            return Ok(());
        }
        let Some(bbox) = self.finish_box(&picture.corners) else {
            return Ok(());
        };
        // A caption inside comes before its picture here too.
        self.flush_pending_caption()?;
        let mut item = self.text_item(
            pb::XmlItemLabel::Picture,
            "picture",
            String::new(),
            &picture.namespace,
            &picture.qname,
            &picture.attrs,
        );
        item.bbox = Some(bbox);
        self.send_picture(item)
    }

    fn send_picture(&mut self, item: pb::TextItem) -> Result<(), ParseError> {
        self.counts.text_items += 1;
        self.send(pb::parse_xml_response::Event::TextItem(item))
    }

    /// The upright box around the corners, whichever way round they were
    /// written. Anything but four or eight numbers makes none, and says so on
    /// the trailer.
    pub(super) fn finish_box(&mut self, corners: &Corners) -> Option<pb::BoundingBox> {
        if corners.count == 0 {
            return None;
        }
        if !matches!(corners.count, 4 | 8) || corners.unreadable {
            self.warn(
                pb::WarningCode::MalformedValue,
                "the location elements of an item were not four or eight numbers, so it has no box",
            );
            return None;
        }
        let axis = |first: usize| {
            corners.values[first..corners.count]
                .iter()
                .step_by(2)
                .copied()
        };
        Some(pb::BoundingBox {
            left: axis(0).fold(f64::INFINITY, f64::min),
            top: axis(1).fold(f64::INFINITY, f64::min),
            right: axis(0).fold(f64::NEG_INFINITY, f64::max),
            bottom: axis(1).fold(f64::NEG_INFINITY, f64::max),
        })
    }

    /// `<page_break/>`: what follows is on the next page.
    pub(super) fn next_doclang_page(&mut self) -> Result<(), ParseError> {
        self.geometry.page.get_or_insert(1);
        self.send_held_pictures()?;
        self.flush_pending_caption()?;
        self.announce_doclang_page()?;
        self.geometry.page = self.geometry.page.map(|page| page.saturating_add(1));
        self.geometry.announced = false;
        self.announce_doclang_page()
    }

    /// Send the current page's event unless it is out already. The first page
    /// waits for the first thing on it and for the head of the document, which
    /// states the grid, and what the head had to send follows it.
    pub(super) fn announce_doclang_page(&mut self) -> Result<(), ParseError> {
        let Some(page_no) = self.geometry.page else {
            return Ok(());
        };
        if self.geometry.announced {
            return Ok(());
        }
        self.geometry.announced = true;
        self.counts.pages += 1;
        let (width, height) = self.geometry.grid;
        self.send(pb::parse_xml_response::Event::Page(pb::Page {
            page_no,
            width: Some(width),
            height: Some(height),
            unit: GRID_UNIT.to_owned(),
            member: None,
            source: Some(self.source.clone()),
        }))?;
        self.send_held()
    }
}

/// The box of an item, or of the caption a table opens with.
pub(crate) fn bbox_of(
    event: &mut pb::parse_xml_response::Event,
) -> Option<&mut Option<pb::BoundingBox>> {
    match event {
        pb::parse_xml_response::Event::TextItem(item) => Some(&mut item.bbox),
        pb::parse_xml_response::Event::TableStart(table) => Some(&mut table.caption_bbox),
        _ => None,
    }
}

/// Add one `location` to the corners, in steps of the document's grid. One
/// that names a `resolution` of its own is counted on that. A value may lie
/// outside the page.
fn read_corner(corners: &mut Corners, attrs: &Attrs, grid: (f64, f64)) {
    let index = corners.count;
    corners.count += 1;
    let Some(slot) = corners.values.get_mut(index) else {
        return;
    };
    let value = attrs
        .get("value")
        .and_then(|raw| raw.trim().parse::<i32>().ok())
        .map(f64::from);
    let scale = if attrs.get("resolution").is_some() {
        let axis = if index.is_multiple_of(2) {
            grid.0
        } else {
            grid.1
        };
        steps(attrs, "resolution").map(|own| axis / own)
    } else {
        Some(1.0)
    };
    if let (Some(value), Some(scale)) = (value, scale) {
        *slot = value * scale;
    } else {
        corners.unreadable = true;
    }
}

/// A positive number of grid steps.
fn steps(attrs: &Attrs, name: &str) -> Option<f64> {
    let steps = attrs.get(name)?.trim().parse::<u32>().ok()?;
    (steps > 0).then_some(f64::from(steps))
}
