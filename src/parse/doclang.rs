// SPDX-License-Identifier: Apache-2.0

//! Where a `DocLang` item sits: the pages `<page_break/>` separates and the
//! boxes `<location/>` states.
//!
//! An item opens with four empty `location` elements: left, top, right and
//! bottom, counted in steps of a grid laid over the page, 512 by 512 unless
//! the head's `default_resolution` says otherwise. The grid is therefore the
//! extent of the page and `grid` its unit; the real size of the page is in no
//! part of the format. The archive driver, which has the page images, turns
//! both into pixels.

use std::io::BufRead;

use super::{Driver, ParseError};
use crate::dialect::Attrs;
use crate::proto::v1 as pb;
use crate::sniff::Dialect;

/// Steps of the grid along each axis when the document states none.
const DEFAULT_GRID: f64 = 512.0;

/// The unit of a page measured in steps of its grid.
const GRID_UNIT: &str = "grid";

/// What the `DocLang` mapping remembers between elements.
pub(super) struct Geometry {
    /// The current 1-based page, once the document is known to have pages.
    page: Option<u32>,
    /// True once the `Page` event of `page` is out.
    announced: bool,
    /// Steps of the grid along the width and the height.
    grid: (f64, f64),
    /// The open `picture`, whose box follows its start tag.
    picture: Option<Picture>,
}

impl Geometry {
    /// `paged` when the caller knows that the document has pages before the
    /// first one ends.
    pub(super) fn new(paged: bool) -> Self {
        Self {
            page: paged.then_some(1),
            announced: false,
            grid: (DEFAULT_GRID, DEFAULT_GRID),
            picture: None,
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
    values: [f64; 4],
    /// How many came, more than four included.
    count: usize,
    /// True when one of them was not a number.
    unreadable: bool,
}

/// An open `picture` element.
struct Picture {
    /// Stack length with the element on it.
    depth: usize,
    corners: Corners,
    /// The item for the reference on the element itself, held until its box
    /// is read.
    held: Option<pb::TextItem>,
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
    pub(super) fn doclang_start(&mut self, local: &str, attrs: &Attrs) -> Result<(), ParseError> {
        let depth = self.stack.len();
        match local {
            "location" => {
                // Only the head of an item states its box: a child of the
                // item, before any of its text.
                let corners = if let Some(capture) = self.capture.as_mut() {
                    (capture.depth == depth && capture.text.trim().is_empty())
                        .then_some(&mut capture.corners)
                } else {
                    self.geometry
                        .picture
                        .as_mut()
                        .filter(|picture| picture.depth == depth)
                        .map(|picture| &mut picture.corners)
                };
                let Some(corners) = corners else {
                    return Ok(());
                };
                read_corner(corners, attrs, self.geometry.grid);
                if self.geometry.page.is_none() {
                    self.geometry.page = Some(1);
                }
                Ok(())
            }
            "default_resolution" if self.capture.is_none() => {
                if let (Some(width), Some(height)) = (steps(attrs, "width"), steps(attrs, "height"))
                {
                    self.geometry.grid = (width, height);
                } else {
                    self.warn(
                        pb::WarningCode::MalformedValue,
                        "a default_resolution without a positive width and height was passed over",
                    );
                }
                Ok(())
            }
            // Any other child ends the picture's head.
            _ => self.send_held_picture(),
        }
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
            self.geometry.picture = Some(Picture {
                depth: self.stack.len(),
                corners: Corners::default(),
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
        if let Some(picture) = self.geometry.picture.as_mut() {
            picture.named = true;
            let corners = std::mem::take(&mut picture.corners);
            item.bbox = self.finish_box(&corners);
        }
        self.send_picture(item)
    }

    fn send_held_picture(&mut self) -> Result<(), ParseError> {
        let Some(picture) = self.geometry.picture.as_mut() else {
            return Ok(());
        };
        let Some(mut item) = picture.held.take() else {
            return Ok(());
        };
        let corners = std::mem::take(&mut picture.corners);
        item.bbox = self.finish_box(&corners);
        self.send_picture(item)
    }

    /// The end tag of the element at `depth`. A picture that names no image
    /// is still an item when it says where it is.
    pub(super) fn doclang_end(&mut self, depth: usize) -> Result<(), ParseError> {
        if self
            .geometry
            .picture
            .as_ref()
            .is_none_or(|picture| picture.depth != depth)
        {
            return Ok(());
        }
        self.send_held_picture()?;
        let Some(picture) = self.geometry.picture.take() else {
            return Ok(());
        };
        if picture.named {
            return Ok(());
        }
        let Some(bbox) = self.finish_box(&picture.corners) else {
            return Ok(());
        };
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

    /// The box four corners make, whichever way round they were written.
    /// Anything but four numbers makes none, and says so on the trailer.
    pub(super) fn finish_box(&mut self, corners: &Corners) -> Option<pb::BoundingBox> {
        if corners.count == 0 {
            return None;
        }
        if corners.count != 4 || corners.unreadable {
            self.warn(
                pb::WarningCode::MalformedValue,
                "the location elements of an item were not four numbers, so it has no box",
            );
            return None;
        }
        let [left, top, right, bottom] = corners.values;
        Some(pb::BoundingBox {
            left: left.min(right),
            top: top.min(bottom),
            right: left.max(right),
            bottom: top.max(bottom),
        })
    }

    /// `<page_break/>`: what follows is on the next page.
    pub(super) fn next_doclang_page(&mut self) -> Result<(), ParseError> {
        self.geometry.page.get_or_insert(1);
        self.flush_pending_caption()?;
        self.announce_doclang_page()?;
        self.geometry.page = self.geometry.page.map(|page| page.saturating_add(1));
        self.geometry.announced = false;
        self.announce_doclang_page()
    }

    /// Send the current page's event unless it is out already. The first page
    /// waits for the first thing on it, because the head of the document,
    /// which states the grid, comes before that.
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
        }))
    }
}

/// Add one `location` to the corners, in steps of the document's grid. One
/// that names a `resolution` of its own is counted on that.
fn read_corner(corners: &mut Corners, attrs: &Attrs, grid: (f64, f64)) {
    let index = corners.count;
    corners.count += 1;
    let Some(slot) = corners.values.get_mut(index) else {
        return;
    };
    let value = attrs
        .get("value")
        .and_then(|raw| raw.trim().parse::<u32>().ok())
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
