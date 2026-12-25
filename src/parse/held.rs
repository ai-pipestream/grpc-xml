// SPDX-License-Identifier: Apache-2.0

//! What the driver holds back until the element around it is over, and what
//! becomes of it when the document breaks off.

use std::io::BufRead;

use super::{Driver, ParseError};
use crate::proto::v1 as pb;

impl<R: BufRead> Driver<'_, R> {
    /// The element at `depth` is over: let out what waited for that.
    #[inline]
    pub(super) fn settle(&mut self, depth: usize) -> Result<(), ParseError> {
        if self.is_doclang() {
            self.doclang_end(depth)?;
        }
        if self
            .figures
            .last()
            .is_some_and(|figure| figure.depth == depth)
        {
            self.flush_pending_figure()?;
        }
        self.flush_label()?;
        if let Some(pending) = self.pending_caption.as_ref()
            && depth == pending.wrapper_depth
        {
            self.flush_pending_caption()?;
        }
        Ok(())
    }

    /// The document broke off. What was read to its end but waited for an end
    /// tag, for the grid or for a box goes out as if the open elements closed
    /// here. The text of an element that is still open is not whole and stays
    /// out. After a client that has gone or a deadline that has passed there
    /// is nobody to send to, and trying would keep the parse slot for longer.
    pub(super) fn deliver_held_back(&mut self, broke_off: &ParseError) {
        if matches!(
            broke_off,
            ParseError::ConsumerGone | ParseError::DeadlineExceeded(_)
        ) {
            return;
        }
        // The number of a heading was read to its end before the heading began.
        if let Some(number) = self.capture.as_mut().and_then(|open| open.number.take()) {
            self.pending_label = Some(*number);
        }
        while !self.stack.is_empty() {
            // The error that ended the parse is the one to report, not a
            // client that has gone meanwhile.
            if self.settle(self.stack.len()).is_err() {
                return;
            }
            self.stack.pop();
        }
    }

    /// Emit a caption that no table or picture took.
    pub(super) fn flush_pending_caption(&mut self) -> Result<(), ParseError> {
        let Some(pending) = self.pending_caption.take() else {
            return Ok(());
        };
        let item = pb::TextItem {
            index: self.next_index(),
            label: pb::XmlItemLabel::Caption as i32,
            role: String::new(),
            text: pending.text,
            level: None,
            ordinal: None,
            path: pending.path,
            element_id: pending.element_id,
            attributes: Vec::new(),
            source: Some(self.source.clone()),
            bbox: pending.bbox,
            page_no: None,
            spans: pending.spans,
            element_name: pending.element_name,
            namespace: pending.namespace,
            byte_start: Some(pending.byte_start),
            byte_end: Some(pending.byte_end),
            from_cdata: pending.from_cdata,
            // A caption is never a list item.
            list_depth: None,
            enumerated: false,
            words: Vec::new(),
            alt_text: None,
        };
        self.counts.text_items += 1;
        self.send(pb::parse_xml_response::Event::TextItem(item))
    }
}
