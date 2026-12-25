// SPDX-License-Identifier: Apache-2.0

//! What a JATS article makes the driver remember between elements: the
//! pictures of an open figure, the number in front of a heading, and which
//! open blocks have a heading of their own.

use std::io::BufRead;

use super::{CaptureKind, Driver, ParseError, PendingFigure, PendingGraphic, collapse};
use crate::dialect;
use crate::proto::v1 as pb;

/// What a capture starts with, before any text of its element.
#[derive(Default)]
pub(super) struct Lead {
    /// The number in front of a heading, with a space after it.
    pub(super) text: String,
    /// The inline runs of that number, measured in `text`.
    pub(super) spans: Vec<pb::InlineSpan>,
    /// Stack index of the block, other than a section, that this heads.
    pub(super) heads: Option<usize>,
    /// The number as the item it is when its heading never comes to its end.
    pub(super) number: Option<Box<pb::TextItem>>,
}

impl<R: BufRead> Driver<'_, R> {
    /// What the capture of an element starts with. A heading starts with the
    /// number read just before it, and knows the block it heads, so that
    /// what is nested in the block counts one level more once the heading
    /// has a text. Every other capture starts empty.
    ///
    /// A number has no heading of its own yet, so its capture gets the role
    /// and the level the heading would get.
    pub(super) fn open_heading(&mut self, spec: &mut dialect::Capture, kind: CaptureKind) -> Lead {
        if spec.label != pb::XmlItemLabel::SectionHeader {
            return Lead::default();
        }
        // This element's own frame is on top of the stack already. The title
        // of a box sits in the box's `caption`.
        let above = self.stack.len().saturating_sub(1);
        let mut heads = None;
        if let Some(index) = self.stack[..above]
            .iter()
            .rposition(|frame| frame.local != "caption")
        {
            let block = &self.stack[index].local;
            if dialect::HEADED_BLOCKS.contains(&block.as_str())
                && (kind == CaptureKind::Label || *block == spec.role)
            {
                heads = Some(index);
                spec.role.clone_from(block);
            }
        }
        if spec.level.is_none() {
            spec.level = Some(self.section_level(heads));
        }
        let number = self.pending_label.take().map(Box::new);
        let (text, spans) = number
            .as_ref()
            .map(|label| (format!("{} ", label.text), label.spans.clone()))
            .unwrap_or_default();
        Lead {
            text,
            spans,
            heads,
            number,
        }
    }

    /// Before the element `local` opens: a number that was read is of no use
    /// to anything but a title, so in front of anything else it is a heading
    /// by itself.
    pub(super) fn settle_label(&mut self, local: &str) -> Result<(), ParseError> {
        if local == "title" || local == "caption" {
            return Ok(());
        }
        self.flush_label()
    }

    /// Emit a number that no title followed.
    pub(super) fn flush_label(&mut self) -> Result<(), ParseError> {
        let Some(mut item) = self.pending_label.take() else {
            return Ok(());
        };
        item.index = self.next_index();
        self.counts.text_items += 1;
        self.send(pb::parse_xml_response::Event::TextItem(item))
    }

    /// Heading depth implied by how many section containers, and how many
    /// other blocks with a heading, are open. `heads` is the open block that
    /// the heading in question belongs to, if it is not a section.
    fn section_level(&self, heads: Option<usize>) -> u32 {
        let containers = dialect::section_containers(self.dialect);
        let depth = self
            .stack
            .iter()
            .enumerate()
            .filter(|(index, frame)| {
                frame.headed || Some(*index) == heads || containers.contains(&frame.local.as_str())
            })
            .count();
        u32::try_from(depth).unwrap_or(u32::MAX).max(1)
    }

    /// Hold a graphic that sits inside an open JATS figure.
    ///
    /// Returns true when the graphic belongs to a figure, whether or not it
    /// produced a picture: the figure still has to count it when it decides
    /// whether a single rendition's `alt-text` is unambiguous.
    pub(super) fn hold_figure_graphic(&mut self, local: &str, item: Option<pb::TextItem>) -> bool {
        if local != "graphic" && local != "inline-graphic" {
            return false;
        }
        let Some(figure) = self.figures.last_mut() else {
            return false;
        };
        // The graphic's frame is already on the stack, so its parent is the
        // frame under it. A graphic under `alternatives` is not a direct
        // child of the figure, and Docling does not take a fallback from it.
        let direct = self
            .stack
            .len()
            .checked_sub(2)
            .and_then(|index| self.stack.get(index))
            .is_some_and(|frame| frame.local == "fig");
        figure.graphics.push(PendingGraphic {
            direct,
            alts: Vec::new(),
            item,
        });
        true
    }

    /// Record one captured `alt-text` against the figure or graphic that
    /// owns it. Nested `alt-text` that is not a direct child of either is
    /// ignored, matching Docling's direct-child rule.
    pub(super) fn record_alt_text(&mut self, text: &str) {
        let parent = self
            .stack
            .len()
            .checked_sub(2)
            .and_then(|index| self.stack.get(index))
            .map(|frame| frame.local.as_str());
        let Some(figure) = self.figures.last_mut() else {
            return;
        };
        match parent {
            Some("fig") => figure.fig_alts.push(text.to_owned()),
            Some("graphic" | "inline-graphic") => {
                if let Some(graphic) = figure.graphics.last_mut() {
                    graphic.alts.push(text.to_owned());
                }
            }
            _ => {}
        }
    }

    /// Emit the pictures held for the figure that just closed, with the
    /// unambiguous alternative text attached, and then its credit lines.
    pub(super) fn flush_pending_figure(&mut self) -> Result<(), ParseError> {
        let Some(figure) = self.figures.pop() else {
            return Ok(());
        };
        let alt_text = figure_alt_text(&figure);
        for mut graphic in figure.graphics {
            let Some(mut item) = graphic.item.take() else {
                continue;
            };
            item.alt_text.clone_from(&alt_text);
            self.send(pb::parse_xml_response::Event::TextItem(item))?;
            self.counts.text_items += 1;
        }
        for mut item in figure.credits {
            item.index = self.next_index();
            self.counts.text_items += 1;
            self.send(pb::parse_xml_response::Event::TextItem(item))?;
        }
        Ok(())
    }

    /// Hold the credit line of an open figure or of its picture until the
    /// pictures are out. Gives back every other item, such as the source
    /// line of a poem in the figure.
    pub(super) fn hold_credit(&mut self, item: pb::TextItem) -> Option<pb::TextItem> {
        // The end tag of the credit line has been read, but its frame is
        // still on the stack.
        let above = self.stack.len().saturating_sub(1);
        if item.role == "attribution"
            && let Some(parent) = self.stack[..above].last()
            && matches!(parent.local.as_str(), "fig" | "graphic")
            && let Some(figure) = self.figures.last_mut()
        {
            figure.credits.push(item);
            return None;
        }
        Some(item)
    }
}

/// The unambiguous alternative text of one JATS figure, or `None`.
///
/// A single non-blank figure-level `alt-text` wins. Failing that, a single
/// direct graphic's single `alt-text` is the fallback. Multiple alternatives
/// or multiple renditions are not combined and not chosen among.
fn figure_alt_text(figure: &PendingFigure) -> Option<String> {
    let fig_text = unique_alt(&figure.fig_alts);
    if fig_text.is_some() {
        return fig_text;
    }
    if figure.fig_alts.len() > 1 {
        return None;
    }
    if figure.graphics.len() == 1 && figure.graphics[0].direct {
        return unique_alt(&figure.graphics[0].alts);
    }
    None
}

/// The one non-blank alternative, when the source stated exactly one.
fn unique_alt(alts: &[String]) -> Option<String> {
    if alts.len() != 1 {
        return None;
    }
    let text = collapse(&alts[0]);
    (!text.is_empty()).then_some(text)
}
