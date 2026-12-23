// SPDX-License-Identifier: Apache-2.0

//! The ladder of open headings: which one content hangs off, and when one
//! ends.

use super::{BODY_REF, DocumentFold, footnote_belongs_to_table, reference};
use crate::proto::v1 as pb;

/// A heading that content can still be placed under.
pub(super) struct OpenHeading {
    /// The level the wire gave it.
    level: u32,
    /// What the content under it names as its parent.
    self_ref: String,
    /// Path of the block the heading ends with, for a heading that names its
    /// block in `role`, such as an abstract's. `None` for a section's, which
    /// lasts until the next heading.
    block: Option<String>,
}

impl DocumentFold {
    /// Put a heading that was just placed on the ladder.
    pub(super) fn open_heading(&mut self, item: &pb::TextItem, level: u32, self_ref: &str) {
        self.headings.push(OpenHeading {
            level,
            self_ref: self_ref.to_owned(),
            block: block_of(&item.path, &item.role),
        });
    }

    /// Close the headings of the blocks that end before the element at
    /// `path`, so the text after a box belongs to the section around it and
    /// a body without sections is not part of the abstract.
    pub(super) fn leave_blocks(&mut self, path: &str) {
        // Blocks nest, so an element in the innermost one is in them all.
        while let Some(innermost) = self.headings.iter().rposition(|open| open.block.is_some())
            && let Some(block) = self.headings[innermost].block.as_deref()
            && !is_in(path, block)
        {
            self.headings.truncate(innermost);
            // A list in the block does not go on after it.
            self.lists.clear();
        }
    }

    /// The ref new content parents to: the innermost open section header, or
    /// the body when no header has opened yet. Content before the first
    /// heading sits on the body, as it does upstream.
    pub(super) fn current_parent(&self) -> String {
        self.headings
            .last()
            .map_or_else(|| BODY_REF.to_owned(), |open| open.self_ref.clone())
    }

    /// Parent of a text item: a table footnote hangs off its table, and
    /// everything else hangs off the heading ladder.
    pub(super) fn footnote_parent(&self, item: &pb::TextItem, label: pb::XmlItemLabel) -> String {
        if label == pb::XmlItemLabel::Footnote
            && let Some((wrap, table_ref)) = self.last_table.as_ref()
            && footnote_belongs_to_table(&item.path, wrap)
        {
            return table_ref.clone();
        }
        self.current_parent()
    }

    /// Record a table footnote on the table that owns it.
    pub(super) fn attach_table_footnote(&mut self, parent: &str, footnote_ref: &str) {
        let Some(index) = parent
            .strip_prefix("#/tables/")
            .and_then(|index| index.parse::<usize>().ok())
        else {
            return;
        };
        if let Some(table) = self.document.tables.get_mut(index) {
            table.footnotes.push(reference(footnote_ref));
        }
    }

    /// Close every open header a level-`level` header ends, so that the next
    /// heading is nested under the nearest header of a lower level. A header
    /// of the same level closes the one before it: siblings, not parent and
    /// child.
    pub(super) fn close_headings(&mut self, level: u32) {
        while self.headings.last().is_some_and(|open| open.level >= level) {
            self.headings.pop();
        }
    }
}

/// Path of the innermost element called `role` around the element at `path`.
fn block_of(path: &str, role: &str) -> Option<String> {
    if role.is_empty() {
        return None;
    }
    let mut block = path;
    while let Some((above, _)) = block.rsplit_once('/') {
        let name = above.rsplit('/').next().unwrap_or_default();
        let name = name.split('[').next().unwrap_or_default();
        if name.rsplit(':').next() == Some(role) {
            return Some(above.to_owned());
        }
        block = above;
    }
    None
}

/// True when the element at `path` is inside the element at `block`.
fn is_in(path: &str, block: &str) -> bool {
    path.strip_prefix(block)
        .is_some_and(|rest| rest.starts_with('/'))
}
