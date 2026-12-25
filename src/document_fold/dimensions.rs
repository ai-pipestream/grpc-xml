// SPDX-License-Identifier: Apache-2.0

//! The axes of an XBRL fact's context, as a key-value graph.

use super::{DocumentFold, int_from_usize, reference};
use crate::document::v1 as doc;
use crate::proto::v1 as pb;

impl DocumentFold {
    /// Fold a fact's segment and scenario axes into a key-value graph.
    ///
    /// `GraphData` models exactly this and had no writer here. Each axis is
    /// a KEY cell linked to the VALUE cell holding its member, so a reader
    /// gets the dimension pairs rather than a rendering of them. Returns the
    /// item's self ref, for the fact row's context cell to point at.
    pub(super) fn push_dimensions(&mut self, fact: &pb::Fact) -> Option<String> {
        let dimensions = fact.context.as_ref().map(|c| c.dimensions.as_slice())?;
        if dimensions.is_empty() {
            return None;
        }
        let self_ref = format!("#/key_value_items/{}", self.document.key_value_items.len());
        let parent = self.current_parent();
        let mut cells = Vec::with_capacity(dimensions.len() * 2);
        let mut links = Vec::with_capacity(dimensions.len());
        for (n, dimension) in dimensions.iter().enumerate() {
            let key_id = int_from_usize(n * 2);
            let value_id = key_id + 1;
            let member = dimension
                .member
                .clone()
                .or_else(|| dimension.typed_value.clone())
                .unwrap_or_default();
            let part = if dimension.is_scenario {
                doc::XbrlContextPart::Scenario
            } else {
                doc::XbrlContextPart::Segment
            };
            let axis = &dimension.dimension;
            cells.push(graph_cell(doc::GraphCellLabel::Key, key_id, axis, part));
            cells.push(graph_cell(
                doc::GraphCellLabel::Value,
                value_id,
                &member,
                part,
            ));
            links.push(doc::GraphLink {
                label: doc::GraphLinkLabel::ToValue as i32,
                source_cell_id: key_id,
                target_cell_id: value_id,
            });
        }
        self.document.key_value_items.push(doc::KeyValueItem {
            self_ref: self_ref.clone(),
            parent: Some(reference(&parent)),
            content_layer: doc::ContentLayer::Body as i32,
            label: doc::DocItemLabel::KeyValueRegion as i32,
            graph: Some(doc::GraphData { cells, links }),
            source: vec![self.source_of(fact.source.as_ref())],
            ..doc::KeyValueItem::default()
        });
        self.link_child(&parent, &self_ref);
        Some(self_ref)
    }
}

/// One cell of a key-value graph.
fn graph_cell(
    label: doc::GraphCellLabel,
    cell_id: i32,
    text: &str,
    part: doc::XbrlContextPart,
) -> doc::GraphCell {
    doc::GraphCell {
        label: label as i32,
        cell_id,
        text: text.to_owned(),
        orig: text.to_owned(),
        prov: None,
        item_ref: None,
        xbrl_context_part: part as i32,
    }
}
