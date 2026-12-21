// SPDX-License-Identifier: Apache-2.0

//! The driver core: the forward pass over the pull parser, the prolog, the
//! open-element stack, text captures, and the machinery every mapped shape
//! shares. The shapes with state of their own live next door: tables in
//! [`super::table`], XHTML islands in [`super::island`], XBRL instances in
//! [`super::xbrl`].

use std::collections::HashMap;
use std::io::BufRead;

use quick_xml::events::{BytesText, Event};
use quick_xml::name::ResolveResult;

use super::{
    Capture, CaptureKind, Frame, ListPlacement, MAX_DEPTH, MAX_INLINE_SPANS,
    MAX_OPEN_ELEMENTS_SHOWN, OwnText, ParseError, PendingCaption, PendingFigure, PendingGraphic,
    SpanBuild, Step, attribute_value, collapse, collapse_positions, collapsed_range, convert_error,
    resolve_reference,
};
use crate::dialect::{self, Action, Attrs, ElementCtx};
use crate::proto::v1 as pb;
use crate::security;
use crate::sniff::{self, Dialect, NS_XHTML, Signals, SniffError};
use crate::{COLLECTOR, VERSION};

pub(super) use super::Driver;

impl<R: BufRead> Driver<'_, R> {
    /// Prolog, then content, then the trailer. Returns the dialect the
    /// document was mapped with, for the process counters.
    pub(super) fn run(&mut self) -> Result<Dialect, ParseError> {
        self.read_prolog()?;
        self.content_loop()?;
        self.read_epilog()?;
        self.emit_status()?;
        Ok(self.dialect)
    }

    // ---------------------------------------------------------------- prolog

    /// Read up to and including the root start tag, resolve the dialect, and
    /// emit `XmlInfo`.
    pub(super) fn read_prolog(&mut self) -> Result<(), ParseError> {
        let mut version = None;
        let mut encoding = None;
        let mut doctype = security::Doctype::default();
        loop {
            match self.next_step()? {
                Step::Declaration {
                    version: v,
                    encoding: e,
                } => {
                    version = v;
                    encoding = e;
                }
                Step::DocType(body) => {
                    doctype = security::parse_doctype(&body);
                    // Both refusals are the caller's document asking for
                    // something the policy does not do, and both carry their
                    // own explanation.
                    security::check_doctype(&doctype)
                        .map_err(|refusal| ParseError::Refused(refusal.to_string()))?;
                    if doctype.system_id.is_some() || doctype.public_id.is_some() {
                        self.warn(
                            pb::WarningCode::ExternalIdIgnored,
                            "DOCTYPE external identifier recorded and not dereferenced",
                        );
                    }
                }
                Step::Text(text) | Step::CData(text) if text.trim().is_empty() => {}
                Step::Text(_) | Step::CData(_) => {
                    return Err(ParseError::Malformed(
                        "character data before the root element".to_owned(),
                    ));
                }
                Step::GeneralRef { name, .. } => {
                    return Err(ParseError::Malformed(format!(
                        "entity reference &{name}; before the root element"
                    )));
                }
                Step::ProcessingInstruction(target) => self.warn_processing_instruction(&target),
                Step::Ignorable => {}
                Step::End => {
                    return Err(ParseError::Malformed(
                        "end tag before the root element".to_owned(),
                    ));
                }
                Step::Eof => {
                    return Err(ParseError::Truncated(
                        "the document has no root element".to_owned(),
                    ));
                }
                Step::Start {
                    namespace,
                    local,
                    qname,
                    attrs,
                } => {
                    let signals = Signals {
                        root_namespace: namespace.clone(),
                        root_local_name: local.clone(),
                        public_id: doctype.public_id.clone(),
                    };
                    let (dialect, evidence) = self.resolve_dialect(&signals)?;
                    self.dialect = dialect;
                    self.source = pb::CollectorSource {
                        collector: COLLECTOR.to_owned(),
                        model: Some(dialect.model().to_owned()),
                        version: Some(VERSION.to_owned()),
                        confidence: None,
                    };
                    if self.config.taxonomy_supplied {
                        self.warn(
                            pb::WarningCode::TaxonomyIgnored,
                            "taxonomy bytes accepted but unused: label linkbase resolution is \
                             not implemented, labels are concept local names",
                        );
                    }
                    let own = self.own_text_for(&namespace, &local, &attrs);
                    self.push_frame(&local, &qname);
                    self.attach_own_text(own);
                    self.counts.elements_visited += 1;
                    let info = pb::XmlInfo {
                        dialect: dialect.to_proto() as i32,
                        evidence: evidence.to_proto() as i32,
                        root_namespace: namespace,
                        root_local_name: local,
                        doctype_name: doctype.name.clone(),
                        public_id: doctype.public_id.clone(),
                        system_id: doctype.system_id.clone(),
                        // The title is a body event; XmlInfo goes out before
                        // the parser has reached it, which is the point.
                        title: None,
                        encoding,
                        xml_version: version,
                        root_attributes: root_attributes(&attrs),
                        namespaces: namespace_bindings(&attrs),
                        schema_locations: schema_locations(&attrs),
                        language: attrs.get("lang").map(str::to_owned),
                    };
                    self.send(pb::parse_xml_response::Event::Info(info))?;
                    if self.doclang_page == Some(1) {
                        self.emit_doclang_page(1)?;
                    }
                    return Ok(());
                }
            }
        }
    }

    /// Resolve the dialect for this document: the resolution the archive
    /// driver already made when there is one, the sniff otherwise.
    pub(super) fn resolve_dialect(
        &self,
        signals: &Signals,
    ) -> Result<(Dialect, sniff::Evidence), ParseError> {
        if let Some(resolution) = self.forced {
            return Ok(resolution);
        }
        sniff::resolve(self.config.dialect, signals).map_err(|e| match e {
            SniffError::Conflict { .. } => ParseError::Ambiguous(e.to_string()),
        })
    }

    // ---------------------------------------------------------------- content

    /// The forward pass over the document body.
    pub(super) fn content_loop(&mut self) -> Result<(), ParseError> {
        loop {
            match self.next_step()? {
                Step::Start {
                    namespace,
                    local,
                    qname,
                    attrs,
                } => self.on_start(&namespace, &local, &qname, &attrs)?,
                Step::End => {
                    if self.on_end()? {
                        return Ok(());
                    }
                }
                Step::Text(text) => self.on_text(&text, false),
                Step::CData(text) => self.on_text(&text, true),
                Step::GeneralRef { name, resolved } => {
                    self.on_general_ref(&name, resolved.as_deref());
                }
                Step::Declaration { .. } => {
                    return Err(ParseError::Malformed(
                        "an XML declaration may only appear before the root element".to_owned(),
                    ));
                }
                Step::DocType(_) => {
                    return Err(ParseError::Malformed(
                        "a DOCTYPE may only appear before the root element".to_owned(),
                    ));
                }
                Step::ProcessingInstruction(target) => self.warn_processing_instruction(&target),
                Step::Ignorable => {}
                Step::Eof => {
                    // The innermost few name the place the input stopped;
                    // listing every open element would put an unbounded
                    // string into the status message.
                    let shown = self.stack.len().min(MAX_OPEN_ELEMENTS_SHOWN);
                    let elided = if shown < self.stack.len() { ".../" } else { "" };
                    let open = self.stack[self.stack.len() - shown..]
                        .iter()
                        .map(|f| f.qname.as_str())
                        .collect::<Vec<_>>()
                        .join("/");
                    return Err(ParseError::Truncated(format!(
                        "input ended with {} element(s) still open: {elided}{open}",
                        self.stack.len()
                    )));
                }
            }
        }
    }

    /// Read what follows the root element's end tag, to the end of input.
    ///
    /// XML allows only whitespace, comments and processing instructions
    /// there. Anything else is a second document or garbage, and leaving it
    /// unread would report a concatenation (a USPTO weekly bulk file is one)
    /// as a successful parse of its first document alone.
    pub(super) fn read_epilog(&mut self) -> Result<(), ParseError> {
        loop {
            let found = match self.next_step()? {
                Step::Eof => return Ok(()),
                Step::Ignorable => continue,
                Step::ProcessingInstruction(target) => {
                    self.warn_processing_instruction(&target);
                    continue;
                }
                Step::Text(text) if is_xml_whitespace(&text) => continue,
                Step::Declaration { .. } => "an XML declaration, so a second document",
                Step::Start { .. } => "a second root element",
                Step::DocType(_) => "a DOCTYPE",
                Step::Text(_) | Step::CData(_) | Step::GeneralRef { .. } => "text",
                Step::End => "an end tag",
            };
            return Err(ParseError::Malformed(format!(
                "{found} after the root element closed, at byte {}. One call parses one XML \
                 document; split a concatenation of documents before sending it",
                self.event_start
            )));
        }
    }

    pub(super) fn on_start(
        &mut self,
        namespace: &str,
        local: &str,
        qname: &str,
        attrs: &Attrs,
    ) -> Result<(), ParseError> {
        self.counts.elements_visited += 1;

        // An island swallows its whole subtree verbatim.
        if self.island.is_some() {
            self.write_island_start(qname, attrs);
            self.push_frame(local, qname);
            return Ok(());
        }
        // A capture flattens everything under it into one string. Structural
        // rules still do not fire inside one — a paragraph does not sprout a
        // nested paragraph — but the inline vocabulary does, so emphasis,
        // links and cross-references are recorded as runs over the string
        // the flattening is already building.
        if self.capture.is_some() {
            self.capture_child_boundary();
            if self.config.emit_inline_spans {
                self.open_inline_span(namespace, local, qname, attrs);
            }
            self.push_frame(local, qname);
            return Ok(());
        }
        if self.fact.is_some() {
            // XBRL facts hold simple content; any markup inside one is
            // flattened the same way a capture flattens inline markup.
            self.push_frame(local, qname);
            return Ok(());
        }
        if self.table.is_some() {
            return self.table_start(namespace, local, qname, attrs);
        }
        if self.dialect == Dialect::Xbrl {
            return self.xbrl_start(namespace, local, qname, attrs);
        }
        // A child start tag ends the parent's current run of own text, so the
        // run goes out before anything the child produces.
        self.flush_own_text(self.event_start, false)?;
        if self.config.emit_html_islands && namespace == NS_XHTML {
            self.begin_island(namespace, local, qname, attrs);
            return Ok(());
        }

        let ctx = ElementCtx {
            namespace,
            local,
            ancestors: &self.stack,
            attrs,
        };
        self.apply_action(
            namespace,
            local,
            qname,
            attrs,
            dialect::action(self.dialect, &ctx),
        )
    }

    /// Apply the dialect's mapping for an element that is not inside a
    /// capture, table, island or XBRL fact.
    fn apply_action(
        &mut self,
        namespace: &str,
        local: &str,
        qname: &str,
        attrs: &Attrs,
        action: Action,
    ) -> Result<(), ParseError> {
        match action {
            // A list container is structurally a descent; what makes it
            // worth naming is that the items under it count it.
            Action::Descend => {
                let ctx = ElementCtx {
                    namespace,
                    local,
                    ancestors: &self.stack,
                    attrs,
                };
                let list = dialect::list_container(self.dialect, &ctx);
                let own = self.own_text_for(namespace, local, attrs);
                self.push_frame_list(local, qname, list);
                self.attach_own_text(own);
                if self.dialect == Dialect::Jats && local == "fig" {
                    self.figures.push(PendingFigure {
                        depth: self.stack.len(),
                        fig_alts: Vec::new(),
                        graphics: Vec::new(),
                    });
                }
            }
            Action::Skip => self.skip_subtree(local, qname)?,
            Action::Meta(shape) => {
                if self.config.emit_source_metadata {
                    self.push_frame(local, qname);
                    let result = self.emit_meta(&shape, attrs);
                    self.stack.pop();
                    result?;
                } else {
                    self.skip_subtree(local, qname)?;
                }
            }
            Action::Table => {
                self.push_frame(local, qname);
                self.begin_table(attrs)?;
            }
            Action::PageBreak => {
                self.flush_pending_caption()?;
                let next = if let Some(current) = self.doclang_page {
                    current.saturating_add(1)
                } else {
                    self.emit_doclang_page(1)?;
                    2
                };
                self.emit_doclang_page(next)?;
                self.skip_subtree(local, qname)?;
            }
            Action::Caption => {
                self.push_frame(local, qname);
                self.begin_capture(
                    dialect::Capture::new(pb::XmlItemLabel::Caption, ""),
                    namespace,
                    qname,
                    attrs,
                    CaptureKind::Caption,
                );
            }
            Action::Capture(spec) => {
                self.push_frame(local, qname);
                let kind = if spec.role == "alt-text" {
                    CaptureKind::AltText
                } else {
                    CaptureKind::Item
                };
                self.begin_capture(spec, namespace, qname, attrs, kind);
            }
            Action::AttrText(spec) => {
                self.emit_attr_text(namespace, local, qname, attrs, &spec)?;
            }
        }
        Ok(())
    }

    /// Emit an item whose text is an attribute, holding a JATS figure
    /// graphic until the figure closes.
    fn emit_attr_text(
        &mut self,
        namespace: &str,
        local: &str,
        qname: &str,
        attrs: &Attrs,
        spec: &dialect::AttrText,
    ) -> Result<(), ParseError> {
        self.push_frame(local, qname);
        if self.dialect == Dialect::Doclang && spec.label == pb::XmlItemLabel::Picture {
            // A DocLang caption precedes its float; no table follows
            // to take it, so it is emitted now, ahead of the picture,
            // rather than when the enclosing element closes.
            self.flush_pending_caption()?;
        }
        let item = attrs.get(spec.attr).and_then(|value| {
            let text = collapse(value);
            (!text.is_empty())
                .then(|| self.text_item(spec.label, &spec.role, text, namespace, qname, attrs))
        });
        // A picture inside a JATS `fig` waits for `</fig>` so
        // `alt-text` that follows the graphic can still land on it.
        let held = spec.label == pb::XmlItemLabel::Picture
            && self.hold_figure_graphic(local, item.clone());
        if !held && let Some(item) = item {
            self.send(pb::parse_xml_response::Event::TextItem(item))?;
            self.counts.text_items += 1;
        }
        Ok(())
    }

    /// Handle an end tag. Returns true when the root element closed.
    pub(super) fn on_end(&mut self) -> Result<bool, ParseError> {
        let depth = self.stack.len();

        if let Some(island) = self.island.as_mut() {
            if depth == island.depth {
                self.finish_island()?;
            } else {
                self.write_island_end();
            }
            self.stack.pop();
            return Ok(self.stack.is_empty());
        }
        if let Some(capture) = self.capture.as_mut() {
            if depth == capture.depth {
                self.finish_capture()?;
            } else {
                // The innermost run still open at this depth is the one this
                // end tag closes; anything deeper closed before it.
                let chars = capture.chars;
                if let Some(span) = capture
                    .spans
                    .iter_mut()
                    .rev()
                    .find(|span| span.end.is_none() && span.depth == depth)
                {
                    span.end = Some(chars);
                }
                capture.after_child = true;
            }
            self.stack.pop();
            return Ok(self.stack.is_empty());
        }
        if let Some(fact) = self.fact.as_mut() {
            if depth == fact.depth {
                self.finish_fact()?;
            }
            self.stack.pop();
            return Ok(self.stack.is_empty());
        }
        if self.table.is_some() {
            self.table_end()?;
            self.stack.pop();
            return Ok(self.stack.is_empty());
        }
        if self
            .figures
            .last()
            .is_some_and(|figure| figure.depth == depth)
        {
            self.flush_pending_figure()?;
        }
        if let Some(pending) = self.pending_caption.as_ref()
            && depth == pending.wrapper_depth
        {
            self.flush_pending_caption()?;
        }
        // The end tag has been read, so the position is one past it.
        self.flush_own_text(self.xml.buffer_position(), true)?;
        self.stack.pop();
        Ok(self.stack.is_empty())
    }

    pub(super) fn on_text(&mut self, text: &str, from_cdata: bool) {
        if self.island.is_some() {
            let _ = self
                .island
                .as_mut()
                .map(|island| island.writer.write_event(Event::Text(BytesText::new(text))));
            self.write_island_text(text);
            return;
        }
        if let Some(capture) = self.capture.as_mut() {
            capture.text.push_str(text);
            capture.chars += text.chars().count();
            capture.after_child = false;
            capture.from_cdata |= from_cdata;
            return;
        }
        if let Some(fact) = self.fact.as_mut() {
            fact.text.push_str(text);
            return;
        }
        if let Some(table) = self.table.as_mut()
            && let Some(cell) = table.cell.as_mut()
        {
            cell.text.push_str(text);
            cell.chars += text.chars().count();
            cell.after_child = false;
            return;
        }
        if self.append_own_text(text, from_cdata) {
            return;
        }
        if !text.trim().is_empty() {
            let element = self.stack.last().map_or("document", |f| f.qname.as_str());
            self.warn(
                pb::WarningCode::UnmappedElement,
                &format!("character data in <{element}> has no mapping and was dropped"),
            );
        }
    }

    /// The text a general entity reference stands for, wherever it sits.
    ///
    /// Its replacement when the XML specification fixes one (`resolved`), and
    /// otherwise the reference exactly as written, with a warning. Body text
    /// and every metadata reader go through here, so a reference is never
    /// lost in one place and kept in another.
    pub(super) fn reference_text(&mut self, name: &str, resolved: Option<&str>) -> String {
        if let Some(text) = resolved {
            return text.to_owned();
        }
        self.warn(
            pb::WarningCode::UnexpandedEntity,
            &format!(
                "entity reference &{name}; was preserved verbatim; this parser declares \
                 and expands no entities"
            ),
        );
        format!("&{name};")
    }

    /// A general entity reference in content.
    ///
    /// `resolved` is `Some` only for character references and the five
    /// predefined entities. Everything else is a reference to a definition
    /// this parser refuses to have, so it is preserved exactly as written —
    /// dropping it would lose text, and expanding it is the vulnerability.
    pub(super) fn on_general_ref(&mut self, name: &str, resolved: Option<&str>) {
        let text = self.reference_text(name, resolved);
        if self.island.is_some() {
            let _ = self.island.as_mut().map(|island| {
                island
                    .writer
                    .write_event(Event::Text(BytesText::from_escaped(&text)))
            });
            self.write_island_text(&text);
            return;
        }
        if let Some(capture) = self.capture.as_mut() {
            capture.text.push_str(&text);
            capture.chars += text.chars().count();
            capture.after_child = false;
            return;
        }
        if let Some(fact) = self.fact.as_mut() {
            fact.text.push_str(&text);
            return;
        }
        if let Some(table) = self.table.as_mut()
            && let Some(cell) = table.cell.as_mut()
        {
            cell.text.push_str(&text);
            cell.chars += text.chars().count();
            cell.after_child = false;
            return;
        }
        self.append_own_text(&text, false);
    }

    // -------------------------------------------------------------- own text

    /// The own-text collector for an element whose start tag was just read,
    /// when the dialect maps it that way. Called before the element's frame
    /// is pushed, so the open stack is exactly its ancestors.
    fn own_text_for(&self, namespace: &str, local: &str, attrs: &Attrs) -> Option<Box<OwnText>> {
        let ctx = ElementCtx {
            namespace,
            local,
            ancestors: &self.stack,
            attrs,
        };
        let spec = dialect::own_text(self.dialect, &ctx)?;
        Some(Box::new(OwnText {
            spec,
            text: String::new(),
            from_cdata: false,
            // The caller pushed the frame right after reading the start tag,
            // so the last event read is this element's start tag.
            run_start: Some(self.event_start),
            element_id: attrs.get("id").map(str::to_owned),
            namespace: namespace.to_owned(),
            attributes: self.reportable_attributes(attrs),
            element_start: self.event_start,
            emitted: false,
            attribute_text: dialect::attribute_text(attrs),
        }))
    }

    /// Attach an own-text collector to the frame on top of the stack.
    fn attach_own_text(&mut self, own: Option<Box<OwnText>>) {
        if own.is_some()
            && let Some(frame) = self.stack.last_mut()
        {
            frame.own = own;
        }
    }

    /// Append character data to the innermost element's own text. Returns
    /// false when that element is not collecting any.
    fn append_own_text(&mut self, text: &str, from_cdata: bool) -> bool {
        let event_start = self.event_start;
        let Some(own) = self.stack.last_mut().and_then(|f| f.own.as_mut()) else {
            return false;
        };
        own.run_start.get_or_insert(event_start);
        own.text.push_str(text);
        own.from_cdata |= from_cdata;
        true
    }

    /// Emit the innermost element's current run of own text as one item,
    /// ending at `byte_end`, and start a new run. A blank run is dropped.
    ///
    /// When the element is `closing` and never sent any text, its rendered
    /// attributes become its one item instead, as a paragraph spanning the
    /// whole element, so an element whose content is all attributes is not
    /// lost.
    fn flush_own_text(&mut self, byte_end: u64, closing: bool) -> Result<(), ParseError> {
        let Some(frame) = self.stack.last_mut() else {
            return Ok(());
        };
        let qname = frame.qname.clone();
        let Some(own) = frame.own.as_mut() else {
            return Ok(());
        };
        let run_start = own.run_start.take();
        let raw = std::mem::take(&mut own.text);
        let from_cdata = std::mem::take(&mut own.from_cdata);
        let mut text = collapse(&raw);
        let mut label = own.spec.label;
        let mut byte_start = run_start;
        if text.is_empty() {
            let rendered = if closing && !own.emitted {
                own.attribute_text.take()
            } else {
                None
            };
            let Some(rendered) = rendered else {
                return Ok(());
            };
            text = rendered;
            label = pb::XmlItemLabel::Paragraph;
            byte_start = Some(own.element_start);
        }
        own.emitted = true;
        let attributes = std::mem::take(&mut own.attributes);
        let spec = own.spec.clone();
        let element_id = own.element_id.clone();
        let namespace = own.namespace.clone();
        let item = pb::TextItem {
            index: self.next_index(),
            label: label as i32,
            role: spec.role,
            text,
            level: spec.level,
            ordinal: spec.ordinal,
            path: self.path(),
            element_id,
            attributes,
            source: Some(self.source.clone()),
            // No pages and no boxes in a single XML document.
            bbox: None,
            page_no: None,
            // Inline markup is not a run of this item: under the generic
            // rules a child element's text is the child's own item.
            spans: Vec::new(),
            element_name: qname,
            namespace,
            byte_start,
            byte_end: Some(byte_end),
            from_cdata,
            list_depth: None,
            enumerated: false,
            words: Vec::new(),
            alt_text: None,
        };
        self.counts.text_items += 1;
        self.send(pb::parse_xml_response::Event::TextItem(item))
    }

    // --------------------------------------------------------------- captures

    pub(super) fn begin_capture(
        &mut self,
        spec: dialect::Capture,
        namespace: &str,
        qname: &str,
        attrs: &Attrs,
        kind: CaptureKind,
    ) {
        let level = spec.level.or_else(|| {
            (spec.label == pb::XmlItemLabel::SectionHeader).then(|| self.section_level())
        });
        // Only a list item belongs to a list. A paragraph inside one is a
        // paragraph, and claiming a depth for it would say otherwise.
        let list = if spec.label == pb::XmlItemLabel::ListItem {
            self.open_list()
        } else {
            None
        };
        self.capture = Some(Capture {
            depth: self.stack.len(),
            spec: dialect::Capture { level, ..spec },
            text: String::new(),
            chars: 0,
            path: self.path(),
            element_id: attrs.get("id").map(str::to_owned),
            element_name: qname.to_owned(),
            namespace: namespace.to_owned(),
            // The caller pushed this element's frame before opening the
            // capture, so the event the driver last read is its start tag.
            byte_start: self.event_start,
            from_cdata: false,
            attributes: self.reportable_attributes(attrs),
            spans: Vec::new(),
            list,
            kind,
            after_child: false,
        });
    }

    /// Insert the word boundary a new child element implies, and clear the
    /// flag that asked for it.
    ///
    /// Two adjacent sibling elements are two words, not one, and the space
    /// that says so is part of the capture's text, so it counts toward the
    /// offsets the inline runs are measured at.
    fn capture_child_boundary(&mut self) {
        let Some(capture) = self.capture.as_mut() else {
            return;
        };
        if capture.after_child
            && !capture.text.is_empty()
            && !capture.text.ends_with(char::is_whitespace)
        {
            capture.text.push(' ');
            capture.chars += 1;
        }
        capture.after_child = false;
    }

    /// Build the inline run an element the dialect recognizes contributes,
    /// starting at `start` code points into the text it is being measured
    /// against, or `None` when the element contributes only its text.
    ///
    /// The run's end is filled in by the matching end tag; a run whose
    /// element never closes cannot happen, because the reader rejects an
    /// unbalanced tree before the driver sees it.
    pub(super) fn build_inline_span(
        &self,
        namespace: &str,
        local: &str,
        qname: &str,
        attrs: &Attrs,
        start: usize,
    ) -> Option<SpanBuild> {
        let ctx = ElementCtx {
            namespace,
            local,
            ancestors: &self.stack,
            attrs,
        };
        let inline = dialect::inline(self.dialect, &ctx)?;
        Some(SpanBuild {
            // The frame for this element is pushed by the caller after this
            // returns, so its depth is one deeper than the stack stands now.
            depth: self.stack.len() + 1,
            start,
            end: None,
            inline,
            element_name: qname.to_owned(),
            namespace: namespace.to_owned(),
            attributes: self.reportable_attributes(attrs),
        })
    }

    /// Record an inline run inside the open capture, at its current length.
    fn open_inline_span(&mut self, namespace: &str, local: &str, qname: &str, attrs: &Attrs) {
        let Some(start) = self.capture.as_ref().map(|capture| capture.chars) else {
            return;
        };
        let Some(span) = self.build_inline_span(namespace, local, qname, attrs, start) else {
            return;
        };
        if let Some(capture) = self.capture.as_mut() {
            if capture.spans.len() < MAX_INLINE_SPANS {
                capture.spans.push(span);
            } else {
                self.warn_span_cap();
            }
        }
    }

    /// Translate the runs recorded against the raw captured string onto the
    /// collapsed text the item carries.
    pub(super) fn finish_spans(
        spans: Vec<SpanBuild>,
        text: &str,
        map: &[Option<u32>],
    ) -> Vec<pb::InlineSpan> {
        spans
            .into_iter()
            .filter_map(|span| {
                let range = collapsed_range(map, span.start, span.end.unwrap_or(map.len()))?;
                let mut hyperlink = span.inline.hyperlink;
                if hyperlink.is_none()
                    && let Some(scheme) = span.inline.link_from_text
                {
                    // The address is the run's own text: a bare `<email>`
                    // with no href. A JATS `uri` or `ext-link` does not
                    // take this path: a missing or invalid href stays
                    // plain text.
                    let run: String = text
                        .chars()
                        .skip(range.start as usize)
                        .take((range.end - range.start) as usize)
                        .collect();
                    if !run.is_empty() {
                        hyperlink = Some(format!("{scheme}{run}"));
                    }
                }
                Some(pb::InlineSpan {
                    range: Some(range),
                    styles: span.inline.styles.iter().map(|s| *s as i32).collect(),
                    hyperlink,
                    references: span.inline.references,
                    reference_kind: span.inline.reference_kind as i32,
                    element_name: span.element_name,
                    namespace: span.namespace,
                    attributes: span.attributes,
                })
            })
            .collect()
    }

    pub(super) fn finish_capture(&mut self) -> Result<(), ParseError> {
        let Some(capture) = self.capture.take() else {
            return Ok(());
        };
        let (text, positions) = collapse_positions(&capture.text);
        if text.is_empty() {
            return Ok(());
        }
        let spans = Self::finish_spans(capture.spans, &text, &positions);
        // The end tag has just been read, so the reader's position is one
        // past the last byte of the element.
        let byte_end = self.xml.buffer_position();
        if capture.kind == CaptureKind::AltText {
            self.record_alt_text(&text);
            return Ok(());
        }
        if capture.kind == CaptureKind::Caption {
            // The caption belongs to the table that follows it inside the
            // same wrapper; `wrapper_depth` is where it gives up waiting. A
            // caption already waiting is emitted first rather than replaced:
            // a float may carry several, and only the last one reaches it.
            self.flush_pending_caption()?;
            self.pending_caption = Some(PendingCaption {
                text,
                path: capture.path,
                element_id: capture.element_id,
                element_name: capture.element_name,
                namespace: capture.namespace,
                byte_start: capture.byte_start,
                byte_end,
                from_cdata: capture.from_cdata,
                spans,
                wrapper_depth: capture.depth.saturating_sub(1),
            });
            return Ok(());
        }
        let item = pb::TextItem {
            index: self.next_index(),
            label: capture.spec.label as i32,
            role: capture.spec.role,
            text,
            level: capture.spec.level,
            ordinal: capture.spec.ordinal,
            path: capture.path,
            element_id: capture.element_id,
            attributes: capture.attributes,
            source: Some(self.source.clone()),
            // A single XML document has no pages and no boxes; the archive
            // driver is the only one in this service with geometry to state.
            bbox: None,
            page_no: None,
            spans,
            element_name: capture.element_name,
            namespace: capture.namespace,
            byte_start: Some(capture.byte_start),
            byte_end: Some(byte_end),
            from_cdata: capture.from_cdata,
            list_depth: capture.list.map(|list| list.depth),
            enumerated: capture.list.is_some_and(|list| list.ordered),
            // Word boxes come from OCR, and a single XML document is not
            // OCR: there is nothing marking a word inside a paragraph.
            words: Vec::new(),
            alt_text: None,
        };
        self.counts.text_items += 1;
        self.send(pb::parse_xml_response::Event::TextItem(item))
    }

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
            // A single XML document has no pages and no boxes; the archive
            // driver is the only one in this service with geometry to state.
            bbox: None,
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

    /// Hold a graphic that sits inside an open JATS figure.
    ///
    /// Returns true when the graphic belongs to a figure, whether or not it
    /// produced a picture: the figure still has to count it when it decides
    /// whether a single rendition's `alt-text` is unambiguous.
    fn hold_figure_graphic(&mut self, local: &str, item: Option<pb::TextItem>) -> bool {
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
    fn record_alt_text(&mut self, text: &str) {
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
    /// unambiguous alternative text attached.
    fn flush_pending_figure(&mut self) -> Result<(), ParseError> {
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
        Ok(())
    }

    // -------------------------------------------------------------- machinery

    /// Drop an element and everything under it, and say so on the trailer.
    ///
    /// `WARNING_CODE_UNMAPPED_ELEMENT` is documented as meaning exactly
    /// this, and the skip used to be silent: publication dates, licence
    /// terms, funding, classification codes and cited-reference lists left
    /// no trace at all. The message names the element so the trailer says
    /// which mapping is missing rather than only that one is.
    fn skip_subtree(&mut self, local: &str, qname: &str) -> Result<(), ParseError> {
        self.count_child(local, qname);
        self.warn(
            pb::WarningCode::UnmappedElement,
            &format!("<{qname}> has no mapping and its subtree was skipped"),
        );
        self.consume_subtree()
    }

    /// Consume the current element's subtree, from just after its start tag
    /// through its matching end tag.
    pub(super) fn consume_subtree(&mut self) -> Result<(), ParseError> {
        let mut depth = 1usize;
        loop {
            match self.next_step()? {
                Step::Start { .. } => {
                    depth += 1;
                    self.counts.elements_visited += 1;
                }
                Step::End => {
                    depth -= 1;
                    if depth == 0 {
                        return Ok(());
                    }
                }
                Step::Eof => {
                    return Err(ParseError::Truncated(
                        "input ended inside a skipped element".to_owned(),
                    ));
                }
                _ => {}
            }
        }
    }

    /// Read one XML event and copy it into owned data.
    pub(super) fn next_step(&mut self) -> Result<Step, ParseError> {
        self.input.check()?;
        self.buf.clear();
        // Where this event begins. The reader reports where it has read to,
        // so the offset of a start tag is the position before the read, and
        // the offset past an end tag is the position after it.
        self.event_start = self.xml.buffer_position();
        let (resolved, event) = self
            .xml
            .read_resolved_event_into(&mut self.buf)
            .map_err(|e| convert_error(&e, self.input))?;
        let step = match event {
            Event::Start(start) => {
                if self.open_elements >= MAX_DEPTH {
                    return Err(ParseError::Refused(format!(
                        "elements nest deeper than {MAX_DEPTH} levels"
                    )));
                }
                self.open_elements += 1;
                let qname = start.name().as_ref().to_owned();
                let local = start.local_name().as_ref().to_owned();
                let namespace = match resolved {
                    ResolveResult::Bound(ns) => ns.as_ref().to_owned(),
                    ResolveResult::Unbound | ResolveResult::Unknown(_) => String::new(),
                };
                let mut attrs = Vec::new();
                for attribute in start.attributes() {
                    let attribute = attribute.map_err(|e| ParseError::Malformed(e.to_string()))?;
                    let key = attribute.key.as_ref().to_owned();
                    let value = attribute_value(&attribute);
                    attrs.push((key, value));
                }
                Step::Start {
                    namespace,
                    local,
                    qname,
                    attrs: Attrs(attrs),
                }
            }
            // `expand_empty_elements` turns `<a/>` into Start + End, so an
            // Empty event never reaches here.
            Event::Empty(_) => unreachable!("empty elements are expanded"),
            Event::End(_) => {
                self.open_elements = self.open_elements.saturating_sub(1);
                Step::End
            }
            Event::Text(text) => {
                let content = text.xml10_content().into_owned();
                // A reference is its own event, so an `&` left in text is
                // one the reader let through as dangling, which it only does
                // when the caller opted in to repair.
                if let Some(repairs) = self.repairs.as_ref() {
                    let dangling = content.matches('&').count();
                    repairs.add(u64::try_from(dangling).unwrap_or(u64::MAX));
                }
                Step::Text(content)
            }
            Event::CData(cdata) => Step::CData(cdata.into_inner().into_owned()),
            Event::GeneralRef(reference) => {
                let name = reference.into_inner().into_owned();
                let resolved = resolve_reference(&name);
                Step::GeneralRef { name, resolved }
            }
            Event::Decl(decl) => {
                let version = decl.version().ok().map(std::borrow::Cow::into_owned);
                let encoding = decl
                    .encoding()
                    .and_then(Result::ok)
                    .map(std::borrow::Cow::into_owned);
                Step::Declaration { version, encoding }
            }
            Event::DocType(doctype) => Step::DocType(doctype.into_inner().into_owned()),
            Event::Comment(_) => Step::Ignorable,
            Event::PI(pi) => Step::ProcessingInstruction(pi_target(&pi.into_inner())),
            Event::Eof => Step::Eof,
        };
        Ok(step)
    }

    pub(super) fn push_frame(&mut self, local: &str, qname: &str) {
        self.push_frame_list(local, qname, None);
    }

    /// Push a frame that may be a list container, so the items under it can
    /// count their nesting.
    pub(super) fn push_frame_list(&mut self, local: &str, qname: &str, list: Option<bool>) {
        let position = self.count_child(local, qname);
        self.stack.push(Frame {
            local: local.to_owned(),
            qname: qname.to_owned(),
            position,
            children: HashMap::new(),
            list,
            own: None,
        });
    }

    /// The list this element sits in, as its nesting depth and whether it is
    /// ordered. `None` means no list container is open at all, which is what
    /// a dialect with no list vocabulary always reports.
    fn open_list(&self) -> Option<ListPlacement> {
        let depth = self.stack.iter().filter(|f| f.list.is_some()).count();
        let ordered = self
            .stack
            .iter()
            .rev()
            .find_map(|f| f.list)
            .unwrap_or_default();
        (depth > 0).then(|| ListPlacement {
            depth: u32::try_from(depth).unwrap_or(u32::MAX),
            ordered,
        })
    }

    /// Record that a child with this name was seen and return its 1-based
    /// position among same-named siblings.
    ///
    /// Called for skipped subtrees too, so a later sibling's positional path
    /// stays correct even when what came before it produced no events.
    pub(super) fn count_child(&mut self, _local: &str, qname: &str) -> usize {
        let Some(parent) = self.stack.last_mut() else {
            return 1;
        };
        let counter = parent.children.entry(qname.to_owned()).or_insert(0);
        *counter += 1;
        *counter
    }

    /// Positional path of the element on top of the stack.
    pub(super) fn path(&self) -> String {
        let mut path = String::new();
        for frame in &self.stack {
            path.push('/');
            path.push_str(&frame.qname);
            if frame.position > 1 {
                path.push('[');
                path.push_str(&frame.position.to_string());
                path.push(']');
            }
        }
        path
    }

    /// Heading depth implied by how many section containers are open.
    pub(super) fn section_level(&self) -> u32 {
        let containers = dialect::section_containers(self.dialect);
        let depth = self
            .stack
            .iter()
            .filter(|f| containers.contains(&f.local.as_str()))
            .count();
        u32::try_from(depth).unwrap_or(u32::MAX).max(1)
    }

    /// Attributes to report on an item, if the caller asked for them.
    ///
    /// Namespace declarations are dropped: they are not content, they are on
    /// every root element of every document, and the resolved namespace is
    /// already reported where it matters.
    pub(super) fn reportable_attributes(&self, attrs: &Attrs) -> Vec<pb::Attribute> {
        if !self.config.include_attributes {
            return Vec::new();
        }
        attrs
            .0
            .iter()
            .filter(|(key, _)| key != "xmlns" && !key.starts_with("xmlns:"))
            .map(|(name, value)| pb::Attribute {
                name: name.clone(),
                value: value.clone(),
            })
            .collect()
    }

    pub(super) fn text_item(
        &mut self,
        label: pb::XmlItemLabel,
        role: &str,
        text: String,
        namespace: &str,
        qname: &str,
        attrs: &Attrs,
    ) -> pb::TextItem {
        pb::TextItem {
            index: self.next_index(),
            label: label as i32,
            role: role.to_owned(),
            text,
            level: None,
            ordinal: None,
            path: self.path(),
            element_id: attrs.get("id").map(str::to_owned),
            attributes: self.reportable_attributes(attrs),
            source: Some(self.source.clone()),
            bbox: None,
            page_no: None,
            // An item whose text came from an attribute has no inline
            // markup by construction: there is no element content to mark.
            spans: Vec::new(),
            element_name: qname.to_owned(),
            namespace: namespace.to_owned(),
            // And no byte range either: the item's text is an attribute
            // value, so there is no run of source bytes it is the text of,
            // and the element's own range would name bytes this text is not
            // in.
            byte_start: None,
            byte_end: None,
            from_cdata: false,
            // An `AttrText` item is a picture reference, never a list item.
            list_depth: None,
            enumerated: false,
            words: Vec::new(),
            alt_text: None,
        }
    }

    /// Record a processing instruction on the trailer rather than dropping
    /// it in silence.
    ///
    /// An instruction is addressed to an application, and this service is
    /// not that application: it does not act on one, and acting on one would
    /// be exactly the "resolve what the document asks for" the security
    /// policy refuses. But it is content the source put in the document, and
    /// `WARNING_CODE_UNMAPPED_ELEMENT` is documented as meaning "this was
    /// skipped", which is the truth about it.
    fn warn_processing_instruction(&mut self, target: &str) {
        let target = if target.is_empty() { "?" } else { target };
        self.warn(
            pb::WarningCode::UnmappedElement,
            &format!(
                "processing instruction <?{target}?> has no mapping and was not acted on; this \
                 service resolves nothing a document asks it to"
            ),
        );
    }

    /// Count one inline run an element held past [`MAX_INLINE_SPANS`]: its
    /// text stays in the item, and only its markup is not recorded.
    pub(super) fn warn_span_cap(&mut self) {
        self.warn(
            pb::WarningCode::LimitReached,
            &format!(
                "an element held more than {MAX_INLINE_SPANS} inline runs: the text of the rest \
                 is kept and their markup is not recorded"
            ),
        );
    }

    pub(super) fn next_index(&mut self) -> u64 {
        let index = self.index;
        self.index += 1;
        index
    }

    pub(super) fn warn(&mut self, code: pb::WarningCode, message: &str) {
        super::record_warning(&mut self.warnings, code, message);
    }

    pub(super) fn emit_doclang_page(&mut self, page_no: u32) -> Result<(), ParseError> {
        self.doclang_page = Some(page_no);
        self.counts.pages += 1;
        self.send(pb::parse_xml_response::Event::Page(pb::Page {
            page_no,
            width: None,
            height: None,
            unit: String::new(),
            member: None,
            source: Some(self.source.clone()),
        }))
    }

    pub(super) fn send(
        &mut self,
        mut event: pb::parse_xml_response::Event,
    ) -> Result<(), ParseError> {
        if let pb::parse_xml_response::Event::TextItem(item) = &mut event
            && item.page_no.is_none()
        {
            item.page_no = self.doclang_page;
        }
        if (self.emit)(pb::ParseXmlResponse { event: Some(event) }) {
            Ok(())
        } else {
            Err(ParseError::ConsumerGone)
        }
    }

    pub(super) fn emit_status(&mut self) -> Result<(), ParseError> {
        if let Some(repaired) = self.repairs.as_ref().map(super::RepairTally::count)
            && repaired > 0
        {
            // Inserted past the bound on warning kinds: it is one fixed
            // kind, and a repair the trailer does not mention is a silent
            // one, which is what the option promises never to be.
            self.warnings.insert(
                (
                    pb::WarningCode::TextRepaired as i32,
                    "unescaped text was repaired before parsing because \
                     repair_unescaped_text was set"
                        .to_owned(),
                ),
                repaired,
            );
        }
        let warnings = self
            .warnings
            .iter()
            .map(|((code, message), count)| pb::ParseWarning {
                code: *code,
                message: message.clone(),
                count: *count,
            })
            .collect();
        let status = pb::ParseStatus {
            dialect: self.dialect.to_proto() as i32,
            counts: Some(self.counts),
            warnings,
            bytes_consumed: self.input.bytes(),
            elapsed_millis: u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX),
        };
        self.send(pb::parse_xml_response::Event::Status(status))
    }
}

/// The target of a processing instruction: everything up to the first
/// whitespace, which is what the XML grammar defines a target to be.
///
/// The instruction's data is deliberately not carried into the warning: it
/// is addressed to an application, it can be arbitrarily long, and the
/// warning table aggregates by message, so a document with a thousand
/// distinct instruction bodies would mint a thousand warning kinds.
fn pi_target(inner: &str) -> String {
    inner.split_whitespace().next().unwrap_or("").to_owned()
}

/// Every attribute of the root element except its namespace declarations.
///
/// The root never becomes an item, so `reportable_attributes` never sees it
/// and `ParseOptions.include_attributes` cannot reach it. These are carried
/// unconditionally instead: there is one root element per document, and the
/// attributes on it are the document's own statement about itself.
pub(crate) fn root_attributes(attrs: &Attrs) -> Vec<pb::Attribute> {
    attrs
        .0
        .iter()
        .filter(|(key, _)| key != "xmlns" && !key.starts_with("xmlns:"))
        .map(|(name, value)| pb::Attribute {
            name: name.clone(),
            value: value.clone(),
        })
        .collect()
}

/// The namespace declarations of the root element, decoded into bindings.
///
/// These are filtered out of every item's attributes as "not content", which
/// is true and is also why a `TextItem.path` written in qualified names had
/// nothing to resolve those names against.
pub(crate) fn namespace_bindings(attrs: &Attrs) -> Vec<pb::NamespaceBinding> {
    attrs
        .0
        .iter()
        .filter_map(|(key, value)| {
            let prefix = if key == "xmlns" {
                ""
            } else {
                key.strip_prefix("xmlns:")?
            };
            Some(pb::NamespaceBinding {
                prefix: prefix.to_owned(),
                uri: value.clone(),
            })
        })
        .collect()
}

/// The schema documents the root associates with the instance.
///
/// `xsi:schemaLocation` is a whitespace-separated sequence of alternating
/// namespace URIs and locations; a trailing namespace with no location is
/// malformed and is dropped rather than paired with an empty string.
/// `xsi:noNamespaceSchemaLocation` is a bare location for unqualified
/// content, which is the empty-namespace pair.
pub(crate) fn schema_locations(attrs: &Attrs) -> Vec<pb::SchemaLocation> {
    let mut locations = Vec::new();
    if let Some(raw) = attrs.get("schemaLocation") {
        let mut tokens = raw.split_whitespace();
        while let (Some(namespace), Some(location)) = (tokens.next(), tokens.next()) {
            locations.push(pb::SchemaLocation {
                namespace: namespace.to_owned(),
                location: location.to_owned(),
            });
        }
    }
    if let Some(location) = attrs.get("noNamespaceSchemaLocation") {
        locations.push(pb::SchemaLocation {
            namespace: String::new(),
            location: location.to_owned(),
        });
    }
    locations
}

/// Whether `text` is nothing but XML whitespace (space, tab, CR, LF).
fn is_xml_whitespace(text: &str) -> bool {
    text.bytes()
        .all(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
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
