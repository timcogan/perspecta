use std::sync::{Arc, Weak};

use eframe::egui::AtomExt;

use super::*;
use crate::dicom::{
    load_full_metadata_from_source, FullMetadataField, FullMetadataItem, FullMetadataValue,
};

const METADATA_OVERLAY_TEXT_BACKGROUND: egui::Color32 = egui::Color32::from_black_alpha(128);

#[derive(Default)]
pub(super) struct MetadataSearch {
    query: String,
    source: Option<Weak<[FullMetadataField]>>,
    matches: Option<Vec<MetadataMatch>>,
}

// Keep original field and item indices so filtering preserves order and item numbers.
struct MetadataMatch {
    index: usize,
    // A sequence with no matching descendants matched its own label. Keep it browsable.
    children: Vec<MetadataMatch>,
}

impl MetadataSearch {
    fn field_id() -> egui::Id {
        egui::Id::unique("full-metadata-search")
    }

    fn show(&mut self, ui: &mut egui::Ui, metadata: &Arc<[FullMetadataField]>) -> bool {
        let id = Self::field_id();
        let source = Arc::downgrade(metadata);
        let new_source = self.source.as_ref().is_none_or(|old| !old.ptr_eq(&source));
        if new_source {
            self.source = Some(source);
            self.query.clear();
            self.matches = None;
            // Do not carry the text editor's undo history between objects or popup sessions.
            egui::text_edit::TextEditState::default().store(ui.ctx(), id);
        }

        let changed = ui.horizontal(|ui| self.search_bar(ui, id)).inner;
        if changed {
            let query = self.query.trim().to_lowercase();
            self.matches = (!query.is_empty()).then(|| matching_fields(metadata, &query));
        }
        changed || new_source
    }

    fn search_bar(&mut self, ui: &mut egui::Ui, id: egui::Id) -> bool {
        egui::WidgetAtom::new(egui::Atom::paint([14.0, 14.0], Self::paint_search_icon)).show(ui);
        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
            let clear = ui
                .add_enabled(!self.query.is_empty(), egui::Button::new("Clear"))
                .clicked();
            if clear {
                self.query.clear();
            }
            // egui uses the first hint atom's bounds to paint the empty field's caret.
            let spacer = egui::Atom::grow().atom_size(egui::vec2(
                0.0,
                ui.text_style_height(&egui::TextStyle::Body),
            ));
            let edit = ui
                .add(
                    egui::TextEdit::singleline(&mut self.query)
                        .id(id)
                        .desired_width(f32::INFINITY)
                        .hint_text((
                            spacer.clone(),
                            "Search by keyword, tag, VR, or value".atom_shrink(true),
                            spacer,
                        )),
                )
                .accessible_name("Search metadata");
            if clear {
                edit.request_focus();
            }
            clear || edit.changed()
        })
        .inner
    }

    fn paint_search_icon(ui: &egui::Ui, args: egui::AtomPaintArgs) {
        let stroke = egui::Stroke::new(ICON_STROKE_WIDTH, args.fallback_text_color);
        let center = args.rect.center() - egui::Vec2::splat(1.5);
        ui.painter().circle_stroke(center, 4.5, stroke);
        ui.painter().line_segment(
            [
                center + egui::Vec2::splat(3.2),
                args.rect.right_bottom() - egui::Vec2::splat(1.0),
            ],
            stroke,
        );
    }
}

fn matching_fields(fields: &[FullMetadataField], query: &str) -> Vec<MetadataMatch> {
    let contains = |text: &str| text.to_lowercase().contains(query);
    let mut matches = Vec::new();
    for (index, field) in fields.iter().enumerate() {
        let mut children = Vec::new();
        let direct_match = contains(&field.keyword) || contains(&field.tag) || contains(&field.vr);
        match &field.value {
            FullMetadataValue::Scalar(value) if !direct_match && !contains(value) => continue,
            FullMetadataValue::Scalar(_) => {}
            FullMetadataValue::Sequence(items) => {
                for (index, item) in items.iter().enumerate() {
                    let fields = matching_fields(&item.fields, query);
                    if !fields.is_empty() {
                        children.push(MetadataMatch {
                            index,
                            children: fields,
                        });
                    }
                }
                if !direct_match && children.is_empty() {
                    continue;
                }
            }
        }
        matches.push(MetadataMatch { index, children });
    }
    matches
}

fn visible_entries(
    len: usize,
    matches: Option<&[MetadataMatch]>,
) -> impl Iterator<Item = (usize, Option<&[MetadataMatch]>)> {
    let count = matches.map_or(len, |entries| entries.len());
    (0..count).map(move |i| match matches {
        None => (i, None),
        Some(entries) => {
            let entry = &entries[i];
            (
                entry.index,
                (!entry.children.is_empty()).then_some(entry.children.as_slice()),
            )
        }
    })
}

impl DicomViewerApp {
    pub(super) fn focus_metadata_search_on_press(&self, ctx: &egui::Context) {
        if !self.full_metadata_popup_open || !ctx.input(|i| i.pointer.primary_pressed()) {
            return;
        }
        // TextEdit normally takes focus after processing keyboard events. Give the
        // field the first keystroke even when it arrives with the pointer press.
        if let Some(field) = ctx.read_response(MetadataSearch::field_id()) {
            if field.clicked() || field.is_pointer_button_down_on() {
                field.request_focus();
            }
        }
    }

    pub(super) fn active_full_metadata(&self) -> Option<Arc<[FullMetadataField]>> {
        if self.image.is_some() || self.loaded_mammo_count() > 0 {
            self.active_image()?.loaded_full_metadata()
        } else {
            self.report
                .as_ref()
                .map(|report| Arc::clone(&report.full_metadata))
        }
    }

    pub(super) fn can_toggle_full_metadata_popup(&self) -> bool {
        self.pending_history_open_id.is_none() && self.has_active_full_metadata()
    }

    pub(super) fn toggle_full_metadata_popup(&mut self) {
        if !self.can_toggle_full_metadata_popup() {
            return;
        }
        if self.full_metadata_popup_open {
            self.close_full_metadata_popup();
        } else {
            self.full_metadata_popup_open = true;
        }
    }

    pub(super) fn close_full_metadata_popup(&mut self) {
        self.full_metadata_popup_open = false;
        self.metadata_search = MetadataSearch::default();
    }

    pub(super) fn poll_full_metadata_load(&mut self, ctx: &egui::Context) {
        let Some(receiver) = self.full_metadata_receiver.as_ref() else {
            return;
        };

        let mut loaded_results = Vec::new();
        loop {
            match receiver.try_recv() {
                Ok(result) => loaded_results.push(result),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    self.full_metadata_receiver = None;
                    self.full_metadata_sender = None;
                    break;
                }
            }
        }

        let mut updated = false;
        for result in loaded_results {
            updated |= self.apply_full_metadata_load_result(result);
        }

        if updated {
            ctx.request_repaint();
        }
    }

    pub(super) fn show_metadata_ui(&mut self, ctx: &egui::Context) {
        let has_full_metadata = self.has_active_full_metadata();
        let toggle_enabled = has_full_metadata && self.can_toggle_full_metadata_popup();
        let toggle_shortcut = self.keyboard_shortcuts.key(ShortcutAction::ToggleMetadata);
        let open_requested = self
            .active_metadata()
            .map(|metadata| {
                Self::show_summary_metadata_overlay(
                    ctx,
                    metadata,
                    &self.visible_metadata_fields,
                    toggle_enabled,
                    toggle_shortcut,
                )
            })
            .unwrap_or(false);

        if open_requested && toggle_enabled {
            self.full_metadata_popup_open = true;
        }
        if !self.full_metadata_popup_open {
            return;
        }
        if !has_full_metadata {
            self.close_full_metadata_popup();
            return;
        }

        self.ensure_active_full_metadata_loading(ctx);

        let mut popup_open = true;
        if self.active_full_metadata_loading() {
            // The search field is absent while loading. Drop the previous object's
            // filter even if the user switches back before this load completes.
            self.metadata_search = MetadataSearch::default();
            Self::show_full_metadata_loading_popup(ctx, &mut popup_open);
            ctx.request_repaint_after(Duration::from_millis(16));
        } else if let Some(metadata) = self.active_full_metadata() {
            Self::show_full_metadata_popup(
                ctx,
                &metadata,
                &mut popup_open,
                &mut self.metadata_search,
            );
        } else {
            popup_open = false;
        }
        if !popup_open {
            self.close_full_metadata_popup();
        }
    }

    fn has_active_full_metadata(&self) -> bool {
        if let Some(image) = self.active_image() {
            image.has_full_metadata()
        } else {
            self.report
                .as_ref()
                .is_some_and(|report| !report.full_metadata.is_empty())
        }
    }

    fn active_full_metadata_loading(&self) -> bool {
        self.active_image()
            .is_some_and(DicomImage::full_metadata_loading)
    }

    fn ensure_active_full_metadata_loading(&mut self, ctx: &egui::Context) {
        let Some(sender) = self.full_metadata_sender.clone() else {
            return;
        };
        let Some(image) = self.active_image_mut() else {
            return;
        };
        let Some(source) = image.begin_full_metadata_load() else {
            return;
        };

        #[cfg(target_arch = "wasm32")]
        let web_load_guard = self.begin_web_load_in_flight(ctx);
        crate::platform::spawn(move || {
            #[cfg(target_arch = "wasm32")]
            let _web_load_guard = web_load_guard;
            let result = match load_full_metadata_from_source(&source) {
                Ok(metadata) => FullMetadataLoadResult::Loaded { source, metadata },
                Err(_) => FullMetadataLoadResult::Failed { source },
            };
            let _ = sender.send(result);
        });
        ctx.request_repaint_after(Duration::from_millis(16));
    }

    fn apply_full_metadata_load_result(&mut self, result: FullMetadataLoadResult) -> bool {
        match result {
            FullMetadataLoadResult::Loaded { source, metadata } => {
                if let Some(image) = self.image.as_mut() {
                    if image.finish_full_metadata_load(&source, Arc::clone(&metadata)) {
                        return true;
                    }
                }

                for viewport in self.mammo_group.iter_mut().filter_map(Option::as_mut) {
                    if viewport
                        .image
                        .finish_full_metadata_load(&source, Arc::clone(&metadata))
                    {
                        return true;
                    }
                }

                false
            }
            FullMetadataLoadResult::Failed { source } => {
                if let Some(image) = self.image.as_mut() {
                    if image.finish_full_metadata_load_failure(&source) {
                        log::warn!("Could not load full metadata");
                        return true;
                    }
                }

                for viewport in self.mammo_group.iter_mut().filter_map(Option::as_mut) {
                    if viewport.image.finish_full_metadata_load_failure(&source) {
                        log::warn!("Could not load full metadata");
                        return true;
                    }
                }

                false
            }
        }
    }

    fn show_summary_metadata_overlay(
        ctx: &egui::Context,
        metadata: &[(String, String)],
        visible_metadata_fields: &HashSet<String>,
        toggle_enabled: bool,
        toggle_shortcut: egui::Key,
    ) -> bool {
        let overlay_height = (ctx.content_rect().height() * 0.62).max(180.0);
        let mut open_requested = false;
        egui::Area::new(egui::Id::unique("metadata-overlay-left"))
            .order(egui::Order::Foreground)
            .anchor(egui::Align2::LEFT_TOP, egui::vec2(10.0, 36.0))
            .show(ctx, |ui| {
                ui.set_min_width(300.0);
                ui.set_max_width(300.0);
                ui.set_max_height(overlay_height);
                egui::ScrollArea::vertical()
                    .id_salt("metadata-overlay-scroll")
                    .show(ui, |ui| {
                        let mut shown_count = 0usize;
                        for (key, value) in metadata {
                            if !visible_metadata_fields.contains(key.as_str()) {
                                continue;
                            }
                            shown_count = shown_count.saturating_add(1);
                            ui.horizontal_wrapped(|ui| {
                                ui.monospace(Self::metadata_overlay_text(key));
                                ui.label(Self::metadata_overlay_text(value));
                            });
                        }
                        if shown_count == 0 {
                            ui.label(Self::metadata_overlay_text("No metadata fields selected."));
                        }

                        ui.add_space(ui.spacing().item_spacing.y);
                        let action_label =
                            format!("View all fields ({})", toggle_shortcut.symbol_or_name());
                        if Self::metadata_overlay_action(ui, &action_label, toggle_enabled)
                            .clicked()
                        {
                            open_requested = true;
                        }
                    });
            });
        open_requested
    }

    fn metadata_overlay_text(text: impl Into<String>) -> egui::RichText {
        egui::RichText::new(text).background_color(METADATA_OVERLAY_TEXT_BACKGROUND)
    }

    fn metadata_overlay_action(ui: &mut egui::Ui, text: &str, enabled: bool) -> egui::Response {
        let font_id = egui::TextStyle::Body.resolve(ui.style());
        let mut layout_job = egui::text::LayoutJob::default();
        Self::metadata_overlay_text(text).font(font_id).append_to(
            &mut layout_job,
            ui.style(),
            egui::FontSelection::Default,
            egui::Align::BOTTOM,
        );
        let sizing_galley = ui.painter().layout_job(layout_job.clone());
        let sense = if enabled {
            egui::Sense::click()
        } else {
            egui::Sense::hover()
        };
        let (rect, response) = ui.allocate_exact_size(sizing_galley.size(), sense);
        let response = if enabled {
            response.on_hover_cursor(egui::CursorIcon::PointingHand)
        } else {
            response
        };
        let color = if enabled && response.hovered() {
            egui::Color32::WHITE
        } else if enabled {
            ui.visuals().weak_text_color()
        } else {
            ui.visuals().weak_text_color().gamma_multiply(0.65)
        };
        for section in &mut layout_job.sections {
            section.format.color = color;
        }
        let galley = ui.painter().layout_job(layout_job);
        ui.painter().galley(rect.left_top(), galley, color);
        response
    }

    fn show_full_metadata_popup(
        ctx: &egui::Context,
        metadata: &Arc<[FullMetadataField]>,
        popup_open: &mut bool,
        search: &mut MetadataSearch,
    ) {
        Self::with_full_metadata_popup_window(ctx, popup_open, |ui| {
            let search_changed = search.show(ui, metadata);
            ui.add_space(6.0);
            let mut scroll = egui::ScrollArea::vertical()
                .id_salt("full-metadata-popup-scroll")
                .auto_shrink([false, false]);
            if search_changed {
                scroll = scroll.vertical_scroll_offset(0.0);
            }
            scroll.show(ui, |ui| {
                if metadata.is_empty() {
                    ui.label("No metadata fields available.");
                } else if matches!(search.matches.as_deref(), Some([])) {
                    ui.label("No matching metadata fields.");
                } else {
                    Self::show_full_metadata_fields(
                        ui,
                        metadata,
                        search.matches.as_deref(),
                        search_changed,
                    );
                }
            });
        });
    }

    fn show_full_metadata_loading_popup(ctx: &egui::Context, popup_open: &mut bool) {
        Self::with_full_metadata_popup_window(ctx, popup_open, |ui| {
            ui.label("Loading metadata fields...");
        });
    }

    fn with_full_metadata_popup_window(
        ctx: &egui::Context,
        popup_open: &mut bool,
        add_contents: impl FnOnce(&mut egui::Ui),
    ) {
        let popup_id = egui::Id::unique("full-metadata-popup");
        let screen_rect = ctx.content_rect();
        let default_size = egui::vec2(
            (screen_rect.width() * 0.74).clamp(520.0, 980.0),
            (screen_rect.height() * 0.76).clamp(360.0, 760.0),
        );

        Self::with_centered_popup_window(
            ctx,
            popup_open,
            popup_id,
            "Metadata fields",
            |window| {
                let mut title_frame =
                    egui::Frame::window(&ctx.global_style()).stroke(egui::Stroke::NONE);
                // The content's top margin already separates the search row from the title.
                title_frame.inner_margin.bottom = 0;
                window.default_size(default_size).title_frame(title_frame)
            },
            add_contents,
        );
    }

    fn show_full_metadata_fields(
        ui: &mut egui::Ui,
        fields: &[FullMetadataField],
        matches: Option<&[MetadataMatch]>,
        expand_matches: bool,
    ) {
        for (index, items) in visible_entries(fields.len(), matches) {
            ui.push_id(index, |ui| {
                Self::show_full_metadata_field(ui, &fields[index], items, expand_matches)
            });
            ui.add_space(4.0);
        }
    }

    fn show_full_metadata_field(
        ui: &mut egui::Ui,
        field: &FullMetadataField,
        matching_items: Option<&[MetadataMatch]>,
        expand_matches: bool,
    ) {
        match &field.value {
            FullMetadataValue::Scalar(value) => {
                ui.horizontal_wrapped(|ui| {
                    ui.monospace(Self::full_metadata_field_label(field));
                    ui.label(egui::RichText::new(format!("[{}]", field.vr)).weak());
                    if value.is_empty() {
                        ui.label(egui::RichText::new("<empty>").italics().weak());
                    } else {
                        ui.label(value);
                    }
                });
            }
            FullMetadataValue::Sequence(items) => {
                egui::CollapsingHeader::new(format!(
                    "{} [{}] ({} items)",
                    Self::full_metadata_field_label(field),
                    field.vr,
                    items.len()
                ))
                .id_salt(("sequence", matching_items.is_some()))
                .default_open(matching_items.is_some())
                .open((expand_matches && matching_items.is_some()).then_some(true))
                .show(ui, |ui| {
                    for (index, fields) in visible_entries(items.len(), matching_items) {
                        Self::show_full_metadata_item(
                            ui,
                            index,
                            &items[index],
                            fields,
                            expand_matches,
                        );
                        ui.add_space(6.0);
                    }
                });
            }
        }
    }

    fn show_full_metadata_item(
        ui: &mut egui::Ui,
        item_index: usize,
        item: &FullMetadataItem,
        matches: Option<&[MetadataMatch]>,
        expand_matches: bool,
    ) {
        ui.push_id(item_index, |ui| {
            ui.group(|ui| {
                ui.label(egui::RichText::new(format!("Item {}", item_index + 1)).strong());
                ui.add_space(4.0);
                if item.fields.is_empty() {
                    ui.label("No fields.");
                } else {
                    Self::show_full_metadata_fields(ui, &item.fields, matches, expand_matches);
                }
            });
        });
    }

    fn full_metadata_field_label(field: &FullMetadataField) -> String {
        if field.keyword.is_empty() {
            field.tag.clone()
        } else {
            format!("{} {}", field.keyword, field.tag)
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::dicom::StructuredReportDocument;

    fn sample_full_metadata() -> Vec<FullMetadataField> {
        vec![FullMetadataField {
            keyword: "PatientName".to_string(),
            tag: "(0010,0010)".to_string(),
            vr: "PN".to_string(),
            value: FullMetadataValue::Scalar("Doe^Jane".to_string()),
        }]
    }

    fn view_position() -> FullMetadataField {
        FullMetadataField {
            keyword: "ViewPosition".into(),
            tag: "(0018,5101)".into(),
            vr: "CS".into(),
            value: FullMetadataValue::Scalar("LATERAL".into()),
        }
    }

    #[test]
    fn search_matches_partial_keywords_tags_vrs_and_values() {
        let mut fields = sample_full_metadata();
        fields.push(view_position());
        for query in ["position", "0018,51", "cs", "tera"] {
            let matches = matching_fields(&fields, query);
            assert_eq!(matches.len(), 1, "query {query}");
            assert_eq!(matches[0].index, 1);
        }
        assert!(matching_fields(&fields, "missing").is_empty());
    }

    fn content_sequence(items: Vec<FullMetadataItem>) -> FullMetadataField {
        FullMetadataField {
            keyword: "ContentSequence".into(),
            tag: "(0040,A730)".into(),
            vr: "SQ".into(),
            value: FullMetadataValue::Sequence(items),
        }
    }

    #[test]
    fn search_keeps_the_original_path_to_nested_matches() {
        let mut fields = sample_full_metadata();
        fields.push(view_position());
        let nested = content_sequence(vec![FullMetadataItem { fields }]);
        let metadata = [content_sequence(vec![
            FullMetadataItem {
                fields: sample_full_metadata(),
            },
            FullMetadataItem {
                fields: vec![nested],
            },
        ])];

        let matches = matching_fields(&metadata, "lateral");
        let mut path = Vec::new();
        let mut entries = matches.as_slice();
        while let [entry] = entries {
            path.push(entry.index);
            entries = &entry.children;
        }
        assert_eq!(path, [0, 1, 0, 0, 1]);
        assert!(entries.is_empty());
        assert!(matching_fields(&metadata, "missing").is_empty());
    }

    #[test]
    fn search_resets_on_blank_input_and_active_object_changes() {
        let ctx = egui::Context::default();
        let mut search = MetadataSearch::default();
        let mut show = |metadata: &Arc<[FullMetadataField]>, text: &str| {
            let input = egui::RawInput {
                events: vec![egui::Event::Text(text.into())],
                ..Default::default()
            };
            ctx.run_ui(input, |ui| {
                ui.memory_mut(|mem| mem.request_focus(MetadataSearch::field_id()));
                search.show(ui, metadata);
            })
            .drop_without_applying_deltas();
            search.matches.as_ref().map(Vec::len)
        };
        let fields = sample_full_metadata().into();
        assert_eq!(show(&fields, "   "), None);
        assert_eq!(show(&fields, "name"), Some(1));
        assert_eq!(show(&fields, "xyz"), Some(0));
        assert_eq!(show(&vec![view_position()].into(), ""), None);
        assert!(search.query.is_empty());
    }

    fn popup_frame(
        ctx: &egui::Context,
        app: &mut DicomViewerApp,
        events: Vec<egui::Event>,
    ) -> Vec<egui::epaint::ClippedShape> {
        let mut frame = eframe::Frame::_new_kittest();
        let input = egui::RawInput {
            events,
            screen_rect: Some(egui::Rect::from_min_size(
                egui::Pos2::ZERO,
                egui::vec2(1280.0, 800.0),
            )),
            ..Default::default()
        };
        let mut output = ctx.run_ui(input, |ui| eframe::App::ui(app, ui, &mut frame));
        output.textures_delta.clear();
        output.shapes
    }

    fn open_popup(fields: Vec<FullMetadataField>) -> (egui::Context, DicomViewerApp) {
        let mut image = DicomImage::test_stub(None);
        image.full_metadata = fields.into();
        let mut app = DicomViewerApp {
            image: Some(image),
            full_metadata_popup_open: true,
            keyboard_shortcuts: KeyboardShortcuts::default(),
            ..Default::default()
        };
        let ctx = egui::Context::default();
        ctx.global_style_mut(|style| style.animation_time = 0.0);
        // Allow the window to finish sizing before sending pointer events.
        popup_frame(&ctx, &mut app, vec![]);
        popup_frame(&ctx, &mut app, vec![]);
        (ctx, app)
    }

    fn key(key: egui::Key) -> egui::Event {
        egui::Event::Key {
            key,
            physical_key: Some(key),
            pressed: true,
            repeat: false,
            modifiers: egui::Modifiers::NONE,
        }
    }

    fn click(pos: egui::Pos2) -> Vec<egui::Event> {
        let button = |pressed| egui::Event::PointerButton {
            pos,
            button: egui::PointerButton::Primary,
            pressed,
            modifiers: egui::Modifiers::NONE,
        };
        vec![egui::Event::PointerMoved(pos), button(true), button(false)]
    }

    #[test]
    fn typing_in_search_filters_the_popup_without_triggering_shortcuts() {
        let mut fields = sample_full_metadata();
        fields.push(view_position());
        let (ctx, mut app) = open_popup(fields);
        ctx.memory_mut(|mem| mem.request_focus(MetadataSearch::field_id()));
        popup_frame(
            &ctx,
            &mut app,
            vec![key(egui::Key::V), egui::Event::Text("  ViEw  ".into())],
        );
        assert!(app.full_metadata_popup_open);
        let results = app.metadata_search.matches.as_ref().expect("active search");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].index, 1);

        popup_frame(&ctx, &mut app, vec![key(egui::Key::Escape)]);
        assert!(!app.full_metadata_popup_open);
        assert!(app.metadata_search.query.is_empty());
        assert!(app.metadata_search.matches.is_none());
    }

    #[test]
    fn clicking_search_and_typing_in_one_frame_keeps_the_first_character() {
        for (letter, text, released) in [
            (egui::Key::V, "v", true),
            (egui::Key::V, "v", false),
            (egui::Key::A, "a", true),
        ] {
            let (ctx, mut app) = open_popup(vec![view_position()]);
            let search = ctx
                .read_response(MetadataSearch::field_id())
                .expect("search field");
            assert!(!search.has_focus());
            let mut events = click(search.rect.center());
            if !released {
                events.pop();
            }
            events.extend([key(letter), egui::Event::Text(text.into())]);
            popup_frame(&ctx, &mut app, events);
            assert!(app.full_metadata_popup_open);
            assert_eq!(app.metadata_search.query, text);
        }
    }

    #[test]
    fn metadata_shortcut_still_closes_the_popup_when_search_is_unfocused() {
        let (ctx, mut app) = open_popup(vec![view_position()]);
        popup_frame(&ctx, &mut app, vec![key(egui::Key::V)]);
        assert!(!app.full_metadata_popup_open);
    }

    #[test]
    fn switching_back_while_metadata_is_loading_clears_the_search() {
        let (ctx, mut app) = open_popup(vec![view_position()]);
        ctx.memory_mut(|mem| mem.request_focus(MetadataSearch::field_id()));
        popup_frame(&ctx, &mut app, vec![egui::Event::Text("lat".into())]);
        assert!(app.metadata_search.matches.is_some());

        // Mark the second image as loading without starting a worker that could race the test.
        let source =
            crate::app::tests::test_memory_image_source("b.dcm", "1.2", "1.2.3", "1.2.3.4");
        let mut loading = load_dicom(source).expect("synthetic image");
        assert!(loading.begin_full_metadata_load().is_some());
        let original = app.image.replace(loading);
        popup_frame(&ctx, &mut app, vec![]);
        assert!(app.full_metadata_popup_open);
        app.image = original;
        popup_frame(&ctx, &mut app, vec![]);
        assert!(app.full_metadata_popup_open);
        assert!(app.metadata_search.query.is_empty());
        assert!(app.metadata_search.matches.is_none());
    }

    #[test]
    fn changing_the_query_reopens_manually_collapsed_matching_sequences() {
        let sequence = content_sequence(vec![FullMetadataItem {
            fields: vec![view_position()],
        }]);
        let (ctx, mut app) = open_popup(vec![sequence]);
        let label = |shapes: &[egui::epaint::ClippedShape], text: &str| {
            shapes.iter().find_map(|shape| match &shape.shape {
                egui::Shape::Text(t) if t.galley.text().starts_with(text) => {
                    Some(t.pos + t.galley.size() * 0.5)
                }
                _ => None,
            })
        };
        let type_text = |app: &mut DicomViewerApp, text: &str| {
            ctx.memory_mut(|mem| mem.request_focus(MetadataSearch::field_id()));
            popup_frame(&ctx, app, vec![egui::Event::Text(text.into())]);
            popup_frame(&ctx, app, vec![])
        };
        let initial = type_text(&mut app, "lat");
        assert!(label(&initial, "LATERAL").is_some());
        let header = label(&initial, "ContentSequence").expect("sequence header");
        popup_frame(&ctx, &mut app, click(header));
        let collapsed = popup_frame(&ctx, &mut app, vec![]);
        assert!(label(&collapsed, "LATERAL").is_none());
        let changed = type_text(&mut app, "er");
        assert_eq!(app.metadata_search.query, "later");
        assert!(label(&changed, "LATERAL").is_some());

        // Clearing the search restores the original unfiltered expansion state.
        let clear = label(&changed, "Clear").expect("clear button");
        popup_frame(&ctx, &mut app, click(clear));
        let unfiltered = popup_frame(&ctx, &mut app, vec![]);
        assert!(app.metadata_search.query.is_empty());
        assert!(label(&unfiltered, "LATERAL").is_none());
    }

    #[test]
    fn metadata_overlay_text_uses_half_black_background() {
        let mut layout_job = egui::text::LayoutJob::default();
        DicomViewerApp::metadata_overlay_text("Sample text").append_to(
            &mut layout_job,
            &egui::Style::default(),
            egui::FontSelection::Default,
            egui::Align::BOTTOM,
        );

        assert_eq!(layout_job.sections.len(), 1);
        assert_eq!(
            layout_job.sections[0].format.background,
            egui::Color32::from_black_alpha(128)
        );
    }

    #[test]
    fn toggle_full_metadata_popup_requires_active_metadata() {
        let mut app = DicomViewerApp::default();

        app.toggle_full_metadata_popup();

        assert!(!app.full_metadata_popup_open);
    }

    #[test]
    fn toggle_full_metadata_popup_toggles_for_active_image() {
        let mut image = DicomImage::test_stub(None);
        image.full_metadata = sample_full_metadata().into();
        let mut app = DicomViewerApp {
            image: Some(image),
            ..Default::default()
        };

        app.toggle_full_metadata_popup();
        assert!(app.full_metadata_popup_open);

        app.toggle_full_metadata_popup();
        assert!(!app.full_metadata_popup_open);
    }

    #[test]
    fn active_full_metadata_reads_report_when_no_image_is_active() {
        let mut report = StructuredReportDocument::test_stub();
        report.full_metadata = sample_full_metadata().into();
        let app = DicomViewerApp {
            report: Some(report),
            ..Default::default()
        };

        let metadata = app
            .active_full_metadata()
            .expect("report should expose full metadata");

        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata[0].keyword, "PatientName");
    }

    #[test]
    fn close_full_metadata_popup_clears_popup_state() {
        let mut image = DicomImage::test_stub(None);
        image.full_metadata = sample_full_metadata().into();
        let mut app = DicomViewerApp {
            image: Some(image),
            full_metadata_popup_open: true,
            ..Default::default()
        };

        app.close_full_metadata_popup();

        assert!(!app.full_metadata_popup_open);
    }

    #[test]
    fn can_toggle_full_metadata_popup_requires_loaded_metadata() {
        let app = DicomViewerApp::default();

        assert!(!app.can_toggle_full_metadata_popup());
    }

    #[test]
    fn can_toggle_full_metadata_popup_respects_pending_history_transition() {
        let mut image = DicomImage::test_stub(None);
        image.full_metadata = sample_full_metadata().into();
        let app = DicomViewerApp {
            image: Some(image),
            pending_history_open_id: Some("history-entry".to_string()),
            ..Default::default()
        };

        assert!(!app.can_toggle_full_metadata_popup());
    }

    #[test]
    fn toggle_full_metadata_popup_ignores_pending_history_transition() {
        let mut image = DicomImage::test_stub(None);
        image.full_metadata = sample_full_metadata().into();
        let mut app = DicomViewerApp {
            image: Some(image),
            pending_history_open_id: Some("history-entry".to_string()),
            ..Default::default()
        };

        app.toggle_full_metadata_popup();

        assert!(!app.full_metadata_popup_open);
    }
}
