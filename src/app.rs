#[cfg(any(test, target_arch = "wasm32"))]
use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::env;
use std::fs;
#[cfg(not(target_arch = "wasm32"))]
use std::io::Read;
use std::path::{Path, PathBuf};
#[cfg(any(test, target_arch = "wasm32"))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::sync::Arc;
use std::time::Duration;

use eframe::egui::{self, ColorImage, Sense, TextureHandle, TextureOptions};
#[cfg(not(target_arch = "wasm32"))]
use eframe::egui::{ResizeDirection, ViewportCommand};

#[cfg(not(target_arch = "wasm32"))]
use crate::dicom::detect_dicom_prefix_offset;
#[cfg(any(test, target_arch = "wasm32"))]
use crate::dicom::ParametricMapPixelCounter;
use crate::dicom::{
    classify_dicom_path, load_dicom, load_gsps_overlays, load_mammography_cad_sr_overlays,
    load_parametric_map, load_parametric_map_overlays, load_structured_report,
    read_sop_instance_uid, DicomImage, DicomPathKind, DicomSource, DicomSourceMeta,
    FullMetadataField, GspsGraphic, GspsOverlay, GspsUnits, ParametricMapOverlay, SrOverlay,
    SrOverlayLabel, StructuredReportDocument, StructuredReportNode, METADATA_FIELD_NAMES,
};
#[cfg(any(test, target_arch = "wasm32"))]
use crate::dicom::{
    read_dicom_frame_pixel_count, read_dicom_logical_pixel_count, WEB_MAX_RETAINED_PIXELS,
    WEB_PIXEL_LIMIT_MESSAGE,
};
use crate::dicomweb::{
    download_dicomweb_group_request, download_dicomweb_request, DicomWebDownloadResult,
    DicomWebGroupStreamUpdate,
};
use crate::launch::{DicomWebGroupedLaunchRequest, DicomWebLaunchRequest, LaunchRequest};
use crate::mammo::{mammo_image_align, mammo_label, order_mammo_indices, preferred_mammo_slot};
use crate::platform::MonotonicInstant;
use crate::renderer::{blend_rgba_overlay, render_rgb, render_window_level};

mod history;
mod load;
mod measurement;
mod metadata;
mod overlay;
#[cfg(any(test, target_arch = "wasm32"))]
mod web_budget;

#[cfg(any(test, target_arch = "wasm32"))]
use self::history::web_history_entry_pixel_count;
#[cfg(all(test, not(target_arch = "wasm32")))]
use self::history::{
    history_id_from_paths, web_history_retained_entry_flags, HistoryGroupData,
    HistoryGroupViewportData, HistoryReportData, HistoryThumb,
};
use self::history::{
    HistoryEntry, HistoryKind, HistoryPreloadJob, HistoryPreloadJobKey, HistoryPreloadResult,
    HistorySingleData,
};
use self::load::{LocalPrepareResult, PendingLoad, PendingSingleLoad, PreparedLoadPaths};
use self::measurement::{LiveMeasurement, MeasurementGeometry, MeasurementTarget};

const APP_TITLE: &str = "Perspecta Viewer";
const APP_VERSION: &str = env!("PERSPECTA_DISPLAY_VERSION");
const TITLE_TEXT_SIZE: f32 = 14.0;
const HISTORY_MAX_ENTRIES: usize = 24;
const HISTORY_THUMB_MAX_DIM: usize = 96;
const HISTORY_LIST_THUMB_MAX_DIM: f32 = 56.0;
const DEFAULT_CINE_FPS: f32 = 24.0;
const VALID_GROUP_SIZES: &[usize] = &[1, 2, 3, 4, 8];
const DEFAULT_SECONDARY_COLOR: egui::Color32 = egui::Color32::from_rgb(14, 165, 233);
const ICON_STROKE_WIDTH: f32 = 1.25;
const CLOSE_ICON_SIZE_FACTOR: f32 = 0.36;
#[cfg(not(target_arch = "wasm32"))]
const TITLEBAR_MINIMIZE_ICON_HORIZONTAL_PADDING: f32 = 10.0;
#[cfg(not(target_arch = "wasm32"))]
const TITLEBAR_MINIMIZE_ICON_VERTICAL_PADDING: f32 = 9.0;
#[cfg(not(target_arch = "wasm32"))]
const PICKER_DICOM_PREFIX_READ_BYTES: usize = 132;
const PICKER_NO_DICOM_CANDIDATES_MESSAGE: &str =
    "Selected files did not include supported DICOM candidates.";
#[cfg(any(test, target_arch = "wasm32"))]
const WEB_MAX_FILE_BYTES: usize = 512 * 1024 * 1024;
#[cfg(any(test, target_arch = "wasm32"))]
const WEB_MAX_SESSION_BYTES: usize = 1024 * 1024 * 1024;
const TITLEBAR_MAXIMIZE_ICON_MARGIN: f32 = 15.0;
const TITLEBAR_MAXIMIZE_ICON_MIN_SIDE: f32 = 1.0;
const TITLEBAR_RESTORE_ICON_OFFSET_FACTOR: f32 = 0.24;
const TITLEBAR_RESTORE_ICON_MIN_OFFSET: f32 = 1.0;
const ERROR_OVERLAY_CLOSE_BUTTON_SIZE: f32 = 18.0;
const CONTROL_VALUE_WIDTH: f32 = 64.0;
const CONTROL_ACTION_BUTTON_WIDTH: f32 = 110.0;
const FILE_DROP_OVERLAY_WIDTH: f32 = 420.0;
const DICOMWEB_ACTIVE_PENDING_BATCH_SIZE: usize = 8;
const SR_OVERLAY_LABEL_FONT_SIZE: f32 = 11.0;
const SR_OVERLAY_LABEL_OFFSET_X: f32 = 8.0;
const SR_OVERLAY_LABEL_OFFSET_Y: f32 = 8.0;
const SR_OVERLAY_LABEL_PADDING_X: f32 = 6.0;
const SR_OVERLAY_LABEL_PADDING_Y: f32 = 4.0;
const SR_OVERLAY_LABEL_LINE_GAP: f32 = 2.0;

#[derive(Clone, Copy, Debug, PartialEq)]
struct WlOverlayLayout {
    slider_row_width: f32,
    slider_widget_width: f32,
    action_row_width: f32,
    area_width: f32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ShortcutAction {
    ToggleCine,
    ToggleOverlay,
    NextOverlay,
    ToggleMetadata,
}

impl ShortcutAction {
    const ALL: [Self; 4] = [
        Self::ToggleCine,
        Self::ToggleOverlay,
        Self::NextOverlay,
        Self::ToggleMetadata,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::ToggleCine => "Toggle cine mode",
            Self::ToggleOverlay => "Toggle image overlay",
            Self::NextOverlay => "Next image/frame with overlay",
            Self::ToggleMetadata => "Toggle full metadata",
        }
    }

    const fn setting_name(self) -> &'static str {
        match self {
            Self::ToggleCine => "shortcut_toggle_cine",
            Self::ToggleOverlay => "shortcut_toggle_overlay",
            Self::NextOverlay => "shortcut_next_overlay",
            Self::ToggleMetadata => "shortcut_toggle_metadata",
        }
    }

    const fn default_key(self) -> egui::Key {
        match self {
            Self::ToggleCine => egui::Key::C,
            Self::ToggleOverlay => egui::Key::G,
            Self::NextOverlay => egui::Key::N,
            Self::ToggleMetadata => egui::Key::V,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct KeyboardShortcuts {
    toggle_cine: egui::Key,
    toggle_overlay: egui::Key,
    next_overlay: egui::Key,
    toggle_metadata: egui::Key,
}

impl Default for KeyboardShortcuts {
    fn default() -> Self {
        Self {
            toggle_cine: ShortcutAction::ToggleCine.default_key(),
            toggle_overlay: ShortcutAction::ToggleOverlay.default_key(),
            next_overlay: ShortcutAction::NextOverlay.default_key(),
            toggle_metadata: ShortcutAction::ToggleMetadata.default_key(),
        }
    }
}

impl KeyboardShortcuts {
    const fn key(self, action: ShortcutAction) -> egui::Key {
        match action {
            ShortcutAction::ToggleCine => self.toggle_cine,
            ShortcutAction::ToggleOverlay => self.toggle_overlay,
            ShortcutAction::NextOverlay => self.next_overlay,
            ShortcutAction::ToggleMetadata => self.toggle_metadata,
        }
    }

    fn set(&mut self, action: ShortcutAction, key: egui::Key) -> Result<bool, ShortcutAction> {
        if let Some(conflict) = ShortcutAction::ALL
            .into_iter()
            .find(|candidate| *candidate != action && self.key(*candidate) == key)
        {
            return Err(conflict);
        }

        let changed = self.key(action) != key;
        self.set_unchecked(action, key);
        Ok(changed)
    }

    fn reset(&mut self, action: ShortcutAction) -> Result<bool, ShortcutAction> {
        self.set(action, action.default_key())
    }

    fn set_unchecked(&mut self, action: ShortcutAction, key: egui::Key) {
        match action {
            ShortcutAction::ToggleCine => self.toggle_cine = key,
            ShortcutAction::ToggleOverlay => self.toggle_overlay = key,
            ShortcutAction::NextOverlay => self.next_overlay = key,
            ShortcutAction::ToggleMetadata => self.toggle_metadata = key,
        }
    }

    fn has_unique_keys(self) -> bool {
        let mut keys = HashSet::new();
        ShortcutAction::ALL
            .into_iter()
            .all(|action| keys.insert(self.key(action)))
    }
}

fn consume_unmodified_shortcut(input: &mut egui::InputState, key: egui::Key) -> bool {
    if !input.modifiers.matches_exact(egui::Modifiers::NONE) {
        return false;
    }

    let mut consumed = false;
    input.events.retain(|event| {
        let matches = matches!(
            event,
            egui::Event::Key {
                key: event_key,
                modifiers,
                pressed: true,
                ..
            } if *event_key == key && modifiers.matches_exact(egui::Modifiers::NONE)
        );
        consumed |= matches;
        !matches
    });
    consumed
}

struct AppSettings {
    visible_metadata_fields: HashSet<String>,
    secondary_color: egui::Color32,
    keyboard_shortcuts: KeyboardShortcuts,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            visible_metadata_fields: default_visible_metadata_fields(),
            secondary_color: DEFAULT_SECONDARY_COLOR,
            keyboard_shortcuts: KeyboardShortcuts::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WlOverlayRow {
    Center,
    Width,
    Frame,
    CineFps,
    ToggleCine,
    ToggleOverlay,
    NextOverlay,
}

#[derive(Clone)]
struct MammoViewport {
    path: DicomSourceMeta,
    image: DicomImage,
    texture: TextureHandle,
    history_thumb: ColorImage,
    label: String,
    window_center: f32,
    window_width: f32,
    current_frame: usize,
    zoom: f32,
    pan: egui::Vec2,
    frame_scroll_accum: f32,
}

struct ActiveViewportState {
    is_single: bool,
    is_monochrome: bool,
    min_value: i32,
    max_value: i32,
    frame_count: usize,
    default_center: f32,
    default_width: f32,
    window_center: f32,
    window_width: f32,
    current_frame: usize,
}

enum FullMetadataLoadResult {
    Loaded {
        source: DicomSource,
        metadata: Arc<[FullMetadataField]>,
    },
    Failed {
        source: DicomSource,
    },
}

#[cfg(any(test, target_arch = "wasm32"))]
struct WebSelectedFile {
    name: String,
    bytes: Vec<u8>,
}

#[cfg(any(test, target_arch = "wasm32"))]
thread_local! {
    static WEB_DROP_BATCH: RefCell<Option<Vec<WebSelectedFile>>> = const { RefCell::new(None) };
    static WEB_DROP_ERROR: RefCell<Option<String>> = const { RefCell::new(None) };
    static WEB_DROP_READ_IN_FLIGHT: Cell<bool> = const { Cell::new(false) };
    static WEB_DROP_REPAINT_CONTEXT: RefCell<Option<egui::Context>> = const { RefCell::new(None) };
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) struct WebDropReadGuard;

#[cfg(any(test, target_arch = "wasm32"))]
impl Drop for WebDropReadGuard {
    fn drop(&mut self) {
        WEB_DROP_READ_IN_FLIGHT.with(|state| state.set(false));
        request_web_drop_repaint();
    }
}

#[cfg(any(test, target_arch = "wasm32"))]
fn request_web_drop_repaint() {
    WEB_DROP_REPAINT_CONTEXT.with(|slot| {
        if let Some(ctx) = slot.borrow().as_ref() {
            ctx.request_repaint();
        }
    });
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn set_web_drop_repaint_context(ctx: egui::Context) {
    WEB_DROP_REPAINT_CONTEXT.with(|slot| slot.replace(Some(ctx)));
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn begin_web_drop_read() -> Result<WebDropReadGuard, String> {
    let started = WEB_DROP_READ_IN_FLIGHT.with(|state| {
        if state.get() {
            false
        } else {
            state.set(true);
            true
        }
    });
    let result_pending = WEB_DROP_BATCH.with(|batch| batch.borrow().is_some())
        || WEB_DROP_ERROR.with(|error| error.borrow().is_some());
    if !started || result_pending {
        if started {
            WEB_DROP_READ_IN_FLIGHT.with(|state| state.set(false));
        }
        return Err(
            "Perspecta is still reading the previous dropped selection. Wait for it to finish, then try again."
                .to_string(),
        );
    }
    request_web_drop_repaint();
    Ok(WebDropReadGuard)
}

#[cfg(any(test, target_arch = "wasm32"))]
fn queue_web_selected_files(selected: Vec<WebSelectedFile>) -> Result<(), String> {
    if selected.is_empty() {
        return Err(PICKER_NO_DICOM_CANDIDATES_MESSAGE.to_string());
    }
    let queued = WEB_DROP_BATCH.with(|batch| {
        let mut batch = batch.borrow_mut();
        if batch.is_some() {
            false
        } else {
            *batch = Some(selected);
            true
        }
    });
    if !queued {
        return Err(
            "Perspecta is still opening the previous dropped selection. Wait for it to finish, then try again."
                .to_string(),
        );
    }
    request_web_drop_repaint();
    Ok(())
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn queue_web_dropped_files(files: Vec<(String, Vec<u8>)>) -> Result<(), String> {
    let selected = files
        .into_iter()
        .map(|(name, bytes)| WebSelectedFile { name, bytes })
        .collect();
    queue_web_selected_files(selected)
}

#[cfg(any(test, target_arch = "wasm32"))]
fn queue_web_drop_error(message: impl Into<String>) {
    let batch_pending = WEB_DROP_BATCH.with(|batch| batch.borrow().is_some());
    if !batch_pending {
        WEB_DROP_ERROR.with(|error| error.replace(Some(message.into())));
        request_web_drop_repaint();
    }
}

#[cfg(any(test, target_arch = "wasm32"))]
fn take_web_drop_batch() -> Option<Vec<WebSelectedFile>> {
    WEB_DROP_BATCH.with(|batch| batch.borrow_mut().take())
}

#[cfg(any(test, target_arch = "wasm32"))]
fn take_web_drop_error() -> Option<String> {
    WEB_DROP_ERROR.with(|error| error.borrow_mut().take())
}

#[cfg(any(test, target_arch = "wasm32"))]
fn web_drop_busy() -> bool {
    WEB_DROP_READ_IN_FLIGHT.with(Cell::get)
        || WEB_DROP_BATCH.with(|batch| batch.borrow().is_some())
        || WEB_DROP_ERROR.with(|error| error.borrow().is_some())
}

#[cfg(any(test, target_arch = "wasm32"))]
struct WebLoadInFlightGuard {
    in_flight: Arc<AtomicUsize>,
    repaint_ctx: egui::Context,
}

#[cfg(any(test, target_arch = "wasm32"))]
impl WebLoadInFlightGuard {
    fn start(in_flight: Arc<AtomicUsize>, repaint_ctx: egui::Context) -> Self {
        in_flight.fetch_add(1, Ordering::AcqRel);
        Self {
            in_flight,
            repaint_ctx,
        }
    }
}

#[cfg(any(test, target_arch = "wasm32"))]
impl Drop for WebLoadInFlightGuard {
    fn drop(&mut self) {
        let previous = self.in_flight.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "web load in-flight count underflowed");
        self.repaint_ctx.request_repaint();
    }
}

#[cfg(target_arch = "wasm32")]
type WebPickerResult = Result<Vec<WebSelectedFile>, String>;
#[cfg(target_arch = "wasm32")]
type WebPreflightResult = Result<(Vec<DicomSource>, usize), String>;

pub struct DicomViewerApp {
    image: Option<DicomImage>,
    report: Option<StructuredReportDocument>,
    current_single_path: Option<DicomSourceMeta>,
    texture: Option<TextureHandle>,
    mammo_group: Vec<Option<MammoViewport>>,
    mammo_selected_index: usize,
    history_entries: Vec<HistoryEntry>,
    visible_metadata_fields: HashSet<String>,
    full_metadata_popup_open: bool,
    settings_path: Option<PathBuf>,
    settings_window_open: bool,
    secondary_color: egui::Color32,
    keyboard_shortcuts: KeyboardShortcuts,
    shortcut_capture: Option<ShortcutAction>,
    shortcut_capture_error: Option<String>,
    history_nonce: u64,
    pending_history_open_id: Option<String>,
    pending_history_open_armed: bool,
    pending_local_open_paths: Option<Vec<PathBuf>>,
    pending_local_open_armed: bool,
    #[cfg(target_arch = "wasm32")]
    web_picker_receiver: Option<Receiver<WebPickerResult>>,
    #[cfg(target_arch = "wasm32")]
    web_preflight_receiver: Option<Receiver<WebPreflightResult>>,
    #[cfg(target_arch = "wasm32")]
    web_session_bytes: usize,
    #[cfg(target_arch = "wasm32")]
    web_session_sources: HashMap<String, DicomSource>,
    #[cfg(target_arch = "wasm32")]
    web_next_source_id: u64,
    #[cfg(any(test, target_arch = "wasm32"))]
    web_selection_pixel_reservation: usize,
    pending_launch_request: Option<LaunchRequest>,
    dicomweb_receiver: Option<Receiver<Result<DicomWebDownloadResult, String>>>,
    dicomweb_active_path_receiver: Option<Receiver<DicomWebGroupStreamUpdate>>,
    dicomweb_active_group_expected: Option<usize>,
    dicomweb_active_group_paths: Vec<DicomSourceMeta>,
    dicomweb_completed_background_groups: HashSet<usize>,
    dicomweb_active_pending_paths: VecDeque<DicomSource>,
    local_prepare_receiver: Option<Receiver<LocalPrepareResult>>,
    local_prepare_cancel: Option<Arc<AtomicBool>>,
    full_metadata_receiver: Option<Receiver<FullMetadataLoadResult>>,
    full_metadata_sender: Option<Sender<FullMetadataLoadResult>>,
    single_load_receiver: Option<Receiver<Result<PendingSingleLoad, String>>>,
    mammo_load_receiver: Option<Receiver<Result<PendingLoad, String>>>,
    mammo_load_sender: Option<Sender<Result<PendingLoad, String>>>,
    history_pushed_for_active_group: bool,
    history_preload_receiver: Option<Receiver<Result<HistoryPreloadResult, String>>>,
    history_preload_queue: VecDeque<HistoryPreloadJob>,
    history_preload_active_key: Option<HistoryPreloadJobKey>,
    #[cfg(any(test, target_arch = "wasm32"))]
    history_preload_cancel: Option<Arc<AtomicBool>>,
    #[cfg(any(test, target_arch = "wasm32"))]
    history_preload_in_flight: Arc<AtomicUsize>,
    #[cfg(any(test, target_arch = "wasm32"))]
    web_load_in_flight: Arc<AtomicUsize>,
    window_center: f32,
    window_width: f32,
    pending_gsps_overlays: HashMap<String, GspsOverlay>,
    authoritative_gsps_overlay_keys: HashSet<String>,
    pending_sr_overlays: HashMap<String, SrOverlay>,
    authoritative_sr_overlay_keys: HashSet<String>,
    pending_pm_overlays: HashMap<String, ParametricMapOverlay>,
    authoritative_pm_overlay_keys: HashSet<String>,
    overlay_visible: bool,
    current_frame: usize,
    cine_mode: bool,
    cine_fps: f32,
    last_cine_advance: Option<MonotonicInstant>,
    single_view_zoom: f32,
    single_view_pan: egui::Vec2,
    single_view_frame_scroll_accum: f32,
    live_measurement: Option<LiveMeasurement>,
    block_primary_interactions_until_release: bool,
    frame_wait_pending: bool,
    load_error_message: Option<String>,
}

impl Default for DicomViewerApp {
    fn default() -> Self {
        Self::new(None)
    }
}

impl DicomViewerApp {
    pub fn new(initial_request: Option<LaunchRequest>) -> Self {
        let settings_path = settings_file_path();
        let (full_metadata_sender, full_metadata_receiver) = mpsc::channel();
        let settings = settings_path
            .as_deref()
            .map(load_settings)
            .unwrap_or_default();

        Self {
            image: None,
            report: None,
            current_single_path: None,
            texture: None,
            mammo_group: Vec::new(),
            mammo_selected_index: 0,
            history_entries: Vec::new(),
            visible_metadata_fields: settings.visible_metadata_fields,
            full_metadata_popup_open: false,
            settings_path,
            settings_window_open: false,
            secondary_color: settings.secondary_color,
            keyboard_shortcuts: settings.keyboard_shortcuts,
            shortcut_capture: None,
            shortcut_capture_error: None,
            history_nonce: 0,
            pending_history_open_id: None,
            pending_history_open_armed: false,
            pending_local_open_paths: None,
            pending_local_open_armed: false,
            #[cfg(target_arch = "wasm32")]
            web_picker_receiver: None,
            #[cfg(target_arch = "wasm32")]
            web_preflight_receiver: None,
            #[cfg(target_arch = "wasm32")]
            web_session_bytes: 0,
            #[cfg(target_arch = "wasm32")]
            web_session_sources: HashMap::new(),
            #[cfg(target_arch = "wasm32")]
            web_next_source_id: 1,
            #[cfg(any(test, target_arch = "wasm32"))]
            web_selection_pixel_reservation: 0,
            pending_launch_request: initial_request,
            dicomweb_receiver: None,
            dicomweb_active_path_receiver: None,
            dicomweb_active_group_expected: None,
            dicomweb_active_group_paths: Vec::new(),
            dicomweb_completed_background_groups: HashSet::new(),
            dicomweb_active_pending_paths: VecDeque::new(),
            local_prepare_receiver: None,
            local_prepare_cancel: None,
            full_metadata_receiver: Some(full_metadata_receiver),
            full_metadata_sender: Some(full_metadata_sender),
            single_load_receiver: None,
            mammo_load_receiver: None,
            mammo_load_sender: None,
            history_pushed_for_active_group: false,
            history_preload_receiver: None,
            history_preload_queue: VecDeque::new(),
            history_preload_active_key: None,
            #[cfg(any(test, target_arch = "wasm32"))]
            history_preload_cancel: None,
            #[cfg(any(test, target_arch = "wasm32"))]
            history_preload_in_flight: Arc::new(AtomicUsize::new(0)),
            #[cfg(any(test, target_arch = "wasm32"))]
            web_load_in_flight: Arc::new(AtomicUsize::new(0)),
            window_center: 0.0,
            window_width: 1.0,
            pending_gsps_overlays: HashMap::new(),
            authoritative_gsps_overlay_keys: HashSet::new(),
            pending_sr_overlays: HashMap::new(),
            authoritative_sr_overlay_keys: HashSet::new(),
            pending_pm_overlays: HashMap::new(),
            authoritative_pm_overlay_keys: HashSet::new(),
            overlay_visible: false,
            current_frame: 0,
            cine_mode: false,
            cine_fps: DEFAULT_CINE_FPS,
            last_cine_advance: None,
            single_view_zoom: 1.0,
            single_view_pan: egui::Vec2::ZERO,
            single_view_frame_scroll_accum: 0.0,
            live_measurement: None,
            block_primary_interactions_until_release: false,
            frame_wait_pending: false,
            load_error_message: None,
        }
    }

    fn apply_black_background(ctx: &egui::Context) {
        let mut visuals = egui::Visuals::dark();
        let line_base = egui::Color32::from_gray(28);
        let line_hover = egui::Color32::from_gray(42);
        let line_active = egui::Color32::from_gray(56);

        visuals.panel_fill = egui::Color32::BLACK;
        visuals.window_fill = egui::Color32::BLACK;
        visuals.faint_bg_color = egui::Color32::BLACK;
        visuals.extreme_bg_color = egui::Color32::BLACK;
        visuals.window_stroke = egui::Stroke::new(1.0, line_base);
        visuals.widgets.noninteractive.bg_stroke = egui::Stroke::new(1.0, line_base);
        visuals.widgets.inactive.bg_stroke = egui::Stroke::new(1.0, line_base);
        visuals.widgets.hovered.bg_stroke = egui::Stroke::new(1.0, line_hover);
        visuals.widgets.active.bg_stroke = egui::Stroke::new(1.0, line_active);
        visuals.widgets.open.bg_stroke = egui::Stroke::new(1.0, line_base);
        ctx.set_visuals(visuals);
    }

    fn is_loading(&self) -> bool {
        self.dicomweb_receiver.is_some()
            || self.dicomweb_active_path_receiver.is_some()
            || !self.dicomweb_active_pending_paths.is_empty()
            || self.single_load_receiver.is_some()
            || self.mammo_load_receiver.is_some()
            || self.local_prepare_receiver.is_some()
            || self.history_preload_receiver.is_some()
            || !self.history_preload_queue.is_empty()
            || {
                #[cfg(any(test, target_arch = "wasm32"))]
                {
                    self.web_load_in_flight.load(Ordering::Acquire) > 0
                }
                #[cfg(all(not(test), not(target_arch = "wasm32")))]
                {
                    false
                }
            }
            || {
                #[cfg(any(test, target_arch = "wasm32"))]
                {
                    web_drop_busy()
                }
                #[cfg(all(not(test), not(target_arch = "wasm32")))]
                {
                    false
                }
            }
            || {
                #[cfg(any(test, target_arch = "wasm32"))]
                {
                    self.history_preload_in_flight.load(Ordering::Acquire) > 0
                }
                #[cfg(all(not(test), not(target_arch = "wasm32")))]
                {
                    false
                }
            }
            || self.pending_history_open_id.is_some()
            || self.pending_local_open_paths.is_some()
            || {
                #[cfg(target_arch = "wasm32")]
                {
                    self.web_picker_receiver.is_some() || self.web_preflight_receiver.is_some()
                }
                #[cfg(not(target_arch = "wasm32"))]
                {
                    false
                }
            }
    }

    #[cfg(target_arch = "wasm32")]
    fn begin_web_load_in_flight(&self, ctx: &egui::Context) -> WebLoadInFlightGuard {
        WebLoadInFlightGuard::start(Arc::clone(&self.web_load_in_flight), ctx.clone())
    }

    fn is_supported_group_size(count: usize) -> bool {
        VALID_GROUP_SIZES.contains(&count)
    }

    fn is_supported_multi_view_group_size(count: usize) -> bool {
        Self::is_supported_group_size(count) && count != 1
    }

    fn multi_view_grid_dimensions(count: usize) -> Option<(usize, usize)> {
        match count {
            2 => Some((1, 2)),
            3 => Some((1, 3)),
            4 => Some((2, 2)),
            8 => Some((2, 4)),
            _ => None,
        }
    }

    fn multi_view_layout_label(count: usize) -> &'static str {
        match count {
            2 => "1x2",
            3 => "1x3",
            4 => "2x2",
            8 => "2x4",
            _ => "multi-view",
        }
    }

    fn join_with_or(parts: &[String]) -> String {
        match parts.len() {
            0 => String::new(),
            1 => parts[0].clone(),
            2 => format!("{} or {}", parts[0], parts[1]),
            _ => {
                let (last, leading) = parts
                    .split_last()
                    .expect("join_with_or: expected at least 1 part");
                format!("{}, or {}", leading.join(", "), last)
            }
        }
    }

    fn format_valid_group_sizes_list() -> String {
        let parts = VALID_GROUP_SIZES
            .iter()
            .map(|size| size.to_string())
            .collect::<Vec<_>>();
        Self::join_with_or(&parts)
    }

    fn group_layout_label(size: usize) -> &'static str {
        match size {
            1 => "1x1",
            _ => Self::multi_view_layout_label(size),
        }
    }

    fn format_supported_group_sizes_with_layouts(include_single: bool) -> String {
        let parts = VALID_GROUP_SIZES
            .iter()
            .copied()
            .filter(|size| include_single || *size != 1)
            .map(|size| format!("{size} ({})", Self::group_layout_label(size)))
            .collect::<Vec<_>>();
        Self::join_with_or(&parts)
    }

    fn format_select_paths_count_error(got: usize) -> String {
        format!(
            "Select one of the supported view sizes: {} DICOM files (got {}).",
            Self::format_supported_group_sizes_with_layouts(true),
            got
        )
    }

    fn format_multi_view_size_error(got: usize) -> String {
        format!(
            "Multi-view group must be one of these DICOM file counts: {} (got {}).",
            Self::format_supported_group_sizes_with_layouts(false),
            got
        )
    }

    fn format_group_size_error(index: usize, len: usize) -> String {
        format!(
            "Launch group {} has {} paths; each group must contain {} DICOM files.",
            index,
            len,
            Self::format_valid_group_sizes_list()
        )
    }

    fn is_supported_prepared_group(prepared: &PreparedLoadPaths) -> bool {
        Self::is_supported_group_size(prepared.image_paths.len())
            || (prepared.image_paths.is_empty()
                && (!prepared.structured_report_paths.is_empty()
                    || !prepared.parametric_map_paths.is_empty()))
    }

    fn reorder_indices_cover_all(items_len: usize, ordered_indices: &[usize]) -> bool {
        if ordered_indices.len() != items_len {
            return false;
        }
        let mut seen = vec![false; items_len];
        for &index in ordered_indices {
            if index >= items_len || seen[index] {
                return false;
            }
            seen[index] = true;
        }
        seen.iter().all(|flag| *flag)
    }

    fn reorder_items_by_indices<T>(items: Vec<T>, ordered_indices: Vec<usize>) -> Vec<T> {
        debug_assert!(
            Self::reorder_indices_cover_all(items.len(), &ordered_indices),
            "reorder_items_by_indices: ordered_indices must cover all items exactly once"
        );
        let mut pending = items.into_iter().map(Some).collect::<Vec<_>>();
        let mut ordered = Vec::with_capacity(pending.len());
        for index in ordered_indices {
            let item = pending[index]
                .take()
                .expect("reorder_items_by_indices: prevalidated index cannot repeat");
            ordered.push(item);
        }
        ordered
    }

    fn restore_ordered_items_or_log<T>(
        ordered_viewports: Vec<T>,
        ordered_indices: Vec<usize>,
        selected_index: Option<usize>,
        context: &str,
    ) -> (Vec<T>, Option<usize>, bool) {
        if !Self::reorder_indices_cover_all(ordered_viewports.len(), &ordered_indices) {
            log::warn!("reorder_items_by_indices: invalid ordered_indices while {context}");
            return (ordered_viewports, selected_index, false);
        }

        let selected_index = selected_index.map(|selected| {
            ordered_indices
                .iter()
                .position(|index| *index == selected)
                .unwrap_or(selected)
        });
        let ordered_viewports = Self::reorder_items_by_indices(ordered_viewports, ordered_indices);
        (ordered_viewports, selected_index, true)
    }

    fn has_mammo_group(&self) -> bool {
        let showing_non_group_study = self.current_single_path.is_some() || self.report.is_some();
        !self.mammo_group.is_empty()
            || self.mammo_load_receiver.is_some()
            || (!showing_non_group_study
                && self
                    .dicomweb_active_group_expected
                    .is_some_and(Self::is_supported_multi_view_group_size)
                && (self.dicomweb_active_path_receiver.is_some()
                    || !self.dicomweb_active_pending_paths.is_empty()))
    }

    fn loaded_mammo_viewports(&self) -> impl Iterator<Item = &MammoViewport> {
        self.mammo_group.iter().filter_map(Option::as_ref)
    }

    fn loaded_mammo_count(&self) -> usize {
        self.loaded_mammo_viewports().count()
    }

    fn mammo_group_complete(&self) -> bool {
        Self::is_supported_multi_view_group_size(self.mammo_group.len())
            && self.loaded_mammo_count() == self.mammo_group.len()
    }

    fn default_cine_fps_for_active_image(&self) -> f32 {
        self.image
            .as_ref()
            .map(|image| image.recommended_cine_fps)
            .or_else(|| {
                self.selected_mammo_viewport()
                    .map(|viewport| viewport.image.recommended_cine_fps)
            })
            .flatten()
            .unwrap_or(DEFAULT_CINE_FPS)
            .clamp(1.0, 120.0)
    }

    fn mammo_group_common_frame_count(&self) -> usize {
        self.loaded_mammo_viewports()
            .map(|viewport| viewport.image.frame_count())
            .min()
            .unwrap_or(0)
    }

    fn set_mammo_group_frame(&mut self, frame_index: usize) -> bool {
        if self.loaded_mammo_count() == 0 {
            return false;
        }

        let frame_changed = self.loaded_mammo_viewports().any(|viewport| {
            let frame_count = viewport.image.frame_count();
            if frame_count == 0 {
                return false;
            }
            viewport.current_frame != frame_index.min(frame_count.saturating_sub(1))
        });
        if frame_changed {
            self.clear_live_measurement();
        }

        let overlay_visible = self.overlay_visible;
        let (mut rendered_frames, safe_frames, slots) = {
            let mut slots = Vec::new();
            let inputs = self
                .mammo_group
                .iter()
                .enumerate()
                .filter_map(|(slot, viewport)| viewport.as_ref().map(|viewport| (slot, viewport)))
                .map(|(slot, viewport)| {
                    let frame_count = viewport.image.frame_count();
                    let safe_frame = if frame_count == 0 {
                        0
                    } else {
                        frame_index.min(frame_count.saturating_sub(1))
                    };
                    slots.push(slot);
                    (
                        &viewport.image,
                        safe_frame,
                        viewport.window_center,
                        viewport.window_width,
                    )
                })
                .collect::<Vec<_>>();

            let mut rendered = (0..inputs.len())
                .map(|_| None::<ColorImage>)
                .collect::<Vec<_>>();
            let mut safe_frames = vec![0usize; inputs.len()];

            #[cfg(not(target_arch = "wasm32"))]
            std::thread::scope(|scope| {
                let mut jobs = Vec::with_capacity(inputs.len());
                for (index, (image, safe_frame, center, width)) in inputs.iter().enumerate() {
                    safe_frames[index] = *safe_frame;
                    jobs.push((
                        index,
                        scope.spawn(move || {
                            Self::render_image_frame(
                                image,
                                *safe_frame,
                                *center,
                                *width,
                                overlay_visible,
                            )
                        }),
                    ));
                }

                for (index, job) in jobs {
                    rendered[index] = job.join().ok().flatten();
                }
            });

            #[cfg(target_arch = "wasm32")]
            for (index, (image, safe_frame, center, width)) in inputs.iter().enumerate() {
                safe_frames[index] = *safe_frame;
                rendered[index] =
                    Self::render_image_frame(image, *safe_frame, *center, *width, overlay_visible);
            }

            (rendered, safe_frames, slots)
        };

        let mut missing_any = false;
        for (index, slot) in slots.into_iter().enumerate() {
            let Some(viewport) = self.mammo_group.get_mut(slot).and_then(Option::as_mut) else {
                continue;
            };
            let frame_count = viewport.image.frame_count();
            if frame_count == 0 {
                continue;
            }

            viewport.current_frame = safe_frames[index].min(frame_count.saturating_sub(1));
            if let Some(color_image) = rendered_frames[index].take() {
                viewport.texture.set(color_image, TextureOptions::LINEAR);
            } else {
                missing_any = true;
            }
        }
        self.frame_wait_pending = missing_any;
        missing_any
    }

    fn selected_mammo_frame_index(&self) -> usize {
        self.selected_mammo_viewport()
            .map(|viewport| viewport.current_frame)
            .unwrap_or(0)
    }

    fn show_metadata_field_options_menu(&mut self, ui: &mut egui::Ui) {
        let mut changed = false;
        ui.horizontal(|ui| {
            if ui.small_button("All").clicked() {
                self.visible_metadata_fields = default_visible_metadata_fields();
                changed = true;
            }
            if ui.small_button("None").clicked() {
                self.visible_metadata_fields.clear();
                changed = true;
            }
        });
        ui.add_space(4.0);
        egui::ScrollArea::vertical()
            .id_salt("metadata-fields-menu")
            .max_height(220.0)
            .show(ui, |ui| {
                for field in METADATA_FIELD_NAMES {
                    let mut checked = self.visible_metadata_fields.contains(*field);
                    if ui.checkbox(&mut checked, *field).changed() {
                        if checked {
                            self.visible_metadata_fields.insert((*field).to_string());
                        } else {
                            self.visible_metadata_fields.remove(*field);
                        }
                        changed = true;
                    }
                }
            });
        if changed {
            self.persist_settings();
        }
    }

    fn with_centered_popup_window(
        ctx: &egui::Context,
        popup_open: &mut bool,
        popup_id: egui::Id,
        title: &'static str,
        default_size: egui::Vec2,
        resizable: bool,
        add_contents: impl FnOnce(&mut egui::Ui),
    ) {
        let previous_visuals = ctx.global_style().visuals.clone();
        let mut popup_visuals = previous_visuals.clone();
        popup_visuals.widgets.open.weak_bg_fill = egui::Color32::BLACK;
        popup_visuals.widgets.noninteractive.bg_stroke = egui::Stroke::NONE;
        ctx.set_visuals(popup_visuals);

        egui::Window::new(
            egui::RichText::new(title)
                .size(TITLE_TEXT_SIZE)
                .color(previous_visuals.text_color()),
        )
        .id(popup_id)
        .order(egui::Order::Foreground)
        .anchor(egui::Align2::CENTER_CENTER, egui::Vec2::ZERO)
        .collapsible(false)
        .default_size(default_size)
        .open(popup_open)
        .resizable(resizable)
        .show(ctx, add_contents);
        ctx.move_to_top(egui::LayerId::new(egui::Order::Foreground, popup_id));

        ctx.set_visuals(previous_visuals);
    }

    fn show_settings_window(&mut self, ctx: &egui::Context) {
        if !self.settings_window_open {
            return;
        }

        let mut window_open = self.settings_window_open;
        let mut changed = false;
        Self::with_centered_popup_window(
            ctx,
            &mut window_open,
            egui::Id::unique("settings-popup"),
            "Settings",
            egui::vec2(420.0, 250.0),
            false,
            |ui| {
                ui.horizontal(|ui| {
                    ui.label("Secondary color");
                    let refresh_button_size = ui.spacing().interact_size.y;
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui
                            .add_sized(
                                [refresh_button_size, refresh_button_size],
                                egui::Button::new(egui::RichText::new("↺").size(14.0))
                                    .fill(egui::Color32::BLACK)
                                    .stroke(egui::Stroke::NONE),
                            )
                            .on_hover_text("Reset secondary color")
                            .clicked()
                        {
                            changed |= self.reset_secondary_color();
                        }

                        changed |= egui::color_picker::color_edit_button_srgba(
                            ui,
                            &mut self.secondary_color,
                            egui::color_picker::Alpha::Opaque,
                        )
                        .changed();
                        ui.monospace(secondary_color_hex(self.secondary_color));
                    });
                });

                ui.add_space(8.0);
                ui.separator();
                ui.add_space(4.0);

                for action in ShortcutAction::ALL {
                    ui.horizontal(|ui| {
                        ui.label(action.label());
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if ui
                                .add_sized(
                                    [24.0, 24.0],
                                    egui::Button::new(egui::RichText::new("↺").size(14.0))
                                        .fill(egui::Color32::BLACK)
                                        .stroke(egui::Stroke::NONE),
                                )
                                .on_hover_text(format!(
                                    "Reset to {}",
                                    action.default_key().symbol_or_name()
                                ))
                                .clicked()
                            {
                                self.shortcut_capture = None;
                                match self.keyboard_shortcuts.reset(action) {
                                    Ok(action_changed) => {
                                        changed |= action_changed;
                                        self.shortcut_capture_error = None;
                                    }
                                    Err(conflict) => {
                                        self.shortcut_capture_error = Some(format!(
                                            "{} is already assigned to {}.",
                                            action.default_key().symbol_or_name(),
                                            conflict.label()
                                        ));
                                    }
                                }
                            }

                            let capturing = self.shortcut_capture == Some(action);
                            let button_text = if capturing {
                                "…"
                            } else {
                                self.keyboard_shortcuts.key(action).symbol_or_name()
                            };
                            if ui
                                .add_sized([40.0, 24.0], egui::Button::new(button_text))
                                .on_hover_text(if capturing {
                                    "Press a key..."
                                } else {
                                    "Select a new shortcut"
                                })
                                .clicked()
                            {
                                self.shortcut_capture = Some(action);
                                self.shortcut_capture_error = None;
                            }
                        });
                    });
                }

                if let Some(error) = self.shortcut_capture_error.as_deref() {
                    ui.add_space(4.0);
                    ui.colored_label(ui.visuals().error_fg_color, error);
                }

                ui.add_space(8.0);
                ui.vertical_centered(|ui| {
                    if ui.button("Reset all").clicked() {
                        changed |= self.reset_all_settings();
                    }
                });
            },
        );
        self.settings_window_open = window_open;
        if !window_open {
            self.shortcut_capture = None;
            self.shortcut_capture_error = None;
        }

        if changed {
            self.persist_settings();
            ctx.request_repaint();
        }
    }

    fn reset_secondary_color(&mut self) -> bool {
        if self.secondary_color == DEFAULT_SECONDARY_COLOR {
            return false;
        }
        self.secondary_color = DEFAULT_SECONDARY_COLOR;
        true
    }

    fn reset_all_settings(&mut self) -> bool {
        let mut changed = self.reset_secondary_color();
        let default_visible_metadata_fields = default_visible_metadata_fields();
        if self.visible_metadata_fields != default_visible_metadata_fields {
            self.visible_metadata_fields = default_visible_metadata_fields;
            changed = true;
        }
        let default_shortcuts = KeyboardShortcuts::default();
        if self.keyboard_shortcuts != default_shortcuts {
            self.keyboard_shortcuts = default_shortcuts;
            changed = true;
        }
        self.shortcut_capture = None;
        self.shortcut_capture_error = None;
        changed
    }

    fn process_shortcut_capture(&mut self, ctx: &egui::Context) {
        let Some(action) = self.shortcut_capture else {
            return;
        };

        let captured = ctx.input_mut(|input| {
            let event_index = input.events.iter().position(|event| {
                matches!(
                    event,
                    egui::Event::Key {
                        key,
                        pressed: true,
                        repeat: false,
                        ..
                    } if !is_modifier_key(*key)
                )
            })?;
            match input.events.remove(event_index) {
                egui::Event::Key { key, modifiers, .. } => Some((key, modifiers)),
                _ => None,
            }
        });
        let Some((key, modifiers)) = captured else {
            return;
        };

        if key == egui::Key::Escape {
            self.shortcut_capture = None;
            self.shortcut_capture_error = None;
            ctx.request_repaint();
            return;
        }
        if modifiers.alt
            || modifiers.ctrl
            || modifiers.shift
            || modifiers.command
            || modifiers.mac_cmd
        {
            self.shortcut_capture_error =
                Some("Modifier combinations are not supported; press one key.".to_string());
            ctx.request_repaint();
            return;
        }
        if !is_assignable_shortcut_key(key) {
            self.shortcut_capture_error = Some(format!(
                "{} is reserved for another viewer action.",
                key.symbol_or_name()
            ));
            ctx.request_repaint();
            return;
        }

        match self.keyboard_shortcuts.set(action, key) {
            Ok(changed) => {
                self.shortcut_capture = None;
                self.shortcut_capture_error = None;
                if changed {
                    self.persist_settings();
                }
            }
            Err(conflict) => {
                self.shortcut_capture_error = Some(format!(
                    "{} is already assigned to {}.",
                    key.symbol_or_name(),
                    conflict.label()
                ));
            }
        }
        ctx.request_repaint();
    }

    fn persist_settings(&self) {
        let Some(path) = self.settings_path.as_ref() else {
            return;
        };
        let Some(parent) = path.parent() else {
            return;
        };
        if let Err(err) = fs::create_dir_all(parent) {
            log::warn!(
                "Could not create settings directory {}: {err}",
                parent.display()
            );
            return;
        }

        let fields = ordered_visible_metadata_fields(&self.visible_metadata_fields);
        let contents = render_settings_toml(&fields, self.secondary_color, self.keyboard_shortcuts);
        if let Err(err) = fs::write(path, contents) {
            log::warn!("Could not write settings file: {err}");
        }
    }

    fn queue_history_open(&mut self, index: usize) {
        let Some(entry_id) = self
            .history_entries
            .get(index)
            .map(|entry| entry.id.clone())
        else {
            return;
        };
        if self.pending_history_open_id.is_none() {
            self.pending_history_open_armed = false;
        }
        self.pending_history_open_id = Some(entry_id);
    }

    fn process_pending_history_open(&mut self, ctx: &egui::Context) {
        let Some(entry_id) = self.pending_history_open_id.clone() else {
            return;
        };

        if !self.pending_history_open_armed {
            self.pending_history_open_armed = true;
            ctx.request_repaint();
            return;
        }

        self.pending_history_open_id = None;
        self.pending_history_open_armed = false;
        let Some(index) = self
            .history_entries
            .iter()
            .position(|entry| entry.id == entry_id)
        else {
            return;
        };
        self.open_history_entry(index, ctx);
    }

    fn queue_local_paths_open(&mut self, paths: Vec<PathBuf>) {
        if paths.is_empty() {
            return;
        }
        self.cancel_local_prepare();
        self.single_load_receiver = None;
        self.mammo_load_receiver = None;
        self.mammo_load_sender = None;
        self.history_pushed_for_active_group = false;
        self.pending_local_open_paths = Some(paths);
        self.pending_local_open_armed = false;
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn picker_dicom_candidates(paths: Vec<PathBuf>) -> Vec<PathBuf> {
        paths
            .into_iter()
            .filter(|path| Self::is_picker_dicom_candidate(path))
            .collect()
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn is_picker_dicom_candidate(path: &Path) -> bool {
        if path
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(Self::is_known_dicom_extension)
        {
            return true;
        }

        Self::path_has_dicom_prefix(path)
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn is_known_dicom_extension(extension: &str) -> bool {
        extension.eq_ignore_ascii_case("dcm") || extension.eq_ignore_ascii_case("dicom")
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn path_has_dicom_prefix(path: &Path) -> bool {
        let mut file = match fs::File::open(path) {
            Ok(file) => file,
            Err(err) => {
                log::debug!("Could not read selected file {}: {err}", path.display());
                return false;
            }
        };

        let mut bytes = Vec::with_capacity(PICKER_DICOM_PREFIX_READ_BYTES);
        match file
            .by_ref()
            .take(PICKER_DICOM_PREFIX_READ_BYTES as u64)
            .read_to_end(&mut bytes)
        {
            Ok(_) => detect_dicom_prefix_offset(&bytes).is_some(),
            Err(err) => {
                log::debug!(
                    "Could not read DICOM prefix from selected file {}: {err}",
                    path.display()
                );
                false
            }
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn queue_picker_paths_open(&mut self, paths: Vec<PathBuf>, ctx: &egui::Context) {
        let selected_count = paths.len();
        let candidates = Self::picker_dicom_candidates(paths);

        if candidates.is_empty() {
            self.pending_local_open_paths = None;
            self.pending_local_open_armed = false;
            self.set_load_error(PICKER_NO_DICOM_CANDIDATES_MESSAGE);
            log::warn!("{PICKER_NO_DICOM_CANDIDATES_MESSAGE}");
            ctx.request_repaint();
            return;
        }

        let skipped_count = selected_count.saturating_sub(candidates.len());
        if skipped_count > 0 {
            log::warn!("Skipped {skipped_count} selected file(s) without a recognized DICOM suffix or DICM prefix.");
        }

        self.clear_load_error();
        self.queue_local_paths_open(candidates);
        ctx.set_cursor_icon(egui::CursorIcon::Progress);
        ctx.request_repaint();
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn local_paths_from_dropped_files(dropped_files: &[egui::DroppedFileHandle]) -> Vec<PathBuf> {
        dropped_files
            .iter()
            .map(|file| file.path().to_path_buf())
            .collect()
    }

    fn hovered_file_count(hovered_files: &[egui::HoveredFile]) -> usize {
        let local_path_count = hovered_files
            .iter()
            .filter(|file| file.path.is_some())
            .count();
        if local_path_count > 0 {
            local_path_count
        } else {
            hovered_files.len()
        }
    }

    fn file_drop_overlay_heading(hovered_files: &[egui::HoveredFile]) -> String {
        #[cfg(not(target_arch = "wasm32"))]
        if !hovered_files.is_empty() && hovered_files.iter().all(|file| file.path.is_none()) {
            return "Only local files can be dropped here".to_string();
        }

        match Self::hovered_file_count(hovered_files) {
            0 => "Drop DICOM files to open them".to_string(),
            1 => "Drop 1 file to open it".to_string(),
            count => format!("Drop {count} files to open them"),
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn apply_dropped_files(
        &mut self,
        dropped_files: &[egui::DroppedFileHandle],
        ctx: &egui::Context,
    ) {
        if dropped_files.is_empty() {
            return;
        }

        let paths = Self::local_paths_from_dropped_files(dropped_files);
        log::info!("Opening {} dropped file(s).", paths.len());
        self.clear_load_error();
        self.queue_local_paths_open(paths);
        ctx.set_cursor_icon(egui::CursorIcon::Progress);
        ctx.request_repaint();
    }

    #[cfg(target_arch = "wasm32")]
    fn apply_dropped_files(
        &mut self,
        dropped_files: &[egui::DroppedFileHandle],
        ctx: &egui::Context,
    ) {
        if dropped_files.is_empty() {
            return;
        }

        if self.is_loading() {
            self.set_load_error(
                "Perspecta is still opening the previous selection. Wait for it to finish, then try again.",
            );
            ctx.request_repaint();
            return;
        }

        let mut pending = Vec::with_capacity(dropped_files.len());
        let mut selected_sizes = Vec::with_capacity(dropped_files.len());
        for dropped_file in dropped_files {
            let Some(web_file) = dropped_file.web_file() else {
                self.set_load_error("A dropped item was not a local browser file.");
                ctx.request_repaint();
                return;
            };
            let byte_len = match checked_web_file_size(web_file.size()) {
                Ok(byte_len) => byte_len,
                Err(message) => {
                    self.set_load_error(message);
                    ctx.request_repaint();
                    return;
                }
            };
            pending.push((Arc::clone(dropped_file), web_file.name(), byte_len));
            selected_sizes.push(byte_len);
        }
        if let Err(message) =
            checked_web_session_byte_total(self.web_session_bytes, selected_sizes.iter().copied())
        {
            self.set_load_error(message);
            ctx.request_repaint();
            return;
        }

        let drop_guard = match begin_web_drop_read() {
            Ok(guard) => guard,
            Err(message) => {
                self.set_load_error(message);
                ctx.request_repaint();
                return;
            }
        };
        self.clear_load_error();
        ctx.set_cursor_icon(egui::CursorIcon::Progress);
        wasm_bindgen_futures::spawn_local(async move {
            let _drop_guard = drop_guard;
            let mut selected = Vec::with_capacity(pending.len());
            for (dropped_file, name, expected_len) in pending {
                let bytes = match dropped_file.bytes_async().await {
                    Ok(bytes) => bytes,
                    Err(_) => {
                        queue_web_drop_error("The browser could not read a dropped file.");
                        return;
                    }
                };
                if bytes.len() != expected_len {
                    queue_web_drop_error(
                        "A dropped file changed size while the browser was reading it.",
                    );
                    return;
                }
                selected.push((name, bytes));
                crate::platform::yield_to_browser().await;
            }
            if let Err(message) = queue_web_dropped_files(selected) {
                queue_web_drop_error(message);
            }
        });
        ctx.request_repaint();
    }

    #[cfg(target_arch = "wasm32")]
    fn poll_web_drop_batch(&mut self, ctx: &egui::Context) {
        if let Some(message) = take_web_drop_error() {
            self.set_load_error(message);
            ctx.request_repaint();
            return;
        }
        if let Some(selected) = take_web_drop_batch() {
            self.open_web_selected_files(selected, ctx);
        }
    }

    fn process_pending_local_open(&mut self, ctx: &egui::Context) {
        let Some(_) = self.pending_local_open_paths else {
            return;
        };

        if !self.pending_local_open_armed {
            self.pending_local_open_armed = true;
            ctx.request_repaint();
            return;
        }

        let Some(paths) = self.pending_local_open_paths.take() else {
            self.pending_local_open_armed = false;
            return;
        };
        self.pending_local_open_armed = false;
        self.start_local_paths_prepare(paths, ctx);
    }

    fn clear_single_viewer(&mut self) {
        self.image = None;
        self.report = None;
        self.current_single_path = None;
        self.texture = None;
        self.overlay_visible = false;
        self.current_frame = 0;
        self.cine_mode = false;
        self.last_cine_advance = None;
        self.mammo_selected_index = 0;
        self.reset_single_view_transform();
        self.single_view_frame_scroll_accum = 0.0;
        self.reset_live_measurement();
        self.frame_wait_pending = false;
    }

    fn reset_single_view_transform(&mut self) {
        self.single_view_zoom = 1.0;
        self.single_view_pan = egui::Vec2::ZERO;
    }

    fn clear_load_error(&mut self) {
        self.load_error_message = None;
    }

    fn set_load_error(&mut self, message: impl Into<String>) {
        self.load_error_message = Some(message.into());
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn open_dicoms(&mut self, ctx: &egui::Context) {
        let picked = rfd::FileDialog::new().pick_files();

        if let Some(paths) = picked {
            self.queue_picker_paths_open(paths, ctx);
        }
    }

    #[cfg(target_arch = "wasm32")]
    fn open_dicoms(&mut self, ctx: &egui::Context) {
        if self.is_loading() {
            self.set_load_error(
                "Perspecta is still opening the previous selection. Wait for it to finish, then try again.",
            );
            return;
        }
        let (tx, rx) = mpsc::channel::<WebPickerResult>();
        self.web_picker_receiver = Some(rx);
        let current_session_bytes = self.web_session_bytes;
        let web_load_guard = self.begin_web_load_in_flight(ctx);

        wasm_bindgen_futures::spawn_local(async move {
            let _web_load_guard = web_load_guard;
            let Some(handles) = rfd::AsyncFileDialog::new().pick_files().await else {
                let _ = tx.send(Ok(Vec::new()));
                return;
            };

            let selected_sizes = match handles
                .iter()
                .map(|handle| checked_web_file_size(handle.inner().size()))
                .collect::<Result<Vec<_>, _>>()
            {
                Ok(sizes) => sizes,
                Err(message) => {
                    let _ = tx.send(Err(message.to_string()));
                    return;
                }
            };
            if let Err(message) = checked_web_session_byte_total(
                current_session_bytes,
                selected_sizes.iter().copied(),
            ) {
                let _ = tx.send(Err(message.to_string()));
                return;
            }

            let mut selected = Vec::with_capacity(handles.len());
            for handle in handles {
                let name = handle.file_name();
                let bytes = handle.read().await;
                selected.push(WebSelectedFile { name, bytes });
            }
            let _ = tx.send(Ok(selected));
        });
        ctx.request_repaint();
    }

    #[cfg(target_arch = "wasm32")]
    fn poll_web_picker(&mut self, ctx: &egui::Context) {
        let Some(receiver) = self.web_picker_receiver.take() else {
            return;
        };

        match receiver.try_recv() {
            Ok(Ok(selected)) => {
                if !selected.is_empty() {
                    self.open_web_selected_files(selected, ctx);
                }
            }
            Ok(Err(message)) => self.set_load_error(message),
            Err(TryRecvError::Empty) => {
                self.web_picker_receiver = Some(receiver);
                ctx.request_repaint_after(Duration::from_millis(16));
            }
            Err(TryRecvError::Disconnected) => {
                self.set_load_error("The browser file picker closed unexpectedly.");
            }
        }
    }

    #[cfg(target_arch = "wasm32")]
    fn open_web_selected_files(&mut self, selected: Vec<WebSelectedFile>, ctx: &egui::Context) {
        if self.is_loading() {
            self.set_load_error(
                "Perspecta is still opening the previous selection. Wait for it to finish, then try again.",
            );
            return;
        }
        let mut sources = Vec::with_capacity(selected.len());

        for file in selected {
            let byte_len = file.bytes.len();
            if byte_len > WEB_MAX_FILE_BYTES {
                self.set_load_error("A selected file exceeds the 512 MiB browser limit.");
                return;
            }

            let source_id = self.web_next_source_id;
            let Some(next_source_id) = source_id.checked_add(1) else {
                self.set_load_error("The browser source identifier limit was reached.");
                return;
            };
            self.web_next_source_id = next_source_id;
            let identity = format!("web-local:{source_id}:{byte_len}");
            let source =
                DicomSource::from_memory_vec_with_identity(&file.name, identity, file.bytes);
            sources.push(source);
        }

        if sources.is_empty() {
            self.set_load_error(PICKER_NO_DICOM_CANDIDATES_MESSAGE);
            return;
        }

        let proposed_total = match checked_web_session_byte_total(
            self.web_session_bytes,
            sources.iter().filter_map(DicomSource::byte_len),
        ) {
            Ok(total) => total,
            Err(message) => {
                self.set_load_error(message);
                return;
            }
        };

        for source in &sources {
            self.web_session_sources
                .insert(source.identity_key().into_owned(), source.clone());
        }
        self.web_session_bytes = proposed_total;
        self.sync_web_session_marker();
        self.clear_load_error();
        let (tx, rx) = mpsc::channel::<WebPreflightResult>();
        let web_load_guard = self.begin_web_load_in_flight(ctx);
        wasm_bindgen_futures::spawn_local(async move {
            let _web_load_guard = web_load_guard;
            let result = web_budget::selected_source_retained_pixels_cooperative(sources).await;
            let _ = tx.send(result);
        });
        self.web_preflight_receiver = Some(rx);
        ctx.set_cursor_icon(egui::CursorIcon::Progress);
        ctx.request_repaint();
    }

    #[cfg(target_arch = "wasm32")]
    fn poll_web_preflight(&mut self, ctx: &egui::Context) {
        let Some(receiver) = self.web_preflight_receiver.take() else {
            return;
        };

        match receiver.try_recv() {
            Ok(Ok((sources, selected_pixels))) => {
                match self.begin_web_selection_pixel_reservation(selected_pixels) {
                    Ok(()) => self.start_local_paths_prepare(sources, ctx),
                    Err(message) => self.set_load_error(message),
                }
                ctx.request_repaint();
            }
            Ok(Err(message)) => {
                self.set_load_error(message);
                ctx.request_repaint();
            }
            Err(TryRecvError::Empty) => {
                self.web_preflight_receiver = Some(receiver);
                ctx.request_repaint_after(Duration::from_millis(16));
            }
            Err(TryRecvError::Disconnected) => {
                self.set_load_error("Browser DICOM preflight did not complete.");
                ctx.request_repaint();
            }
        }
    }

    #[cfg(target_arch = "wasm32")]
    fn retained_web_source_identities(&self) -> HashSet<String> {
        let mut retained = HashSet::new();
        if let Some(path) = self.current_single_path.as_ref() {
            retained.insert(path.identity_key().to_string());
        }
        retained.extend(
            self.loaded_mammo_viewports()
                .map(|viewport| viewport.path.identity_key().to_string()),
        );
        for entry in &self.history_entries {
            match &entry.kind {
                HistoryKind::Single(single) => {
                    retained.insert(single.path.identity_key().to_string());
                }
                HistoryKind::Group(group) => {
                    retained.extend(
                        group
                            .viewports
                            .iter()
                            .map(|viewport| viewport.path.identity_key().to_string()),
                    );
                }
                HistoryKind::Report(report) => {
                    retained.insert(report.path.identity_key().to_string());
                }
            }
        }
        retained
    }

    #[cfg(target_arch = "wasm32")]
    fn prune_web_session_sources(&mut self) {
        if self.is_loading() {
            return;
        }

        let retained = self.retained_web_source_identities();
        self.web_session_sources
            .retain(|identity, _| retained.contains(identity));
        self.web_session_bytes = self
            .web_session_sources
            .values()
            .filter_map(DicomSource::byte_len)
            .fold(0usize, usize::saturating_add);
        self.sync_web_session_marker();
    }

    #[cfg(target_arch = "wasm32")]
    fn sync_web_session_marker(&self) {
        let Some(document) = web_sys::window().and_then(|window| window.document()) else {
            return;
        };
        let Some(root) = document.document_element() else {
            return;
        };
        let _ = root.set_attribute(
            "data-perspecta-session-bytes",
            &self.web_session_bytes.to_string(),
        );
    }

    #[cfg(target_arch = "wasm32")]
    fn sync_web_loading_marker(&self) {
        let Some(document) = web_sys::window().and_then(|window| window.document()) else {
            return;
        };
        let Some(root) = document.document_element() else {
            return;
        };
        let state = if self.is_loading() { "true" } else { "false" };
        let _ = root.set_attribute("data-perspecta-loading", state);
    }

    fn show_file_drop_overlay(&self, ctx: &egui::Context, hovered_files: &[egui::HoveredFile]) {
        if hovered_files.is_empty() {
            return;
        }

        let overlay_rect = ctx.content_rect();
        let painter = ctx.layer_painter(egui::LayerId::new(
            egui::Order::Foreground,
            egui::Id::unique("file-drop-backdrop"),
        ));
        painter.rect_filled(overlay_rect, 0.0, egui::Color32::from_black_alpha(168));

        let heading = Self::file_drop_overlay_heading(hovered_files);
        egui::Area::new(egui::Id::unique("file-drop-overlay"))
            .order(egui::Order::Foreground)
            .anchor(egui::Align2::CENTER_CENTER, egui::Vec2::ZERO)
            .show(ctx, |ui| {
                egui::Frame::NONE
                    .fill(egui::Color32::from_black_alpha(228))
                    .stroke(egui::Stroke::NONE)
                    .corner_radius(12)
                    .inner_margin(egui::Margin::symmetric(24, 20))
                    .show(ui, |ui| {
                        ui.set_min_width(FILE_DROP_OVERLAY_WIDTH);
                        ui.set_max_width(FILE_DROP_OVERLAY_WIDTH);
                        ui.vertical_centered(|ui| {
                            ui.label(egui::RichText::new(heading).strong().size(24.0));
                            ui.add_space(6.0);
                            ui.label(
                                egui::RichText::new("Drop DICOM files anywhere in the window.")
                                    .color(egui::Color32::from_gray(196)),
                            );
                        });
                    });
            });
    }

    fn toggle_cine_mode(&mut self) {
        if let Some(image) = self.image.as_ref() {
            if image.frame_count() <= 1 {
                self.cine_mode = false;
                log::debug!("Cine mode requires a multi-frame DICOM.");
                return;
            }
            self.cine_mode = !self.cine_mode;
            self.clear_live_measurement();
            self.last_cine_advance = Some(MonotonicInstant::now());
            return;
        }

        if self.loaded_mammo_count() == 0 {
            self.cine_mode = false;
            return;
        }

        if !self.mammo_group_complete() {
            self.cine_mode = false;
            log::debug!("Multi-view cine mode requires all views to be loaded.");
            return;
        }

        let frame_count = self.mammo_group_common_frame_count();
        if frame_count <= 1 {
            self.cine_mode = false;
            log::debug!("Multi-view cine mode requires all views to be multi-frame.");
            return;
        }

        let enabling = !self.cine_mode;
        self.cine_mode = enabling;
        self.clear_live_measurement();
        self.last_cine_advance = Some(MonotonicInstant::now());
        if enabling {
            let start_frame = self
                .selected_mammo_frame_index()
                .min(frame_count.saturating_sub(1));
            let _ = self.set_mammo_group_frame(start_frame);
        }
    }

    fn advance_cine_if_needed(&mut self, ctx: &egui::Context) {
        if !self.cine_mode {
            return;
        }

        let frame_count = if let Some(image) = self.image.as_ref() {
            image.frame_count()
        } else {
            self.mammo_group_common_frame_count()
        };

        if frame_count <= 1 {
            self.cine_mode = false;
            return;
        }

        let fps = self.cine_fps.clamp(1.0, 120.0);
        let frame_interval = Duration::from_secs_f32(1.0 / fps);
        let now = MonotonicInstant::now();
        let last = self.last_cine_advance.unwrap_or(now);
        let elapsed = now.duration_since(last);

        if elapsed >= frame_interval {
            let frames_to_advance = ((elapsed.as_secs_f32() * fps).floor() as usize).max(1);
            if self.image.is_some() {
                self.set_single_current_frame(
                    (self.current_frame + frames_to_advance) % frame_count,
                );
            } else {
                let next_frame =
                    (self.selected_mammo_frame_index() + frames_to_advance) % frame_count;
                let _ = self.set_mammo_group_frame(next_frame);
            }
            self.last_cine_advance = Some(now);
            if self.image.is_some() {
                self.rebuild_texture(ctx);
            }
        }

        ctx.request_repaint_after(Duration::from_millis(8));
    }

    fn render_image_frame(
        image: &DicomImage,
        frame_index: usize,
        window_center: f32,
        window_width: f32,
        show_overlay: bool,
    ) -> Option<ColorImage> {
        let mut color_image = if image.is_monochrome() {
            let frame_pixels = image.frame_mono_pixels(frame_index)?;
            render_window_level(
                image.width,
                image.height,
                frame_pixels.as_ref(),
                image.invert,
                window_center,
                window_width,
            )
        } else {
            let frame_pixels = image.frame_rgb_pixels(frame_index)?;
            render_rgb(
                image.width,
                image.height,
                frame_pixels.as_ref(),
                image.samples_per_pixel,
            )
        };

        if show_overlay {
            Self::blend_parametric_map_overlay(&mut color_image, image, frame_index);
        }

        Some(color_image)
    }

    fn blend_parametric_map_overlay(
        color_image: &mut ColorImage,
        image: &DicomImage,
        frame_index: usize,
    ) {
        let Some(overlay) = image.pm_overlay.as_ref() else {
            return;
        };
        let Some(stored_frame_index) = image.display_frame_index_to_stored(frame_index) else {
            return;
        };

        for overlay_rgba in
            overlay.rgba_frames_for_source_frame(stored_frame_index, image.frame_count())
        {
            blend_rgba_overlay(color_image, overlay_rgba.as_ref());
        }
    }

    fn rebuild_texture(&mut self, ctx: &egui::Context) {
        let had_renderable_image = self
            .image
            .as_ref()
            .map(|image| image.frame_count() > 0)
            .unwrap_or(false);
        let prepared = self.image.as_ref().and_then(|image| {
            let frame_count = image.frame_count();
            if frame_count == 0 {
                return None;
            }

            let frame_index = self.current_frame.min(frame_count.saturating_sub(1));
            let color_image = Self::render_image_frame(
                image,
                frame_index,
                self.window_center,
                self.window_width,
                self.overlay_visible,
            )?;
            Some((color_image, frame_index))
        });

        let Some((color_image, frame_index)) = prepared else {
            if had_renderable_image {
                self.frame_wait_pending = true;
                ctx.request_repaint_after(Duration::from_millis(16));
            } else {
                self.texture = None;
                self.frame_wait_pending = false;
            }
            return;
        };

        self.frame_wait_pending = false;
        self.current_frame = frame_index;
        if let Some(texture) = self.texture.as_mut() {
            texture.set(color_image, TextureOptions::LINEAR);
        } else {
            self.texture =
                Some(ctx.load_texture("dicom-image", color_image, TextureOptions::LINEAR));
        }
    }

    fn selected_mammo_viewport(&self) -> Option<&MammoViewport> {
        if self.loaded_mammo_count() == 0 {
            return None;
        }
        let selected = self
            .mammo_selected_index
            .min(self.mammo_group.len().saturating_sub(1));
        self.mammo_group
            .get(selected)
            .and_then(Option::as_ref)
            .or_else(|| self.loaded_mammo_viewports().next())
    }

    fn active_image(&self) -> Option<&DicomImage> {
        if let Some(image) = self.image.as_ref() {
            Some(image)
        } else {
            self.selected_mammo_viewport()
                .map(|viewport| &viewport.image)
        }
    }

    fn active_image_mut(&mut self) -> Option<&mut DicomImage> {
        if self.image.is_some() {
            self.image.as_mut()
        } else {
            self.selected_mammo_viewport_mut()
                .map(|viewport| &mut viewport.image)
        }
    }

    fn active_metadata(&self) -> Option<&[(String, String)]> {
        if let Some(image) = self.active_image() {
            Some(image.metadata.as_slice())
        } else {
            self.report
                .as_ref()
                .map(|report| report.metadata.as_slice())
        }
    }

    fn displayed_study_matches_paths<T>(&self, image_paths: &[T]) -> bool
    where
        T: Clone + Into<DicomSourceMeta>,
    {
        let image_paths = image_paths
            .iter()
            .cloned()
            .map(Into::into)
            .collect::<Vec<_>>();
        match image_paths.as_slice() {
            [ref path] => self
                .current_single_path
                .as_ref()
                .is_some_and(|current| current == path),
            paths if Self::is_supported_multi_view_group_size(paths.len()) => {
                if !self.mammo_group_complete() {
                    return false;
                }

                let loaded_paths = self
                    .loaded_mammo_viewports()
                    .map(|viewport| viewport.path.clone())
                    .collect::<HashSet<_>>();
                loaded_paths.len() == paths.len()
                    && paths.iter().all(|path| loaded_paths.contains(path))
            }
            _ => false,
        }
    }

    fn active_viewport_state(&self) -> Option<ActiveViewportState> {
        if let Some(image) = self.image.as_ref() {
            Some(ActiveViewportState {
                is_single: true,
                is_monochrome: image.is_monochrome(),
                min_value: image.min_value,
                max_value: image.max_value,
                frame_count: image.frame_count(),
                default_center: image.window_center,
                default_width: image.window_width,
                window_center: self.window_center,
                window_width: self.window_width,
                current_frame: self.current_frame,
            })
        } else {
            let group_frame_count = self.mammo_group_common_frame_count();
            self.selected_mammo_viewport().map(|viewport| {
                let current_frame = if group_frame_count == 0 {
                    0
                } else {
                    viewport
                        .current_frame
                        .min(group_frame_count.saturating_sub(1))
                };
                ActiveViewportState {
                    is_single: false,
                    is_monochrome: viewport.image.is_monochrome(),
                    min_value: viewport.image.min_value,
                    max_value: viewport.image.max_value,
                    frame_count: group_frame_count,
                    default_center: viewport.image.window_center,
                    default_width: viewport.image.window_width,
                    window_center: viewport.window_center,
                    window_width: viewport.window_width,
                    current_frame,
                }
            })
        }
    }

    fn apply_active_viewport_state(&mut self, state: &ActiveViewportState, ctx: &egui::Context) {
        if state.is_single {
            self.window_center = state.window_center;
            self.window_width = state.window_width.max(1.0);
            self.set_single_current_frame(state.current_frame);
            self.rebuild_texture(ctx);
        } else if self.cine_mode {
            let frame_index = if state.frame_count == 0 {
                0
            } else {
                state.current_frame.min(state.frame_count.saturating_sub(1))
            };
            let _ = self.set_mammo_group_frame(frame_index);
            self.last_cine_advance = Some(MonotonicInstant::now());
        } else {
            let next_frame = if state.frame_count == 0 {
                0
            } else {
                state.current_frame.min(state.frame_count - 1)
            };
            let frame_changed = self
                .selected_mammo_viewport()
                .map(|viewport| viewport.current_frame != next_frame)
                .unwrap_or(false);
            if frame_changed {
                self.clear_live_measurement();
            }
            if let Some(viewport) = self.selected_mammo_viewport_mut() {
                viewport.window_center = state.window_center;
                viewport.window_width = state.window_width.max(1.0);
                viewport.current_frame = next_frame;
                if self.rebuild_selected_mammo_texture() {
                    ctx.request_repaint_after(Duration::from_millis(16));
                }
            }
        }
    }

    fn selected_mammo_viewport_mut(&mut self) -> Option<&mut MammoViewport> {
        if self.loaded_mammo_count() == 0 {
            return None;
        }
        let selected = self
            .mammo_selected_index
            .min(self.mammo_group.len().saturating_sub(1));
        if selected < self.mammo_group.len() && self.mammo_group[selected].is_some() {
            return self.mammo_group[selected].as_mut();
        }
        self.mammo_group.iter_mut().find_map(Option::as_mut)
    }

    fn rebuild_selected_mammo_texture(&mut self) -> bool {
        let overlay_visible = self.overlay_visible;
        let Some(viewport) = self.selected_mammo_viewport_mut() else {
            return false;
        };
        let frame_count = viewport.image.frame_count();
        if frame_count == 0 {
            return false;
        }

        viewport.current_frame = viewport.current_frame.min(frame_count.saturating_sub(1));
        let Some(color_image) = Self::render_image_frame(
            &viewport.image,
            viewport.current_frame,
            viewport.window_center,
            viewport.window_width,
            overlay_visible,
        ) else {
            self.frame_wait_pending = true;
            return true;
        };
        viewport.texture.set(color_image, TextureOptions::LINEAR);
        self.frame_wait_pending = false;
        false
    }

    fn mammo_base_center(viewport_rect: egui::Rect, draw_width: f32, index: usize) -> egui::Pos2 {
        let mut base_center = viewport_rect.center();
        if draw_width < viewport_rect.width() {
            let x_slack = (viewport_rect.width() - draw_width) * 0.5;
            match mammo_image_align(index) {
                egui::Align::Min => base_center.x -= x_slack,
                egui::Align::Center => {}
                egui::Align::Max => base_center.x += x_slack,
            }
        }
        base_center
    }

    fn gsps_point_to_screen(
        point: (f32, f32),
        units: GspsUnits,
        image_rect: egui::Rect,
        image_width: usize,
        image_height: usize,
    ) -> egui::Pos2 {
        let (x, y) = point;
        let (norm_x, norm_y) = match units {
            GspsUnits::Display => (x, y),
            GspsUnits::Pixel => {
                let width = image_width.max(1) as f32;
                let height = image_height.max(1) as f32;
                (x / width, y / height)
            }
        };
        egui::pos2(
            image_rect.left() + norm_x * image_rect.width(),
            image_rect.top() + norm_y * image_rect.height(),
        )
    }

    fn draw_gsps_overlay(
        painter: &egui::Painter,
        image_rect: egui::Rect,
        image: &DicomImage,
        frame_index: usize,
        secondary_color: egui::Color32,
    ) {
        let Some(overlay) = image.gsps_overlay.as_ref() else {
            return;
        };
        if overlay.is_empty() {
            return;
        }
        let Some(stored_frame_index) = image.display_frame_index_to_stored(frame_index) else {
            return;
        };

        let stroke = egui::Stroke::new(1.6, secondary_color);
        let marker_half = (image_rect.width().min(image_rect.height()) * 0.008).clamp(2.0, 5.0);

        for graphic in overlay.graphics_for_frame(stored_frame_index) {
            Self::draw_overlay_graphic(painter, image_rect, image, graphic, stroke, marker_half);
        }
    }

    fn draw_sr_overlay(
        painter: &egui::Painter,
        image_rect: egui::Rect,
        image: &DicomImage,
        frame_index: usize,
        secondary_color: egui::Color32,
    ) {
        let Some(overlay) = image.sr_overlay.as_ref() else {
            return;
        };
        if overlay.is_empty() {
            return;
        }
        let Some(stored_frame_index) = image.display_frame_index_to_stored(frame_index) else {
            return;
        };

        let stroke = egui::Stroke::new(1.6, secondary_color);
        let marker_half = (image_rect.width().min(image_rect.height()) * 0.008).clamp(2.0, 5.0);

        for graphic in overlay.visible_graphics_for_frame(stored_frame_index) {
            Self::draw_overlay_graphic(painter, image_rect, image, graphic, stroke, marker_half);
        }
        for label in overlay.visible_labels_for_frame(stored_frame_index) {
            Self::draw_sr_overlay_label(painter, image_rect, image, label, secondary_color);
        }
    }

    fn draw_overlay_graphic(
        painter: &egui::Painter,
        image_rect: egui::Rect,
        image: &DicomImage,
        graphic: &GspsGraphic,
        stroke: egui::Stroke,
        marker_half: f32,
    ) {
        match graphic {
            GspsGraphic::Point { x, y, units } => {
                let center = Self::gsps_point_to_screen(
                    (*x, *y),
                    *units,
                    image_rect,
                    image.width,
                    image.height,
                );
                painter.line_segment(
                    [
                        egui::pos2(center.x - marker_half, center.y),
                        egui::pos2(center.x + marker_half, center.y),
                    ],
                    stroke,
                );
                painter.line_segment(
                    [
                        egui::pos2(center.x, center.y - marker_half),
                        egui::pos2(center.x, center.y + marker_half),
                    ],
                    stroke,
                );
            }
            GspsGraphic::Polyline {
                points,
                units,
                closed,
            } => {
                if points.len() < 2 {
                    return;
                }
                let screen_points = points
                    .iter()
                    .map(|point| {
                        Self::gsps_point_to_screen(
                            *point,
                            *units,
                            image_rect,
                            image.width,
                            image.height,
                        )
                    })
                    .collect::<Vec<_>>();
                for pair in screen_points.windows(2) {
                    painter.line_segment([pair[0], pair[1]], stroke);
                }
                if *closed && screen_points.len() > 2 {
                    if let (Some(first), Some(last)) = (
                        screen_points.first().copied(),
                        screen_points.last().copied(),
                    ) {
                        painter.line_segment([last, first], stroke);
                    }
                }
            }
        }
    }

    fn sr_overlay_label_rect(
        anchor: egui::Pos2,
        label_size: egui::Vec2,
        image_rect: egui::Rect,
    ) -> egui::Rect {
        let clamped_size = label_size.min(image_rect.size());
        let preferred = egui::pos2(
            anchor.x + SR_OVERLAY_LABEL_OFFSET_X,
            anchor.y - clamped_size.y - SR_OVERLAY_LABEL_OFFSET_Y,
        );
        let max_x = (image_rect.right() - clamped_size.x).max(image_rect.left());
        let max_y = (image_rect.bottom() - clamped_size.y).max(image_rect.top());
        let final_min = egui::pos2(
            preferred.x.clamp(image_rect.left(), max_x),
            preferred.y.clamp(image_rect.top(), max_y),
        );
        egui::Rect::from_min_size(final_min, clamped_size)
    }

    fn sr_overlay_label_padding(label_size: egui::Vec2) -> egui::Vec2 {
        egui::vec2(
            SR_OVERLAY_LABEL_PADDING_X.min(label_size.x * 0.5),
            SR_OVERLAY_LABEL_PADDING_Y.min(label_size.y * 0.5),
        )
    }

    fn draw_sr_overlay_label(
        painter: &egui::Painter,
        image_rect: egui::Rect,
        image: &DicomImage,
        label: &SrOverlayLabel,
        secondary_color: egui::Color32,
    ) {
        if label.lines.is_empty() || image_rect.width() <= 0.0 || image_rect.height() <= 0.0 {
            return;
        }

        let anchor = Self::gsps_point_to_screen(
            label.anchor,
            label.units,
            image_rect,
            image.width,
            image.height,
        );
        let available_size = image_rect.size();
        let font_id = egui::FontId::monospace(SR_OVERLAY_LABEL_FONT_SIZE);
        let wrap_width = (available_size.x - SR_OVERLAY_LABEL_PADDING_X * 2.0).max(1.0);
        let galleys = label
            .lines
            .iter()
            .map(|line| painter.layout(line.clone(), font_id.clone(), secondary_color, wrap_width))
            .collect::<Vec<_>>();
        let max_width = galleys
            .iter()
            .map(|galley| galley.size().x)
            .fold(0.0_f32, f32::max);
        let text_height = galleys.iter().map(|galley| galley.size().y).sum::<f32>()
            + SR_OVERLAY_LABEL_LINE_GAP * galleys.len().saturating_sub(1) as f32;
        let label_size = egui::vec2(
            max_width + SR_OVERLAY_LABEL_PADDING_X * 2.0,
            text_height + SR_OVERLAY_LABEL_PADDING_Y * 2.0,
        );
        let label_rect = Self::sr_overlay_label_rect(anchor, label_size, image_rect);
        let text_padding = Self::sr_overlay_label_padding(label_rect.size());

        painter.rect_filled(label_rect, 4.0, egui::Color32::from_black_alpha(176));

        let text_painter = painter.with_clip_rect(label_rect);
        let mut text_pos = label_rect.min + text_padding;
        for galley in galleys {
            let galley_height = galley.size().y;
            text_painter.galley(text_pos, galley, secondary_color);
            text_pos.y += SR_OVERLAY_LABEL_LINE_GAP + galley_height;
        }
    }

    fn icon_stroke(ui: &egui::Ui, response: &egui::Response) -> egui::Stroke {
        egui::Stroke::new(
            ICON_STROKE_WIDTH,
            ui.style().interact(response).fg_stroke.color,
        )
    }

    fn register_icon_button_accessibility(response: &egui::Response, label: &'static str) {
        let enabled = response.enabled();
        response.widget_info(move || egui::WidgetInfo::labeled(egui::Role::Button, enabled, label));
    }

    fn paint_close_icon(painter: &egui::Painter, button_rect: egui::Rect, stroke: egui::Stroke) {
        let icon_side = button_rect.width().min(button_rect.height()) * CLOSE_ICON_SIZE_FACTOR;
        let icon_rect =
            egui::Rect::from_center_size(button_rect.center(), egui::vec2(icon_side, icon_side));
        painter.line_segment([icon_rect.left_top(), icon_rect.right_bottom()], stroke);
        painter.line_segment([icon_rect.right_top(), icon_rect.left_bottom()], stroke);
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn paint_titlebar_minimize_icon(
        painter: &egui::Painter,
        button_rect: egui::Rect,
        stroke: egui::Stroke,
    ) {
        let icon_rect = button_rect.shrink2(egui::vec2(
            TITLEBAR_MINIMIZE_ICON_HORIZONTAL_PADDING,
            TITLEBAR_MINIMIZE_ICON_VERTICAL_PADDING,
        ));
        let y = icon_rect.center().y;
        painter.line_segment(
            [
                egui::pos2(icon_rect.left(), y),
                egui::pos2(icon_rect.right(), y),
            ],
            stroke,
        );
    }

    fn paint_titlebar_maximize_icon(
        painter: &egui::Painter,
        button_rect: egui::Rect,
        stroke: egui::Stroke,
        is_maximized: bool,
    ) {
        let icon_side = (button_rect.height() - TITLEBAR_MAXIMIZE_ICON_MARGIN)
            .min(button_rect.width() - TITLEBAR_MAXIMIZE_ICON_MARGIN)
            .max(TITLEBAR_MAXIMIZE_ICON_MIN_SIDE);
        let icon_rect =
            egui::Rect::from_center_size(button_rect.center(), egui::vec2(icon_side, icon_side));
        let top_left = icon_rect.left_top();
        let top_right = icon_rect.right_top();
        let bottom_left = icon_rect.left_bottom();
        let bottom_right = icon_rect.right_bottom();
        if !is_maximized {
            painter.line_segment([top_left, top_right], stroke);
            painter.line_segment([top_right, bottom_right], stroke);
            painter.line_segment([bottom_right, bottom_left], stroke);
            painter.line_segment([bottom_left, top_left], stroke);
            return;
        }

        let overlap_offset = if icon_side > TITLEBAR_MAXIMIZE_ICON_MIN_SIDE {
            (icon_side * TITLEBAR_RESTORE_ICON_OFFSET_FACTOR).clamp(
                TITLEBAR_RESTORE_ICON_MIN_OFFSET,
                icon_side - TITLEBAR_MAXIMIZE_ICON_MIN_SIDE,
            )
        } else {
            0.0
        };

        if overlap_offset <= 0.0 {
            painter.line_segment([top_left, top_right], stroke);
            painter.line_segment([top_right, bottom_right], stroke);
            painter.line_segment([bottom_right, bottom_left], stroke);
            painter.line_segment([bottom_left, top_left], stroke);
            return;
        }

        let back_rect = egui::Rect::from_min_max(
            egui::pos2(top_left.x + overlap_offset, top_left.y),
            egui::pos2(top_right.x, bottom_right.y - overlap_offset),
        );
        let front_rect = egui::Rect::from_min_max(
            egui::pos2(bottom_left.x, top_left.y + overlap_offset),
            egui::pos2(top_right.x - overlap_offset, bottom_right.y),
        );

        let back_top_left = back_rect.left_top();
        let back_top_right = back_rect.right_top();
        let back_bottom_right = back_rect.right_bottom();
        let back_bottom_left = back_rect.left_bottom();
        painter.line_segment([back_top_left, back_top_right], stroke);
        painter.line_segment([back_top_right, back_bottom_right], stroke);
        painter.line_segment(
            [
                back_top_left,
                egui::pos2(back_bottom_left.x, front_rect.top()),
            ],
            stroke,
        );
        painter.line_segment(
            [
                egui::pos2(front_rect.right(), back_bottom_right.y),
                back_bottom_right,
            ],
            stroke,
        );

        let front_top_left = front_rect.left_top();
        let front_top_right = front_rect.right_top();
        let front_bottom_left = front_rect.left_bottom();
        let front_bottom_right = front_rect.right_bottom();
        painter.line_segment([front_top_left, front_top_right], stroke);
        painter.line_segment([front_top_right, front_bottom_right], stroke);
        painter.line_segment([front_bottom_right, front_bottom_left], stroke);
        painter.line_segment([front_bottom_left, front_top_left], stroke);
    }

    fn show_structured_report_view(&self, ui: &mut egui::Ui, report: &StructuredReportDocument) {
        ui.add_space(8.0);
        ui.vertical_centered(|ui| {
            ui.label(egui::RichText::new(&report.title).strong().size(24.0));
            ui.add_space(4.0);
            let mut summary_fields = Vec::new();
            if let Some(modality) = report.modality.as_deref() {
                summary_fields.push(format!("Modality: {modality}"));
            }
            if let Some(completion_flag) = report.completion_flag.as_deref() {
                summary_fields.push(format!("Completion: {completion_flag}"));
            }
            if let Some(verification_flag) = report.verification_flag.as_deref() {
                summary_fields.push(format!("Verification: {verification_flag}"));
            }
            if !summary_fields.is_empty() {
                ui.add(
                    egui::Label::new(summary_fields.join("  |  "))
                        .wrap()
                        .halign(egui::Align::Center),
                );
            }
        });
        ui.add_space(12.0);

        egui::ScrollArea::vertical()
            .id_salt("structured-report-scroll")
            .show(ui, |ui| {
                ui.vertical_centered(|ui| {
                    ui.set_max_width(720.0);

                    if report.content.is_empty() {
                        ui.add(
                            egui::Label::new(
                                "This Structured Report does not contain a parsable Content Sequence.",
                            )
                            .wrap()
                            .halign(egui::Align::Center),
                        );
                        return;
                    }

                    for (index, node) in report.content.iter().enumerate() {
                        Self::show_structured_report_node(ui, node, vec![index], 0);
                        ui.add_space(6.0);
                    }
                });
            });
    }

    fn show_structured_report_node(
        ui: &mut egui::Ui,
        node: &StructuredReportNode,
        path: Vec<usize>,
        depth: usize,
    ) {
        let header = match node.relationship_type.as_deref() {
            Some(relationship_type) => format!("{relationship_type}  {}", node.label),
            None => node.label.clone(),
        };

        if node.children.is_empty() {
            ui.push_id(&path, |ui| {
                ui.vertical_centered(|ui| {
                    ui.label(egui::RichText::new(header).strong());
                    if let Some(value) = node.value.as_deref() {
                        ui.add(egui::Label::new(value).wrap().halign(egui::Align::Center));
                    }
                });
            });
            return;
        }

        ui.push_id(&path, |ui| {
            egui::CollapsingHeader::new(header)
                .default_open(depth < 2)
                .show(ui, |ui| {
                    ui.vertical_centered(|ui| {
                        if let Some(value) = node.value.as_deref() {
                            ui.add(egui::Label::new(value).wrap().halign(egui::Align::Center));
                            ui.add_space(4.0);
                        }
                        for (index, child) in node.children.iter().enumerate() {
                            let mut child_path = path.clone();
                            child_path.push(index);
                            Self::show_structured_report_node(
                                ui,
                                child,
                                child_path,
                                depth.saturating_add(1),
                            );
                            ui.add_space(4.0);
                        }
                    });
                });
        });
    }

    fn apply_window_level_drag(
        window_center: &mut f32,
        window_width: &mut f32,
        min_value: i32,
        max_value: i32,
        drag_delta: egui::Vec2,
    ) -> bool {
        if drag_delta == egui::Vec2::ZERO {
            return false;
        }

        let span = (max_value as i64 - min_value as i64).unsigned_abs() as f32;
        let sensitivity = (span / 512.0).clamp(0.25, 256.0);
        let old_center = *window_center;
        let old_width = *window_width;

        *window_center += -drag_delta.y * sensitivity;
        *window_width = (*window_width + drag_delta.x * sensitivity).max(1.0);

        (*window_center - old_center).abs() > f32::EPSILON
            || (*window_width - old_width).abs() > f32::EPSILON
    }

    fn add_value_control_no_border<'a>(
        ui: &mut egui::Ui,
        size: [f32; 2],
        drag_value: egui::DragValue<'a>,
    ) -> egui::Response {
        ui.scope(|ui| {
            Self::apply_no_border_visuals(ui.visuals_mut());
            ui.add_sized(size, drag_value)
        })
        .inner
    }

    fn add_action_control_button_no_border(
        ui: &mut egui::Ui,
        size: [f32; 2],
        text: impl Into<egui::WidgetText>,
    ) -> egui::Response {
        ui.scope(|ui| {
            Self::apply_no_border_visuals(ui.visuals_mut());
            ui.add_sized(size, egui::Button::new(text))
        })
        .inner
    }

    fn apply_no_border_visuals(visuals: &mut egui::Visuals) {
        let noninteractive_bg = visuals.widgets.noninteractive.weak_bg_fill;
        let inactive_bg = visuals.widgets.inactive.weak_bg_fill;
        let hovered_bg = visuals.widgets.hovered.weak_bg_fill;
        let active_bg = visuals.widgets.active.weak_bg_fill;

        visuals.widgets.noninteractive.bg_fill = noninteractive_bg;
        visuals.widgets.noninteractive.weak_bg_fill = noninteractive_bg;
        visuals.widgets.noninteractive.bg_stroke = egui::Stroke::NONE;

        visuals.widgets.inactive.bg_fill = inactive_bg;
        visuals.widgets.inactive.weak_bg_fill = inactive_bg;
        visuals.widgets.inactive.bg_stroke = egui::Stroke::NONE;

        visuals.widgets.hovered.bg_fill = hovered_bg;
        visuals.widgets.hovered.weak_bg_fill = hovered_bg;
        visuals.widgets.hovered.bg_stroke = egui::Stroke::NONE;

        visuals.widgets.active.bg_fill = active_bg;
        visuals.widgets.active.weak_bg_fill = active_bg;
        visuals.widgets.active.bg_stroke = egui::Stroke::NONE;
    }

    fn wl_overlay_layout(
        screen_width: f32,
        refresh_button_size: f32,
        item_spacing_x: f32,
        has_slider_rows: bool,
        has_action_rows: bool,
    ) -> WlOverlayLayout {
        let base_overlay_width = (screen_width * 0.5).clamp(340.0, 760.0);
        let slider_widget_width = (base_overlay_width * 0.18).clamp(80.0, 132.0);
        let slider_row_width =
            slider_widget_width + refresh_button_size + CONTROL_VALUE_WIDTH + 2.0 * item_spacing_x;
        let action_row_width = CONTROL_ACTION_BUTTON_WIDTH;

        let mut area_width = 0.0;
        if has_slider_rows {
            area_width = slider_row_width;
        }
        if has_action_rows {
            area_width = area_width.max(action_row_width);
        }

        WlOverlayLayout {
            slider_row_width,
            slider_widget_width,
            action_row_width,
            area_width,
        }
    }

    fn show_wl_overlay_row(
        ctx: &egui::Context,
        id: &'static str,
        width: f32,
        row_height: f32,
        bottom_offset_y: f32,
        enabled: bool,
        add_contents: impl FnOnce(&mut egui::Ui),
    ) {
        egui::Area::new(egui::Id::unique(id))
            .movable(false)
            .interactable(enabled)
            .default_width(width)
            .default_height(row_height)
            .order(egui::Order::Foreground)
            .anchor(
                egui::Align2::RIGHT_BOTTOM,
                egui::vec2(-10.0, -bottom_offset_y),
            )
            .show(ctx, |ui| {
                ui.add_enabled_ui(enabled, |ui| add_contents(ui));
            });
    }

    fn frame_step_from_scroll(scroll_accum: &mut f32, scroll: f32) -> i32 {
        const DEAD_ZONE: f32 = 0.5;
        const PIXELS_PER_FRAME_STEP: f32 = 30.0;

        if scroll.abs() <= DEAD_ZONE {
            return 0;
        }

        // Reset stale residuals when the user reverses scroll direction.
        if *scroll_accum != 0.0 && scroll.signum() != scroll_accum.signum() {
            *scroll_accum = 0.0;
        }
        *scroll_accum += scroll;

        let raw_steps = (*scroll_accum / PIXELS_PER_FRAME_STEP).trunc() as i32;
        if raw_steps == 0 {
            return 0;
        }

        *scroll_accum -= raw_steps as f32 * PIXELS_PER_FRAME_STEP;
        -raw_steps
    }

    fn dominant_scroll_axis(scroll: egui::Vec2) -> f32 {
        if scroll.y.abs() >= scroll.x.abs() {
            scroll.y
        } else {
            scroll.x
        }
    }

    fn is_frame_scroll_input(modifiers: egui::Modifiers) -> bool {
        modifiers.shift
    }

    fn show_mammo_grid(&mut self, ui: &mut egui::Ui) {
        const MAMMO_GRID_GAP: f32 = 2.0;
        const MAMMO_VIEW_INNER_MARGIN: i8 = 3;
        let show_overlay = self.overlay_visible;

        ui.scope(|ui| {
            ui.spacing_mut().item_spacing = egui::vec2(MAMMO_GRID_GAP, MAMMO_GRID_GAP);

            let slot_count = if self.mammo_group.is_empty() {
                self.dicomweb_active_group_expected
                    .filter(|count| Self::is_supported_multi_view_group_size(*count))
                    .unwrap_or(4)
            } else {
                self.mammo_group.len()
            };
            let (rows, columns) = Self::multi_view_grid_dimensions(slot_count).unwrap_or((2, 2));
            let available = ui.available_size();
            let total_gap_x = MAMMO_GRID_GAP * columns.saturating_sub(1) as f32;
            let total_gap_y = MAMMO_GRID_GAP * rows.saturating_sub(1) as f32;
            let cell_width = ((available.x - total_gap_x).max(2.0)) / columns as f32;
            let cell_height = ((available.y - total_gap_y).max(2.0)) / rows as f32;
            let cell_size = egui::vec2(cell_width, cell_height);
            let common_frame_count = self.mammo_group_common_frame_count();
            let mut clicked_index = None;
            let mut pending_frame_target: Option<(usize, usize)> = None;

            for row in 0..rows {
                ui.horizontal(|ui| {
                    for col in 0..columns {
                        let index = row * columns + col;
                        ui.allocate_ui_with_layout(
                            cell_size,
                            egui::Layout::top_down(egui::Align::Center),
                            |ui| {
                                let has_loaded_image = self
                                    .mammo_group
                                    .get(index)
                                    .and_then(Option::as_ref)
                                    .is_some();
                                let stroke_color =
                                    if index == self.mammo_selected_index && has_loaded_image {
                                        self.secondary_color
                                    } else {
                                        egui::Color32::BLACK
                                    };
                                let frame = egui::Frame::NONE
                                    .stroke(egui::Stroke::new(1.0, stroke_color))
                                    .inner_margin(egui::Margin::same(MAMMO_VIEW_INNER_MARGIN));
                                frame.show(ui, |ui| {
                                    let remaining = ui.available_size();
                                    let (viewport_rect, response) =
                                        ui.allocate_exact_size(remaining, Sense::click_and_drag());
                                    let primary_interaction_blocked =
                                        self.maybe_clear_live_measurement_with_primary(&response);
                                    if !primary_interaction_blocked && response.clicked() {
                                        clicked_index = Some(index);
                                    }
                                    let painter = ui.painter().with_clip_rect(viewport_rect);
                                    if let Some(viewport) =
                                        self.mammo_group.get_mut(index).and_then(Option::as_mut)
                                    {
                                        let texture_size = viewport.texture.resolution_vec2();
                                        if texture_size.x > 0.0
                                            && texture_size.y > 0.0
                                            && viewport_rect.is_positive()
                                        {
                                            let fit_scale = (viewport_rect.width()
                                                / texture_size.x)
                                                .min(viewport_rect.height() / texture_size.y)
                                                .max(0.01);
                                            let draw_size_before =
                                                texture_size * fit_scale * viewport.zoom;
                                            let base_center_before = Self::mammo_base_center(
                                                viewport_rect,
                                                draw_size_before.x,
                                                index,
                                            );
                                            if !primary_interaction_blocked
                                                && response.double_clicked()
                                            {
                                                viewport.zoom = 1.0;
                                                viewport.pan = egui::Vec2::ZERO;
                                            }
                                            if !primary_interaction_blocked
                                                && response.dragged_by(egui::PointerButton::Primary)
                                            {
                                                let (frame_drag_delta, shift_held) =
                                                    ui.input(|input| {
                                                        (
                                                            input.pointer.delta(),
                                                            input.modifiers.shift,
                                                        )
                                                    });
                                                if shift_held && viewport.image.is_monochrome() {
                                                    if Self::apply_window_level_drag(
                                                        &mut viewport.window_center,
                                                        &mut viewport.window_width,
                                                        viewport.image.min_value,
                                                        viewport.image.max_value,
                                                        frame_drag_delta,
                                                    ) {
                                                        if let Some(color_image) =
                                                            Self::render_image_frame(
                                                                &viewport.image,
                                                                viewport.current_frame,
                                                                viewport.window_center,
                                                                viewport.window_width,
                                                                self.overlay_visible,
                                                            )
                                                        {
                                                            viewport.texture.set(
                                                                color_image,
                                                                TextureOptions::LINEAR,
                                                            );
                                                        }
                                                    }
                                                } else if viewport.zoom > 1.0 {
                                                    viewport.pan += frame_drag_delta;
                                                }
                                            }
                                            if response.hovered() {
                                                let (modifiers, smooth_scroll, zoom_delta) = ui
                                                    .input(|input| {
                                                        (
                                                            input.modifiers,
                                                            input.smooth_scroll_delta(),
                                                            input.zoom_delta(),
                                                        )
                                                    });
                                                let frame_scroll_mode =
                                                    Self::is_frame_scroll_input(modifiers);
                                                let scroll =
                                                    Self::dominant_scroll_axis(smooth_scroll);

                                                if frame_scroll_mode {
                                                    let frame_count = common_frame_count;
                                                    if frame_count > 1 {
                                                        let step = Self::frame_step_from_scroll(
                                                            &mut viewport.frame_scroll_accum,
                                                            scroll,
                                                        );
                                                        if step != 0 {
                                                            let next_frame = (viewport.current_frame
                                                                as i32
                                                                + step)
                                                                .clamp(0, frame_count as i32 - 1)
                                                                as usize;
                                                            pending_frame_target =
                                                                Some((index, next_frame));
                                                        }
                                                    }
                                                } else {
                                                    let wheel_zoom = (scroll * 0.0015_f32).exp();
                                                    let mut next_zoom = viewport.zoom;
                                                    if (zoom_delta - 1.0_f32).abs() > f32::EPSILON {
                                                        next_zoom *= zoom_delta;
                                                    } else if (wheel_zoom - 1.0_f32).abs()
                                                        > f32::EPSILON
                                                    {
                                                        next_zoom *= wheel_zoom;
                                                    }
                                                    next_zoom = next_zoom.clamp(1.0, 12.0);
                                                    if (next_zoom - viewport.zoom).abs()
                                                        > f32::EPSILON
                                                    {
                                                        let old_zoom = viewport.zoom;
                                                        viewport.zoom = next_zoom;
                                                        if let Some(pointer_pos) =
                                                            response.hover_pos()
                                                        {
                                                            let old_center =
                                                                base_center_before + viewport.pan;
                                                            let pointer_offset =
                                                                pointer_pos - old_center;
                                                            let zoom_ratio =
                                                                viewport.zoom / old_zoom;
                                                            viewport.pan +=
                                                                pointer_offset * (1.0 - zoom_ratio);
                                                        }
                                                    }
                                                }
                                            }

                                            let draw_size =
                                                texture_size * fit_scale * viewport.zoom;
                                            let max_pan_x = ((draw_size.x - viewport_rect.width())
                                                * 0.5)
                                                .max(0.0);
                                            let max_pan_y =
                                                ((draw_size.y - viewport_rect.height()) * 0.5)
                                                    .max(0.0);
                                            viewport.pan.x =
                                                viewport.pan.x.clamp(-max_pan_x, max_pan_x);
                                            viewport.pan.y =
                                                viewport.pan.y.clamp(-max_pan_y, max_pan_y);
                                            if viewport.zoom <= 1.0 {
                                                viewport.pan = egui::Vec2::ZERO;
                                            }

                                            let base_center = Self::mammo_base_center(
                                                viewport_rect,
                                                draw_size.x,
                                                index,
                                            );
                                            let image_rect = egui::Rect::from_center_size(
                                                base_center + viewport.pan,
                                                draw_size,
                                            );
                                            let geometry =
                                                MeasurementGeometry::from_image(&viewport.image);
                                            let pointer_pos = ui.ctx().pointer_latest_pos();
                                            let secondary_pointer_pos = if response
                                                .contains_pointer()
                                                && ui.input(|input| {
                                                    input.pointer.button_pressed(
                                                        egui::PointerButton::Secondary,
                                                    )
                                                }) {
                                                pointer_pos
                                            } else {
                                                None
                                            };
                                            let target = MeasurementTarget::Mammo { index };
                                            let texture_id = viewport.texture.id();
                                            let _ = viewport;

                                            if let Some(pointer_pos) = secondary_pointer_pos {
                                                clicked_index = Some(index);
                                                self.begin_live_measurement(
                                                    target,
                                                    geometry,
                                                    image_rect,
                                                    pointer_pos,
                                                );
                                            }
                                            self.update_live_measurement_for_target(
                                                target,
                                                geometry,
                                                image_rect,
                                                pointer_pos,
                                            );
                                            self.update_measurement_cursor(
                                                ui.ctx(),
                                                target,
                                                image_rect,
                                                pointer_pos,
                                            );

                                            if let Some(viewport) =
                                                self.mammo_group.get(index).and_then(Option::as_ref)
                                            {
                                                painter.image(
                                                    texture_id,
                                                    image_rect,
                                                    egui::Rect::from_min_max(
                                                        egui::Pos2::ZERO,
                                                        egui::pos2(1.0, 1.0),
                                                    ),
                                                    egui::Color32::WHITE,
                                                );
                                                if show_overlay {
                                                    Self::draw_gsps_overlay(
                                                        &painter,
                                                        image_rect,
                                                        &viewport.image,
                                                        viewport.current_frame,
                                                        self.secondary_color,
                                                    );
                                                    Self::draw_sr_overlay(
                                                        &painter,
                                                        image_rect,
                                                        &viewport.image,
                                                        viewport.current_frame,
                                                        self.secondary_color,
                                                    );
                                                }
                                            }
                                            self.draw_live_measurement(
                                                &painter, target, geometry, image_rect,
                                            );
                                        }
                                    } else {
                                        ui.allocate_ui_with_layout(
                                            remaining,
                                            egui::Layout::centered_and_justified(
                                                egui::Direction::TopDown,
                                            ),
                                            |_ui| {},
                                        );
                                    }
                                });
                            },
                        );
                    }
                });
            }

            if let Some(index) = clicked_index {
                self.mammo_selected_index = index;
            }
            if let Some((index, frame_target)) = pending_frame_target {
                self.mammo_selected_index = index;
                if self.set_mammo_group_frame(frame_target) {
                    ui.ctx().request_repaint_after(Duration::from_millis(16));
                }
                self.last_cine_advance = Some(MonotonicInstant::now());
            }
        });
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn show_resize_grip(&self, ctx: &egui::Context) {
        const GRIP_SIZE: f32 = 18.0;
        const MARGIN: f32 = 1.0;

        egui::Area::new(egui::Id::unique("window-resize-grip"))
            .order(egui::Order::Foreground)
            .anchor(egui::Align2::RIGHT_BOTTOM, egui::vec2(-MARGIN, -MARGIN))
            .show(ctx, |ui| {
                let (rect, response) = ui
                    .allocate_exact_size(egui::vec2(GRIP_SIZE, GRIP_SIZE), Sense::click_and_drag());

                if response.drag_started() {
                    ui.ctx().send_viewport_cmd(ViewportCommand::BeginResize(
                        ResizeDirection::SouthEast,
                    ));
                }
                if response.hovered() && !response.dragged() {
                    ui.ctx().set_cursor_icon(egui::CursorIcon::ResizeSouthEast);
                }

                let stroke = egui::Stroke::new(1.0, egui::Color32::from_gray(72));
                let r = rect.shrink(3.0);
                for offset in [0.0_f32, 4.0, 8.0] {
                    ui.painter().line_segment(
                        [
                            egui::pos2(r.right() - 4.0 - offset, r.bottom()),
                            egui::pos2(r.right(), r.bottom() - 4.0 - offset),
                        ],
                        stroke,
                    );
                }
            });
    }

    #[cfg(target_arch = "wasm32")]
    fn web_is_fullscreen() -> bool {
        web_sys::window()
            .and_then(|window| window.document())
            .and_then(|document| document.fullscreen_element())
            .is_some()
    }

    #[cfg(target_arch = "wasm32")]
    fn toggle_web_fullscreen() {
        let Some(document) = web_sys::window().and_then(|window| window.document()) else {
            return;
        };

        if document.fullscreen_element().is_some() {
            document.exit_fullscreen();
        } else if let Some(element) = document.document_element() {
            let _ = element.request_fullscreen();
        }
    }

    #[cfg(target_arch = "wasm32")]
    fn navigate_web_home() {
        if let Some(window) = web_sys::window() {
            let _ = window.location().set_href("../");
        }
    }
}

impl eframe::App for DicomViewerApp {
    fn ui(&mut self, root_ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = root_ui.ctx().clone();
        let ctx = &ctx;
        #[cfg(target_arch = "wasm32")]
        crate::platform::set_web_max_texture_side(ctx.input(|input| input.max_texture_side));
        Self::apply_black_background(ctx);
        if self.is_loading() || self.frame_wait_pending {
            ctx.set_cursor_icon(egui::CursorIcon::Progress);
        } else {
            ctx.set_cursor_icon(egui::CursorIcon::Default);
        }
        #[cfg(target_arch = "wasm32")]
        self.poll_web_drop_batch(ctx);
        let dropped_files = ctx.input(|input| input.raw.dropped_files.clone());
        self.apply_dropped_files(&dropped_files, ctx);
        #[cfg(target_arch = "wasm32")]
        {
            self.poll_web_picker(ctx);
            self.poll_web_preflight(ctx);
        }
        self.process_pending_history_open(ctx);
        self.process_pending_local_open(ctx);

        if let Some(request) = self.pending_launch_request.take() {
            self.handle_launch_request(request, ctx);
        }

        self.poll_dicomweb_active_paths(ctx);
        self.poll_dicomweb_download(ctx);
        self.poll_local_prepare(ctx);
        self.poll_history_preload(ctx);
        self.poll_full_metadata_load(ctx);
        self.poll_single_load(ctx);
        self.poll_mammo_group_load(ctx);
        if self.frame_wait_pending && !self.cine_mode {
            if self.image.is_some() {
                self.rebuild_texture(ctx);
            } else if self.loaded_mammo_count() > 0 {
                let pending = self.set_mammo_group_frame(self.selected_mammo_frame_index());
                self.frame_wait_pending = pending;
                if pending {
                    ctx.request_repaint_after(Duration::from_millis(16));
                }
            } else {
                self.frame_wait_pending = false;
            }
        }
        self.advance_cine_if_needed(ctx);
        self.sync_measurement_primary_interaction_block(ctx);
        self.process_shortcut_capture(ctx);

        let mut history_cycle_direction = None;
        let mut close_app_requested = false;
        let mut close_group_requested = false;
        let mut toggle_cine_pressed = false;
        let mut toggle_overlay_pressed = false;
        let mut next_overlay_pressed = false;
        let mut toggle_metadata_pressed = false;
        let mut escape_pressed = false;
        ctx.input_mut(|input| {
            if input.consume_key(
                egui::Modifiers::COMMAND | egui::Modifiers::SHIFT,
                egui::Key::W,
            ) {
                close_app_requested = true;
            } else if input.consume_key(egui::Modifiers::COMMAND, egui::Key::W) {
                close_group_requested = true;
            } else if input.consume_key(egui::Modifiers::SHIFT, egui::Key::Tab) {
                history_cycle_direction = Some(-1);
            } else if input.consume_key(egui::Modifiers::NONE, egui::Key::Tab) {
                history_cycle_direction = Some(1);
            }
            toggle_cine_pressed = consume_unmodified_shortcut(
                input,
                self.keyboard_shortcuts.key(ShortcutAction::ToggleCine),
            );
            toggle_overlay_pressed = consume_unmodified_shortcut(
                input,
                self.keyboard_shortcuts.key(ShortcutAction::ToggleOverlay),
            );
            next_overlay_pressed = consume_unmodified_shortcut(
                input,
                self.keyboard_shortcuts.key(ShortcutAction::NextOverlay),
            );
            if self.can_toggle_full_metadata_popup() {
                toggle_metadata_pressed = consume_unmodified_shortcut(
                    input,
                    self.keyboard_shortcuts.key(ShortcutAction::ToggleMetadata),
                );
            }
            if self.has_live_measurement() || self.full_metadata_popup_open {
                escape_pressed = input.consume_key(egui::Modifiers::NONE, egui::Key::Escape);
            }
        });
        if close_app_requested {
            #[cfg(not(target_arch = "wasm32"))]
            {
                ctx.send_viewport_cmd(ViewportCommand::Close);
                return;
            }
            #[cfg(target_arch = "wasm32")]
            {
                Self::navigate_web_home();
                return;
            }
        }
        if let Some(direction) = history_cycle_direction {
            self.cycle_history_entry(direction);
        }
        let history_transition_pending = self.pending_history_open_id.is_some();
        if close_group_requested && !history_transition_pending {
            let close_window = self.handle_close_group_shortcut(ctx);
            #[cfg(not(target_arch = "wasm32"))]
            if close_window {
                ctx.send_viewport_cmd(ViewportCommand::Close);
                return;
            }
            #[cfg(target_arch = "wasm32")]
            let _ = close_window;
        }
        if toggle_cine_pressed && !history_transition_pending {
            self.toggle_cine_mode();
        }
        if toggle_overlay_pressed && !history_transition_pending && self.toggle_overlay() {
            self.refresh_active_textures(ctx);
        }
        if next_overlay_pressed && !history_transition_pending {
            self.jump_to_next_overlay(ctx);
        }
        if toggle_metadata_pressed {
            self.toggle_full_metadata_popup();
        }
        if escape_pressed {
            self.handle_escape_action();
        }

        let mut open_dicoms_clicked = false;
        let hovered_files = ctx.input(|input| input.raw.hovered_files.clone());

        #[cfg(not(target_arch = "wasm32"))]
        let is_maximized = ctx.input(|input| input.viewport().maximized.unwrap_or(false));
        #[cfg(target_arch = "wasm32")]
        let is_maximized = Self::web_is_fullscreen();
        let title_text = format!("{APP_TITLE} v{APP_VERSION}");
        let bar_fill = ctx.global_style().visuals.panel_fill;
        egui::Panel::top("titlebar")
            .show_separator_line(false)
            .frame(egui::Frame::NONE.fill(bar_fill))
            .exact_size(30.0)
            .show(root_ui, |ui| {
                let button_size = egui::vec2(28.0, 22.0);
                #[cfg(not(target_arch = "wasm32"))]
                let right_button_count = 3.0;
                #[cfg(target_arch = "wasm32")]
                let right_button_count = 2.0;
                let right_controls_min_width = button_size.x * right_button_count
                    + ui.spacing().item_spacing.x * (right_button_count - 1.0);
                let left_controls_width = right_controls_min_width;
                let total_width = ui.available_width();
                let titlebar_rect = ui.max_rect();
                let center_width = (total_width
                    - left_controls_width
                    - right_controls_min_width
                    - ui.spacing().item_spacing.x * 2.0)
                    .max(0.0);

                ui.add_space(2.0);
                ui.horizontal(|ui| {
                    ui.allocate_ui_with_layout(
                        egui::vec2(left_controls_width, button_size.y),
                        egui::Layout::left_to_right(egui::Align::Center),
                        |ui| {
                            ui.add_space(4.0);
                            let menu_button = egui::Button::new("")
                                .fill(bar_fill)
                                .stroke(egui::Stroke::NONE)
                                .min_size(egui::vec2(20.0, 18.0));
                            let (menu_response, _) =
                                egui::containers::menu::MenuButton::from_button(menu_button).ui(
                                    ui,
                                    |ui| {
                                        if ui.button("Open DICOM(s)").clicked() {
                                            open_dicoms_clicked = true;
                                            ui.close();
                                        }
                                        ui.menu_button("Select Metadata Fields", |ui| {
                                            self.show_metadata_field_options_menu(ui);
                                        });
                                        if ui.button("Settings").clicked() {
                                            self.settings_window_open = true;
                                            ui.close();
                                        }
                                    },
                                );
                            Self::register_icon_button_accessibility(
                                &menu_response,
                                "Titlebar menu",
                            );

                            let icon_rect = menu_response.rect.shrink2(egui::vec2(5.0, 5.0));
                            let line_stroke = Self::icon_stroke(ui, &menu_response);
                            let y_top = icon_rect.top() + 1.0;
                            let y_mid = icon_rect.center().y;
                            let y_bottom = icon_rect.bottom() - 1.0;
                            for y in [y_top, y_mid, y_bottom] {
                                ui.painter().line_segment(
                                    [
                                        egui::pos2(icon_rect.left(), y),
                                        egui::pos2(icon_rect.right(), y),
                                    ],
                                    line_stroke,
                                );
                            }
                        },
                    );

                    let (title_rect, drag_response) = ui.allocate_exact_size(
                        egui::vec2(center_width, button_size.y),
                        Sense::click_and_drag(),
                    );
                    let window_centered_title_pos =
                        egui::pos2(titlebar_rect.center().x, title_rect.center().y);
                    ui.painter().text(
                        window_centered_title_pos,
                        egui::Align2::CENTER_CENTER,
                        &title_text,
                        egui::FontId::proportional(TITLE_TEXT_SIZE),
                        ui.visuals().text_color(),
                    );

                    #[cfg(not(target_arch = "wasm32"))]
                    if drag_response.is_pointer_button_down_on() {
                        ctx.send_viewport_cmd(ViewportCommand::StartDrag);
                    }
                    if drag_response.double_clicked() {
                        #[cfg(not(target_arch = "wasm32"))]
                        ctx.send_viewport_cmd(ViewportCommand::Maximized(!is_maximized));
                        #[cfg(target_arch = "wasm32")]
                        Self::toggle_web_fullscreen();
                    }

                    ui.allocate_ui_with_layout(
                        egui::vec2(ui.available_width(), button_size.y),
                        egui::Layout::right_to_left(egui::Align::Center),
                        |ui| {
                            let close_response = ui.add_sized(
                                button_size,
                                egui::Button::new("")
                                    .fill(bar_fill)
                                    .stroke(egui::Stroke::NONE),
                            );
                            Self::paint_close_icon(
                                ui.painter(),
                                close_response.rect,
                                Self::icon_stroke(ui, &close_response),
                            );
                            if close_response.clicked() {
                                #[cfg(not(target_arch = "wasm32"))]
                                ctx.send_viewport_cmd(ViewportCommand::Close);
                                #[cfg(target_arch = "wasm32")]
                                Self::navigate_web_home();
                            }
                            Self::register_icon_button_accessibility(
                                &close_response,
                                if cfg!(target_arch = "wasm32") {
                                    "Back to Perspecta home"
                                } else {
                                    "Close"
                                },
                            );

                            let maximize_response = ui.add_sized(
                                button_size,
                                egui::Button::new("")
                                    .fill(bar_fill)
                                    .stroke(egui::Stroke::NONE),
                            );
                            Self::paint_titlebar_maximize_icon(
                                ui.painter(),
                                maximize_response.rect,
                                Self::icon_stroke(ui, &maximize_response),
                                is_maximized,
                            );
                            if maximize_response.clicked() {
                                #[cfg(not(target_arch = "wasm32"))]
                                ctx.send_viewport_cmd(ViewportCommand::Maximized(!is_maximized));
                                #[cfg(target_arch = "wasm32")]
                                Self::toggle_web_fullscreen();
                            }
                            Self::register_icon_button_accessibility(
                                &maximize_response,
                                if is_maximized { "Restore" } else { "Maximize" },
                            );

                            #[cfg(not(target_arch = "wasm32"))]
                            {
                                let minimize_response = ui.add_sized(
                                    button_size,
                                    egui::Button::new("")
                                        .fill(bar_fill)
                                        .stroke(egui::Stroke::NONE),
                                );
                                Self::paint_titlebar_minimize_icon(
                                    ui.painter(),
                                    minimize_response.rect,
                                    Self::icon_stroke(ui, &minimize_response),
                                );
                                if minimize_response.clicked() {
                                    ctx.send_viewport_cmd(ViewportCommand::Minimized(true));
                                }
                                Self::register_icon_button_accessibility(
                                    &minimize_response,
                                    "Minimize",
                                );
                            }
                        },
                    );
                });
            });

        if open_dicoms_clicked {
            self.open_dicoms(ctx);
        }

        let has_mammo_group = self.has_mammo_group();

        let has_history = !self.history_entries.is_empty();
        let current_history_id = self.current_history_id();
        let mut open_history_index = None;

        let mut active_state = self.active_viewport_state();
        let mut toggle_cine_clicked = false;
        let mut toggle_overlay_clicked = false;
        let mut next_overlay_clicked = false;
        let mut request_rebuild = false;
        let has_active_overlay = self.has_available_overlay();
        let has_overlay_navigation_target = self.next_overlay_navigation_target().is_some();

        if let Some(state) = active_state.as_mut() {
            let spacing = ctx.global_style().spacing.clone();
            let has_slider_rows = state.is_monochrome || state.frame_count > 1;
            let has_action_rows = state.frame_count > 1 || has_active_overlay;
            let wl_layout = Self::wl_overlay_layout(
                ctx.content_rect().width(),
                spacing.interact_size.y,
                spacing.item_spacing.x,
                has_slider_rows,
                has_action_rows,
            );

            if wl_layout.area_width > 0.0 {
                let row_height = spacing.interact_size.y;
                let row_spacing_y = spacing.item_spacing.y + 4.0;
                let mut overlay_rows = Vec::new();
                if state.is_monochrome {
                    overlay_rows.push(WlOverlayRow::Center);
                    overlay_rows.push(WlOverlayRow::Width);
                }
                if state.frame_count > 1 {
                    overlay_rows.push(WlOverlayRow::Frame);
                    overlay_rows.push(WlOverlayRow::CineFps);
                    overlay_rows.push(WlOverlayRow::ToggleCine);
                }
                if has_active_overlay {
                    overlay_rows.push(WlOverlayRow::ToggleOverlay);
                    if has_overlay_navigation_target {
                        overlay_rows.push(WlOverlayRow::NextOverlay);
                    }
                }

                let mut bottom_offset_y = 10.0;
                for row in overlay_rows.into_iter().rev() {
                    let (row_id, row_width) = match row {
                        WlOverlayRow::Center => ("wl-overlay-center", wl_layout.slider_row_width),
                        WlOverlayRow::Width => ("wl-overlay-width", wl_layout.slider_row_width),
                        WlOverlayRow::Frame => ("wl-overlay-frame", wl_layout.slider_row_width),
                        WlOverlayRow::CineFps => {
                            ("wl-overlay-cine-fps", wl_layout.slider_row_width)
                        }
                        WlOverlayRow::ToggleCine => {
                            ("wl-overlay-toggle-cine", wl_layout.action_row_width)
                        }
                        WlOverlayRow::ToggleOverlay => {
                            ("wl-overlay-toggle-overlay", wl_layout.action_row_width)
                        }
                        WlOverlayRow::NextOverlay => {
                            ("wl-overlay-next-overlay", wl_layout.action_row_width)
                        }
                    };

                    Self::show_wl_overlay_row(
                        ctx,
                        row_id,
                        row_width,
                        row_height,
                        bottom_offset_y,
                        !history_transition_pending,
                        |ui| match row {
                            WlOverlayRow::Center => {
                                let center_range = (state.min_value as f32 - 2000.0)
                                    ..=(state.max_value as f32 + 2000.0);
                                let refresh_button_size = ui.spacing().interact_size.y;
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if ui
                                            .add_sized(
                                                [refresh_button_size, row_height],
                                                egui::Button::new(
                                                    egui::RichText::new("↺").size(14.0),
                                                )
                                                .fill(egui::Color32::BLACK)
                                                .stroke(egui::Stroke::NONE),
                                            )
                                            .on_hover_text("Reset Center")
                                            .clicked()
                                        {
                                            state.window_center = state.default_center;
                                            request_rebuild = true;
                                        }

                                        request_rebuild |= Self::add_value_control_no_border(
                                            ui,
                                            [CONTROL_VALUE_WIDTH, row_height],
                                            egui::DragValue::new(&mut state.window_center)
                                                .range(center_range.clone())
                                                .speed(1.0)
                                                .max_decimals(1),
                                        )
                                        .changed();

                                        request_rebuild |= ui
                                            .scope(|ui| {
                                                ui.spacing_mut().slider_width =
                                                    wl_layout.slider_widget_width;
                                                ui.add(
                                                    egui::Slider::new(
                                                        &mut state.window_center,
                                                        center_range.clone(),
                                                    )
                                                    .show_value(false)
                                                    .text("Center"),
                                                )
                                            })
                                            .inner
                                            .changed();
                                    },
                                );
                            }
                            WlOverlayRow::Width => {
                                let max_width = ((state.max_value - state.min_value).abs() as f32
                                    * 2.0)
                                    .max(1.0);
                                let width_range = 1.0..=max_width;
                                let refresh_button_size = ui.spacing().interact_size.y;
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if ui
                                            .add_sized(
                                                [refresh_button_size, row_height],
                                                egui::Button::new(
                                                    egui::RichText::new("↺").size(14.0),
                                                )
                                                .fill(egui::Color32::BLACK)
                                                .stroke(egui::Stroke::NONE),
                                            )
                                            .on_hover_text("Reset Width")
                                            .clicked()
                                        {
                                            state.window_width = state.default_width;
                                            request_rebuild = true;
                                        }

                                        request_rebuild |= Self::add_value_control_no_border(
                                            ui,
                                            [CONTROL_VALUE_WIDTH, row_height],
                                            egui::DragValue::new(&mut state.window_width)
                                                .range(width_range.clone())
                                                .speed(1.0)
                                                .max_decimals(1),
                                        )
                                        .changed();

                                        request_rebuild |= ui
                                            .scope(|ui| {
                                                ui.spacing_mut().slider_width =
                                                    wl_layout.slider_widget_width;
                                                ui.add(
                                                    egui::Slider::new(
                                                        &mut state.window_width,
                                                        width_range.clone(),
                                                    )
                                                    .show_value(false)
                                                    .text("Width"),
                                                )
                                            })
                                            .inner
                                            .changed();
                                    },
                                );
                            }
                            WlOverlayRow::Frame => {
                                let mut frame_index = state.current_frame as u32;
                                let max_frame = state.frame_count.saturating_sub(1) as u32;
                                let refresh_button_size = ui.spacing().interact_size.y;
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if ui
                                            .add_sized(
                                                [refresh_button_size, row_height],
                                                egui::Button::new(
                                                    egui::RichText::new("↺").size(14.0),
                                                )
                                                .fill(egui::Color32::BLACK)
                                                .stroke(egui::Stroke::NONE),
                                            )
                                            .on_hover_text("Reset Frame")
                                            .clicked()
                                        {
                                            frame_index = 0;
                                            state.current_frame = 0;
                                            self.last_cine_advance = Some(MonotonicInstant::now());
                                            request_rebuild = true;
                                        }

                                        if Self::add_value_control_no_border(
                                            ui,
                                            [CONTROL_VALUE_WIDTH, row_height],
                                            egui::DragValue::new(&mut frame_index)
                                                .range(0..=max_frame)
                                                .speed(1.0),
                                        )
                                        .changed()
                                        {
                                            state.current_frame = frame_index as usize;
                                            self.last_cine_advance = Some(MonotonicInstant::now());
                                            request_rebuild = true;
                                        }

                                        if ui
                                            .scope(|ui| {
                                                ui.spacing_mut().slider_width =
                                                    wl_layout.slider_widget_width;
                                                ui.add(
                                                    egui::Slider::new(
                                                        &mut frame_index,
                                                        0..=max_frame,
                                                    )
                                                    .show_value(false)
                                                    .text("Frame"),
                                                )
                                            })
                                            .inner
                                            .changed()
                                        {
                                            state.current_frame = frame_index as usize;
                                            self.last_cine_advance = Some(MonotonicInstant::now());
                                            request_rebuild = true;
                                        }
                                    },
                                );
                            }
                            WlOverlayRow::CineFps => {
                                let refresh_button_size = ui.spacing().interact_size.y;
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if ui
                                            .add(
                                                egui::Button::new(
                                                    egui::RichText::new("↺").size(14.0),
                                                )
                                                .fill(egui::Color32::BLACK)
                                                .stroke(egui::Stroke::NONE)
                                                .min_size(egui::vec2(
                                                    refresh_button_size,
                                                    row_height,
                                                )),
                                            )
                                            .on_hover_text("Reset Cine FPS")
                                            .clicked()
                                        {
                                            self.cine_fps =
                                                self.default_cine_fps_for_active_image();
                                            self.last_cine_advance = Some(MonotonicInstant::now());
                                        }

                                        if Self::add_value_control_no_border(
                                            ui,
                                            [CONTROL_VALUE_WIDTH, row_height],
                                            egui::DragValue::new(&mut self.cine_fps)
                                                .range(1.0..=120.0)
                                                .speed(0.5)
                                                .max_decimals(1),
                                        )
                                        .changed()
                                        {
                                            self.cine_fps = self.cine_fps.clamp(1.0, 120.0);
                                            self.last_cine_advance = Some(MonotonicInstant::now());
                                        }

                                        if ui
                                            .scope(|ui| {
                                                ui.spacing_mut().slider_width =
                                                    wl_layout.slider_widget_width;
                                                ui.add(
                                                    egui::Slider::new(
                                                        &mut self.cine_fps,
                                                        1.0..=120.0,
                                                    )
                                                    .show_value(false)
                                                    .text("Cine FPS"),
                                                )
                                            })
                                            .inner
                                            .changed()
                                        {
                                            self.cine_fps = self.cine_fps.clamp(1.0, 120.0);
                                            self.last_cine_advance = Some(MonotonicInstant::now());
                                        }
                                    },
                                );
                            }
                            WlOverlayRow::ToggleCine => {
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        let shortcut = self
                                            .keyboard_shortcuts
                                            .key(ShortcutAction::ToggleCine)
                                            .symbol_or_name();
                                        let label = if self.cine_mode {
                                            format!("Stop Cine ({shortcut})")
                                        } else {
                                            format!("Start Cine ({shortcut})")
                                        };
                                        if Self::add_action_control_button_no_border(
                                            ui,
                                            [
                                                CONTROL_ACTION_BUTTON_WIDTH,
                                                ui.spacing().interact_size.y,
                                            ],
                                            label,
                                        )
                                        .clicked()
                                        {
                                            toggle_cine_clicked = true;
                                        }
                                    },
                                );
                            }
                            WlOverlayRow::ToggleOverlay => {
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        let shortcut = self
                                            .keyboard_shortcuts
                                            .key(ShortcutAction::ToggleOverlay)
                                            .symbol_or_name();
                                        let label = if self.overlay_visible {
                                            format!("Hide Overlay ({shortcut})")
                                        } else {
                                            format!("Show Overlay ({shortcut})")
                                        };
                                        if Self::add_action_control_button_no_border(
                                            ui,
                                            [
                                                CONTROL_ACTION_BUTTON_WIDTH,
                                                ui.spacing().interact_size.y,
                                            ],
                                            label,
                                        )
                                        .clicked()
                                        {
                                            toggle_overlay_clicked = true;
                                        }
                                    },
                                );
                            }
                            WlOverlayRow::NextOverlay => {
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        let shortcut = self
                                            .keyboard_shortcuts
                                            .key(ShortcutAction::NextOverlay)
                                            .symbol_or_name();
                                        if Self::add_action_control_button_no_border(
                                            ui,
                                            [
                                                CONTROL_ACTION_BUTTON_WIDTH,
                                                ui.spacing().interact_size.y,
                                            ],
                                            format!("Next Overlay ({shortcut})"),
                                        )
                                        .on_hover_text(
                                            "Jump to the next overlay and corresponding frame.",
                                        )
                                        .clicked()
                                        {
                                            next_overlay_clicked = true;
                                        }
                                    },
                                );
                            }
                        },
                    );
                    bottom_offset_y += row_height + row_spacing_y;
                }
            }
        }

        if toggle_cine_clicked {
            self.toggle_cine_mode();
        }
        if toggle_overlay_clicked && self.toggle_overlay() {
            self.refresh_active_textures(ctx);
        }
        if next_overlay_clicked {
            self.jump_to_next_overlay(ctx);
        }

        // Avoid applying stale W/L UI state while cycling history quickly with Tab.
        if request_rebuild && !next_overlay_clicked {
            if let Some(state) = active_state.as_ref() {
                self.apply_active_viewport_state(state, ctx);
            }
        }

        egui::CentralPanel::default().show(root_ui, |ui| {
            if has_mammo_group {
                self.show_mammo_grid(ui);
            } else if let Some(texture) = self.texture.clone() {
                let available = ui.available_size();
                let (canvas_rect, response) =
                    ui.allocate_exact_size(available, Sense::click_and_drag());
                let image_size = texture.resolution_vec2();
                let primary_interaction_blocked =
                    self.maybe_clear_live_measurement_with_primary(&response);
                if image_size.x > 0.0 && image_size.y > 0.0 && canvas_rect.is_positive() {
                    if !primary_interaction_blocked && response.double_clicked() {
                        self.reset_single_view_transform();
                    }

                    if !primary_interaction_blocked
                        && response.dragged_by(egui::PointerButton::Primary)
                    {
                        let (frame_drag_delta, shift_held) =
                            ui.input(|input| (input.pointer.delta(), input.modifiers.shift));
                        let wl_meta = self
                            .image
                            .as_ref()
                            .map(|image| (image.is_monochrome(), image.min_value, image.max_value));
                        let mut handled_wl_drag = false;
                        if shift_held {
                            if let Some((true, min_value, max_value)) = wl_meta {
                                handled_wl_drag = true;
                                if Self::apply_window_level_drag(
                                    &mut self.window_center,
                                    &mut self.window_width,
                                    min_value,
                                    max_value,
                                    frame_drag_delta,
                                ) {
                                    self.rebuild_texture(ctx);
                                }
                            }
                        }
                        if !handled_wl_drag && self.single_view_zoom > 1.0 {
                            self.single_view_pan += frame_drag_delta;
                        }
                    }

                    if response.hovered() {
                        let (modifiers, zoom_delta, smooth_scroll) = ui.input(|input| {
                            (
                                input.modifiers,
                                input.zoom_delta(),
                                input.smooth_scroll_delta(),
                            )
                        });
                        let frame_scroll_mode = Self::is_frame_scroll_input(modifiers);
                        let scroll = Self::dominant_scroll_axis(smooth_scroll);

                        if frame_scroll_mode {
                            if let Some(image) = self.image.as_ref() {
                                let frame_count = image.frame_count();
                                if frame_count > 1 {
                                    let step = Self::frame_step_from_scroll(
                                        &mut self.single_view_frame_scroll_accum,
                                        scroll,
                                    );
                                    if step != 0 {
                                        self.set_single_current_frame(
                                            (self.current_frame as i32 + step)
                                                .clamp(0, frame_count as i32 - 1)
                                                as usize,
                                        );
                                        self.last_cine_advance = Some(MonotonicInstant::now());
                                        self.rebuild_texture(ctx);
                                    }
                                }
                            }
                        } else {
                            let wheel_zoom = (scroll * 0.0015_f32).exp();
                            let mut next_zoom = self.single_view_zoom;
                            if (zoom_delta - 1.0_f32).abs() > f32::EPSILON {
                                next_zoom *= zoom_delta;
                            } else if (wheel_zoom - 1.0_f32).abs() > f32::EPSILON {
                                next_zoom *= wheel_zoom;
                            }
                            next_zoom = next_zoom.clamp(1.0, 12.0);

                            if (next_zoom - self.single_view_zoom).abs() > f32::EPSILON {
                                let old_zoom = self.single_view_zoom;
                                self.single_view_zoom = next_zoom;
                                if let Some(pointer_pos) = response.hover_pos() {
                                    let old_center = canvas_rect.center() + self.single_view_pan;
                                    let pointer_offset = pointer_pos - old_center;
                                    let zoom_ratio = self.single_view_zoom / old_zoom;
                                    self.single_view_pan += pointer_offset * (1.0 - zoom_ratio);
                                }
                            }
                        }
                    }

                    let fit_scale = (canvas_rect.width() / image_size.x)
                        .min(canvas_rect.height() / image_size.y)
                        .max(0.01);
                    let draw_size = image_size * fit_scale * self.single_view_zoom;
                    let max_pan_x = ((draw_size.x - canvas_rect.width()) * 0.5).max(0.0);
                    let max_pan_y = ((draw_size.y - canvas_rect.height()) * 0.5).max(0.0);
                    self.single_view_pan.x = self.single_view_pan.x.clamp(-max_pan_x, max_pan_x);
                    self.single_view_pan.y = self.single_view_pan.y.clamp(-max_pan_y, max_pan_y);
                    if self.single_view_zoom <= 1.0 {
                        self.single_view_pan = egui::Vec2::ZERO;
                    }

                    let image_rect = egui::Rect::from_center_size(
                        canvas_rect.center() + self.single_view_pan,
                        draw_size,
                    );
                    let painter = ui.painter().with_clip_rect(canvas_rect);
                    if let Some(geometry) = self.image.as_ref().map(MeasurementGeometry::from_image)
                    {
                        let pointer_pos = ui.ctx().pointer_latest_pos();
                        let secondary_pointer_pos = if response.contains_pointer()
                            && ui.input(|input| {
                                input.pointer.button_pressed(egui::PointerButton::Secondary)
                            }) {
                            pointer_pos
                        } else {
                            None
                        };
                        if let Some(pointer_pos) = secondary_pointer_pos {
                            self.begin_live_measurement(
                                MeasurementTarget::Single,
                                geometry,
                                image_rect,
                                pointer_pos,
                            );
                        }
                        self.update_live_measurement_for_target(
                            MeasurementTarget::Single,
                            geometry,
                            image_rect,
                            pointer_pos,
                        );
                        self.update_measurement_cursor(
                            ui.ctx(),
                            MeasurementTarget::Single,
                            image_rect,
                            pointer_pos,
                        );

                        painter.image(
                            texture.id(),
                            image_rect,
                            egui::Rect::from_min_max(egui::Pos2::ZERO, egui::pos2(1.0, 1.0)),
                            egui::Color32::WHITE,
                        );
                        if self.overlay_visible {
                            if let Some(image) = self.image.as_ref() {
                                Self::draw_gsps_overlay(
                                    &painter,
                                    image_rect,
                                    image,
                                    self.current_frame,
                                    self.secondary_color,
                                );
                                Self::draw_sr_overlay(
                                    &painter,
                                    image_rect,
                                    image,
                                    self.current_frame,
                                    self.secondary_color,
                                );
                            }
                        }
                        self.draw_live_measurement(
                            &painter,
                            MeasurementTarget::Single,
                            geometry,
                            image_rect,
                        );
                    }
                }
            } else if let Some(report) = self.report.as_ref() {
                self.show_structured_report_view(ui, report);
            } else {
                let is_loading = self.is_loading();
                ui.allocate_ui_with_layout(
                    ui.available_size(),
                    egui::Layout::centered_and_justified(egui::Direction::TopDown),
                    |ui| {
                        if is_loading {
                            ui.label("Loading DICOM(s)...");
                        } else {
                            ui.label("Open DICOM(s) to start.");
                        }
                    },
                );
            }
        });

        self.show_metadata_ui(ctx);
        self.show_settings_window(ctx);

        if has_history {
            let overlay_height = (ctx.content_rect().height() * 0.62).max(160.0);
            egui::Area::new(egui::Id::unique("history-overlay-right"))
                .order(egui::Order::Foreground)
                .anchor(egui::Align2::RIGHT_TOP, egui::vec2(-10.0, 36.0))
                .show(ctx, |ui| {
                    ui.set_min_width(170.0);
                    ui.set_max_width(170.0);
                    ui.set_max_height(overlay_height);
                    if let Some(index) = self.show_history_list(ui, current_history_id.as_deref()) {
                        open_history_index = Some(index);
                    }
                });
        }

        if let Some(message) = self.load_error_message.clone() {
            let mut dismiss_error = false;
            egui::Area::new(egui::Id::unique("load-error-overlay"))
                .order(egui::Order::Foreground)
                .anchor(egui::Align2::CENTER_TOP, egui::vec2(0.0, 36.0))
                .show(ctx, |ui| {
                    egui::Frame::NONE
                        .fill(egui::Color32::from_black_alpha(220))
                        .stroke(egui::Stroke::new(1.0, egui::Color32::from_gray(72)))
                        .corner_radius(6)
                        .inner_margin(egui::Margin::symmetric(10, 8))
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                ui.label(
                                    egui::RichText::new(message)
                                        .color(egui::Color32::from_rgb(224, 96, 96)),
                                );
                                let dismiss_response = ui.add_sized(
                                    egui::vec2(
                                        ERROR_OVERLAY_CLOSE_BUTTON_SIZE,
                                        ERROR_OVERLAY_CLOSE_BUTTON_SIZE,
                                    ),
                                    egui::Button::new("")
                                        .fill(egui::Color32::TRANSPARENT)
                                        .stroke(egui::Stroke::NONE),
                                );
                                Self::paint_close_icon(
                                    ui.painter(),
                                    dismiss_response.rect,
                                    Self::icon_stroke(ui, &dismiss_response),
                                );
                                if dismiss_response.clicked() {
                                    dismiss_error = true;
                                }
                                Self::register_icon_button_accessibility(
                                    &dismiss_response,
                                    "Dismiss",
                                );
                            });
                        });
                });
            if dismiss_error {
                self.clear_load_error();
                ctx.request_repaint();
            }
        }

        if let Some(index) = open_history_index {
            self.queue_history_open(index);
        }

        self.show_file_drop_overlay(ctx, &hovered_files);
        #[cfg(not(target_arch = "wasm32"))]
        self.show_resize_grip(ctx);

        if self.is_loading() {
            ctx.set_cursor_icon(egui::CursorIcon::Progress);
        }
        #[cfg(target_arch = "wasm32")]
        {
            self.finish_web_selection_pixel_reservation_if_idle();
            self.prune_web_session_sources();
            self.sync_web_loading_marker();
        }
    }
}

fn default_visible_metadata_fields() -> HashSet<String> {
    METADATA_FIELD_NAMES
        .iter()
        .map(|field| (*field).to_string())
        .collect()
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn checked_web_session_byte_total(
    current_bytes: usize,
    selected_sizes: impl IntoIterator<Item = usize>,
) -> Result<usize, &'static str> {
    let mut total = current_bytes;
    for byte_len in selected_sizes {
        if byte_len > WEB_MAX_FILE_BYTES {
            return Err("A selected file exceeds the 512 MiB browser limit.");
        }
        total = total.checked_add(byte_len).ok_or(
            "Opening these files would exceed the browser memory limit. Close studies you no longer need or reload the page.",
        )?;
        if total > WEB_MAX_SESSION_BYTES {
            return Err(
                "Opening these files would exceed the 1 GiB retained-input limit. Close studies you no longer need or reload the page.",
            );
        }
    }
    Ok(total)
}

#[cfg(any(test, target_arch = "wasm32"))]
pub(crate) fn checked_web_file_size(file_size: f64) -> Result<usize, &'static str> {
    if !file_size.is_finite() || file_size < 0.0 || file_size > WEB_MAX_FILE_BYTES as f64 {
        return Err("A selected file exceeds the 512 MiB browser limit.");
    }

    Ok(file_size as usize)
}

#[cfg(any(test, target_arch = "wasm32"))]
#[derive(Clone, Debug, Default)]
struct WebRetainedPixelCounter {
    total: usize,
    pm_frames: ParametricMapPixelCounter,
}

#[cfg(any(test, target_arch = "wasm32"))]
impl WebRetainedPixelCounter {
    fn add_pixels(&mut self, pixels: usize) -> Option<()> {
        self.total = self.total.checked_add(pixels)?;
        Some(())
    }

    fn add_base_image(&mut self, image: &DicomImage) -> Option<()> {
        let pixels = image.web_retained_base_pixel_count()?;
        self.add_pixels(pixels)
    }

    fn add_pm_overlay(&mut self, overlay: &ParametricMapOverlay) -> Option<()> {
        let pixels = self.pm_frames.add_overlay(overlay)?;
        self.add_pixels(pixels)
    }

    fn add_pm_overlays(&mut self, overlays: &HashMap<String, ParametricMapOverlay>) -> Option<()> {
        for overlay in overlays.values() {
            self.add_pm_overlay(overlay)?;
        }
        Some(())
    }

    fn add_image(&mut self, image: &DicomImage) -> Option<()> {
        self.add_base_image(image)?;
        if let Some(overlay) = image.pm_overlay.as_ref() {
            self.add_pm_overlay(overlay)?;
        }
        Some(())
    }

    fn ensure_limit(&self) -> Result<usize, String> {
        self.ensure_limit_with(WEB_MAX_RETAINED_PIXELS)
    }

    fn ensure_limit_with(&self, limit: usize) -> Result<usize, String> {
        if self.total > limit {
            Err(WEB_PIXEL_LIMIT_MESSAGE.to_string())
        } else {
            Ok(self.total)
        }
    }

    fn total(&self) -> usize {
        self.total
    }
}

fn ordered_visible_metadata_fields(visible: &HashSet<String>) -> Vec<String> {
    METADATA_FIELD_NAMES
        .iter()
        .filter(|field| visible.contains(**field))
        .map(|field| (*field).to_string())
        .collect()
}

fn is_modifier_key(key: egui::Key) -> bool {
    matches!(
        key,
        egui::Key::ShiftLeft
            | egui::Key::ShiftRight
            | egui::Key::ControlLeft
            | egui::Key::ControlRight
            | egui::Key::AltLeft
            | egui::Key::AltRight
            | egui::Key::SuperLeft
            | egui::Key::SuperRight
    )
}

fn is_assignable_shortcut_key(key: egui::Key) -> bool {
    !matches!(
        key,
        egui::Key::Escape
            | egui::Key::Tab
            | egui::Key::Copy
            | egui::Key::Cut
            | egui::Key::Paste
            | egui::Key::BrowserBack
            | egui::Key::IntlBackslash
    ) && !is_modifier_key(key)
}

fn settings_file_path() -> Option<PathBuf> {
    #[cfg(target_arch = "wasm32")]
    {
        None
    }

    #[cfg(all(not(target_arch = "wasm32"), target_os = "windows"))]
    {
        return env::var_os("APPDATA")
            .map(PathBuf::from)
            .map(|base| base.join("perspecta").join("settings.toml"));
    }

    #[cfg(all(not(target_arch = "wasm32"), target_os = "macos"))]
    {
        env::var_os("HOME").map(PathBuf::from).map(|home| {
            home.join("Library")
                .join("Application Support")
                .join("perspecta")
                .join("settings.toml")
        })
    }

    #[cfg(all(
        not(target_arch = "wasm32"),
        not(any(target_os = "windows", target_os = "macos"))
    ))]
    {
        if let Some(xdg) = env::var_os("XDG_CONFIG_HOME") {
            return Some(PathBuf::from(xdg).join("perspecta").join("settings.toml"));
        }
        env::var_os("HOME")
            .map(PathBuf::from)
            .map(|home| home.join(".config").join("perspecta").join("settings.toml"))
    }
}

fn load_settings(path: &Path) -> AppSettings {
    let Ok(text) = fs::read_to_string(path) else {
        return AppSettings::default();
    };
    parse_settings_toml(&text)
}

fn parse_settings_toml(text: &str) -> AppSettings {
    let mut settings = AppSettings::default();
    if let Some(parsed) = parse_visible_metadata_fields_from_toml(text) {
        let filtered = parsed
            .iter()
            .filter(|field| METADATA_FIELD_NAMES.contains(&field.as_str()))
            .cloned()
            .collect::<HashSet<_>>();
        if parsed.is_empty() || !filtered.is_empty() {
            settings.visible_metadata_fields = filtered;
        }
    }
    if let Some(secondary_color) = parse_secondary_color_from_toml(text) {
        settings.secondary_color = secondary_color;
    }
    settings.keyboard_shortcuts = parse_keyboard_shortcuts_from_toml(text);

    settings
}

fn render_settings_toml(
    fields: &[String],
    secondary_color: egui::Color32,
    keyboard_shortcuts: KeyboardShortcuts,
) -> String {
    let mut text = String::from("visible_metadata_fields = [\n");
    for field in fields {
        text.push_str("  \"");
        text.push_str(&escape_toml_string(field));
        text.push_str("\",\n");
    }
    text.push_str("]\nsecondary_color = \"");
    text.push_str(&secondary_color_hex(secondary_color));
    text.push_str("\"\n");
    for action in ShortcutAction::ALL {
        text.push_str(action.setting_name());
        text.push_str(" = \"");
        text.push_str(keyboard_shortcuts.key(action).name());
        text.push_str("\"\n");
    }
    text
}

fn parse_keyboard_shortcuts_from_toml(text: &str) -> KeyboardShortcuts {
    let mut shortcuts = KeyboardShortcuts::default();
    for action in ShortcutAction::ALL {
        let Some(key_name) = parse_string_setting_from_toml(text, action.setting_name()) else {
            continue;
        };
        let Some(key) =
            egui::Key::from_name(key_name).filter(|key| is_assignable_shortcut_key(*key))
        else {
            continue;
        };
        shortcuts.set_unchecked(action, key);
    }

    if shortcuts.has_unique_keys() {
        shortcuts
    } else {
        KeyboardShortcuts::default()
    }
}

fn parse_string_setting_from_toml<'a>(text: &'a str, setting_name: &str) -> Option<&'a str> {
    let value = text.lines().find_map(|line| {
        let (key, value) = line.split_once('=')?;
        (key.trim() == setting_name).then_some(value.trim())
    })?;
    value.strip_prefix('"')?.strip_suffix('"')
}

fn parse_secondary_color_from_toml(text: &str) -> Option<egui::Color32> {
    let value = parse_string_setting_from_toml(text, "secondary_color")?;
    parse_secondary_color_hex(value)
}

fn parse_secondary_color_hex(value: &str) -> Option<egui::Color32> {
    let hex = value.strip_prefix('#')?;
    if hex.len() != 6 || !hex.is_ascii() {
        return None;
    }
    let red = u8::from_str_radix(&hex[0..2], 16).ok()?;
    let green = u8::from_str_radix(&hex[2..4], 16).ok()?;
    let blue = u8::from_str_radix(&hex[4..6], 16).ok()?;
    Some(egui::Color32::from_rgb(red, green, blue))
}

fn secondary_color_hex(color: egui::Color32) -> String {
    format!("#{:02X}{:02X}{:02X}", color.r(), color.g(), color.b())
}

fn parse_visible_metadata_fields_from_toml(text: &str) -> Option<Vec<String>> {
    let key_pos = text.find("visible_metadata_fields")?;
    let after_key = &text[key_pos..];
    let open_bracket = after_key.find('[')?;
    let array_start = key_pos + open_bracket + 1;
    let array_tail = &text[array_start..];
    let close_bracket_rel = array_tail.find(']')?;
    let array_body = &array_tail[..close_bracket_rel];

    let mut fields = Vec::new();
    for chunk in array_body.split(',') {
        let token = chunk.trim();
        if token.is_empty() {
            continue;
        }
        if token.starts_with('\"') && token.ends_with('\"') && token.len() >= 2 {
            let inner = &token[1..token.len() - 1];
            fields.push(unescape_toml_string(inner));
        }
    }
    Some(fields)
}

fn escape_toml_string(value: &str) -> String {
    value.replace('\\', "\\\\").replace('\"', "\\\"")
}

fn unescape_toml_string(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            output.push(ch);
            continue;
        }
        let Some(next) = chars.next() else {
            break;
        };
        match next {
            '\\' => output.push('\\'),
            '\"' => output.push('\"'),
            'n' => output.push('\n'),
            'r' => output.push('\r'),
            't' => output.push('\t'),
            other => output.push(other),
        }
    }
    output
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use dicom_core::value::DataSetSequence;
    use dicom_core::{DataElement, PrimitiveValue, Tag, VR};
    use dicom_object::{FileMetaTableBuilder, InMemDicomObject};

    use crate::dicom::{
        load_parametric_map_overlays, SrOverlay, SrOverlayGraphic, SrOverlayLabel,
        SrRenderingIntent, BASIC_TEXT_SR_SOP_CLASS_UID,
        DIGITAL_MAMMOGRAPHY_XRAY_IMAGE_PRESENTATION_SOP_CLASS_UID, EXPLICIT_VR_LITTLE_ENDIAN_UID,
        GSPS_SOP_CLASS_UID, PARAMETRIC_MAP_SOP_CLASS_UID,
    };

    #[derive(Debug)]
    struct TestDroppedFile {
        path: PathBuf,
    }

    impl egui::DroppedFile for TestDroppedFile {
        fn path(&self) -> &Path {
            &self.path
        }

        fn bytes(&self) -> Result<Vec<u8>, String> {
            fs::read(&self.path).map_err(|err| err.to_string())
        }
    }

    fn test_dropped_file(path: impl Into<PathBuf>) -> egui::DroppedFileHandle {
        Arc::new(TestDroppedFile { path: path.into() })
    }

    fn test_texture(ctx: &egui::Context, name: &str) -> TextureHandle {
        ctx.load_texture(
            name,
            ColorImage::new([1, 1], vec![egui::Color32::BLACK]),
            TextureOptions::LINEAR,
        )
    }

    fn test_preview() -> ColorImage {
        ColorImage::new([1, 1], vec![egui::Color32::BLACK])
    }

    fn test_pending_load(path: &str, image: DicomImage) -> PendingLoad {
        PendingLoad {
            path: test_source(path),
            image,
            preview: test_preview(),
            history_thumb: test_preview(),
            initial_frame: 0,
        }
    }

    fn assert_approx_eq(actual: f32, expected: f32) {
        assert!(
            (actual - expected).abs() < 0.001,
            "expected {expected}, got {actual}"
        );
    }

    fn configurable_shortcut_results(modifiers: egui::Modifiers) -> [bool; 4] {
        let ctx = egui::Context::default();
        let shortcuts = KeyboardShortcuts {
            toggle_cine: egui::Key::P,
            toggle_overlay: egui::Key::O,
            next_overlay: egui::Key::N,
            toggle_metadata: egui::Key::M,
        };
        let raw_input = egui::RawInput {
            events: std::iter::once(egui::Event::ModifiersChanged(modifiers))
                .chain(
                    ShortcutAction::ALL
                        .into_iter()
                        .map(|action| egui::Event::Key {
                            key: shortcuts.key(action),
                            physical_key: Some(shortcuts.key(action)),
                            pressed: true,
                            repeat: false,
                            modifiers,
                        }),
                )
                .collect(),
            ..Default::default()
        };
        let mut results = [false; 4];

        ctx.run_ui(raw_input, |ui| {
            results = ShortcutAction::ALL.map(|action| {
                ui.input_mut(|input| consume_unmodified_shortcut(input, shortcuts.key(action)))
            });
        })
        .drop_without_applying_deltas();

        results
    }

    #[test]
    fn web_byte_limits_accept_exact_file_and_session_boundaries() {
        assert_eq!(
            checked_web_session_byte_total(0, [WEB_MAX_FILE_BYTES]),
            Ok(WEB_MAX_FILE_BYTES)
        );
        assert_eq!(
            checked_web_session_byte_total(
                WEB_MAX_SESSION_BYTES - WEB_MAX_FILE_BYTES,
                [WEB_MAX_FILE_BYTES],
            ),
            Ok(WEB_MAX_SESSION_BYTES)
        );
    }

    #[test]
    fn web_byte_limits_reject_oversized_file_and_session() {
        assert!(
            checked_web_session_byte_total(0, [WEB_MAX_FILE_BYTES + 1]).is_err(),
            "a file above 512 MiB must be rejected"
        );
        assert!(
            checked_web_session_byte_total(WEB_MAX_SESSION_BYTES, [1]).is_err(),
            "a session above 1 GiB must be rejected"
        );
    }

    #[test]
    fn web_drop_queue_keeps_four_files_as_one_atomic_batch() {
        WEB_DROP_BATCH.with(|batch| batch.replace(None));
        WEB_DROP_ERROR.with(|error| error.replace(None));
        WEB_DROP_READ_IN_FLIGHT.with(|state| state.set(false));

        let guard = begin_web_drop_read().expect("a fresh web drop should start");
        assert!(web_drop_busy());
        assert!(
            begin_web_drop_read().is_err(),
            "a second drop must not read concurrently"
        );

        let files = ["rcc.dcm", "lcc.dcm", "rmlo.dcm", "lmlo.dcm"]
            .into_iter()
            .map(|name| (name.to_string(), vec![0_u8; 8]))
            .collect();
        queue_web_dropped_files(files).expect("the complete drop should queue atomically");
        drop(guard);

        assert!(
            web_drop_busy(),
            "the queued batch must remain busy until the app takes it"
        );
        let batch = take_web_drop_batch().expect("the app should receive one queued batch");
        assert_eq!(batch.len(), 4);
        assert_eq!(
            batch
                .iter()
                .map(|file| file.name.as_str())
                .collect::<Vec<_>>(),
            vec!["rcc.dcm", "lcc.dcm", "rmlo.dcm", "lmlo.dcm"]
        );
        assert!(batch.iter().all(|file| file.bytes.len() == 8));
        assert!(!web_drop_busy());
    }

    #[test]
    fn web_drop_error_remains_busy_until_the_app_takes_it() {
        WEB_DROP_BATCH.with(|batch| batch.replace(None));
        WEB_DROP_ERROR.with(|error| error.replace(None));
        WEB_DROP_READ_IN_FLIGHT.with(|state| state.set(false));

        let guard = begin_web_drop_read().expect("a fresh web drop should start");
        queue_web_drop_error("The browser could not read a dropped file.");
        drop(guard);

        assert!(web_drop_busy());
        assert_eq!(
            take_web_drop_error().as_deref(),
            Some("The browser could not read a dropped file.")
        );
        assert!(!web_drop_busy());
    }

    #[test]
    fn web_picker_size_conversion_rejects_invalid_and_oversized_js_values() {
        assert_eq!(
            checked_web_file_size(WEB_MAX_FILE_BYTES as f64),
            Ok(WEB_MAX_FILE_BYTES)
        );
        assert!(checked_web_file_size((WEB_MAX_FILE_BYTES + 1) as f64).is_err());
        assert!(checked_web_file_size(f64::NAN).is_err());
        assert!(checked_web_file_size(f64::INFINITY).is_err());
    }

    #[test]
    fn web_selection_counts_one_resident_frame_for_multiframe_mammography() {
        let source = test_memory_multiframe_image_source(
            "synthetic-dbt.dcm",
            "9.999.300.1",
            "9.999.300.2",
            "9.999.300.3",
            200,
        );
        let report = test_memory_source(
            "synthetic-sr.dcm",
            "9.999.301.1",
            "9.999.301.2",
            "9.999.301.3",
        );

        assert_eq!(
            read_dicom_logical_pixel_count(&source)
                .expect("synthetic DBT logical pixels should be readable"),
            200
        );
        assert_eq!(
            web_budget::selected_source_retained_pixels(&[source, report]),
            Ok(1),
            "a normal browser multi-frame image retains one decoded frame and SR retains none"
        );
    }

    #[test]
    fn web_history_pixel_count_includes_pm_and_deduplicates_pending_clones() {
        let image_uid = "9.999.201.1";
        let overlay = test_parametric_map_overlay(image_uid);
        let mut first_image = DicomImage::test_stub_with_mono_frames(None, 1);
        first_image.pm_overlay = Some(overlay.clone());
        let mut second_image = DicomImage::test_stub_with_mono_frames(None, 1);
        second_image.pm_overlay = Some(overlay.clone());
        let ctx = egui::Context::default();
        let entry = HistoryEntry {
            id: "pm-budget-history".to_string(),
            kind: HistoryKind::Group(HistoryGroupData {
                viewports: vec![
                    HistoryGroupViewportData {
                        path: test_meta("pm-budget-a.dcm"),
                        image: first_image,
                        texture: test_texture(&ctx, "pm-budget-a"),
                        history_thumb: test_preview(),
                        label: "A".to_string(),
                        window_center: 0.0,
                        window_width: 1.0,
                        current_frame: 0,
                    },
                    HistoryGroupViewportData {
                        path: test_meta("pm-budget-b.dcm"),
                        image: second_image,
                        texture: test_texture(&ctx, "pm-budget-b"),
                        history_thumb: test_preview(),
                        label: "B".to_string(),
                        window_center: 0.0,
                        window_width: 1.0,
                        current_frame: 0,
                    },
                ],
                selected_index: 0,
            }),
            thumbs: Vec::new(),
        };

        let mut counter = WebRetainedPixelCounter::default();
        counter
            .add_pm_overlays(&HashMap::from([(image_uid.to_string(), overlay)]))
            .expect("pending PM pixels should count");
        assert_eq!(counter.total(), 1);
        assert_eq!(
            web_history_entry_pixel_count(&entry, &mut counter),
            Some(2),
            "history adds two base pixels but must not count the shared pending PM buffer again"
        );
        assert_eq!(counter.total(), 3);
        assert_eq!(
            web_history_retained_entry_flags(
                &[entry],
                Some(0),
                3,
                &HashMap::from([(
                    image_uid.to_string(),
                    test_parametric_map_overlay(image_uid),
                )]),
            ),
            vec![false],
            "a distinct pending PM buffer must consume its own logical pixel"
        );
    }

    #[test]
    fn web_selection_budget_deduplicates_pm_shared_by_uncached_active_and_history() {
        let image_uid = "9.999.201.2";
        let overlay = test_parametric_map_overlay(image_uid);
        let mut active_image = DicomImage::test_stub_with_mono_frames(None, 1);
        active_image.pm_overlay = Some(overlay.clone());
        let ctx = egui::Context::default();
        let mut background_entry = single_history_entry(&ctx, "shared-pm-history.dcm", "shared-pm");
        let HistoryKind::Single(background_data) = &mut background_entry.kind else {
            panic!("single history test helper must produce a single entry");
        };
        background_data.image.pm_overlay = Some(overlay);
        let background_id = background_entry.id.clone();
        let mut app = DicomViewerApp {
            image: Some(active_image),
            current_single_path: Some(test_meta("uncached-active.dcm")),
            history_entries: vec![background_entry],
            ..Default::default()
        };

        app.begin_web_selection_pixel_reservation(WEB_MAX_RETAINED_PIXELS - 3)
            .expect("shared PM plus two base pixels should fit exactly");

        assert_eq!(app.history_entries.len(), 1);
        assert_eq!(app.history_entries[0].id, background_id);
    }

    #[test]
    fn rejected_pm_merge_leaves_pending_and_active_state_unchanged() {
        let image_uid = "9.999.202.1";
        let existing_overlay = test_parametric_map_overlay(image_uid);
        let incoming_overlay = test_parametric_map_overlay(image_uid);
        let mut image = DicomImage::test_stub_with_mono_frames(None, 1);
        image.width = WEB_MAX_RETAINED_PIXELS - 1;
        image.sop_instance_uid = Some(image_uid.to_string());
        image.pm_overlay = Some(existing_overlay.clone());
        let mut app = DicomViewerApp {
            image: Some(image),
            pending_pm_overlays: HashMap::from([(image_uid.to_string(), existing_overlay.clone())]),
            ..Default::default()
        };

        app.merge_pending_pm_overlays(HashMap::from([(image_uid.to_string(), incoming_overlay)]));

        assert_eq!(
            app.pending_pm_overlays
                .get(image_uid)
                .map(|overlay| overlay.layers.len()),
            Some(existing_overlay.layers.len()),
            "the rejected merge must not mutate pending PM layers"
        );
        assert_eq!(
            app.image
                .as_ref()
                .and_then(|image| image.pm_overlay.as_ref())
                .map(|overlay| overlay.layers.len()),
            Some(existing_overlay.layers.len()),
            "the rejected merge must not attach any incoming PM layer"
        );
        assert_eq!(
            app.load_error_message.as_deref(),
            Some(WEB_PIXEL_LIMIT_MESSAGE)
        );
    }

    #[test]
    fn replacement_budget_includes_retained_history_before_accepting_pm() {
        let image_uid = "9.999.203.1";
        let overlay = test_parametric_map_overlay(image_uid);
        let ctx = egui::Context::default();
        let old_image = DicomImage::test_stub_with_mono_frames(None, 1);
        let mut candidate = DicomImage::test_stub_with_mono_frames(None, 1);
        candidate.width = WEB_MAX_RETAINED_PIXELS - 1;
        candidate.sop_instance_uid = Some(image_uid.to_string());
        let mut app = DicomViewerApp {
            image: Some(old_image.clone()),
            current_single_path: Some(test_meta("old-active.dcm")),
            texture: Some(test_texture(&ctx, "old-active")),
            pending_pm_overlays: HashMap::from([(image_uid.to_string(), overlay)]),
            history_entries: vec![HistoryEntry {
                id: super::history::history_id_from_paths(&[test_meta("retained-history.dcm")]),
                kind: HistoryKind::Single(Box::new(HistorySingleData {
                    path: test_meta("retained-history.dcm"),
                    image: DicomImage::test_stub_with_mono_frames(None, 1),
                    texture: test_texture(&ctx, "retained-history"),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    cine_fps: DEFAULT_CINE_FPS,
                })),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        let result = app.apply_loaded_single(
            test_pending_load("replacement-candidate.dcm", candidate),
            &ctx,
        );

        assert_eq!(result, Err(WEB_PIXEL_LIMIT_MESSAGE.to_string()));
        assert_eq!(
            app.current_single_path.as_ref(),
            Some(&test_meta("old-active.dcm")),
            "the rejected candidate must not replace the active study"
        );
        assert_eq!(
            app.image.as_ref().map(|image| image.width),
            Some(old_image.width)
        );
        assert_eq!(app.history_entries.len(), 1);
    }

    #[test]
    fn web_load_in_flight_guard_tracks_job_until_drop() {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let mut app = DicomViewerApp {
            web_load_in_flight: Arc::clone(&in_flight),
            ..Default::default()
        };
        let guard = WebLoadInFlightGuard::start(Arc::clone(&in_flight), egui::Context::default());

        assert_eq!(in_flight.load(Ordering::Acquire), 1);
        assert!(app.is_loading());
        app.clear_active_study();
        assert!(
            app.is_loading(),
            "clearing UI receivers must not hide a source-retaining task"
        );

        drop(guard);
        assert_eq!(in_flight.load(Ordering::Acquire), 0);
        assert!(!app.is_loading());
    }

    #[test]
    fn clearing_history_preload_cancels_web_job_and_keeps_it_in_flight() {
        let cancel = Arc::new(AtomicBool::new(false));
        let in_flight = Arc::new(AtomicUsize::new(1));
        let (_tx, rx) = mpsc::channel();
        let mut app = DicomViewerApp {
            history_preload_receiver: Some(rx),
            history_preload_queue: VecDeque::from([HistoryPreloadJob::StructuredReport(
                DicomSource::from(PathBuf::from("cancelled-history-preload.dcm")),
            )]),
            history_preload_active_key: Some(HistoryPreloadJobKey::StructuredReport(
                "cancelled-history-preload".to_string(),
            )),
            history_preload_cancel: Some(Arc::clone(&cancel)),
            history_preload_in_flight: Arc::clone(&in_flight),
            ..Default::default()
        };

        app.clear_history_preload();

        assert!(cancel.load(Ordering::Acquire));
        assert!(app.history_preload_receiver.is_none());
        assert!(app.history_preload_queue.is_empty());
        assert!(app.history_preload_active_key.is_none());
        assert!(app.is_loading());

        in_flight.store(0, Ordering::Release);
        assert!(!app.is_loading());
    }

    fn test_sr_overlay_with_graphics(graphics: Vec<SrOverlayGraphic>) -> SrOverlay {
        SrOverlay {
            graphics,
            labels: Vec::new(),
        }
    }

    fn test_sr_overlay_with_graphics_and_labels(
        graphics: Vec<SrOverlayGraphic>,
        labels: Vec<SrOverlayLabel>,
    ) -> SrOverlay {
        SrOverlay { graphics, labels }
    }

    fn unique_test_file_path(prefix: &str) -> PathBuf {
        unique_test_file_path_with_suffix(prefix, ".dcm")
    }

    fn unique_test_file_path_with_suffix(prefix: &str, suffix: &str) -> PathBuf {
        static TEST_FILE_COUNTER: std::sync::atomic::AtomicU64 =
            std::sync::atomic::AtomicU64::new(1);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system time should be after UNIX_EPOCH")
            .as_nanos();
        let counter = TEST_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "perspecta-app-{prefix}-{}-{nanos}-{counter}{suffix}",
            std::process::id()
        ))
    }

    fn write_dicom_prefix_test_file(path: &Path) {
        let mut bytes = vec![0u8; 128];
        bytes.extend_from_slice(b"DICM");
        fs::write(path, bytes).expect("DICM prefix test file should be written");
    }

    fn write_test_structured_report_file(prefix: &str) -> PathBuf {
        let sr_dataset = InMemDicomObject::from_element_iter([
            DataElement::new(Tag(0x0008, 0x0016), VR::UI, BASIC_TEXT_SR_SOP_CLASS_UID),
            DataElement::new(Tag(0x0008, 0x0060), VR::CS, "SR"),
            DataElement::new(Tag(0x0008, 0x103E), VR::LO, "Test Structured Report"),
        ]);

        let sr_obj = sr_dataset
            .with_meta(
                FileMetaTableBuilder::new()
                    .transfer_syntax(EXPLICIT_VR_LITTLE_ENDIAN_UID)
                    .media_storage_sop_class_uid(BASIC_TEXT_SR_SOP_CLASS_UID)
                    .media_storage_sop_instance_uid("4.3.2.200"),
            )
            .expect("SR test object should build file meta");

        let path = unique_test_file_path(prefix);
        sr_obj
            .write_to_file(&path)
            .expect("SR test object should write to disk");
        path
    }

    fn test_source(path: &str) -> DicomSource {
        PathBuf::from(path).into()
    }

    fn test_meta(path: &str) -> DicomSourceMeta {
        test_source(path).into()
    }

    fn test_memory_source(
        preferred_name: &str,
        study_uid: &str,
        series_uid: &str,
        instance_uid: &str,
    ) -> DicomSource {
        let sr_dataset = InMemDicomObject::from_element_iter([
            DataElement::new(Tag(0x0008, 0x0016), VR::UI, BASIC_TEXT_SR_SOP_CLASS_UID),
            DataElement::new(Tag(0x0008, 0x0018), VR::UI, instance_uid),
            DataElement::new(Tag(0x0008, 0x0060), VR::CS, "SR"),
            DataElement::new(Tag(0x0020, 0x000D), VR::UI, study_uid),
            DataElement::new(Tag(0x0020, 0x000E), VR::UI, series_uid),
        ]);

        let sr_obj = sr_dataset
            .with_meta(
                FileMetaTableBuilder::new()
                    .transfer_syntax(EXPLICIT_VR_LITTLE_ENDIAN_UID)
                    .media_storage_sop_class_uid(BASIC_TEXT_SR_SOP_CLASS_UID)
                    .media_storage_sop_instance_uid(instance_uid),
            )
            .expect("memory SR test object should build file meta");

        let path = unique_test_file_path("memory-source");
        sr_obj
            .write_to_file(&path)
            .expect("memory SR test object should write to disk");
        let bytes = fs::read(&path).expect("memory SR test bytes should read from disk");
        let _ = fs::remove_file(&path);
        DicomSource::from_memory(preferred_name, bytes)
    }

    fn test_memory_image_source(
        preferred_name: &str,
        study_uid: &str,
        series_uid: &str,
        instance_uid: &str,
    ) -> DicomSource {
        test_memory_multiframe_image_source(preferred_name, study_uid, series_uid, instance_uid, 1)
    }

    fn test_memory_multiframe_image_source(
        preferred_name: &str,
        study_uid: &str,
        series_uid: &str,
        instance_uid: &str,
        frame_count: usize,
    ) -> DicomSource {
        let image_sop_class_uid = DIGITAL_MAMMOGRAPHY_XRAY_IMAGE_PRESENTATION_SOP_CLASS_UID;
        let image_dataset = InMemDicomObject::from_element_iter([
            DataElement::new(Tag(0x0008, 0x0016), VR::UI, image_sop_class_uid),
            DataElement::new(Tag(0x0008, 0x0018), VR::UI, instance_uid),
            DataElement::new(Tag(0x0008, 0x0060), VR::CS, "MG"),
            DataElement::new(Tag(0x0020, 0x000D), VR::UI, study_uid),
            DataElement::new(Tag(0x0020, 0x000E), VR::UI, series_uid),
            DataElement::new(Tag(0x0028, 0x0002), VR::US, PrimitiveValue::from(1u16)),
            DataElement::new(Tag(0x0028, 0x0004), VR::CS, "MONOCHROME2"),
            DataElement::new(Tag(0x0028, 0x0008), VR::IS, frame_count.max(1).to_string()),
            DataElement::new(Tag(0x0028, 0x0010), VR::US, PrimitiveValue::from(1u16)),
            DataElement::new(Tag(0x0028, 0x0011), VR::US, PrimitiveValue::from(1u16)),
            DataElement::new(Tag(0x0028, 0x0100), VR::US, PrimitiveValue::from(8u16)),
            DataElement::new(Tag(0x0028, 0x0101), VR::US, PrimitiveValue::from(8u16)),
            DataElement::new(Tag(0x0028, 0x0102), VR::US, PrimitiveValue::from(7u16)),
            DataElement::new(Tag(0x0028, 0x0103), VR::US, PrimitiveValue::from(0u16)),
            DataElement::new(
                Tag(0x7FE0, 0x0010),
                VR::OB,
                PrimitiveValue::from(vec![0u8; frame_count.max(1)]),
            ),
        ]);

        let image_obj = image_dataset
            .with_meta(
                FileMetaTableBuilder::new()
                    .transfer_syntax(EXPLICIT_VR_LITTLE_ENDIAN_UID)
                    .media_storage_sop_class_uid(image_sop_class_uid)
                    .media_storage_sop_instance_uid(instance_uid),
            )
            .expect("memory image test object should build file meta");

        let path = unique_test_file_path("memory-image-source");
        image_obj
            .write_to_file(&path)
            .expect("memory image test object should write to disk");
        let bytes = fs::read(&path).expect("memory image test bytes should read from disk");
        let _ = fs::remove_file(&path);
        DicomSource::from_memory(preferred_name, bytes)
    }

    fn test_memory_gsps_source(
        preferred_name: &str,
        study_uid: &str,
        series_uid: &str,
        instance_uid: &str,
        referenced_instance_uid: &str,
    ) -> DicomSource {
        let referenced_image = InMemDicomObject::from_element_iter([DataElement::new(
            Tag(0x0008, 0x1155),
            VR::UI,
            referenced_instance_uid,
        )]);
        let graphic = InMemDicomObject::from_element_iter([
            DataElement::new(Tag(0x0070, 0x0005), VR::CS, "PIXEL"),
            DataElement::new(
                Tag(0x0070, 0x0022),
                VR::FL,
                PrimitiveValue::F32(vec![1.0, 1.0].into()),
            ),
            DataElement::new(Tag(0x0070, 0x0023), VR::CS, "POINT"),
        ]);
        let annotation = InMemDicomObject::from_element_iter([
            DataElement::new(
                Tag(0x0008, 0x1140),
                VR::SQ,
                DataSetSequence::from(vec![referenced_image]),
            ),
            DataElement::new(
                Tag(0x0070, 0x0009),
                VR::SQ,
                DataSetSequence::from(vec![graphic]),
            ),
        ]);
        let gsps_dataset = InMemDicomObject::from_element_iter([
            DataElement::new(Tag(0x0008, 0x0016), VR::UI, GSPS_SOP_CLASS_UID),
            DataElement::new(Tag(0x0008, 0x0018), VR::UI, instance_uid),
            DataElement::new(Tag(0x0008, 0x0060), VR::CS, "PR"),
            DataElement::new(Tag(0x0020, 0x000D), VR::UI, study_uid),
            DataElement::new(Tag(0x0020, 0x000E), VR::UI, series_uid),
            DataElement::new(
                Tag(0x0070, 0x0001),
                VR::SQ,
                DataSetSequence::from(vec![annotation]),
            ),
        ]);

        let gsps_obj = gsps_dataset
            .with_meta(
                FileMetaTableBuilder::new()
                    .transfer_syntax(EXPLICIT_VR_LITTLE_ENDIAN_UID)
                    .media_storage_sop_class_uid(GSPS_SOP_CLASS_UID)
                    .media_storage_sop_instance_uid(instance_uid),
            )
            .expect("memory GSPS test object should build file meta");

        let path = unique_test_file_path("memory-gsps-source");
        gsps_obj
            .write_to_file(&path)
            .expect("memory GSPS test object should write to disk");
        let bytes = fs::read(&path).expect("memory GSPS test bytes should read from disk");
        let _ = fs::remove_file(&path);
        DicomSource::from_memory(preferred_name, bytes)
    }

    fn test_memory_parametric_map_source(
        preferred_name: &str,
        study_uid: &str,
        series_uid: &str,
        instance_uid: &str,
        referenced_instance_uid: &str,
    ) -> DicomSource {
        let referenced_image = InMemDicomObject::from_element_iter([
            DataElement::new(
                Tag(0x0008, 0x1150),
                VR::UI,
                DIGITAL_MAMMOGRAPHY_XRAY_IMAGE_PRESENTATION_SOP_CLASS_UID,
            ),
            DataElement::new(Tag(0x0008, 0x1155), VR::UI, referenced_instance_uid),
        ]);
        let pm_dataset = InMemDicomObject::from_element_iter([
            DataElement::new(Tag(0x0008, 0x0016), VR::UI, PARAMETRIC_MAP_SOP_CLASS_UID),
            DataElement::new(Tag(0x0008, 0x0018), VR::UI, instance_uid),
            DataElement::new(Tag(0x0008, 0x0060), VR::CS, "MG"),
            DataElement::new(Tag(0x0020, 0x000D), VR::UI, study_uid),
            DataElement::new(Tag(0x0020, 0x000E), VR::UI, series_uid),
            DataElement::new(Tag(0x0028, 0x0002), VR::US, PrimitiveValue::from(1u16)),
            DataElement::new(Tag(0x0028, 0x0004), VR::CS, "MONOCHROME2"),
            DataElement::new(Tag(0x0028, 0x0010), VR::US, PrimitiveValue::from(1u16)),
            DataElement::new(Tag(0x0028, 0x0011), VR::US, PrimitiveValue::from(1u16)),
            DataElement::new(Tag(0x0028, 0x0008), VR::IS, "1"),
            DataElement::new(
                Tag(0x0008, 0x2112),
                VR::SQ,
                DataSetSequence::from(vec![referenced_image]),
            ),
            DataElement::new(
                Tag(0x7FE0, 0x0008),
                VR::OF,
                PrimitiveValue::F32(vec![1.0f32].into()),
            ),
        ]);

        let pm_obj = pm_dataset
            .with_meta(
                FileMetaTableBuilder::new()
                    .transfer_syntax(EXPLICIT_VR_LITTLE_ENDIAN_UID)
                    .media_storage_sop_class_uid(PARAMETRIC_MAP_SOP_CLASS_UID)
                    .media_storage_sop_instance_uid(instance_uid),
            )
            .expect("memory Parametric Map test object should build file meta");

        let path = unique_test_file_path("memory-parametric-map-source");
        pm_obj
            .write_to_file(&path)
            .expect("memory Parametric Map test object should write to disk");
        let bytes = fs::read(&path).expect("memory Parametric Map test bytes should read");
        let _ = fs::remove_file(&path);
        DicomSource::from_memory(preferred_name, bytes)
    }

    fn test_parametric_map_overlay(referenced_instance_uid: &str) -> ParametricMapOverlay {
        let source = test_memory_parametric_map_source(
            "pm-budget",
            "9.999.200.1",
            "9.999.200.2",
            "9.999.200.3",
            referenced_instance_uid,
        );
        load_parametric_map_overlays(&source)
            .expect("Parametric Map budget fixture should parse")
            .remove(referenced_instance_uid)
            .expect("Parametric Map budget fixture should reference the test image")
    }

    fn single_history_entry(ctx: &egui::Context, path: &str, texture_name: &str) -> HistoryEntry {
        let path_buf = PathBuf::from(path);
        HistoryEntry {
            id: history_id_from_paths(std::slice::from_ref(&path_buf)),
            kind: HistoryKind::Single(Box::new(HistorySingleData {
                path: path_buf.clone().into(),
                image: DicomImage::test_stub(None),
                texture: test_texture(ctx, texture_name),
                window_center: 0.0,
                window_width: 1.0,
                current_frame: 0,
                cine_fps: DEFAULT_CINE_FPS,
            })),
            thumbs: Vec::new(),
        }
    }

    fn report_history_entry(ctx: &egui::Context, path: &str, texture_name: &str) -> HistoryEntry {
        let path_buf = PathBuf::from(path);
        HistoryEntry {
            id: history_id_from_paths(std::slice::from_ref(&path_buf)),
            kind: HistoryKind::Report(Box::new(HistoryReportData {
                path: path_buf.into(),
                report: StructuredReportDocument::test_stub(),
            })),
            thumbs: vec![HistoryThumb {
                texture: test_texture(ctx, texture_name),
            }],
        }
    }

    #[test]
    fn memory_sources_use_semantic_identity_for_history_and_display_matching() {
        let reopened = test_memory_source(
            "reopened-report",
            "1.2.840.10008.1",
            "1.2.840.10008.1.1",
            "1.2.840.10008.1.1.1",
        );
        let reopened_again = test_memory_source(
            "same-report-different-handle",
            "1.2.840.10008.1",
            "1.2.840.10008.1.1",
            "1.2.840.10008.1.1.1",
        );
        let different = test_memory_source(
            "different-report",
            "1.2.840.10008.1",
            "1.2.840.10008.1.1",
            "1.2.840.10008.1.1.2",
        );

        let reopened_id = history_id_from_paths(std::slice::from_ref(&reopened));
        let reopened_again_id = history_id_from_paths(std::slice::from_ref(&reopened_again));
        let different_id = history_id_from_paths(std::slice::from_ref(&different));

        assert_eq!(reopened_id, reopened_again_id);
        assert_ne!(reopened_id, different_id);

        let app = DicomViewerApp {
            current_single_path: Some((&reopened).into()),
            ..Default::default()
        };
        assert!(app.displayed_study_matches_paths(&[reopened_again]));
        assert!(!app.displayed_study_matches_paths(&[different]));
    }

    #[test]
    fn history_id_from_paths_uses_collision_free_length_prefix_encoding() {
        let left = vec![PathBuf::from("a|b"), PathBuf::from("c")];
        let right = vec![PathBuf::from("a"), PathBuf::from("b|c")];

        assert_ne!(history_id_from_paths(&left), history_id_from_paths(&right));
    }

    #[test]
    fn settings_toml_roundtrip_preserves_metadata_and_secondary_color() {
        let selected = vec![
            "PatientName".to_string(),
            "StudyDescription".to_string(),
            "Modality".to_string(),
        ];
        let secondary_color = egui::Color32::from_rgb(194, 65, 12);
        let mut keyboard_shortcuts = KeyboardShortcuts::default();
        keyboard_shortcuts
            .set(ShortcutAction::ToggleCine, egui::Key::P)
            .expect("P should not conflict with a default shortcut");
        let toml = render_settings_toml(&selected, secondary_color, keyboard_shortcuts);
        let parsed = parse_visible_metadata_fields_from_toml(&toml).expect("TOML should parse");
        assert_eq!(parsed, selected);
        assert_eq!(
            parse_secondary_color_from_toml(&toml),
            Some(secondary_color)
        );
        assert_eq!(
            parse_keyboard_shortcuts_from_toml(&toml),
            keyboard_shortcuts
        );
        assert!(toml.contains("secondary_color = \"#C2410C\""));
        assert!(toml.contains("shortcut_toggle_cine = \"P\""));
    }

    #[test]
    fn load_settings_filters_unknown_metadata_and_loads_secondary_color() {
        let path = std::env::temp_dir().join(format!(
            "perspecta-settings-test-{}-{}.toml",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let toml = concat!(
            "visible_metadata_fields = [\"PatientName\", \"UnknownField\"]\n",
            "secondary_color = \"#123ABC\"\n",
            "shortcut_toggle_overlay = \"O\"\n"
        );
        fs::write(&path, toml).expect("should write temp settings");

        let loaded = load_settings(&path);
        assert!(loaded.visible_metadata_fields.contains("PatientName"));
        assert!(!loaded.visible_metadata_fields.contains("UnknownField"));
        assert_eq!(
            loaded.secondary_color,
            egui::Color32::from_rgb(0x12, 0x3A, 0xBC)
        );
        assert_eq!(
            loaded.keyboard_shortcuts.key(ShortcutAction::ToggleOverlay),
            egui::Key::O
        );

        let _ = fs::remove_file(path);
    }

    #[test]
    fn missing_or_invalid_secondary_color_uses_default() {
        let legacy = "visible_metadata_fields = [\"PatientName\"]\n";
        let invalid = concat!(
            "visible_metadata_fields = [\"PatientName\"]\n",
            "secondary_color = \"#12345Z\"\n"
        );

        let legacy_settings = parse_settings_toml(legacy);
        let invalid_settings = parse_settings_toml(invalid);
        assert_eq!(legacy_settings.secondary_color, DEFAULT_SECONDARY_COLOR);
        assert_eq!(invalid_settings.secondary_color, DEFAULT_SECONDARY_COLOR);
        assert!(legacy_settings
            .visible_metadata_fields
            .contains("PatientName"));
        assert!(invalid_settings
            .visible_metadata_fields
            .contains("PatientName"));
    }

    #[test]
    fn reset_secondary_color_restores_default() {
        let mut app = DicomViewerApp {
            secondary_color: egui::Color32::from_rgb(255, 0, 0),
            ..Default::default()
        };

        assert!(app.reset_secondary_color());
        assert_eq!(app.secondary_color, DEFAULT_SECONDARY_COLOR);
        assert!(!app.reset_secondary_color());
    }

    #[test]
    fn reset_all_settings_restores_color_metadata_and_keyboard_shortcuts() {
        let mut keyboard_shortcuts = KeyboardShortcuts::default();
        keyboard_shortcuts
            .set(ShortcutAction::ToggleCine, egui::Key::P)
            .expect("P should not conflict with a default shortcut");
        let mut app = DicomViewerApp {
            secondary_color: egui::Color32::from_rgb(255, 0, 0),
            visible_metadata_fields: HashSet::new(),
            keyboard_shortcuts,
            shortcut_capture: Some(ShortcutAction::ToggleOverlay),
            shortcut_capture_error: Some("shortcut error".to_string()),
            ..Default::default()
        };

        assert!(app.reset_all_settings());
        assert_eq!(app.secondary_color, DEFAULT_SECONDARY_COLOR);
        assert_eq!(
            app.visible_metadata_fields,
            default_visible_metadata_fields()
        );
        assert_eq!(app.keyboard_shortcuts, KeyboardShortcuts::default());
        assert_eq!(app.shortcut_capture, None);
        assert_eq!(app.shortcut_capture_error, None);
        assert!(!app.reset_all_settings());
    }

    #[test]
    fn keyboard_shortcuts_reject_conflicts() {
        let mut shortcuts = KeyboardShortcuts::default();

        assert_eq!(
            shortcuts.set(ShortcutAction::ToggleCine, egui::Key::G),
            Err(ShortcutAction::ToggleOverlay)
        );
        assert_eq!(shortcuts.key(ShortcutAction::ToggleCine), egui::Key::C);
    }

    #[test]
    fn keyboard_shortcuts_reset_one_action_without_changing_others() {
        let mut shortcuts = KeyboardShortcuts::default();
        assert_eq!(
            shortcuts.set(ShortcutAction::ToggleCine, egui::Key::P),
            Ok(true)
        );
        assert_eq!(
            shortcuts.set(ShortcutAction::ToggleOverlay, egui::Key::O),
            Ok(true)
        );

        assert_eq!(shortcuts.reset(ShortcutAction::ToggleCine), Ok(true));
        assert_eq!(shortcuts.key(ShortcutAction::ToggleCine), egui::Key::C);
        assert_eq!(shortcuts.key(ShortcutAction::ToggleOverlay), egui::Key::O);
        assert_eq!(shortcuts.reset(ShortcutAction::ToggleCine), Ok(false));
    }

    #[test]
    fn keyboard_shortcut_reset_rejects_a_default_key_conflict() {
        let mut shortcuts = KeyboardShortcuts::default();
        shortcuts
            .set(ShortcutAction::ToggleCine, egui::Key::P)
            .expect("P should not conflict with a default shortcut");
        shortcuts
            .set(ShortcutAction::ToggleOverlay, egui::Key::C)
            .expect("C should be available after changing the cine shortcut");

        assert_eq!(
            shortcuts.reset(ShortcutAction::ToggleCine),
            Err(ShortcutAction::ToggleOverlay)
        );
        assert_eq!(shortcuts.key(ShortcutAction::ToggleCine), egui::Key::P);
    }

    #[test]
    fn invalid_or_conflicting_shortcut_settings_use_safe_defaults() {
        let invalid = concat!(
            "shortcut_toggle_cine = \"Escape\"\n",
            "shortcut_toggle_overlay = \"O\"\n"
        );
        let conflicting = "shortcut_toggle_cine = \"G\"\n";

        let invalid_shortcuts = parse_keyboard_shortcuts_from_toml(invalid);
        assert_eq!(
            invalid_shortcuts.key(ShortcutAction::ToggleCine),
            egui::Key::C
        );
        assert_eq!(
            invalid_shortcuts.key(ShortcutAction::ToggleOverlay),
            egui::Key::O
        );
        assert_eq!(
            parse_keyboard_shortcuts_from_toml(conflicting),
            KeyboardShortcuts::default()
        );
    }

    #[test]
    fn shortcut_capture_updates_the_selected_action() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            settings_path: None,
            keyboard_shortcuts: KeyboardShortcuts::default(),
            shortcut_capture: Some(ShortcutAction::ToggleCine),
            ..Default::default()
        };
        let raw_input = egui::RawInput {
            events: vec![egui::Event::Key {
                key: egui::Key::P,
                physical_key: Some(egui::Key::P),
                pressed: true,
                repeat: false,
                modifiers: egui::Modifiers::NONE,
            }],
            ..Default::default()
        };

        ctx.run_ui(raw_input, |ui| app.process_shortcut_capture(ui.ctx()))
            .drop_without_applying_deltas();

        assert_eq!(
            app.keyboard_shortcuts.key(ShortcutAction::ToggleCine),
            egui::Key::P
        );
        assert_eq!(app.shortcut_capture, None);
        assert_eq!(app.shortcut_capture_error, None);
    }

    #[test]
    fn shortcut_capture_rejects_shifted_keys() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            settings_path: None,
            keyboard_shortcuts: KeyboardShortcuts::default(),
            shortcut_capture: Some(ShortcutAction::ToggleCine),
            ..Default::default()
        };
        let raw_input = egui::RawInput {
            events: vec![egui::Event::Key {
                key: egui::Key::P,
                physical_key: Some(egui::Key::P),
                pressed: true,
                repeat: false,
                modifiers: egui::Modifiers::SHIFT,
            }],
            ..Default::default()
        };

        ctx.run_ui(raw_input, |ui| app.process_shortcut_capture(ui.ctx()))
            .drop_without_applying_deltas();

        assert_eq!(
            app.keyboard_shortcuts.key(ShortcutAction::ToggleCine),
            egui::Key::C
        );
        assert_eq!(app.shortcut_capture, Some(ShortcutAction::ToggleCine));
        assert_eq!(
            app.shortcut_capture_error.as_deref(),
            Some("Modifier combinations are not supported; press one key.")
        );
    }

    #[test]
    fn configurable_shortcuts_require_exactly_no_modifiers() {
        assert_eq!(
            configurable_shortcut_results(egui::Modifiers::NONE),
            [true; 4]
        );
        assert_eq!(
            configurable_shortcut_results(egui::Modifiers::SHIFT),
            [false; 4]
        );
        assert_eq!(
            configurable_shortcut_results(egui::Modifiers::ALT),
            [false; 4]
        );
    }

    #[test]
    fn configurable_shortcut_does_not_consume_shifted_event_after_shift_release() {
        let ctx = egui::Context::default();
        let raw_input = egui::RawInput {
            events: vec![
                egui::Event::ModifiersChanged(egui::Modifiers::SHIFT),
                egui::Event::Key {
                    key: egui::Key::C,
                    physical_key: Some(egui::Key::C),
                    pressed: true,
                    repeat: false,
                    modifiers: egui::Modifiers::SHIFT,
                },
                egui::Event::ModifiersChanged(egui::Modifiers::NONE),
            ],
            ..Default::default()
        };
        let mut consumed = false;
        let mut shifted_event_remains = false;

        ctx.run_ui(raw_input, |ui| {
            ui.input_mut(|input| {
                consumed = consume_unmodified_shortcut(input, egui::Key::C);
                shifted_event_remains = input.events.iter().any(|event| {
                    matches!(
                        event,
                        egui::Event::Key {
                            key: egui::Key::C,
                            modifiers,
                            pressed: true,
                            ..
                        } if modifiers.matches_exact(egui::Modifiers::SHIFT)
                    )
                });
            });
        })
        .drop_without_applying_deltas();

        assert!(!consumed);
        assert!(shifted_event_remains);
    }

    #[test]
    fn wl_overlay_layout_uses_minimum_width_clamp_for_small_screens() {
        let layout = DicomViewerApp::wl_overlay_layout(320.0, 20.0, 8.0, true, false);

        assert_approx_eq(layout.slider_row_width, 180.0);
        assert_approx_eq(layout.slider_widget_width, 80.0);
        assert_approx_eq(layout.area_width, layout.slider_row_width);
    }

    #[test]
    fn wl_overlay_layout_uses_maximum_width_clamp_for_large_screens() {
        let layout = DicomViewerApp::wl_overlay_layout(2000.0, 20.0, 8.0, true, false);

        assert_approx_eq(layout.slider_row_width, 232.0);
        assert_approx_eq(layout.slider_widget_width, 132.0);
        assert_approx_eq(layout.area_width, layout.slider_row_width);
    }

    #[test]
    fn wl_overlay_layout_keeps_slider_widget_floor() {
        let layout = DicomViewerApp::wl_overlay_layout(320.0, 80.0, 40.0, true, false);

        assert_approx_eq(layout.slider_widget_width, 80.0);
        assert_approx_eq(layout.slider_row_width, 304.0);
        assert_approx_eq(layout.area_width, layout.slider_row_width);
    }

    #[test]
    fn wl_overlay_layout_shrinks_to_action_width_when_no_slider_rows_exist() {
        let layout = DicomViewerApp::wl_overlay_layout(1400.0, 20.0, 8.0, false, true);

        assert_approx_eq(layout.action_row_width, CONTROL_ACTION_BUTTON_WIDTH);
        assert_approx_eq(layout.area_width, CONTROL_ACTION_BUTTON_WIDTH);
    }

    #[test]
    fn wl_overlay_layout_disables_overlay_when_no_rows_are_visible() {
        let layout = DicomViewerApp::wl_overlay_layout(1400.0, 20.0, 8.0, false, false);

        assert_approx_eq(layout.area_width, 0.0);
    }

    #[test]
    fn local_paths_from_dropped_files_preserves_handle_order() {
        let dropped_files = vec![
            test_dropped_file("first.dcm"),
            test_dropped_file("second.dcm"),
        ];

        assert_eq!(
            DicomViewerApp::local_paths_from_dropped_files(&dropped_files),
            vec![PathBuf::from("first.dcm"), PathBuf::from("second.dcm")]
        );
    }

    #[test]
    fn picker_dicom_candidates_accept_known_suffixes_case_insensitively() {
        let paths = vec![
            PathBuf::from("scan.dcm"),
            PathBuf::from("scan.dicom"),
            PathBuf::from("scan.DCM"),
            PathBuf::from("scan.DiCoM"),
        ];

        assert_eq!(
            DicomViewerApp::picker_dicom_candidates(paths.clone()),
            paths
        );
    }

    #[test]
    fn picker_dicom_candidates_accept_extensionless_dicom_prefix_files() {
        let path = unique_test_file_path_with_suffix("extensionless-dicm", "");
        write_dicom_prefix_test_file(&path);

        let candidates = DicomViewerApp::picker_dicom_candidates(vec![path.clone()]);
        let _ = fs::remove_file(&path);

        assert_eq!(candidates, vec![path]);
    }

    #[test]
    fn picker_dicom_candidates_reject_extensionless_non_dicom_files() {
        let path = unique_test_file_path_with_suffix("extensionless-non-dicom", "");
        fs::write(&path, b"not dicom").expect("non-DICOM test file should be written");

        let candidates = DicomViewerApp::picker_dicom_candidates(vec![path.clone()]);
        let _ = fs::remove_file(&path);

        assert!(candidates.is_empty());
    }

    #[test]
    fn queue_picker_paths_open_queues_only_valid_candidates() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp::default();
        let valid_extensionless = unique_test_file_path_with_suffix("mixed-valid", "");
        let invalid_extensionless = unique_test_file_path_with_suffix("mixed-invalid", "");
        write_dicom_prefix_test_file(&valid_extensionless);
        fs::write(&invalid_extensionless, b"not dicom")
            .expect("non-DICOM test file should be written");
        let named_dicom = PathBuf::from("named.DICOM");

        app.queue_picker_paths_open(
            vec![
                invalid_extensionless.clone(),
                named_dicom.clone(),
                valid_extensionless.clone(),
            ],
            &ctx,
        );
        let _ = fs::remove_file(&valid_extensionless);
        let _ = fs::remove_file(&invalid_extensionless);

        assert_eq!(
            app.pending_local_open_paths,
            Some(vec![named_dicom, valid_extensionless])
        );
        assert!(app.load_error_message.is_none());
    }

    #[test]
    fn queue_picker_paths_open_sets_error_when_no_candidates_remain() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp::default();
        let invalid_extensionless = unique_test_file_path_with_suffix("only-invalid", "");
        fs::write(&invalid_extensionless, b"not dicom")
            .expect("non-DICOM test file should be written");

        app.queue_picker_paths_open(vec![invalid_extensionless.clone()], &ctx);
        let _ = fs::remove_file(&invalid_extensionless);

        assert_eq!(
            app.load_error_message.as_deref(),
            Some("Selected files did not include supported DICOM candidates.")
        );
        assert!(app.pending_local_open_paths.is_none());
    }

    #[test]
    fn queue_picker_paths_open_clears_stale_pending_selection_when_no_candidates_remain() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp::default();
        let invalid_extensionless = unique_test_file_path_with_suffix("stale-invalid", "");
        fs::write(&invalid_extensionless, b"not dicom")
            .expect("non-DICOM test file should be written");
        app.queue_local_paths_open(vec![PathBuf::from("stale.dcm")]);
        app.pending_local_open_armed = true;

        app.queue_picker_paths_open(vec![invalid_extensionless.clone()], &ctx);
        let _ = fs::remove_file(&invalid_extensionless);

        assert!(app.pending_local_open_paths.is_none());
        assert!(!app.pending_local_open_armed);
    }

    #[test]
    fn apply_dropped_files_queues_local_paths_for_open() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp::default();
        let dropped_files = vec![test_dropped_file("dropped.dcm")];

        app.apply_dropped_files(&dropped_files, &ctx);

        assert_eq!(
            app.pending_local_open_paths,
            Some(vec![PathBuf::from("dropped.dcm")])
        );
        assert!(!app.pending_local_open_armed);
        assert!(app.load_error_message.is_none());
    }

    #[test]
    fn queue_local_paths_open_cancels_existing_prepare_worker() {
        let (_tx, rx) = mpsc::channel::<LocalPrepareResult>();
        let cancel = Arc::new(AtomicBool::new(false));
        let mut app = DicomViewerApp {
            local_prepare_receiver: Some(rx),
            local_prepare_cancel: Some(Arc::clone(&cancel)),
            ..Default::default()
        };

        app.queue_local_paths_open(vec![PathBuf::from("replacement.dcm")]);

        assert!(cancel.load(Ordering::Acquire));
        assert!(app.local_prepare_receiver.is_none());
        assert!(app.local_prepare_cancel.is_none());
        assert_eq!(
            app.pending_local_open_paths,
            Some(vec![PathBuf::from("replacement.dcm")])
        );
    }

    #[test]
    fn queue_local_paths_open_clears_active_load_receivers() {
        let (_single_tx, single_rx) = mpsc::channel::<Result<PendingSingleLoad, String>>();
        let (mammo_tx, mammo_rx) = mpsc::channel::<Result<PendingLoad, String>>();
        let mut app = DicomViewerApp {
            single_load_receiver: Some(single_rx),
            mammo_load_receiver: Some(mammo_rx),
            mammo_load_sender: Some(mammo_tx),
            history_pushed_for_active_group: true,
            ..Default::default()
        };

        app.queue_local_paths_open(vec![PathBuf::from("replacement.dcm")]);

        assert!(app.single_load_receiver.is_none());
        assert!(app.mammo_load_receiver.is_none());
        assert!(app.mammo_load_sender.is_none());
        assert!(!app.history_pushed_for_active_group);
    }

    #[test]
    fn process_pending_local_open_starts_prepare_worker_after_arming() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp::default();

        app.queue_local_paths_open(vec![PathBuf::from("large-local.dcm")]);
        app.process_pending_local_open(&ctx);

        assert!(app.pending_local_open_armed);
        assert!(app.local_prepare_receiver.is_none());

        app.process_pending_local_open(&ctx);

        assert!(app.pending_local_open_paths.is_none());
        assert!(!app.pending_local_open_armed);
        assert!(app.local_prepare_receiver.is_some());
        assert!(app.is_loading());
    }

    #[test]
    fn start_local_prepare_clears_dicomweb_streaming_state() {
        let ctx = egui::Context::default();
        let (_download_tx, download_rx) = mpsc::channel::<Result<DicomWebDownloadResult, String>>();
        let (_stream_tx, stream_rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        let mut app = DicomViewerApp {
            dicomweb_receiver: Some(download_rx),
            dicomweb_active_path_receiver: Some(stream_rx),
            dicomweb_active_group_expected: Some(1),
            dicomweb_active_group_paths: vec![test_meta("stale-active.dcm")],
            dicomweb_completed_background_groups: HashSet::from([1]),
            dicomweb_active_pending_paths: VecDeque::from([test_source("stale-pending.dcm")]),
            history_pushed_for_active_group: true,
            ..Default::default()
        };

        app.start_local_paths_prepare(Vec::<DicomSource>::new(), &ctx);

        assert!(app.dicomweb_receiver.is_none());
        assert!(app.dicomweb_active_path_receiver.is_none());
        assert!(app.dicomweb_active_group_expected.is_none());
        assert!(app.dicomweb_active_group_paths.is_empty());
        assert!(app.dicomweb_completed_background_groups.is_empty());
        assert!(app.dicomweb_active_pending_paths.is_empty());
        assert!(!app.history_pushed_for_active_group);
        assert!(app.local_prepare_receiver.is_some());
        app.cancel_local_prepare();
    }

    #[test]
    fn poll_local_prepare_applies_prepared_paths() {
        let ctx = egui::Context::default();
        let (tx, rx) = mpsc::channel::<LocalPrepareResult>();
        tx.send(LocalPrepareResult::Paths(PreparedLoadPaths {
            other_files_found: 1,
            ..Default::default()
        }))
        .expect("prepared paths should send");

        let mut app = DicomViewerApp {
            local_prepare_receiver: Some(rx),
            ..Default::default()
        };

        app.poll_local_prepare(&ctx);

        assert!(app.local_prepare_receiver.is_none());
        assert_eq!(
            app.load_error_message.as_deref(),
            Some("Selected DICOM objects are not displayable images, parametric maps, or structured reports.")
        );
    }

    #[test]
    fn poll_local_prepare_applies_open_group_and_keeps_receiver() {
        let ctx = egui::Context::default();
        let (tx, rx) = mpsc::channel::<LocalPrepareResult>();
        tx.send(LocalPrepareResult::OpenGroup {
            prepared_group: PreparedLoadPaths {
                image_paths: vec![test_memory_image_source(
                    "open-group-active.dcm",
                    "2.25.100000000000000000000000000000000001",
                    "2.25.100000000000000000000000000000000002",
                    "2.25.100000000000000000000000000000000003",
                )],
                ..Default::default()
            },
            open_group: 0,
        })
        .expect("open group should send");

        let mut app = DicomViewerApp {
            local_prepare_receiver: Some(rx),
            ..Default::default()
        };

        app.poll_local_prepare(&ctx);

        assert!(app.local_prepare_receiver.is_some());
        assert!(app.single_load_receiver.is_some());
        drop(tx);
    }

    #[test]
    fn poll_local_prepare_final_groups_preload_background_without_reopening_active() {
        let ctx = egui::Context::default();
        let (tx, rx) = mpsc::channel::<LocalPrepareResult>();
        tx.send(LocalPrepareResult::Groups {
            prepared_groups: vec![
                PreparedLoadPaths {
                    image_paths: vec![test_memory_image_source(
                        "active-final.dcm",
                        "2.25.100000000000000000000000000000000004",
                        "2.25.100000000000000000000000000000000005",
                        "2.25.100000000000000000000000000000000006",
                    )],
                    ..Default::default()
                },
                PreparedLoadPaths {
                    image_paths: vec![test_memory_image_source(
                        "background-final.dcm",
                        "2.25.100000000000000000000000000000000007",
                        "2.25.100000000000000000000000000000000008",
                        "2.25.100000000000000000000000000000000009",
                    )],
                    ..Default::default()
                },
            ],
            open_group: 0,
        })
        .expect("final groups should send");

        let existing_path = test_meta("already-open.dcm");
        let mut app = DicomViewerApp {
            local_prepare_receiver: Some(rx),
            current_single_path: Some(existing_path.clone()),
            ..Default::default()
        };

        app.poll_local_prepare(&ctx);

        assert!(app.local_prepare_receiver.is_none());
        assert!(app.single_load_receiver.is_none());
        assert_eq!(app.current_single_path, Some(existing_path));
        assert!(app.history_preload_receiver.is_some());
    }

    #[test]
    fn poll_local_prepare_applies_group_validation() {
        let ctx = egui::Context::default();
        let (tx, rx) = mpsc::channel::<LocalPrepareResult>();
        tx.send(LocalPrepareResult::Groups {
            prepared_groups: Vec::new(),
            open_group: 0,
        })
        .expect("prepared groups should send");

        let mut app = DicomViewerApp {
            local_prepare_receiver: Some(rx),
            ..Default::default()
        };

        app.poll_local_prepare(&ctx);

        assert!(app.local_prepare_receiver.is_none());
        assert_eq!(
            app.load_error_message.as_deref(),
            Some("Launch request had no groups to open.")
        );
    }

    #[test]
    fn file_drop_overlay_heading_matches_hovered_file_count() {
        assert_eq!(
            DicomViewerApp::file_drop_overlay_heading(&[]),
            "Drop DICOM files to open them"
        );

        let single = vec![egui::HoveredFile {
            path: Some(PathBuf::from("single.dcm")),
            ..Default::default()
        }];
        assert_eq!(
            DicomViewerApp::file_drop_overlay_heading(&single),
            "Drop 1 file to open it"
        );

        let portal_drag = vec![egui::HoveredFile {
            path: None,
            ..Default::default()
        }];
        assert_eq!(
            DicomViewerApp::file_drop_overlay_heading(&portal_drag),
            "Only local files can be dropped here"
        );

        let mixed_drag = vec![
            egui::HoveredFile {
                path: Some(PathBuf::from("local.dcm")),
                ..Default::default()
            },
            egui::HoveredFile {
                path: None,
                ..Default::default()
            },
        ];
        assert_eq!(
            DicomViewerApp::file_drop_overlay_heading(&mixed_drag),
            "Drop 1 file to open it"
        );

        let multi = vec![
            egui::HoveredFile {
                path: Some(PathBuf::from("one.dcm")),
                ..Default::default()
            },
            egui::HoveredFile {
                path: Some(PathBuf::from("two.dcm")),
                ..Default::default()
            },
            egui::HoveredFile {
                path: Some(PathBuf::from("three.dcm")),
                ..Default::default()
            },
        ];
        assert_eq!(
            DicomViewerApp::file_drop_overlay_heading(&multi),
            "Drop 3 files to open them"
        );
    }

    #[test]
    fn streaming_mammo_group_counts_as_group() {
        let mut app = DicomViewerApp::default();
        assert!(!app.has_mammo_group());

        let (_tx, rx) = mpsc::channel::<Result<PendingLoad, String>>();
        app.mammo_load_receiver = Some(rx);
        assert!(app.has_mammo_group());

        app.mammo_load_receiver = None;
        let (_tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        app.dicomweb_active_group_expected = Some(2);
        app.dicomweb_active_path_receiver = Some(rx);
        assert!(app.has_mammo_group());

        app.dicomweb_active_path_receiver = None;
        let (_tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        app.dicomweb_active_group_expected = Some(3);
        app.dicomweb_active_path_receiver = Some(rx);
        assert!(app.has_mammo_group());

        app.dicomweb_active_path_receiver = None;
        let (_tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        app.dicomweb_active_group_expected = Some(4);
        app.dicomweb_active_path_receiver = Some(rx);
        assert!(app.has_mammo_group());

        app.dicomweb_active_path_receiver = None;
        app.dicomweb_active_group_expected = Some(4);
        app.dicomweb_active_pending_paths
            .push_back(test_source("streamed.dcm"));
        assert!(app.has_mammo_group());

        app.dicomweb_active_path_receiver = None;
        app.dicomweb_active_pending_paths.clear();
        app.dicomweb_active_group_expected = Some(8);
        assert!(DicomViewerApp::is_supported_multi_view_group_size(8));
        assert_eq!(DicomViewerApp::multi_view_grid_dimensions(8), Some((2, 4)));
        assert_eq!(DicomViewerApp::multi_view_layout_label(8), "2x4");
        let (_tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        app.dicomweb_active_path_receiver = Some(rx);
        assert!(app.has_mammo_group());

        app.dicomweb_active_path_receiver = None;
        app.dicomweb_active_pending_paths
            .push_back(test_source("streamed-8-up.dcm"));
        assert!(app.has_mammo_group());
    }

    #[test]
    fn three_up_multi_view_layout_is_supported() {
        assert!(DicomViewerApp::is_supported_multi_view_group_size(3));
        assert_eq!(DicomViewerApp::multi_view_grid_dimensions(3), Some((1, 3)));
        assert_eq!(DicomViewerApp::multi_view_layout_label(3), "1x3");
        assert!(DicomViewerApp::is_supported_multi_view_group_size(8));
        assert_eq!(DicomViewerApp::multi_view_grid_dimensions(8), Some((2, 4)));
        assert_eq!(DicomViewerApp::multi_view_layout_label(8), "2x4");
    }

    #[test]
    fn reorder_items_by_indices_reorders_valid_permutation() {
        let items = vec![10, 20, 30, 40];
        assert_eq!(
            DicomViewerApp::reorder_items_by_indices(items, vec![2, 0, 3, 1]),
            vec![30, 10, 40, 20]
        );
    }

    #[test]
    fn restore_ordered_items_or_log_rejects_invalid_inputs() {
        let items = vec![10, 20, 30, 40];
        for invalid_indices in [vec![0, 1, 2], vec![0, 1, 1, 3], vec![0, 1, 2, 4]] {
            let (ordered, selected, reordered) = DicomViewerApp::restore_ordered_items_or_log(
                items.clone(),
                invalid_indices,
                Some(2),
                "test invalid reorder",
            );
            assert!(!reordered);
            assert_eq!(ordered, items);
            assert_eq!(selected, Some(2));
        }
    }

    #[test]
    fn restore_ordered_items_or_log_consistent_with_group_presence_states() {
        let items = vec![10, 20, 30, 40];
        let valid_indices = vec![1, 0, 3, 2];
        let invalid_indices = vec![0, 1, 1, 3];
        let expected = vec![20, 10, 40, 30];

        let mut app = DicomViewerApp::default();
        assert!(!app.has_mammo_group());
        let (ordered, selected, reordered) = DicomViewerApp::restore_ordered_items_or_log(
            items.clone(),
            valid_indices.clone(),
            Some(2),
            "test valid reorder",
        );
        assert!(reordered);
        assert_eq!(ordered, expected);
        assert_eq!(selected, Some(3));

        let (ordered, selected, reordered) = DicomViewerApp::restore_ordered_items_or_log(
            items.clone(),
            invalid_indices.clone(),
            Some(2),
            "test invalid reorder",
        );
        assert!(!reordered);
        assert_eq!(ordered, items.clone());
        assert_eq!(selected, Some(2));

        let (_tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        app.dicomweb_active_group_expected = Some(4);
        app.dicomweb_active_path_receiver = Some(rx);
        assert!(app.has_mammo_group());
        assert!(DicomViewerApp::is_supported_multi_view_group_size(4));
        assert_eq!(DicomViewerApp::multi_view_grid_dimensions(4), Some((2, 2)));
        assert_eq!(DicomViewerApp::multi_view_layout_label(4), "2x2");
        let (ordered, selected, reordered) = DicomViewerApp::restore_ordered_items_or_log(
            items.clone(),
            valid_indices.clone(),
            Some(2),
            "test valid reorder",
        );
        assert!(reordered);
        assert_eq!(ordered, expected);
        assert_eq!(selected, Some(3));
        let (ordered, selected, reordered) = DicomViewerApp::restore_ordered_items_or_log(
            items.clone(),
            invalid_indices.clone(),
            Some(2),
            "test invalid reorder",
        );
        assert!(!reordered);
        assert_eq!(ordered, items.clone());
        assert_eq!(selected, Some(2));

        app.dicomweb_active_path_receiver = None;
        app.dicomweb_active_pending_paths
            .push_back(test_source("pending-stream.dcm"));
        assert!(app.has_mammo_group());
        assert!(DicomViewerApp::is_supported_multi_view_group_size(8));
        assert_eq!(DicomViewerApp::multi_view_grid_dimensions(8), Some((2, 4)));
        assert_eq!(DicomViewerApp::multi_view_layout_label(8), "2x4");
        let (ordered, selected, reordered) = DicomViewerApp::restore_ordered_items_or_log(
            items.clone(),
            valid_indices.clone(),
            Some(2),
            "test valid reorder",
        );
        assert!(reordered);
        assert_eq!(ordered, expected);
        assert_eq!(selected, Some(3));
        let (ordered, selected, reordered) = DicomViewerApp::restore_ordered_items_or_log(
            items,
            invalid_indices,
            Some(2),
            "test invalid reorder",
        );
        assert!(!reordered);
        assert_eq!(ordered, vec![10, 20, 30, 40]);
        assert_eq!(selected, Some(2));

        app.dicomweb_active_pending_paths.clear();
        let (_tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        app.dicomweb_active_group_expected = Some(5);
        app.dicomweb_active_path_receiver = Some(rx);
        assert!(!app.has_mammo_group());
    }

    #[test]
    fn merge_gsps_overlays_appends_to_existing_uid() {
        let mut destination = HashMap::new();
        destination.insert(
            "1.2.3".to_string(),
            GspsOverlay::from_graphics(vec![GspsGraphic::Point {
                x: 1.0,
                y: 2.0,
                units: GspsUnits::Pixel,
            }]),
        );

        let mut source = HashMap::new();
        source.insert(
            "1.2.3".to_string(),
            GspsOverlay::from_graphics(vec![GspsGraphic::Polyline {
                points: vec![(0.0, 0.0), (1.0, 1.0)],
                units: GspsUnits::Display,
                closed: false,
            }]),
        );
        source.insert(
            "9.9.9".to_string(),
            GspsOverlay::from_graphics(vec![GspsGraphic::Point {
                x: 9.0,
                y: 9.0,
                units: GspsUnits::Pixel,
            }]),
        );

        DicomViewerApp::merge_gsps_overlays(&mut destination, &source);
        assert_eq!(
            destination
                .get("1.2.3")
                .map(|overlay| overlay.graphics.len()),
            Some(2)
        );
        assert_eq!(
            destination
                .get("9.9.9")
                .map(|overlay| overlay.graphics.len()),
            Some(1)
        );
    }

    #[test]
    fn merge_sr_overlays_appends_graphics_to_existing_uid() {
        let mut destination = HashMap::from([(
            "1.2.3".to_string(),
            test_sr_overlay_with_graphics_and_labels(
                vec![SrOverlayGraphic {
                    graphic: GspsGraphic::Point {
                        x: 1.0,
                        y: 2.0,
                        units: GspsUnits::Pixel,
                    },
                    referenced_frames: None,
                    rendering_intent: SrRenderingIntent::PresentationRequired,
                    cad_operating_point: Some(1.0),
                }],
                vec![SrOverlayLabel {
                    anchor: (1.0, 2.0),
                    units: GspsUnits::Pixel,
                    lines: vec!["stub-finding-a".to_string()],
                    referenced_frames: None,
                    rendering_intent: SrRenderingIntent::PresentationRequired,
                }],
            ),
        )]);
        let source = HashMap::from([
            (
                "1.2.3".to_string(),
                test_sr_overlay_with_graphics_and_labels(
                    vec![SrOverlayGraphic {
                        graphic: GspsGraphic::Point {
                            x: 3.0,
                            y: 4.0,
                            units: GspsUnits::Pixel,
                        },
                        referenced_frames: None,
                        rendering_intent: SrRenderingIntent::PresentationRequired,
                        cad_operating_point: Some(1.0),
                    }],
                    vec![SrOverlayLabel {
                        anchor: (3.0, 4.0),
                        units: GspsUnits::Pixel,
                        lines: vec!["stub-finding-b".to_string(), "stub-meta-b".to_string()],
                        referenced_frames: None,
                        rendering_intent: SrRenderingIntent::PresentationRequired,
                    }],
                ),
            ),
            (
                "9.9.9".to_string(),
                test_sr_overlay_with_graphics_and_labels(
                    vec![SrOverlayGraphic {
                        graphic: GspsGraphic::Point {
                            x: 5.0,
                            y: 6.0,
                            units: GspsUnits::Pixel,
                        },
                        referenced_frames: Some(vec![1]),
                        rendering_intent: SrRenderingIntent::PresentationRequired,
                        cad_operating_point: Some(2.0),
                    }],
                    vec![SrOverlayLabel {
                        anchor: (5.0, 6.0),
                        units: GspsUnits::Pixel,
                        lines: vec!["stub-finding-c".to_string(), "stub-meta-c".to_string()],
                        referenced_frames: Some(vec![1]),
                        rendering_intent: SrRenderingIntent::PresentationRequired,
                    }],
                ),
            ),
        ]);

        DicomViewerApp::merge_sr_overlays(&mut destination, &source);

        assert_eq!(
            destination
                .get("1.2.3")
                .map(|overlay| overlay.graphics.len()),
            Some(2)
        );
        assert_eq!(
            destination.get("1.2.3").map(|overlay| overlay.labels.len()),
            Some(2)
        );
        assert_eq!(
            destination
                .get("9.9.9")
                .map(|overlay| overlay.graphics.len()),
            Some(1)
        );
        assert_eq!(
            destination.get("9.9.9").map(|overlay| overlay.labels.len()),
            Some(1)
        );
    }

    #[test]
    fn sr_overlay_label_rect_clamps_to_image_bounds_when_label_is_oversized() {
        let image_rect = egui::Rect::from_min_size(egui::pos2(10.0, 20.0), egui::vec2(40.0, 30.0));
        let rect = DicomViewerApp::sr_overlay_label_rect(
            egui::pos2(12.0, 24.0),
            egui::vec2(100.0, 80.0),
            image_rect,
        );

        assert_approx_eq(rect.left(), image_rect.left());
        assert_approx_eq(rect.top(), image_rect.top());
        assert_approx_eq(rect.width(), image_rect.width());
        assert_approx_eq(rect.height(), image_rect.height());
    }

    #[test]
    fn authoritative_pending_gsps_snapshot_replaces_and_locks_streamed_keys() {
        let mut app = DicomViewerApp::default();
        app.merge_pending_gsps_overlays(HashMap::from([(
            "1.2.3".to_string(),
            GspsOverlay::from_graphics(vec![GspsGraphic::Point {
                x: 1.0,
                y: 2.0,
                units: GspsUnits::Pixel,
            }]),
        )]));

        app.set_authoritative_pending_gsps_overlays(HashMap::from([(
            "1.2.3".to_string(),
            GspsOverlay::from_graphics(vec![GspsGraphic::Polyline {
                points: vec![(0.0, 0.0), (1.0, 1.0)],
                units: GspsUnits::Display,
                closed: false,
            }]),
        )]));

        let overlay = app
            .pending_gsps_overlays
            .get("1.2.3")
            .expect("authoritative snapshot should replace the streamed entry");
        assert_eq!(overlay.graphics.len(), 1);
        assert!(matches!(
            overlay.graphics[0].graphic,
            GspsGraphic::Polyline { .. }
        ));

        app.merge_pending_gsps_overlays(HashMap::from([(
            "1.2.3".to_string(),
            GspsOverlay::from_graphics(vec![GspsGraphic::Point {
                x: 9.0,
                y: 9.0,
                units: GspsUnits::Pixel,
            }]),
        )]));

        let overlay = app
            .pending_gsps_overlays
            .get("1.2.3")
            .expect("authoritative snapshot should keep the same overlay");
        assert_eq!(overlay.graphics.len(), 1);
        assert!(matches!(
            overlay.graphics[0].graphic,
            GspsGraphic::Polyline { .. }
        ));
    }

    #[test]
    fn authoritative_pending_gsps_snapshot_drops_empty_entries_before_locking() {
        let mut app = DicomViewerApp::default();

        app.set_authoritative_pending_gsps_overlays(HashMap::from([(
            "1.2.3".to_string(),
            GspsOverlay::default(),
        )]));

        assert!(app.pending_gsps_overlays.is_empty());
        assert!(app.authoritative_gsps_overlay_keys.is_empty());

        app.merge_pending_gsps_overlays(HashMap::from([(
            "1.2.3".to_string(),
            GspsOverlay::from_graphics(vec![GspsGraphic::Point {
                x: 5.0,
                y: 6.0,
                units: GspsUnits::Pixel,
            }]),
        )]));

        assert_eq!(
            app.pending_gsps_overlays
                .get("1.2.3")
                .map(|overlay| overlay.graphics.len()),
            Some(1)
        );
    }

    #[test]
    fn authoritative_pending_gsps_snapshot_detaches_removed_current_overlay() {
        let ctx = egui::Context::default();
        let stale_overlay = GspsOverlay::from_graphics(vec![GspsGraphic::Point {
            x: 1.0,
            y: 2.0,
            units: GspsUnits::Pixel,
        }]);
        let replacement_overlay = GspsOverlay::from_graphics(vec![GspsGraphic::Polyline {
            points: vec![(0.0, 0.0), (1.0, 1.0)],
            units: GspsUnits::Display,
            closed: false,
        }]);
        let path = test_meta("current-single.dcm");
        let mut live_image = DicomImage::test_stub(Some(stale_overlay.clone()));
        live_image.sop_instance_uid = Some("1.2.3".to_string());

        let mut app = DicomViewerApp {
            image: Some(live_image),
            current_single_path: Some(path.clone()),
            texture: Some(test_texture(&ctx, "authoritative-gsps-detach")),
            pending_gsps_overlays: HashMap::from([("1.2.3".to_string(), stale_overlay)]),
            history_entries: vec![HistoryEntry {
                id: history_id_from_paths(std::slice::from_ref(&path)),
                kind: HistoryKind::Single(Box::new(HistorySingleData {
                    path,
                    image: DicomImage::test_stub(None),
                    texture: test_texture(&ctx, "authoritative-gsps-detach-history"),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    cine_fps: DEFAULT_CINE_FPS,
                })),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.set_authoritative_pending_gsps_overlays(HashMap::from([(
            "9.9.9".to_string(),
            replacement_overlay,
        )]));

        assert!(
            app.image
                .as_ref()
                .and_then(|image| image.gsps_overlay.as_ref())
                .is_none(),
            "current study should detach overlays that are no longer authoritative"
        );
        assert!(!app.pending_gsps_overlays.contains_key("1.2.3"));
        assert!(app.pending_gsps_overlays.contains_key("9.9.9"));
        assert!(!app.authoritative_gsps_overlay_keys.contains("1.2.3"));
        assert!(app.authoritative_gsps_overlay_keys.contains("9.9.9"));

        let HistoryKind::Single(single) = &app.history_entries[0].kind else {
            panic!("expected single history entry");
        };
        assert!(
            single.image.gsps_overlay.is_none(),
            "history cache should persist removal of stale authoritative overlays"
        );
    }

    #[test]
    fn authoritative_pending_gsps_snapshot_detaches_removed_cached_history_overlays() {
        let ctx = egui::Context::default();
        let stale_overlay = GspsOverlay::from_graphics(vec![GspsGraphic::Point {
            x: 3.0,
            y: 4.0,
            units: GspsUnits::Pixel,
        }]);
        let unaffected_overlay = GspsOverlay::from_graphics(vec![GspsGraphic::Polyline {
            points: vec![(0.0, 0.0), (1.0, 1.0)],
            units: GspsUnits::Display,
            closed: false,
        }]);

        let mut single_image = DicomImage::test_stub(None);
        single_image.sop_instance_uid = Some("1.2.3".to_string());
        single_image.gsps_overlay = Some(stale_overlay.clone());

        let mut grouped_stale_image = DicomImage::test_stub(None);
        grouped_stale_image.sop_instance_uid = Some("1.2.3".to_string());
        grouped_stale_image.gsps_overlay = Some(stale_overlay.clone());

        let mut grouped_unaffected_image = DicomImage::test_stub(None);
        grouped_unaffected_image.sop_instance_uid = Some("9.9.9".to_string());
        grouped_unaffected_image.gsps_overlay = Some(unaffected_overlay.clone());

        let mut app = DicomViewerApp {
            pending_gsps_overlays: HashMap::from([("1.2.3".to_string(), stale_overlay)]),
            authoritative_gsps_overlay_keys: HashSet::from(["1.2.3".to_string()]),
            history_entries: vec![
                HistoryEntry {
                    id: history_id_from_paths(&[test_meta("cached-single-gsps.dcm")]),
                    kind: HistoryKind::Single(Box::new(HistorySingleData {
                        path: test_meta("cached-single-gsps.dcm"),
                        image: single_image,
                        texture: test_texture(&ctx, "authoritative-gsps-detach-history-single"),
                        window_center: 0.0,
                        window_width: 1.0,
                        current_frame: 0,
                        cine_fps: DEFAULT_CINE_FPS,
                    })),
                    thumbs: Vec::new(),
                },
                HistoryEntry {
                    id: history_id_from_paths(&[
                        test_meta("cached-group-gsps-a.dcm"),
                        test_meta("cached-group-gsps-b.dcm"),
                    ]),
                    kind: HistoryKind::Group(HistoryGroupData {
                        viewports: vec![
                            HistoryGroupViewportData {
                                path: test_meta("cached-group-gsps-a.dcm"),
                                image: grouped_stale_image,
                                texture: test_texture(
                                    &ctx,
                                    "authoritative-gsps-detach-history-group-a",
                                ),
                                history_thumb: test_preview(),
                                label: "A".to_string(),
                                window_center: 0.0,
                                window_width: 1.0,
                                current_frame: 0,
                            },
                            HistoryGroupViewportData {
                                path: test_meta("cached-group-gsps-b.dcm"),
                                image: grouped_unaffected_image,
                                texture: test_texture(
                                    &ctx,
                                    "authoritative-gsps-detach-history-group-b",
                                ),
                                history_thumb: test_preview(),
                                label: "B".to_string(),
                                window_center: 0.0,
                                window_width: 1.0,
                                current_frame: 0,
                            },
                        ],
                        selected_index: 0,
                    }),
                    thumbs: Vec::new(),
                },
            ],
            ..Default::default()
        };

        app.set_authoritative_pending_gsps_overlays(HashMap::new());

        let HistoryKind::Single(single) = &app.history_entries[0].kind else {
            panic!("expected single history entry");
        };
        assert!(
            single.image.gsps_overlay.is_none(),
            "single history cache should clear removed authoritative GSPS overlays"
        );

        let HistoryKind::Group(group) = &app.history_entries[1].kind else {
            panic!("expected group history entry");
        };
        assert!(
            group.viewports[0].image.gsps_overlay.is_none(),
            "group history cache should clear removed authoritative GSPS overlays"
        );
        assert!(
            group.viewports[1].image.gsps_overlay.is_some(),
            "group history cache should keep unrelated GSPS overlays"
        );
    }

    #[test]
    fn authoritative_pending_sr_snapshot_attaches_to_live_image_and_history() {
        let ctx = egui::Context::default();
        let path = test_meta("current-single-sr.dcm");
        let mut live_image = DicomImage::test_stub(None);
        live_image.sop_instance_uid = Some("1.2.3".to_string());
        let sr_overlay = test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 4.0,
                y: 5.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: None,
            rendering_intent: SrRenderingIntent::PresentationRequired,
            cad_operating_point: Some(1.0),
        }]);

        let mut app = DicomViewerApp {
            image: Some(live_image),
            current_single_path: Some(path.clone()),
            texture: Some(test_texture(&ctx, "authoritative-sr-attach")),
            history_entries: vec![HistoryEntry {
                id: history_id_from_paths(std::slice::from_ref(&path)),
                kind: HistoryKind::Single(Box::new(HistorySingleData {
                    path,
                    image: DicomImage::test_stub(None),
                    texture: test_texture(&ctx, "authoritative-sr-attach-history"),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    cine_fps: DEFAULT_CINE_FPS,
                })),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.set_authoritative_pending_sr_overlays(HashMap::from([(
            "1.2.3".to_string(),
            sr_overlay,
        )]));

        assert!(
            app.image
                .as_ref()
                .and_then(|image| image.sr_overlay.as_ref())
                .is_some(),
            "current study should receive authoritative SR overlays"
        );
        let HistoryKind::Single(single) = &app.history_entries[0].kind else {
            panic!("expected single history entry");
        };
        assert!(
            single.image.sr_overlay.is_some(),
            "history cache should persist authoritative SR overlays"
        );
    }

    #[test]
    fn authoritative_pending_sr_snapshot_detaches_removed_cached_history_overlays() {
        let ctx = egui::Context::default();
        let stale_overlay = test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 7.0,
                y: 8.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: None,
            rendering_intent: SrRenderingIntent::PresentationRequired,
            cad_operating_point: Some(1.0),
        }]);
        let unaffected_overlay = test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 9.0,
                y: 10.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: None,
            rendering_intent: SrRenderingIntent::PresentationRequired,
            cad_operating_point: Some(2.0),
        }]);

        let mut single_image = DicomImage::test_stub(None);
        single_image.sop_instance_uid = Some("1.2.3".to_string());
        single_image.sr_overlay = Some(stale_overlay.clone());

        let mut grouped_stale_image = DicomImage::test_stub(None);
        grouped_stale_image.sop_instance_uid = Some("1.2.3".to_string());
        grouped_stale_image.sr_overlay = Some(stale_overlay.clone());

        let mut grouped_unaffected_image = DicomImage::test_stub(None);
        grouped_unaffected_image.sop_instance_uid = Some("9.9.9".to_string());
        grouped_unaffected_image.sr_overlay = Some(unaffected_overlay.clone());

        let mut app = DicomViewerApp {
            pending_sr_overlays: HashMap::from([("1.2.3".to_string(), stale_overlay)]),
            authoritative_sr_overlay_keys: HashSet::from(["1.2.3".to_string()]),
            history_entries: vec![
                HistoryEntry {
                    id: history_id_from_paths(&[test_meta("cached-single-sr.dcm")]),
                    kind: HistoryKind::Single(Box::new(HistorySingleData {
                        path: test_meta("cached-single-sr.dcm"),
                        image: single_image,
                        texture: test_texture(&ctx, "authoritative-sr-detach-history-single"),
                        window_center: 0.0,
                        window_width: 1.0,
                        current_frame: 0,
                        cine_fps: DEFAULT_CINE_FPS,
                    })),
                    thumbs: Vec::new(),
                },
                HistoryEntry {
                    id: history_id_from_paths(&[
                        test_meta("cached-group-a.dcm"),
                        test_meta("cached-group-b.dcm"),
                    ]),
                    kind: HistoryKind::Group(HistoryGroupData {
                        viewports: vec![
                            HistoryGroupViewportData {
                                path: test_meta("cached-group-a.dcm"),
                                image: grouped_stale_image,
                                texture: test_texture(
                                    &ctx,
                                    "authoritative-sr-detach-history-group-a",
                                ),
                                history_thumb: test_preview(),
                                label: "A".to_string(),
                                window_center: 0.0,
                                window_width: 1.0,
                                current_frame: 0,
                            },
                            HistoryGroupViewportData {
                                path: test_meta("cached-group-b.dcm"),
                                image: grouped_unaffected_image,
                                texture: test_texture(
                                    &ctx,
                                    "authoritative-sr-detach-history-group-b",
                                ),
                                history_thumb: test_preview(),
                                label: "B".to_string(),
                                window_center: 0.0,
                                window_width: 1.0,
                                current_frame: 0,
                            },
                        ],
                        selected_index: 0,
                    }),
                    thumbs: Vec::new(),
                },
            ],
            ..Default::default()
        };

        app.set_authoritative_pending_sr_overlays(HashMap::new());

        let HistoryKind::Single(single) = &app.history_entries[0].kind else {
            panic!("expected single history entry");
        };
        assert!(
            single.image.sr_overlay.is_none(),
            "single history cache should clear removed authoritative SR overlays"
        );

        let HistoryKind::Group(group) = &app.history_entries[1].kind else {
            panic!("expected group history entry");
        };
        assert!(
            group.viewports[0].image.sr_overlay.is_none(),
            "group history cache should clear removed authoritative SR overlays"
        );
        assert!(
            group.viewports[1].image.sr_overlay.is_some(),
            "group history cache should keep unrelated SR overlays"
        );
    }

    #[test]
    fn toggle_overlay_without_active_overlay_resets_to_off() {
        let mut app = DicomViewerApp {
            overlay_visible: true,
            ..Default::default()
        };
        app.toggle_overlay();
        assert!(!app.overlay_visible);
    }

    #[test]
    fn has_available_overlay_counts_required_sr_overlay() {
        let mut image = DicomImage::test_stub_with_mono_frames(None, 1);
        image.sr_overlay = Some(test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 2.0,
                y: 3.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: None,
            rendering_intent: SrRenderingIntent::PresentationRequired,
            cad_operating_point: Some(2.0),
        }]));
        let app = DicomViewerApp {
            image: Some(image),
            ..Default::default()
        };

        assert!(app.has_available_overlay());
    }

    #[test]
    fn has_available_overlay_ignores_optional_sr_overlay() {
        let mut image = DicomImage::test_stub(None);
        image.sr_overlay = Some(test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 2.0,
                y: 3.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: None,
            rendering_intent: SrRenderingIntent::PresentationOptional,
            cad_operating_point: Some(2.0),
        }]));
        let app = DicomViewerApp {
            image: Some(image),
            ..Default::default()
        };

        assert!(!app.has_available_overlay());
    }

    #[test]
    fn has_available_overlay_ignores_non_renderable_single_frame_overlay() {
        let overlay = GspsOverlay {
            graphics: vec![crate::dicom::GspsOverlayGraphic {
                graphic: GspsGraphic::Point {
                    x: 2.0,
                    y: 3.0,
                    units: GspsUnits::Pixel,
                },
                referenced_frames: Some(vec![9]),
            }],
        };
        let app = DicomViewerApp {
            image: Some(DicomImage::test_stub_with_mono_frames(Some(overlay), 4)),
            ..Default::default()
        };

        assert!(!app.has_available_overlay());
    }

    #[test]
    fn has_available_overlay_ignores_group_overlay_outside_common_frame_count() {
        let ctx = egui::Context::default();
        let texture_image = ColorImage::new([1, 1], vec![egui::Color32::BLACK]);
        let overlay = GspsOverlay {
            graphics: vec![crate::dicom::GspsOverlayGraphic {
                graphic: GspsGraphic::Point {
                    x: 4.0,
                    y: 5.0,
                    units: GspsUnits::Pixel,
                },
                referenced_frames: Some(vec![4]),
            }],
        };
        let texture_a = ctx.load_texture(
            "test-non-renderable-group-a",
            texture_image.clone(),
            TextureOptions::LINEAR,
        );
        let texture_b = ctx.load_texture(
            "test-non-renderable-group-b",
            texture_image,
            TextureOptions::LINEAR,
        );
        let app = DicomViewerApp {
            mammo_group: vec![
                Some(MammoViewport {
                    path: test_meta("non-renderable-a.dcm"),
                    image: DicomImage::test_stub_with_mono_frames(Some(overlay), 4),
                    texture: texture_a,
                    history_thumb: test_preview(),
                    label: "A".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
                Some(MammoViewport {
                    path: test_meta("non-renderable-b.dcm"),
                    image: DicomImage::test_stub_with_mono_frames(None, 3),
                    texture: texture_b,
                    history_thumb: test_preview(),
                    label: "B".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
            ],
            ..Default::default()
        };

        assert!(!app.has_available_overlay());
    }

    #[test]
    fn toggle_overlay_allows_group_overlay_when_other_viewport_is_selected() {
        let overlay = GspsOverlay::from_graphics(vec![GspsGraphic::Point {
            x: 1.0,
            y: 1.0,
            units: GspsUnits::Pixel,
        }]);
        let texture_image = ColorImage::new([1, 1], vec![egui::Color32::BLACK]);
        let ctx = egui::Context::default();
        let texture_a = ctx.load_texture(
            "test-gsps-toggle-a",
            texture_image.clone(),
            TextureOptions::LINEAR,
        );
        let texture_b =
            ctx.load_texture("test-gsps-toggle-b", texture_image, TextureOptions::LINEAR);

        let mut app = DicomViewerApp {
            mammo_group: vec![
                Some(MammoViewport {
                    path: test_meta("a.dcm"),
                    image: DicomImage::test_stub_with_mono_frames(None, 1),
                    texture: texture_a,
                    history_thumb: test_preview(),
                    label: "A".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
                Some(MammoViewport {
                    path: test_meta("b.dcm"),
                    image: DicomImage::test_stub_with_mono_frames(Some(overlay), 1),
                    texture: texture_b,
                    history_thumb: test_preview(),
                    label: "B".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
            ],
            mammo_selected_index: 0,
            ..Default::default()
        };

        app.toggle_overlay();
        assert!(app.overlay_visible);
    }

    #[test]
    fn jump_to_next_overlay_cycles_single_view_frames() {
        let overlay = GspsOverlay {
            graphics: vec![crate::dicom::GspsOverlayGraphic {
                graphic: GspsGraphic::Point {
                    x: 1.0,
                    y: 1.0,
                    units: GspsUnits::Pixel,
                },
                referenced_frames: Some(vec![2, 4]),
            }],
        };
        let mut app = DicomViewerApp {
            image: Some(DicomImage::test_stub_with_mono_frames(Some(overlay), 4)),
            ..Default::default()
        };
        let ctx = egui::Context::default();

        app.jump_to_next_overlay(&ctx);
        assert!(app.overlay_visible);
        assert_eq!(app.current_frame, 1);

        app.jump_to_next_overlay(&ctx);
        assert_eq!(app.current_frame, 3);

        app.jump_to_next_overlay(&ctx);
        assert_eq!(app.current_frame, 1);
    }

    #[test]
    fn jump_to_next_overlay_advances_when_current_target_is_hidden() {
        let overlay = GspsOverlay {
            graphics: vec![crate::dicom::GspsOverlayGraphic {
                graphic: GspsGraphic::Point {
                    x: 1.0,
                    y: 1.0,
                    units: GspsUnits::Pixel,
                },
                referenced_frames: Some(vec![2, 4]),
            }],
        };
        let mut app = DicomViewerApp {
            image: Some(DicomImage::test_stub_with_mono_frames(Some(overlay), 4)),
            current_frame: 1,
            ..Default::default()
        };
        let ctx = egui::Context::default();

        app.jump_to_next_overlay(&ctx);

        assert!(app.overlay_visible);
        assert_eq!(app.current_frame, 3);
    }

    #[test]
    fn overlay_target_frames_follow_reversed_display_order() {
        let overlay = GspsOverlay {
            graphics: vec![crate::dicom::GspsOverlayGraphic {
                graphic: GspsGraphic::Point {
                    x: 1.0,
                    y: 1.0,
                    units: GspsUnits::Pixel,
                },
                referenced_frames: Some(vec![1, 4]),
            }],
        };
        let image = DicomImage::test_stub_with_mono_frames_and_reverse(Some(overlay), 4, true);

        assert_eq!(DicomViewerApp::overlay_target_frames(&image, 4), vec![0, 3]);
    }

    #[test]
    fn overlay_target_frames_include_required_sr_overlay_and_follow_reverse_order() {
        let mut image = DicomImage::test_stub_with_mono_frames_and_reverse(None, 4, true);
        image.sr_overlay = Some(test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 1.0,
                y: 1.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: Some(vec![1, 4]),
            rendering_intent: SrRenderingIntent::PresentationRequired,
            cad_operating_point: Some(1.0),
        }]));

        assert_eq!(DicomViewerApp::overlay_target_frames(&image, 4), vec![0, 3]);
    }

    #[test]
    fn reversed_display_frame_maps_back_to_stored_gsps_frame() {
        let overlay = GspsOverlay {
            graphics: vec![crate::dicom::GspsOverlayGraphic {
                graphic: GspsGraphic::Point {
                    x: 1.0,
                    y: 1.0,
                    units: GspsUnits::Pixel,
                },
                referenced_frames: Some(vec![1]),
            }],
        };
        let image = DicomImage::test_stub_with_mono_frames_and_reverse(Some(overlay), 4, true);
        let stored_frame_index = image
            .display_frame_index_to_stored(3)
            .expect("display frame should map to stored frame");

        let overlay = image
            .gsps_overlay
            .as_ref()
            .expect("test image should keep GSPS overlay");

        assert_eq!(stored_frame_index, 0);
        assert_eq!(overlay.graphics_for_frame(stored_frame_index).count(), 1);
        assert_eq!(overlay.graphics_for_frame(3).count(), 0);
    }

    #[test]
    fn jump_to_next_overlay_cycles_group_viewports_and_frames() {
        let overlay_a = GspsOverlay {
            graphics: vec![crate::dicom::GspsOverlayGraphic {
                graphic: GspsGraphic::Point {
                    x: 1.0,
                    y: 1.0,
                    units: GspsUnits::Pixel,
                },
                referenced_frames: Some(vec![2]),
            }],
        };
        let overlay_b = GspsOverlay {
            graphics: vec![crate::dicom::GspsOverlayGraphic {
                graphic: GspsGraphic::Polyline {
                    points: vec![(0.0, 0.0), (1.0, 1.0)],
                    units: GspsUnits::Display,
                    closed: false,
                },
                referenced_frames: Some(vec![1]),
            }],
        };
        let texture_image = ColorImage::new([1, 1], vec![egui::Color32::BLACK]);
        let ctx = egui::Context::default();
        let texture_a = ctx.load_texture(
            "test-gsps-next-a",
            texture_image.clone(),
            TextureOptions::LINEAR,
        );
        let texture_b = ctx.load_texture("test-gsps-next-b", texture_image, TextureOptions::LINEAR);
        let mut app = DicomViewerApp {
            mammo_group: vec![
                Some(MammoViewport {
                    path: test_meta("a.dcm"),
                    image: DicomImage::test_stub_with_mono_frames(Some(overlay_a), 3),
                    texture: texture_a,
                    history_thumb: test_preview(),
                    label: "A".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
                Some(MammoViewport {
                    path: test_meta("b.dcm"),
                    image: DicomImage::test_stub_with_mono_frames(Some(overlay_b), 3),
                    texture: texture_b,
                    history_thumb: test_preview(),
                    label: "B".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
            ],
            mammo_selected_index: 0,
            ..Default::default()
        };

        app.jump_to_next_overlay(&ctx);
        assert!(app.overlay_visible);
        assert_eq!(app.mammo_selected_index, 0);
        assert_eq!(app.selected_mammo_frame_index(), 1);

        app.jump_to_next_overlay(&ctx);
        assert_eq!(app.mammo_selected_index, 1);
        assert_eq!(app.selected_mammo_frame_index(), 0);

        app.jump_to_next_overlay(&ctx);
        assert_eq!(app.mammo_selected_index, 0);
        assert_eq!(app.selected_mammo_frame_index(), 1);
    }

    #[test]
    fn open_history_entry_single_clears_load_error() {
        let ctx = egui::Context::default();
        let texture = ctx.load_texture(
            "history-single-error-clear",
            ColorImage::new([1, 1], vec![egui::Color32::BLACK]),
            TextureOptions::LINEAR,
        );
        let mut app = DicomViewerApp {
            load_error_message: Some("Previous load failed.".to_string()),
            history_entries: vec![HistoryEntry {
                id: "single".to_string(),
                kind: HistoryKind::Single(Box::new(HistorySingleData {
                    path: test_meta("cached-single.dcm"),
                    image: DicomImage::test_stub(None),
                    texture,
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    cine_fps: DEFAULT_CINE_FPS,
                })),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.open_history_entry(0, &ctx);

        assert!(app.load_error_message.is_none());
    }

    #[test]
    fn open_history_entry_single_hides_streaming_group_placeholders() {
        let ctx = egui::Context::default();
        let (_tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        let (_single_tx, single_rx) = mpsc::channel::<Result<PendingSingleLoad, String>>();
        let (_mammo_tx, mammo_rx) = mpsc::channel::<Result<PendingLoad, String>>();
        let mut app = DicomViewerApp {
            dicomweb_active_group_expected: Some(2),
            dicomweb_active_path_receiver: Some(rx),
            single_load_receiver: Some(single_rx),
            mammo_load_receiver: Some(mammo_rx),
            history_entries: vec![single_history_entry(
                &ctx,
                "cached-single.dcm",
                "history-single-hides-stream",
            )],
            ..Default::default()
        };

        app.open_history_entry(0, &ctx);

        assert_eq!(
            app.current_single_path,
            Some(test_meta("cached-single.dcm"))
        );
        assert!(!app.has_mammo_group());
        assert!(app.single_load_receiver.is_none());
        assert!(app.mammo_load_receiver.is_none());
        assert!(app.mammo_load_sender.is_none());
    }

    #[test]
    fn sync_current_state_to_history_persists_single_view_gsps_backfill() {
        let ctx = egui::Context::default();
        let overlay = GspsOverlay::from_graphics(vec![GspsGraphic::Point {
            x: 1.0,
            y: 1.0,
            units: GspsUnits::Pixel,
        }]);
        let texture = test_texture(&ctx, "single-history-gsps-backfill");
        let path = test_meta("cached-single.dcm");
        let mut live_image = DicomImage::test_stub(Some(overlay));
        live_image.sop_instance_uid = Some("9.999.200.1".to_string());

        let mut app = DicomViewerApp {
            image: Some(live_image),
            current_single_path: Some(path.clone()),
            texture: Some(texture.clone()),
            history_entries: vec![HistoryEntry {
                id: history_id_from_paths(std::slice::from_ref(&path)),
                kind: HistoryKind::Single(Box::new(HistorySingleData {
                    path: path.clone(),
                    image: DicomImage::test_stub(None),
                    texture,
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    cine_fps: DEFAULT_CINE_FPS,
                })),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.sync_current_state_to_history();

        let HistoryKind::Single(single) = &app.history_entries[0].kind else {
            panic!("expected single history entry");
        };
        assert!(
            single.image.gsps_overlay.is_some(),
            "single-view history entry should keep GSPS backfills from the live image"
        );
    }

    #[test]
    fn sync_current_state_to_history_persists_group_view_gsps_removal() {
        let ctx = egui::Context::default();
        let stale_overlay = GspsOverlay::from_graphics(vec![GspsGraphic::Point {
            x: 2.0,
            y: 2.0,
            units: GspsUnits::Pixel,
        }]);
        let texture_image = ColorImage::new([1, 1], vec![egui::Color32::BLACK]);
        let texture_a = ctx.load_texture(
            "group-history-gsps-removal-a",
            texture_image.clone(),
            TextureOptions::LINEAR,
        );
        let texture_b = ctx.load_texture(
            "group-history-gsps-removal-b",
            texture_image,
            TextureOptions::LINEAR,
        );
        let path_a = test_meta("group-a.dcm");
        let path_b = test_meta("group-b.dcm");

        let mut app = DicomViewerApp {
            mammo_group: vec![
                Some(MammoViewport {
                    path: path_a.clone(),
                    image: DicomImage::test_stub(None),
                    texture: texture_a.clone(),
                    history_thumb: test_preview(),
                    label: "A".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
                Some(MammoViewport {
                    path: path_b.clone(),
                    image: DicomImage::test_stub(None),
                    texture: texture_b.clone(),
                    history_thumb: test_preview(),
                    label: "B".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
            ],
            history_entries: vec![HistoryEntry {
                id: history_id_from_paths(&[path_a.clone(), path_b.clone()]),
                kind: HistoryKind::Group(HistoryGroupData {
                    viewports: vec![
                        HistoryGroupViewportData {
                            path: path_a,
                            image: DicomImage::test_stub(None),
                            texture: texture_a,
                            history_thumb: test_preview(),
                            label: "A".to_string(),
                            window_center: 0.0,
                            window_width: 1.0,
                            current_frame: 0,
                        },
                        HistoryGroupViewportData {
                            path: path_b.clone(),
                            image: DicomImage::test_stub(Some(stale_overlay)),
                            texture: texture_b,
                            history_thumb: test_preview(),
                            label: "B".to_string(),
                            window_center: 0.0,
                            window_width: 1.0,
                            current_frame: 0,
                        },
                    ],
                    selected_index: 0,
                }),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.sync_current_state_to_history();

        let HistoryKind::Group(group) = &app.history_entries[0].kind else {
            panic!("expected group history entry");
        };
        let cached_viewport = group
            .viewports
            .iter()
            .find(|viewport| viewport.path == path_b)
            .expect("group history should keep the second viewport");
        assert!(
            cached_viewport.image.gsps_overlay.is_none(),
            "group history entry should persist GSPS removals from the live viewport"
        );
    }

    #[test]
    fn open_history_entry_group_clears_load_error() {
        let ctx = egui::Context::default();
        let texture_image = ColorImage::new([1, 1], vec![egui::Color32::BLACK]);
        let texture_a = ctx.load_texture(
            "history-group-error-clear-a",
            texture_image.clone(),
            TextureOptions::LINEAR,
        );
        let texture_b = ctx.load_texture(
            "history-group-error-clear-b",
            texture_image,
            TextureOptions::LINEAR,
        );
        let mut app = DicomViewerApp {
            load_error_message: Some("Previous load failed.".to_string()),
            history_entries: vec![HistoryEntry {
                id: "group".to_string(),
                kind: HistoryKind::Group(HistoryGroupData {
                    viewports: vec![
                        HistoryGroupViewportData {
                            path: test_meta("cached-a.dcm"),
                            image: DicomImage::test_stub(None),
                            texture: texture_a,
                            history_thumb: test_preview(),
                            label: "A".to_string(),
                            window_center: 0.0,
                            window_width: 1.0,
                            current_frame: 0,
                        },
                        HistoryGroupViewportData {
                            path: test_meta("cached-b.dcm"),
                            image: DicomImage::test_stub(None),
                            texture: texture_b,
                            history_thumb: test_preview(),
                            label: "B".to_string(),
                            window_center: 0.0,
                            window_width: 1.0,
                            current_frame: 0,
                        },
                    ],
                    selected_index: 0,
                }),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.open_history_entry(0, &ctx);

        assert!(app.load_error_message.is_none());
    }

    #[test]
    fn open_history_entry_group_keeps_cached_gsps_when_pending_map_is_empty() {
        let ctx = egui::Context::default();
        let overlay = GspsOverlay::from_graphics(vec![GspsGraphic::Point {
            x: 1.0,
            y: 1.0,
            units: GspsUnits::Pixel,
        }]);
        let texture_image = ColorImage::new([1, 1], vec![egui::Color32::BLACK]);
        let texture_a = ctx.load_texture(
            "history-group-gsps-keep-a",
            texture_image.clone(),
            TextureOptions::LINEAR,
        );
        let texture_b = ctx.load_texture(
            "history-group-gsps-keep-b",
            texture_image,
            TextureOptions::LINEAR,
        );
        let mut app = DicomViewerApp {
            history_entries: vec![HistoryEntry {
                id: history_id_from_paths(&[
                    test_source("cached-a.dcm"),
                    test_source("cached-b.dcm"),
                ]),
                kind: HistoryKind::Group(HistoryGroupData {
                    viewports: vec![
                        HistoryGroupViewportData {
                            path: test_meta("cached-a.dcm"),
                            image: DicomImage::test_stub(None),
                            texture: texture_a,
                            history_thumb: test_preview(),
                            label: "A".to_string(),
                            window_center: 0.0,
                            window_width: 1.0,
                            current_frame: 0,
                        },
                        HistoryGroupViewportData {
                            path: test_meta("cached-b.dcm"),
                            image: DicomImage::test_stub(Some(overlay)),
                            texture: texture_b,
                            history_thumb: test_preview(),
                            label: "B".to_string(),
                            window_center: 0.0,
                            window_width: 1.0,
                            current_frame: 0,
                        },
                    ],
                    selected_index: 0,
                }),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.open_history_entry(0, &ctx);

        let displayed_viewport = app
            .loaded_mammo_viewports()
            .find(|viewport| viewport.path == test_meta("cached-b.dcm"))
            .expect("history group should open its second viewport");
        assert!(
            displayed_viewport.image.gsps_overlay.is_some(),
            "opening from history should not clear cached GSPS when no pending overlay map exists"
        );
    }

    #[test]
    fn open_history_entry_report_clears_load_error() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            load_error_message: Some("Previous load failed.".to_string()),
            history_entries: vec![report_history_entry(
                &ctx,
                "cached-report.dcm",
                "history-report-error-clear",
            )],
            ..Default::default()
        };

        app.open_history_entry(0, &ctx);

        assert!(app.load_error_message.is_none());
        assert_eq!(
            app.report.as_ref().map(|report| report.title.as_str()),
            Some("Structured Report")
        );
        assert_eq!(
            app.current_single_path,
            Some(test_meta("cached-report.dcm"))
        );
    }

    #[test]
    fn open_history_entry_report_clears_active_group_view() {
        let ctx = egui::Context::default();
        let texture = test_texture(&ctx, "active-group-texture");
        let mut app = DicomViewerApp {
            mammo_group: vec![
                Some(MammoViewport {
                    path: test_meta("group-a.dcm"),
                    image: DicomImage::test_stub(None),
                    texture: texture.clone(),
                    history_thumb: test_preview(),
                    label: "A".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
                Some(MammoViewport {
                    path: test_meta("group-b.dcm"),
                    image: DicomImage::test_stub(None),
                    texture,
                    history_thumb: test_preview(),
                    label: "B".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
            ],
            history_entries: vec![report_history_entry(
                &ctx,
                "cached-report.dcm",
                "history-report-clears-group",
            )],
            ..Default::default()
        };

        app.open_history_entry(0, &ctx);

        assert!(app.mammo_group.is_empty());
        assert_eq!(
            app.report.as_ref().map(|report| report.title.as_str()),
            Some("Structured Report")
        );
    }

    #[test]
    fn poll_history_preload_can_enqueue_report_history_entry() {
        let (tx, rx) = mpsc::channel::<Result<HistoryPreloadResult, String>>();
        tx.send(Ok(HistoryPreloadResult::Report {
            path: test_source("preloaded-report.dcm"),
            report: Box::new(StructuredReportDocument::test_stub()),
        }))
        .expect("report preload should send");

        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            history_preload_receiver: Some(rx),
            ..Default::default()
        };

        app.poll_history_preload(&ctx);

        assert_eq!(app.history_entries.len(), 1);
        assert_eq!(
            app.history_entries[0].id,
            history_id_from_paths(&[PathBuf::from("preloaded-report.dcm")])
        );
    }

    #[test]
    fn preload_non_active_groups_into_history_only_applies_completed_filter_when_requested() {
        let (_tx, rx) = mpsc::channel::<Result<HistoryPreloadResult, String>>();
        let ctx = egui::Context::default();
        let groups = vec![
            PreparedLoadPaths {
                image_paths: vec![test_source("group-0.dcm")],
                ..Default::default()
            },
            PreparedLoadPaths {
                image_paths: vec![test_source("group-1.dcm")],
                ..Default::default()
            },
            PreparedLoadPaths {
                image_paths: vec![test_source("group-2.dcm")],
                ..Default::default()
            },
        ];
        let completed_background_groups = HashSet::from([1usize]);

        let mut local_app = DicomViewerApp {
            history_preload_receiver: Some(rx),
            dicomweb_completed_background_groups: completed_background_groups.clone(),
            ..Default::default()
        };
        local_app.preload_non_active_groups_into_history(&groups, 0, None, &ctx);

        assert_eq!(local_app.history_preload_queue.len(), 2);

        let (_tx, rx) = mpsc::channel::<Result<HistoryPreloadResult, String>>();
        let mut dicomweb_app = DicomViewerApp {
            history_preload_receiver: Some(rx),
            dicomweb_completed_background_groups: completed_background_groups.clone(),
            ..Default::default()
        };
        dicomweb_app.preload_non_active_groups_into_history(
            &groups,
            0,
            Some(&completed_background_groups),
            &ctx,
        );

        assert_eq!(dicomweb_app.history_preload_queue.len(), 1);
    }

    #[test]
    fn preload_non_active_groups_into_history_skips_duplicate_queued_groups() {
        let (_tx, rx) = mpsc::channel::<Result<HistoryPreloadResult, String>>();
        let ctx = egui::Context::default();
        let groups = vec![
            PreparedLoadPaths {
                image_paths: vec![test_source("group-0.dcm")],
                ..Default::default()
            },
            PreparedLoadPaths {
                image_paths: vec![test_source("group-1.dcm")],
                ..Default::default()
            },
            PreparedLoadPaths {
                image_paths: vec![test_source("group-2.dcm")],
                ..Default::default()
            },
        ];

        let mut app = DicomViewerApp {
            history_preload_receiver: Some(rx),
            ..Default::default()
        };

        app.preload_non_active_groups_into_history(&groups, 0, None, &ctx);
        app.preload_non_active_groups_into_history(&groups, 0, None, &ctx);

        assert_eq!(app.history_preload_queue.len(), 2);
    }

    #[test]
    fn stage_structured_report_history_entries_uses_background_preload() {
        let path = write_test_structured_report_file("history-stage-report");
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp::default();

        app.stage_structured_report_history_entries(std::slice::from_ref(&path), &ctx);

        assert!(app.history_entries.is_empty());

        let receiver = app
            .history_preload_receiver
            .take()
            .expect("report staging should start a history preload worker");
        let result = receiver
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("report preload should complete")
            .expect("report preload should succeed");

        match result {
            HistoryPreloadResult::Report {
                path: result_path, ..
            } => {
                assert_eq!(result_path, path);
            }
            HistoryPreloadResult::Single { .. } | HistoryPreloadResult::Group { .. } => {
                panic!("expected a report history preload result");
            }
        }

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn poll_dicomweb_active_paths_stages_streamed_structured_report_in_history() {
        let path = write_test_structured_report_file("streamed-active-report");
        let (tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        tx.send(DicomWebGroupStreamUpdate::ActiveGroupInstanceCount(2))
            .expect("streamed group count should send");
        tx.send(DicomWebGroupStreamUpdate::ActivePath(path.clone().into()))
            .expect("streamed report path should send");
        drop(tx);

        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            dicomweb_active_path_receiver: Some(rx),
            ..Default::default()
        };

        app.poll_dicomweb_active_paths(&ctx);

        assert_eq!(app.dicomweb_active_group_expected, Some(2));
        assert_eq!(app.mammo_group.len(), 2);
        assert!(app.dicomweb_active_group_paths.is_empty());

        let receiver = app
            .history_preload_receiver
            .take()
            .expect("streamed report should be staged into history preload");
        let result = receiver
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("streamed report preload should complete")
            .expect("streamed report preload should succeed");

        match result {
            HistoryPreloadResult::Report {
                path: result_path, ..
            } => {
                assert_eq!(result_path, path);
            }
            HistoryPreloadResult::Single { .. } | HistoryPreloadResult::Group { .. } => {
                panic!("expected a report history preload result");
            }
        }

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn poll_dicomweb_active_paths_merges_streamed_parametric_map_overlay() {
        let study_uid = "9.999.102.1";
        let pm_series_uid = "9.999.102.3";
        let image_uid = "9.999.102.10";
        let pm_uid = "9.999.102.20";
        let pm_source = test_memory_parametric_map_source(
            "streamed-pm",
            study_uid,
            pm_series_uid,
            pm_uid,
            image_uid,
        );

        let (tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        tx.send(DicomWebGroupStreamUpdate::ActiveGroupInstanceCount(1))
            .expect("streamed group count should send");
        tx.send(DicomWebGroupStreamUpdate::ActivePath(pm_source))
            .expect("streamed Parametric Map path should send");
        drop(tx);

        let ctx = egui::Context::default();
        let mut image = DicomImage::test_stub_with_mono_frames(None, 1);
        image.sop_instance_uid = Some(image_uid.to_string());
        let mut app = DicomViewerApp {
            image: Some(image),
            current_single_path: Some(test_meta("displayed-image.dcm")),
            texture: Some(test_texture(&ctx, "streamed-pm-active")),
            dicomweb_active_path_receiver: Some(rx),
            ..Default::default()
        };

        app.poll_dicomweb_active_paths(&ctx);

        assert!(app.pending_pm_overlays.contains_key(image_uid));
        assert!(
            app.image
                .as_ref()
                .and_then(|image| image.pm_overlay.as_ref())
                .is_some(),
            "streamed Parametric Map overlays should attach to the displayed image"
        );
        assert!(app.load_error_message.is_none());
    }

    #[test]
    fn attach_matching_pm_overlay_clears_stale_overlay_when_updated_layers_do_not_match() {
        let image_uid = "9.999.102.30";
        let pm_source = test_memory_parametric_map_source(
            "stale-pm",
            "9.999.102.21",
            "9.999.102.22",
            "9.999.102.23",
            image_uid,
        );
        let overlays = load_parametric_map_overlays(&pm_source)
            .expect("Parametric Map overlay source should parse");
        let stale_overlay = overlays
            .get(image_uid)
            .cloned()
            .expect("overlay should be keyed by the referenced image UID");

        let mut image = DicomImage::test_stub_with_mono_frames(None, 1);
        image.width = 2;
        image.sop_instance_uid = Some(image_uid.to_string());
        image.pm_overlay = Some(stale_overlay);

        DicomViewerApp::attach_matching_pm_overlay(&mut image, &overlays);

        assert!(
            image.pm_overlay.is_none(),
            "filtered-out authoritative Parametric Map overlays should clear stale heatmaps"
        );
    }

    #[test]
    fn poll_dicomweb_active_paths_keeps_mammo_sender_until_streamed_paths_are_dispatched() {
        let image_source = test_memory_image_source(
            "streamed-active-image",
            "9.999.103.1",
            "9.999.103.2",
            "9.999.103.10",
        );
        let (tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        tx.send(DicomWebGroupStreamUpdate::ActiveGroupInstanceCount(2))
            .expect("streamed group count should send");
        tx.send(DicomWebGroupStreamUpdate::ActivePath(image_source.clone()))
            .expect("streamed image path should send");
        drop(tx);

        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            dicomweb_active_path_receiver: Some(rx),
            ..Default::default()
        };

        app.poll_dicomweb_active_paths(&ctx);

        assert!(app.load_error_message.is_none());
        assert!(app.mammo_load_sender.is_some());
        assert!(app.mammo_load_receiver.is_some());
        assert_eq!(
            app.dicomweb_active_group_paths,
            vec![(&image_source).into()]
        );
    }

    #[test]
    fn poll_dicomweb_active_paths_preloads_completed_background_group_before_final_result() {
        let path = write_test_structured_report_file("streamed-background-report");
        let (tx, rx) = mpsc::channel::<DicomWebGroupStreamUpdate>();
        tx.send(DicomWebGroupStreamUpdate::BackgroundGroupReady {
            group_index: 1,
            paths: vec![path.clone().into()],
        })
        .expect("background group update should send");
        drop(tx);

        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            dicomweb_active_path_receiver: Some(rx),
            ..Default::default()
        };

        app.poll_dicomweb_active_paths(&ctx);

        assert!(app.dicomweb_completed_background_groups.contains(&1));
        let receiver = app
            .history_preload_receiver
            .take()
            .expect("background group should be staged into history preload");
        let result = receiver
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("background group preload should complete")
            .expect("background group preload should succeed");

        match result {
            HistoryPreloadResult::Report {
                path: result_path, ..
            } => {
                assert_eq!(result_path, path);
            }
            HistoryPreloadResult::Single { .. } | HistoryPreloadResult::Group { .. } => {
                panic!("expected a report history preload result");
            }
        }

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn poll_history_preload_drops_group_when_any_viewport_render_fails() {
        let (tx, rx) = mpsc::channel::<Result<HistoryPreloadResult, String>>();
        tx.send(Ok(HistoryPreloadResult::Group {
            viewports: vec![
                (
                    test_source("history-group-a.dcm"),
                    DicomImage::test_stub_with_mono_frames(None, 1),
                ),
                (
                    test_source("history-group-b.dcm"),
                    DicomImage::test_stub_with_mono_frames(None, 1),
                ),
                (
                    test_source("history-group-c.dcm"),
                    DicomImage::test_stub(None),
                ),
                (
                    test_source("history-group-d.dcm"),
                    DicomImage::test_stub_with_mono_frames(None, 1),
                ),
            ],
        }))
        .expect("group preload should send");
        drop(tx);

        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            history_preload_receiver: Some(rx),
            ..Default::default()
        };

        app.poll_history_preload(&ctx);

        assert!(app.history_entries.is_empty());
    }

    #[test]
    fn poll_dicomweb_active_paths_preserves_open_group_when_stream_sender_is_missing() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            mammo_group: vec![
                Some(MammoViewport {
                    path: test_meta("history-a.dcm"),
                    image: DicomImage::test_stub(None),
                    texture: test_texture(&ctx, "history-group-a"),
                    history_thumb: test_preview(),
                    label: "A".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
                Some(MammoViewport {
                    path: test_meta("history-b.dcm"),
                    image: DicomImage::test_stub(None),
                    texture: test_texture(&ctx, "history-group-b"),
                    history_thumb: test_preview(),
                    label: "B".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
            ],
            dicomweb_active_group_expected: Some(2),
            dicomweb_active_pending_paths: VecDeque::from(vec![test_source("active-a.dcm")]),
            ..Default::default()
        };
        let expected_history_id = app
            .current_history_id()
            .expect("complete history group should have a stable id");

        app.poll_dicomweb_active_paths(&ctx);

        assert!(app.load_error_message.is_none());
        assert!(app.mammo_group_complete());
        assert_eq!(app.current_history_id(), Some(expected_history_id));
        assert_eq!(app.dicomweb_active_group_expected, Some(2));
        assert_eq!(
            app.dicomweb_active_group_paths,
            vec![test_meta("active-a.dcm")]
        );
        assert!(app.dicomweb_active_pending_paths.is_empty());
    }

    #[test]
    fn poll_dicomweb_active_paths_skips_streamed_single_activation_when_other_study_is_open() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            image: Some(DicomImage::test_stub(None)),
            current_single_path: Some(test_meta("history-open.dcm")),
            texture: Some(test_texture(&ctx, "history-open-texture")),
            dicomweb_active_group_expected: Some(1),
            dicomweb_active_pending_paths: VecDeque::from(vec![test_source("active-single.dcm")]),
            ..Default::default()
        };

        app.poll_dicomweb_active_paths(&ctx);

        assert_eq!(app.current_single_path, Some(test_meta("history-open.dcm")));
        assert!(app.single_load_receiver.is_none());
        assert_eq!(
            app.dicomweb_active_group_paths,
            vec![test_meta("active-single.dcm")]
        );
        assert!(app.load_error_message.is_none());
    }

    #[test]
    fn poll_dicomweb_grouped_preloads_active_group_when_viewing_other_group() {
        let (tx, rx) = mpsc::channel::<Result<DicomWebDownloadResult, String>>();
        tx.send(Ok(DicomWebDownloadResult::Grouped {
            groups: vec![vec![
                test_source("active-a.dcm"),
                test_source("active-b.dcm"),
            ]],
            open_group: 0,
        }))
        .expect("grouped result should send");

        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            dicomweb_receiver: Some(rx),
            dicomweb_active_group_expected: Some(2),
            dicomweb_active_group_paths: vec![test_meta("active-a.dcm"), test_meta("active-b.dcm")],
            mammo_group: vec![
                Some(MammoViewport {
                    path: test_meta("history-a.dcm"),
                    image: DicomImage::test_stub(None),
                    texture: test_texture(&ctx, "other-group-a"),
                    history_thumb: test_preview(),
                    label: "A".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
                Some(MammoViewport {
                    path: test_meta("history-b.dcm"),
                    image: DicomImage::test_stub(None),
                    texture: test_texture(&ctx, "other-group-b"),
                    history_thumb: test_preview(),
                    label: "B".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
            ],
            ..Default::default()
        };
        let displayed_history_id = app
            .current_history_id()
            .expect("current group should have a stable id");

        app.poll_dicomweb_download(&ctx);

        assert_eq!(app.current_history_id(), Some(displayed_history_id));
        assert!(app.history_preload_receiver.is_some());
        assert!(app.history_entries.is_empty());
    }

    #[test]
    fn poll_dicomweb_grouped_backfills_gsps_for_displayed_open_group() {
        let study_uid = "9.999.100.1";
        let series_uid = "9.999.100.2";
        let gsps_series_uid = "9.999.100.3";
        let image_a_uid = "9.999.100.10";
        let image_b_uid = "9.999.100.11";
        let gsps_uid = "9.999.100.20";

        let image_a_source =
            test_memory_image_source("active-a", study_uid, series_uid, image_a_uid);
        let image_b_source =
            test_memory_image_source("active-b", study_uid, series_uid, image_b_uid);
        let gsps_source = test_memory_gsps_source(
            "active-b-gsps",
            study_uid,
            gsps_series_uid,
            gsps_uid,
            image_b_uid,
        );

        let current_group_paths = vec![image_a_source.clone(), image_b_source.clone()];
        let expected_history_id = history_id_from_paths(current_group_paths.as_slice());

        let (tx, rx) = mpsc::channel::<Result<DicomWebDownloadResult, String>>();
        tx.send(Ok(DicomWebDownloadResult::Grouped {
            groups: vec![vec![
                image_a_source.clone(),
                image_b_source.clone(),
                gsps_source,
            ]],
            open_group: 0,
        }))
        .expect("grouped result should send");

        let ctx = egui::Context::default();
        let mut image_a = DicomImage::test_stub_with_mono_frames(None, 1);
        image_a.sop_instance_uid = Some(image_a_uid.to_string());
        let mut image_b = DicomImage::test_stub_with_mono_frames(None, 1);
        image_b.sop_instance_uid = Some(image_b_uid.to_string());

        let mut app = DicomViewerApp {
            dicomweb_receiver: Some(rx),
            dicomweb_active_group_expected: Some(2),
            dicomweb_active_group_paths: vec![(&image_a_source).into(), (&image_b_source).into()],
            mammo_group: vec![
                Some(MammoViewport {
                    path: (&image_a_source).into(),
                    image: image_a,
                    texture: test_texture(&ctx, "displayed-active-a"),
                    history_thumb: test_preview(),
                    label: "A".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
                Some(MammoViewport {
                    path: (&image_b_source).into(),
                    image: image_b,
                    texture: test_texture(&ctx, "displayed-active-b"),
                    history_thumb: test_preview(),
                    label: "B".to_string(),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    zoom: 1.0,
                    pan: egui::Vec2::ZERO,
                    frame_scroll_accum: 0.0,
                }),
            ],
            ..Default::default()
        };

        app.poll_dicomweb_download(&ctx);

        let displayed_viewport = app
            .loaded_mammo_viewports()
            .find(|viewport| viewport.path == (&image_b_source).into())
            .expect("displayed group should keep second viewport");
        assert!(
            displayed_viewport.image.gsps_overlay.is_some(),
            "open group should receive GSPS without needing history cycling"
        );
        assert!(app.has_available_overlay());

        let history_entry = app
            .history_entries
            .iter()
            .find(|entry| entry.id == expected_history_id)
            .expect("displayed group should be cached in history");
        let HistoryKind::Group(group) = &history_entry.kind else {
            panic!("expected grouped history entry");
        };
        let cached_viewport = group
            .viewports
            .iter()
            .find(|viewport| viewport.path == (&image_b_source).into())
            .expect("history group should keep second viewport");
        assert!(
            cached_viewport.image.gsps_overlay.is_some(),
            "history cache should preserve the backfilled GSPS overlay"
        );
    }

    #[test]
    fn poll_dicomweb_grouped_backfills_gsps_on_first_open_of_background_history_group() {
        let study_uid = "9.999.101.1";
        let active_series_uid = "9.999.101.2";
        let background_series_a_uid = "9.999.101.3";
        let background_series_b_uid = "9.999.101.4";
        let background_gsps_series_uid = "9.999.101.5";
        let active_image_uid = "9.999.101.10";
        let background_image_a_uid = "9.999.101.11";
        let background_image_b_uid = "9.999.101.12";
        let background_gsps_uid = "9.999.101.20";

        let active_source = test_memory_image_source(
            "active-single",
            study_uid,
            active_series_uid,
            active_image_uid,
        );
        let background_image_a_source = test_memory_image_source(
            "background-a",
            study_uid,
            background_series_a_uid,
            background_image_a_uid,
        );
        let background_image_b_source = test_memory_image_source(
            "background-b",
            study_uid,
            background_series_b_uid,
            background_image_b_uid,
        );
        let background_gsps_source = test_memory_gsps_source(
            "background-b-gsps",
            study_uid,
            background_gsps_series_uid,
            background_gsps_uid,
            background_image_b_uid,
        );

        let mut background_image_a = DicomImage::test_stub_with_mono_frames(None, 1);
        background_image_a.sop_instance_uid = Some(background_image_a_uid.to_string());
        let mut background_image_b = DicomImage::test_stub_with_mono_frames(None, 1);
        background_image_b.sop_instance_uid = Some(background_image_b_uid.to_string());

        let background_group_paths = vec![
            background_image_a_source.clone(),
            background_image_b_source.clone(),
        ];
        let background_history_id = history_id_from_paths(background_group_paths.as_slice());

        let (tx, rx) = mpsc::channel::<Result<DicomWebDownloadResult, String>>();
        tx.send(Ok(DicomWebDownloadResult::Grouped {
            groups: vec![
                vec![active_source.clone()],
                vec![
                    background_image_a_source.clone(),
                    background_image_b_source.clone(),
                    background_gsps_source,
                ],
            ],
            open_group: 0,
        }))
        .expect("grouped result should send");

        let ctx = egui::Context::default();
        let mut active_image = DicomImage::test_stub_with_mono_frames(None, 1);
        active_image.sop_instance_uid = Some(active_image_uid.to_string());

        let mut app = DicomViewerApp {
            dicomweb_receiver: Some(rx),
            dicomweb_active_group_expected: Some(1),
            dicomweb_active_group_paths: vec![(&active_source).into()],
            image: Some(active_image),
            current_single_path: Some((&active_source).into()),
            texture: Some(test_texture(&ctx, "active-single-history-open")),
            history_entries: vec![HistoryEntry {
                id: background_history_id.clone(),
                kind: HistoryKind::Group(HistoryGroupData {
                    viewports: vec![
                        HistoryGroupViewportData {
                            path: (&background_image_a_source).into(),
                            image: background_image_a,
                            texture: test_texture(&ctx, "background-history-a"),
                            history_thumb: test_preview(),
                            label: "A".to_string(),
                            window_center: 0.0,
                            window_width: 1.0,
                            current_frame: 0,
                        },
                        HistoryGroupViewportData {
                            path: (&background_image_b_source).into(),
                            image: background_image_b,
                            texture: test_texture(&ctx, "background-history-b"),
                            history_thumb: test_preview(),
                            label: "B".to_string(),
                            window_center: 0.0,
                            window_width: 1.0,
                            current_frame: 0,
                        },
                    ],
                    selected_index: 0,
                }),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.poll_dicomweb_download(&ctx);

        assert!(
            app.pending_gsps_overlays
                .contains_key(background_image_b_uid),
            "grouped download should retain GSPS from background groups"
        );

        app.open_history_entry(0, &ctx);

        let displayed_viewport = app
            .loaded_mammo_viewports()
            .find(|viewport| viewport.path == (&background_image_b_source).into())
            .expect("background group should open from history");
        assert!(
            displayed_viewport.image.gsps_overlay.is_some(),
            "background group should show GSPS on first open"
        );

        let history_entry = app
            .history_entries
            .iter()
            .find(|entry| entry.id == background_history_id)
            .expect("background history entry should remain available");
        let HistoryKind::Group(group) = &history_entry.kind else {
            panic!("expected grouped history entry");
        };
        let cached_viewport = group
            .viewports
            .iter()
            .find(|viewport| viewport.path == (&background_image_b_source).into())
            .expect("background history should keep second viewport");
        assert!(
            cached_viewport.image.gsps_overlay.is_some(),
            "background history cache should be repaired on first open"
        );
    }

    #[test]
    fn poll_dicomweb_grouped_backfills_parametric_map_for_displayed_open_group() {
        let study_uid = "9.999.104.1";
        let series_uid = "9.999.104.2";
        let pm_series_uid = "9.999.104.3";
        let image_uid = "9.999.104.10";
        let pm_uid = "9.999.104.20";

        let image_source =
            test_memory_image_source("active-image", study_uid, series_uid, image_uid);
        let pm_source = test_memory_parametric_map_source(
            "active-image-pm",
            study_uid,
            pm_series_uid,
            pm_uid,
            image_uid,
        );
        let expected_history_id = history_id_from_paths(std::slice::from_ref(&image_source));

        let (tx, rx) = mpsc::channel::<Result<DicomWebDownloadResult, String>>();
        tx.send(Ok(DicomWebDownloadResult::Grouped {
            groups: vec![vec![image_source.clone(), pm_source]],
            open_group: 0,
        }))
        .expect("grouped result should send");

        let ctx = egui::Context::default();
        let mut image = DicomImage::test_stub_with_mono_frames(None, 1);
        image.sop_instance_uid = Some(image_uid.to_string());
        let mut app = DicomViewerApp {
            dicomweb_receiver: Some(rx),
            dicomweb_active_group_expected: Some(1),
            dicomweb_active_group_paths: vec![(&image_source).into()],
            image: Some(image),
            current_single_path: Some((&image_source).into()),
            texture: Some(test_texture(&ctx, "displayed-active-pm")),
            history_entries: vec![HistoryEntry {
                id: expected_history_id.clone(),
                kind: HistoryKind::Single(Box::new(HistorySingleData {
                    path: (&image_source).into(),
                    image: DicomImage::test_stub_with_mono_frames(None, 1),
                    texture: test_texture(&ctx, "displayed-active-pm-history"),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    cine_fps: DEFAULT_CINE_FPS,
                })),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.poll_dicomweb_download(&ctx);

        assert!(
            app.image
                .as_ref()
                .and_then(|image| image.pm_overlay.as_ref())
                .is_some(),
            "open group should receive Parametric Map overlays without needing history cycling"
        );
        assert!(app.has_available_overlay());

        let history_entry = app
            .history_entries
            .iter()
            .find(|entry| entry.id == expected_history_id)
            .expect("displayed image should be cached in history");
        let HistoryKind::Single(single) = &history_entry.kind else {
            panic!("expected single history entry");
        };
        assert!(
            single.image.pm_overlay.is_some(),
            "history cache should preserve the backfilled Parametric Map overlay"
        );
    }

    #[test]
    fn poll_dicomweb_grouped_preloads_active_single_when_viewing_other_study() {
        let (tx, rx) = mpsc::channel::<Result<DicomWebDownloadResult, String>>();
        tx.send(Ok(DicomWebDownloadResult::Grouped {
            groups: vec![vec![test_source("active-single.dcm")]],
            open_group: 0,
        }))
        .expect("grouped result should send");

        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            dicomweb_receiver: Some(rx),
            dicomweb_active_group_expected: Some(1),
            dicomweb_active_group_paths: vec![test_meta("active-single.dcm")],
            image: Some(DicomImage::test_stub(None)),
            current_single_path: Some(test_meta("history-open.dcm")),
            texture: Some(test_texture(&ctx, "history-open-single")),
            ..Default::default()
        };

        app.poll_dicomweb_download(&ctx);

        assert_eq!(app.current_single_path, Some(test_meta("history-open.dcm")));
        assert!(app.history_preload_receiver.is_some());
    }

    #[test]
    fn close_current_group_removes_active_entry_and_opens_next_history_item() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            image: Some(DicomImage::test_stub(None)),
            current_single_path: Some(test_meta("current.dcm")),
            texture: Some(test_texture(&ctx, "active-current")),
            history_entries: vec![
                single_history_entry(&ctx, "current.dcm", "history-current"),
                single_history_entry(&ctx, "next.dcm", "history-next"),
            ],
            ..Default::default()
        };

        app.close_current_group(&ctx);

        assert_eq!(app.current_single_path, Some(test_meta("next.dcm")));
        assert_eq!(app.history_entries.len(), 1);
        assert_eq!(
            app.history_entries[0].id,
            history_id_from_paths(&[PathBuf::from("next.dcm")])
        );
    }

    #[test]
    fn close_current_group_without_history_clears_viewer_state() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            image: Some(DicomImage::test_stub(None)),
            current_single_path: Some(test_meta("lonely.dcm")),
            texture: Some(test_texture(&ctx, "active-lonely")),
            ..Default::default()
        };

        app.close_current_group(&ctx);

        assert!(app.image.is_none());
        assert!(app.current_single_path.is_none());
        assert!(app.texture.is_none());
        assert!(!app.has_open_study());
    }

    #[test]
    fn pending_history_open_uses_entry_id_across_history_reordering() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            image: Some(DicomImage::test_stub(None)),
            current_single_path: Some(test_meta("current.dcm")),
            texture: Some(test_texture(&ctx, "active-current")),
            history_entries: vec![
                single_history_entry(&ctx, "current.dcm", "history-current"),
                single_history_entry(&ctx, "target.dcm", "history-target"),
            ],
            ..Default::default()
        };

        app.queue_history_open(1);
        app.process_pending_history_open(&ctx);

        app.history_entries.insert(
            0,
            single_history_entry(&ctx, "new-front.dcm", "history-new-front"),
        );

        app.process_pending_history_open(&ctx);

        assert_eq!(app.current_single_path, Some(test_meta("target.dcm")));
    }

    #[test]
    fn handle_close_group_shortcut_requests_window_close_when_viewer_is_empty() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp::default();

        assert!(app.handle_close_group_shortcut(&ctx));
    }

    #[test]
    fn poll_dicomweb_grouped_keeps_load_error_until_active_group_is_ready() {
        let (tx, rx) = mpsc::channel::<Result<DicomWebDownloadResult, String>>();
        tx.send(Ok(DicomWebDownloadResult::Grouped {
            groups: vec![vec![test_source("group-a.dcm"), test_source("group-b.dcm")]],
            open_group: 0,
        }))
        .expect("grouped result should send");

        let mut app = DicomViewerApp {
            dicomweb_receiver: Some(rx),
            dicomweb_active_group_paths: vec![test_meta("group-a.dcm")],
            load_error_message: Some(
                "Streaming multi-view load channel was not available.".to_string(),
            ),
            ..Default::default()
        };

        let ctx = egui::Context::default();
        app.poll_dicomweb_download(&ctx);

        assert_eq!(
            app.load_error_message.as_deref(),
            Some("Streaming multi-view load channel was not available.")
        );
    }

    #[test]
    fn poll_dicomweb_grouped_defers_stream_teardown_until_mammo_worker_finishes() {
        let (tx, rx) = mpsc::channel::<Result<DicomWebDownloadResult, String>>();
        tx.send(Ok(DicomWebDownloadResult::Grouped {
            groups: vec![vec![test_source("group-a.dcm"), test_source("group-b.dcm")]],
            open_group: 0,
        }))
        .expect("grouped result should send");

        let (mammo_tx, mammo_rx) = mpsc::channel::<Result<PendingLoad, String>>();
        let mut app = DicomViewerApp {
            dicomweb_receiver: Some(rx),
            dicomweb_active_group_expected: Some(2),
            dicomweb_active_group_paths: vec![test_meta("group-a.dcm"), test_meta("group-b.dcm")],
            mammo_load_receiver: Some(mammo_rx),
            mammo_load_sender: Some(mammo_tx),
            ..Default::default()
        };

        let ctx = egui::Context::default();
        app.poll_dicomweb_download(&ctx);

        assert_eq!(app.dicomweb_active_group_expected, Some(2));
        assert_eq!(
            app.dicomweb_active_group_paths,
            vec![test_meta("group-a.dcm"), test_meta("group-b.dcm")]
        );
        assert!(app.mammo_load_receiver.is_some());
        assert!(app.mammo_load_sender.is_some());
    }

    #[test]
    fn start_dicomweb_download_clears_inflight_single_load() {
        let (_tx, rx) = mpsc::channel::<Result<PendingSingleLoad, String>>();
        let mut app = DicomViewerApp {
            single_load_receiver: Some(rx),
            ..Default::default()
        };

        app.start_dicomweb_download(DicomWebLaunchRequest {
            base_url: String::new(),
            study_uid: String::new(),
            series_uid: None,
            instance_uid: Some("1.2.3".to_string()),
            username: None,
            password: None,
        });

        assert!(app.single_load_receiver.is_none());
        assert!(app.dicomweb_receiver.is_some());
    }

    #[test]
    fn start_dicomweb_group_download_clears_inflight_single_load() {
        let (_tx, rx) = mpsc::channel::<Result<PendingSingleLoad, String>>();
        let mut app = DicomViewerApp {
            single_load_receiver: Some(rx),
            ..Default::default()
        };

        app.start_dicomweb_group_download(DicomWebGroupedLaunchRequest {
            base_url: String::new(),
            study_uid: String::new(),
            groups: Vec::new(),
            open_group: 0,
            username: None,
            password: None,
        });

        assert!(app.single_load_receiver.is_none());
        assert!(app.dicomweb_receiver.is_some());
    }

    #[test]
    fn poll_single_load_sets_user_visible_error_on_failure() {
        let (tx, rx) = mpsc::channel::<Result<PendingSingleLoad, String>>();
        tx.send(Err(
            "Error opening selected DICOM: decode failed".to_string()
        ))
        .expect("failure should send");

        let mut app = DicomViewerApp {
            single_load_receiver: Some(rx),
            ..Default::default()
        };

        let ctx = egui::Context::default();
        app.poll_single_load(&ctx);

        assert_eq!(
            app.load_error_message.as_deref(),
            Some("Failed to load selected item.")
        );
    }

    #[test]
    fn poll_single_load_clears_user_visible_error_on_success() {
        let (tx, rx) = mpsc::channel::<Result<PendingSingleLoad, String>>();
        tx.send(Ok(PendingSingleLoad::Image(Box::new(test_pending_load(
            "selected.dcm",
            DicomImage::test_stub(None),
        )))))
        .expect("success should send");

        let mut app = DicomViewerApp {
            single_load_receiver: Some(rx),
            load_error_message: Some("Previous load failed.".to_string()),
            ..Default::default()
        };

        let ctx = egui::Context::default();
        app.poll_single_load(&ctx);

        assert!(app.load_error_message.is_none());
        assert!(app.texture.is_some());
    }

    #[test]
    fn pending_load_uses_first_renderable_frame() {
        let image = DicomImage::test_stub_with_lazy_mono_cache(&[(1, 7)]);

        let pending = DicomViewerApp::pending_load(test_source("lazy-frame.dcm"), image)
            .expect("second frame should provide a preview");

        assert_eq!(pending.initial_frame, 1);
    }

    #[test]
    fn poll_single_load_uses_pending_initial_frame() {
        let (tx, rx) = mpsc::channel::<Result<PendingSingleLoad, String>>();
        let mut pending = test_pending_load(
            "selected-frame.dcm",
            DicomImage::test_stub_with_mono_frames(None, 3),
        );
        pending.initial_frame = 2;
        tx.send(Ok(PendingSingleLoad::Image(Box::new(pending))))
            .expect("success should send");

        let mut app = DicomViewerApp {
            single_load_receiver: Some(rx),
            ..Default::default()
        };

        let ctx = egui::Context::default();
        app.poll_single_load(&ctx);

        assert_eq!(app.current_frame, 2);
    }

    #[test]
    fn poll_mammo_group_load_drains_all_available_images_in_one_repaint() {
        let (tx, rx) = mpsc::channel::<Result<PendingLoad, String>>();
        for path in ["one.dcm", "two.dcm", "three.dcm"] {
            tx.send(Ok(test_pending_load(
                path,
                DicomImage::test_stub_with_mono_frames(None, 1),
            )))
            .expect("pending mammo image should send");
        }
        drop(tx);

        let mut app = DicomViewerApp {
            mammo_group: vec![None, None, None],
            mammo_load_receiver: Some(rx),
            ..Default::default()
        };

        let ctx = egui::Context::default();
        app.poll_mammo_group_load(&ctx);

        assert!(app.mammo_load_receiver.is_none());
        assert_eq!(app.loaded_mammo_count(), 3);
        assert!(app.mammo_group_complete());
        assert!(app.load_error_message.is_none());
    }

    #[test]
    fn poll_mammo_group_load_uses_pending_initial_frame() {
        let (tx, rx) = mpsc::channel::<Result<PendingLoad, String>>();
        let mut pending = test_pending_load(
            "initial-frame.dcm",
            DicomImage::test_stub_with_mono_frames(None, 3),
        );
        pending.initial_frame = 2;
        tx.send(Ok(pending))
            .expect("pending mammo image should send");
        drop(tx);

        let mut app = DicomViewerApp {
            mammo_group: vec![None, None],
            mammo_load_receiver: Some(rx),
            ..Default::default()
        };

        let ctx = egui::Context::default();
        app.poll_mammo_group_load(&ctx);

        let loaded = app
            .mammo_group
            .iter()
            .filter_map(Option::as_ref)
            .next()
            .expect("one viewport should load");
        assert_eq!(loaded.current_frame, 2);
    }

    #[test]
    fn poll_mammo_group_load_keeps_error_when_batch_contains_failure() {
        let (tx, rx) = mpsc::channel::<Result<PendingLoad, String>>();
        tx.send(Ok(test_pending_load(
            "one.dcm",
            DicomImage::test_stub_with_mono_frames(None, 1),
        )))
        .expect("pending mammo image should send");
        tx.send(Err("decode failed".to_string()))
            .expect("pending mammo failure should send");
        drop(tx);

        let mut app = DicomViewerApp {
            mammo_group: vec![None, None],
            mammo_load_receiver: Some(rx),
            ..Default::default()
        };

        let ctx = egui::Context::default();
        app.poll_mammo_group_load(&ctx);

        assert!(app.mammo_load_receiver.is_none());
        assert!(app.mammo_load_sender.is_none());
        assert!(app.mammo_group.is_empty());
        assert_eq!(app.loaded_mammo_count(), 0);
        assert_eq!(
            app.load_error_message.as_deref(),
            Some("Failed to load multi-view DICOM group.")
        );
    }

    #[test]
    fn poll_single_load_can_activate_structured_report() {
        let (tx, rx) = mpsc::channel::<Result<PendingSingleLoad, String>>();
        tx.send(Ok(PendingSingleLoad::StructuredReport {
            path: test_source("report.dcm"),
            report: Box::new(StructuredReportDocument::test_stub()),
        }))
        .expect("report should send");

        let mut app = DicomViewerApp {
            single_load_receiver: Some(rx),
            load_error_message: Some("Previous load failed.".to_string()),
            ..Default::default()
        };

        let ctx = egui::Context::default();
        app.poll_single_load(&ctx);

        assert!(app.load_error_message.is_none());
        assert!(app.image.is_none());
        assert!(app.texture.is_none());
        assert_eq!(app.current_single_path, Some(test_meta("report.dcm")));
        assert_eq!(
            app.report.as_ref().map(|report| report.title.as_str()),
            Some("Structured Report")
        );
        assert_eq!(app.history_entries.len(), 1);
        assert_eq!(
            app.history_entries[0].id,
            history_id_from_paths(&[PathBuf::from("report.dcm")])
        );
    }

    #[test]
    fn apply_loaded_structured_report_clears_active_group_view() {
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            mammo_group: vec![None, None],
            ..Default::default()
        };

        app.apply_loaded_structured_report(
            test_source("report.dcm"),
            StructuredReportDocument::test_stub(),
            &ctx,
        );

        assert!(app.mammo_group.is_empty());
        assert_eq!(app.current_single_path, Some(test_meta("report.dcm")));
        assert_eq!(
            app.report.as_ref().map(|report| report.title.as_str()),
            Some("Structured Report")
        );
    }

    #[test]
    fn apply_loaded_structured_report_preserves_pending_sr_overlays_for_history_reopen() {
        let ctx = egui::Context::default();
        let mut cached_image = DicomImage::test_stub_with_mono_frames(None, 1);
        cached_image.sop_instance_uid = Some("1.2.3".to_string());
        let sr_overlay = test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 6.0,
                y: 7.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: None,
            rendering_intent: SrRenderingIntent::PresentationRequired,
            cad_operating_point: Some(1.0),
        }]);
        let image_path = test_meta("cached-image.dcm");
        let mut app = DicomViewerApp {
            pending_sr_overlays: HashMap::from([("1.2.3".to_string(), sr_overlay)]),
            history_entries: vec![HistoryEntry {
                id: history_id_from_paths(std::slice::from_ref(&image_path)),
                kind: HistoryKind::Single(Box::new(HistorySingleData {
                    path: image_path.clone(),
                    image: cached_image,
                    texture: test_texture(&ctx, "report-preserves-pending-sr-image"),
                    window_center: 0.0,
                    window_width: 1.0,
                    current_frame: 0,
                    cine_fps: DEFAULT_CINE_FPS,
                })),
                thumbs: Vec::new(),
            }],
            ..Default::default()
        };

        app.apply_loaded_structured_report(
            test_source("report.dcm"),
            StructuredReportDocument::test_stub(),
            &ctx,
        );

        assert!(app.pending_sr_overlays.contains_key("1.2.3"));
        assert_eq!(app.history_entries.len(), 2);

        app.open_history_entry(1, &ctx);

        assert_eq!(app.current_single_path, Some(image_path));
        assert!(
            app.image
                .as_ref()
                .and_then(|image| image.sr_overlay.as_ref())
                .is_some(),
            "reopening a cached image after report-only open should reattach preserved SR overlays"
        );
    }

    #[test]
    fn load_selected_paths_with_invalid_count_sets_user_visible_error() {
        let mut app = DicomViewerApp::default();
        let ctx = egui::Context::default();
        let paths = (0..5)
            .map(|index| PathBuf::from(format!("invalid-{index}.dcm")))
            .collect::<Vec<_>>();
        let expected = DicomViewerApp::format_select_paths_count_error(5);

        let result = app.load_selected_paths(paths, &ctx);

        assert!(result.is_err());
        assert_eq!(app.load_error_message.as_deref(), Some(expected.as_str()));
    }

    #[test]
    fn is_supported_prepared_group_allows_sr_only_multi_report_groups() {
        let prepared = PreparedLoadPaths {
            structured_report_paths: vec![test_source("report-a.dcm"), test_source("report-b.dcm")],
            ..Default::default()
        };

        assert!(DicomViewerApp::is_supported_prepared_group(&prepared));
    }

    #[test]
    fn is_supported_prepared_group_allows_parametric_map_only_groups() {
        let prepared = PreparedLoadPaths {
            parametric_map_paths: vec![test_source("heatmap.dcm")],
            ..Default::default()
        };

        assert!(DicomViewerApp::is_supported_prepared_group(&prepared));
    }

    #[test]
    fn apply_prepared_load_paths_with_other_only_sets_user_visible_error() {
        let mut app = DicomViewerApp::default();
        let ctx = egui::Context::default();

        let result = app.apply_prepared_load_paths(
            PreparedLoadPaths {
                other_files_found: 1,
                ..Default::default()
            },
            &ctx,
        );

        assert!(result.is_err());
        assert_eq!(
            app.load_error_message.as_deref(),
            Some("Selected DICOM objects are not displayable images, parametric maps, or structured reports.")
        );
    }

    #[test]
    fn apply_prepared_load_paths_rejection_preserves_overlay_state() {
        let (_tx, rx) = mpsc::channel::<Result<HistoryPreloadResult, String>>();
        let ctx = egui::Context::default();
        let existing_gsps = GspsOverlay::from_graphics(vec![GspsGraphic::Point {
            x: 1.0,
            y: 2.0,
            units: GspsUnits::Pixel,
        }]);
        let existing_sr = test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 3.0,
                y: 4.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: None,
            rendering_intent: SrRenderingIntent::PresentationRequired,
            cad_operating_point: Some(1.0),
        }]);
        let mut app = DicomViewerApp {
            history_preload_receiver: Some(rx),
            history_preload_queue: VecDeque::from([HistoryPreloadJob::StructuredReport(
                test_source("queued-report.dcm"),
            )]),
            pending_gsps_overlays: HashMap::from([("1.2.3".to_string(), existing_gsps)]),
            authoritative_gsps_overlay_keys: HashSet::from(["1.2.3".to_string()]),
            pending_sr_overlays: HashMap::from([("4.5.6".to_string(), existing_sr)]),
            authoritative_sr_overlay_keys: HashSet::from(["4.5.6".to_string()]),
            overlay_visible: true,
            ..Default::default()
        };

        let result = app.apply_prepared_load_paths(
            PreparedLoadPaths {
                other_files_found: 1,
                ..Default::default()
            },
            &ctx,
        );

        assert!(result.is_err());
        assert!(app.history_preload_receiver.is_some());
        assert_eq!(app.history_preload_queue.len(), 1);
        assert!(app.overlay_visible);
        assert!(app.pending_gsps_overlays.contains_key("1.2.3"));
        assert!(app.authoritative_gsps_overlay_keys.contains("1.2.3"));
        assert!(app.pending_sr_overlays.contains_key("4.5.6"));
        assert!(app.authoritative_sr_overlay_keys.contains("4.5.6"));
    }

    #[test]
    fn apply_prepared_load_paths_preserves_history_preload_for_streamed_single_image() {
        let (_tx, rx) = mpsc::channel::<Result<HistoryPreloadResult, String>>();
        let ctx = egui::Context::default();
        let existing_gsps = GspsOverlay::from_graphics(vec![GspsGraphic::Point {
            x: 1.0,
            y: 2.0,
            units: GspsUnits::Pixel,
        }]);
        let existing_sr = test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 3.0,
                y: 4.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: None,
            rendering_intent: SrRenderingIntent::PresentationRequired,
            cad_operating_point: Some(1.0),
        }]);
        let prepared_gsps = GspsOverlay::from_graphics(vec![GspsGraphic::Polyline {
            points: vec![(0.0, 0.0), (1.0, 1.0)],
            units: GspsUnits::Display,
            closed: false,
        }]);
        let prepared_sr = test_sr_overlay_with_graphics(vec![SrOverlayGraphic {
            graphic: GspsGraphic::Point {
                x: 5.0,
                y: 6.0,
                units: GspsUnits::Pixel,
            },
            referenced_frames: Some(vec![1]),
            rendering_intent: SrRenderingIntent::PresentationRequired,
            cad_operating_point: Some(2.0),
        }]);
        let mut app = DicomViewerApp {
            dicomweb_active_group_expected: Some(1),
            dicomweb_active_group_paths: vec![test_meta("active-image.dcm")],
            history_preload_receiver: Some(rx),
            history_preload_queue: VecDeque::from([HistoryPreloadJob::StructuredReport(
                test_source("queued-report.dcm"),
            )]),
            pending_gsps_overlays: HashMap::from([("1.2.3".to_string(), existing_gsps)]),
            authoritative_gsps_overlay_keys: HashSet::from(["1.2.3".to_string()]),
            pending_sr_overlays: HashMap::from([("4.5.6".to_string(), existing_sr)]),
            authoritative_sr_overlay_keys: HashSet::from(["4.5.6".to_string()]),
            overlay_visible: true,
            ..Default::default()
        };

        let result = app.apply_prepared_load_paths(
            PreparedLoadPaths {
                image_paths: vec![test_source("active-image.dcm")],
                gsps_overlays: HashMap::from([("9.9.9".to_string(), prepared_gsps)]),
                sr_overlays: HashMap::from([("8.8.8".to_string(), prepared_sr)]),
                ..Default::default()
            },
            &ctx,
        );

        assert!(result.is_ok());
        assert!(app.history_preload_receiver.is_some());
        assert_eq!(app.history_preload_queue.len(), 1);
        assert!(app.overlay_visible);
        assert_eq!(app.pending_gsps_overlays.len(), 2);
        assert!(app.pending_gsps_overlays.contains_key("1.2.3"));
        assert!(app.pending_gsps_overlays.contains_key("9.9.9"));
        assert_eq!(app.pending_sr_overlays.len(), 2);
        assert!(app.pending_sr_overlays.contains_key("4.5.6"));
        assert!(app.pending_sr_overlays.contains_key("8.8.8"));
        assert_eq!(
            app.authoritative_gsps_overlay_keys,
            HashSet::from(["1.2.3".to_string()])
        );
        assert_eq!(
            app.authoritative_sr_overlay_keys,
            HashSet::from(["4.5.6".to_string()])
        );
    }

    #[test]
    fn apply_prepared_load_paths_single_stages_history_entries_after_overlay_reset() {
        let (_tx, rx) = mpsc::channel::<Result<HistoryPreloadResult, String>>();
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            history_preload_receiver: Some(rx),
            history_preload_queue: VecDeque::from([HistoryPreloadJob::StructuredReport(
                test_source("stale-report.dcm"),
            )]),
            ..Default::default()
        };

        let result = app.apply_prepared_load_paths(
            PreparedLoadPaths {
                image_paths: vec![test_source("active-image.dcm")],
                structured_report_paths: vec![test_source("fresh-report.dcm")],
                parametric_map_paths: vec![test_source("fresh-heatmap.dcm")],
                ..Default::default()
            },
            &ctx,
        );

        assert!(result.is_ok());
        assert!(app.history_preload_receiver.is_some());
        assert_eq!(app.history_preload_queue.len(), 1);
    }

    #[test]
    fn apply_prepared_load_paths_group_stages_history_entries_after_overlay_reset() {
        let (_tx, rx) = mpsc::channel::<Result<HistoryPreloadResult, String>>();
        let ctx = egui::Context::default();
        let mut app = DicomViewerApp {
            history_preload_receiver: Some(rx),
            history_preload_queue: VecDeque::from([HistoryPreloadJob::StructuredReport(
                test_source("stale-report.dcm"),
            )]),
            ..Default::default()
        };

        let result = app.apply_prepared_load_paths(
            PreparedLoadPaths {
                image_paths: vec![test_source("group-a.dcm"), test_source("group-b.dcm")],
                structured_report_paths: vec![test_source("fresh-report.dcm")],
                parametric_map_paths: vec![test_source("fresh-heatmap.dcm")],
                ..Default::default()
            },
            &ctx,
        );

        assert!(result.is_ok());
        assert!(app.history_preload_receiver.is_some());
        assert_eq!(app.history_preload_queue.len(), 1);
    }

    #[test]
    fn poll_dicomweb_single_preserves_error_on_sync_rejection() {
        let (tx, rx) = mpsc::channel::<Result<DicomWebDownloadResult, String>>();
        tx.send(Ok(DicomWebDownloadResult::Single(
            (0..5)
                .map(|index| DicomSource::from(PathBuf::from(format!("invalid-{index}.dcm"))))
                .collect::<Vec<_>>(),
        )))
        .expect("single result should send");

        let mut app = DicomViewerApp {
            dicomweb_receiver: Some(rx),
            dicomweb_active_group_expected: Some(3),
            dicomweb_active_group_paths: vec![test_meta("active-a.dcm")],
            dicomweb_active_pending_paths: VecDeque::from(vec![test_source("pending.dcm")]),
            history_pushed_for_active_group: true,
            load_error_message: Some("Previous load failed.".to_string()),
            ..Default::default()
        };
        let expected = DicomViewerApp::format_select_paths_count_error(5);

        let ctx = egui::Context::default();
        app.poll_dicomweb_download(&ctx);

        assert_eq!(app.load_error_message.as_deref(), Some(expected.as_str()));
        assert_eq!(app.dicomweb_active_group_expected, Some(3));
        assert_eq!(
            app.dicomweb_active_group_paths,
            vec![test_meta("active-a.dcm")]
        );
        assert_eq!(
            app.dicomweb_active_pending_paths,
            VecDeque::from(vec![test_source("pending.dcm")])
        );
        assert!(app.history_pushed_for_active_group);
    }
}
