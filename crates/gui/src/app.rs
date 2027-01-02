//! Minimal desktop GUI for `PotatoDB` styled after the rendered mockups.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use egui::text::{CCursor, CCursorRange};
use egui::{
    Align, CentralPanel, Color32, CornerRadius, FontId, Frame, Id, Key, Layout, Margin, Modifiers,
    Panel, RichText, ScrollArea, Sense, Shadow, Stroke, TextEdit, ViewportCommand, pos2, vec2,
};
use egui_extras::{Column, TableBuilder};

use crate::completion::{
    Completion, build_candidates, build_qualified_candidates, byte_to_char_index,
    char_to_byte_index, missing_schemas_for_sql, qualified_word_before_cursor,
};
use crate::connection::{ConnectionConfig, ConnectionMode};
use crate::error::Error;
use crate::explain::{PlanNode, is_explain_results, parse_explain_results};
use crate::export::{
    ExportFormat, format_row_csv, format_row_json, format_row_sql, replace_extension, write_export,
};
use crate::fonts::install_fonts;
use crate::history::{History, HistoryStep};
use crate::recent::{RecentDatabases, display_name, display_subtitle};
use crate::results::{CellKind, QueryResults, SortDirection};
use crate::saved_queries::SavedQueries;
use crate::settings::{
    LayoutOrder, MAX_FONT_SIZE, MAX_PREVIEW_LIMIT, MIN_FONT_SIZE, MIN_PREVIEW_LIMIT, SettingsStore,
};
use crate::sql::{
    format_sql, highlight_sql_job, should_execute_on_enter, sql_to_execute, strip_sql_comments,
    toggle_line_comments,
};
use crate::tabs::QueryTabs;
use crate::theme::{Palette, ThemeChoice, apply_palette};
use crate::worker::{
    CatalogObjects, DbCommand, DbEvent, DbHandle, QueryMetricsSnapshot, TableStats,
};

const TOAST_DURATION: Duration = Duration::from_secs(3);
const SIDEBAR_HIDE_WIDTH: f32 = 540.0;
const SIDEBAR_DEFAULT_WIDTH: f32 = 220.0;
const MAX_COMPLETION_ITEMS: usize = 8;
const QUERY_EDITOR_ID: &str = "potatodb_sql_input";
const EXPORT_PATH_ID: &str = "potatodb_export_path";
const TABLE_FILTER_ID: &str = "potatodb_table_filter";
const RESULTS_FILTER_ID: &str = "potatodb_results_filter";
const MAC_TRAFFIC_LIGHT_PAD: f32 = 74.0;
const ROW_HEIGHT: f32 = 32.0;
const HEADER_HEIGHT: f32 = 30.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Focus {
    Sidebar,
    Results,
    Query,
}

impl Focus {
    const fn next(self) -> Self {
        match self {
            Self::Sidebar => Self::Results,
            Self::Results => Self::Query,
            Self::Query => Self::Sidebar,
        }
    }

    const fn prev(self) -> Self {
        match self {
            Self::Sidebar => Self::Query,
            Self::Results => Self::Sidebar,
            Self::Query => Self::Results,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModalKind {
    None,
    Help,
    Export,
    OpenDb,
    Settings,
    RowInspector,
    History,
    ConfirmDrop,
    Metrics,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum HistoryTab {
    #[default]
    History,
    Saved,
    EngineLog,
}

impl HistoryTab {
    const ALL: [Self; 3] = [Self::History, Self::Saved, Self::EngineLog];

    const fn label(self) -> &'static str {
        match self {
            Self::History => "History",
            Self::Saved => "Saved",
            Self::EngineLog => "Engine Log",
        }
    }
}

#[derive(Default)]
struct PendingUi {
    cursor_char: Option<usize>,
    focus_query: bool,
    focus_filter: bool,
    scroll_to_selected_row: bool,
}

struct Toast {
    message: String,
    is_error: bool,
    expires: Instant,
}

struct OpenDbDialog {
    mode: ConnectionMode,
    local_path: String,
    s3_url: String,
    s3_endpoint: String,
    s3_region: String,
    s3_allow_http: bool,
    wal_dir: String,
    error: Option<String>,
    connecting: bool,
}

impl OpenDbDialog {
    fn from_config(cfg: &ConnectionConfig) -> Self {
        let mode = ConnectionMode::infer(&cfg.data_dir);
        let (local_path, s3_url) = match mode {
            ConnectionMode::S3 => ("./potatodb_data".to_string(), cfg.data_dir.clone()),
            ConnectionMode::Local | ConnectionMode::InMemory => {
                (cfg.data_dir.clone(), "s3://my-bucket/potatodb".to_string())
            }
        };
        Self {
            mode,
            local_path,
            s3_url,
            s3_endpoint: cfg.s3_endpoint.clone().unwrap_or_default(),
            s3_region: cfg.s3_region.clone(),
            s3_allow_http: cfg.s3_allow_http,
            wal_dir: cfg.wal_dir.clone().unwrap_or_default(),
            error: None,
            connecting: false,
        }
    }

    fn build_config(&self) -> Result<ConnectionConfig, String> {
        match self.mode {
            ConnectionMode::Local => {
                let path = self.local_path.trim();
                if path.is_empty() {
                    return Err("Please enter a local directory path.".to_string());
                }
                Ok(ConnectionConfig {
                    data_dir: path.to_string(),
                    ..ConnectionConfig::default()
                })
            }
            ConnectionMode::InMemory => Ok(ConnectionConfig {
                data_dir: ":memory:".to_string(),
                ..ConnectionConfig::default()
            }),
            ConnectionMode::S3 => {
                let url = self.s3_url.trim();
                if !url.starts_with("s3://") {
                    return Err("S3 URL must start with s3://".to_string());
                }
                Ok(ConnectionConfig {
                    data_dir: url.to_string(),
                    s3_endpoint: non_empty_opt(&self.s3_endpoint),
                    s3_region: if self.s3_region.trim().is_empty() {
                        "us-east-1".to_string()
                    } else {
                        self.s3_region.trim().to_string()
                    },
                    s3_allow_http: self.s3_allow_http,
                    wal_dir: non_empty_opt(&self.wal_dir),
                })
            }
        }
    }
}

fn non_empty_opt(s: &str) -> Option<String> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

/// Interactive desktop GUI state for `PotatoDB`.
pub struct PotatoApp {
    worker: DbHandle,
    focus: Focus,
    settings: SettingsStore,
    table_filter: String,
    tabs: QueryTabs,
    pending: PendingUi,
    history: History,
    saved_queries: SavedQueries,
    engine_query_log: Vec<potatodb_engine::QueryLogEntry>,
    history_tab: HistoryTab,
    history_search: String,
    save_query_name: String,
    recent: RecentDatabases,
    busy: bool,
    tables: Vec<String>,
    objects: CatalogObjects,
    drop_target: Option<String>,
    selected_table: usize,
    schema_cache: HashMap<String, Vec<(String, String)>>,
    stats_cache: HashMap<String, TableStats>,
    metrics_history: Vec<QueryMetricsSnapshot>,
    show_explain_tree: bool,
    data_url: String,
    palette: Palette,
    modal: ModalKind,
    toast: Option<Toast>,
    export_path: String,
    export_format: ExportFormat,
    preview_limit_draft: String,
    open_dialog: OpenDbDialog,
    completion: Option<Completion>,
    query_rect: egui::Rect,
}

impl PotatoApp {
    /// Creates the GUI application, loads persistent settings, and opens the initial database.
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        connection_override: Option<ConnectionConfig>,
        theme_override: Option<ThemeChoice>,
    ) -> Result<Self, Error> {
        let mut settings = SettingsStore::load_default();
        let recent = RecentDatabases::load_default();

        if let Some(theme) = theme_override {
            settings.get_mut().theme = theme;
        }
        let active_theme = settings.get().theme;
        let palette = Palette::from_choice(active_theme);
        install_fonts(&cc.egui_ctx);
        apply_palette(&cc.egui_ctx, palette);

        let initial_config = connection_override.unwrap_or_else(|| {
            if settings.get().reopen_last_database
                && let Some(last) = recent.entries().first()
            {
                ConnectionConfig {
                    data_dir: last.clone(),
                    ..ConnectionConfig::default()
                }
            } else {
                ConnectionConfig::default()
            }
        });

        let preview_limit = settings.get().preview_limit;
        let default_export_format = settings.get().default_export_format;
        let export_path = replace_extension("results.csv", default_export_format);
        let preview_limit_draft = preview_limit.to_string();

        let worker = DbHandle::spawn(cc.egui_ctx.clone())?;
        worker.send(DbCommand::SetTiming(settings.get().show_timing));
        let data_url = initial_config.data_dir.clone();
        let open_dialog = OpenDbDialog::from_config(&initial_config);
        worker.send(DbCommand::Open {
            config: initial_config,
            preview_limit,
        });

        let mut tabs = QueryTabs::new();
        tabs.active_mut().status = "Opening database…".to_string();

        Ok(Self {
            worker,
            focus: Focus::Query,
            settings,
            table_filter: String::new(),
            tabs,
            pending: PendingUi {
                focus_query: true,
                ..PendingUi::default()
            },
            history: History::load_default(),
            saved_queries: SavedQueries::load_default(),
            engine_query_log: Vec::new(),
            history_tab: HistoryTab::History,
            history_search: String::new(),
            save_query_name: String::new(),
            recent,
            busy: true,
            tables: Vec::new(),
            objects: CatalogObjects::default(),
            drop_target: None,
            selected_table: 0,
            schema_cache: HashMap::new(),
            stats_cache: HashMap::new(),
            metrics_history: Vec::new(),
            show_explain_tree: true,
            data_url,
            palette,
            modal: ModalKind::None,
            toast: None,
            export_path,
            export_format: default_export_format,
            preview_limit_draft,
            open_dialog,
            completion: None,
            query_rect: egui::Rect::NOTHING,
        })
    }

    fn set_toast(&mut self, message: String, is_error: bool) {
        self.toast = Some(Toast {
            message,
            is_error,
            expires: Instant::now() + TOAST_DURATION,
        });
    }

    fn tick_toast(&mut self, ctx: &egui::Context) {
        if let Some(toast) = &self.toast {
            let now = Instant::now();
            if now >= toast.expires {
                self.toast = None;
            } else {
                ctx.request_repaint_after(toast.expires - now);
            }
        }
    }

    fn cycle_theme(&mut self, ctx: &egui::Context) {
        let next = self.settings.get().theme.next();
        self.apply_theme(ctx, next);
        self.settings.save();
    }

    fn apply_theme(&mut self, ctx: &egui::Context, theme: ThemeChoice) {
        self.settings.get_mut().theme = theme;
        self.palette = Palette::from_choice(theme);
        apply_palette(ctx, self.palette);
    }

    fn drain_worker_events(&mut self) {
        while let Some(event) = self.worker.try_recv() {
            match event {
                DbEvent::Opened {
                    data_url,
                    tables,
                    objects,
                } => self.handle_opened(&data_url, tables, objects),
                DbEvent::OpenFailed { data_url, error } => {
                    self.handle_open_failed(&data_url, error);
                }
                DbEvent::QueryFinished {
                    tab_id,
                    results,
                    status,
                    elapsed,
                    metrics,
                    toast,
                    tables,
                    objects,
                    clear_schema_cache,
                    preview_context,
                } => {
                    self.handle_query_finished(
                        tab_id,
                        *results,
                        status,
                        elapsed,
                        metrics,
                        toast,
                        tables,
                        objects,
                        clear_schema_cache,
                        preview_context,
                    );
                }
                DbEvent::SchemaLoaded {
                    table_name,
                    columns,
                    stats,
                } => {
                    self.stats_cache.insert(table_name.clone(), stats);
                    self.schema_cache.insert(table_name, columns);
                }
                DbEvent::RecentQueriesLoaded(entries) => {
                    self.engine_query_log = entries;
                }
            }
        }
    }

    fn handle_opened(&mut self, data_url: &str, tables: Vec<String>, objects: CatalogObjects) {
        let has_tables = !tables.is_empty();
        self.recent.record(data_url);
        data_url.clone_into(&mut self.data_url);
        self.tables = tables;
        self.objects = objects;
        self.selected_table = 0;
        self.schema_cache.clear();
        self.stats_cache.clear();
        self.tabs.clear_all_results();
        self.open_dialog.error = None;
        self.open_dialog.connecting = false;
        if self.modal == ModalKind::OpenDb {
            self.modal = ModalKind::None;
        }
        self.busy = has_tables;
        let active = self.tabs.active_mut();
        active.status = if has_tables {
            "Loading…".to_string()
        } else {
            "Connected".to_string()
        };
        active.elapsed.clear();
        self.set_toast(format!("Opened {}", display_name(data_url)), false);
    }

    fn handle_open_failed(&mut self, data_url: &str, error: String) {
        self.busy = false;
        self.open_dialog.connecting = false;
        let msg = if data_url.is_empty() {
            error
        } else {
            format!("Failed to open {data_url}: {error}")
        };
        self.open_dialog.error = Some(msg.clone());
        let active = self.tabs.active_mut();
        active.status = "Open failed".to_string();
        active.results = QueryResults::from_error(&msg);
        self.set_toast("Failed to open database".to_string(), true);
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors DbEvent::QueryFinished payload fields"
    )]
    fn handle_query_finished(
        &mut self,
        tab_id: Option<usize>,
        results: QueryResults,
        status: String,
        elapsed: String,
        metrics: QueryMetricsSnapshot,
        toast: Option<String>,
        tables: Option<Vec<String>>,
        objects: Option<CatalogObjects>,
        clear_schema_cache: bool,
        preview_context: Option<(String, usize, bool)>,
    ) {
        self.busy = false;
        if !metrics.sql.is_empty() {
            self.metrics_history.push(metrics);
            if self.metrics_history.len() > 20 {
                let drop_count = self.metrics_history.len() - 20;
                self.metrics_history.drain(0..drop_count);
            }
        }
        let is_active = tab_id.is_none() || tab_id == Some(self.tabs.active().id);
        let selected_row = (results.row_count() > 0).then_some(0);
        let target = if let Some(tab) = tab_id.and_then(|id| self.tabs.find_mut_by_id(id)) {
            tab
        } else {
            self.tabs.active_mut()
        };
        target.selected_row = selected_row;
        target.selected_col = selected_row.map(|_| 0);
        target.results_h_scroll = 0;
        target.results_filter.clear();
        if let Some((table_name, page, has_more)) = preview_context {
            target.preview_table = Some(table_name);
            target.preview_page = page;
            target.has_more_rows = has_more;
        } else {
            target.preview_table = None;
            target.preview_page = 0;
            target.has_more_rows = false;
        }
        target.results = results;
        target.status = status;
        target.elapsed = elapsed;
        if is_active {
            self.pending.scroll_to_selected_row = selected_row.is_some();
        }
        if let Some(msg) = toast {
            self.set_toast(msg, false);
        }
        if clear_schema_cache {
            self.schema_cache.clear();
            self.stats_cache.clear();
        }
        if let Some(new_objects) = objects {
            self.objects = new_objects;
        }
        if let Some(new_tables) = tables {
            self.tables = new_tables;
            if self.selected_table >= self.tables.len() {
                self.selected_table = self.tables.len().saturating_sub(1);
            }
            if clear_schema_cache && let Some(name) = self.tables.get(self.selected_table) {
                self.worker.send(DbCommand::LoadSchema(name.clone()));
            }
        }
    }

    fn open_config(&mut self, cfg: ConnectionConfig) {
        self.open_dialog.error = None;
        self.open_dialog.connecting = true;
        self.busy = true;
        self.tabs.active_mut().status = format!("Opening {}…", display_name(&cfg.data_dir));
        let preview_limit = self.settings.get().preview_limit;
        self.worker.send(DbCommand::Open {
            config: cfg,
            preview_limit,
        });
    }

    fn execute_current_input(&mut self) {
        let keep_sql = self.settings.get().keep_sql_after_run;
        let (target_sql, tab_id) = {
            let tab = self.tabs.active();
            let chosen = sql_to_execute(&tab.sql_input, tab.cursor_char, tab.selection_chars)
                .map(str::to_string);
            (chosen, tab.id)
        };
        let Some(raw) = target_sql else {
            return;
        };
        self.history.push(&raw);
        if !keep_sql {
            let tab = self.tabs.active_mut();
            tab.sql_input.clear();
            tab.cursor_char = 0;
            tab.selection_chars = None;
            self.pending.cursor_char = Some(0);
        }
        self.completion = None;

        let sql = strip_sql_comments(&raw);
        if !sql.is_empty() {
            self.dispatch_execute_for_tab(sql, tab_id);
        }
    }

    fn dispatch_execute(&mut self, sql: String) {
        let tab_id = self.tabs.active().id;
        self.dispatch_execute_for_tab(sql, tab_id);
    }

    fn dispatch_execute_for_tab(&mut self, sql: String, tab_id: usize) {
        self.busy = true;
        if let Some(tab) = self.tabs.find_mut_by_id(tab_id) {
            tab.status = "Running…".to_string();
        }
        self.worker.send(DbCommand::Execute {
            sql,
            tab_id: Some(tab_id),
        });
    }

    fn preview_selected_table(&mut self) {
        if let Some(name) = self.tables.get(self.selected_table).cloned() {
            self.preview_table_page(name, 0);
        }
    }

    fn preview_table_page(&mut self, name: String, page: usize) {
        self.busy = true;
        let tab_id = self.tabs.active().id;
        self.tabs.active_mut().status = "Loading…".to_string();
        let limit = self.settings.get().preview_limit;
        let offset = page.saturating_mul(limit);
        self.worker.send(DbCommand::PreviewTable {
            name,
            limit,
            offset,
            tab_id: Some(tab_id),
        });
    }

    fn describe_selected_table(&mut self) {
        if let Some(name) = self.tables.get(self.selected_table) {
            let escaped = name.replace('\'', "''");
            let sql = format!(
                "SELECT column_name, data_type, is_nullable \
                 FROM information_schema.columns \
                 WHERE table_name = '{escaped}'"
            );
            self.dispatch_execute(sql);
        }
    }

    fn open_export_modal(&mut self, format: Option<ExportFormat>) {
        if !self.tabs.active().results.has_tabular_data() {
            self.set_toast("No results to export".to_string(), false);
            return;
        }
        if let Some(fmt) = format {
            self.export_format = fmt;
            self.export_path = replace_extension(&self.export_path, fmt);
        }
        self.modal = ModalKind::Export;
    }

    fn open_history_modal(&mut self) {
        self.worker.send(DbCommand::LoadRecentQueries);
        self.save_query_name.clear();
        self.modal = ModalKind::History;
    }

    fn clear_results(&mut self) {
        self.tabs.active_mut().clear_results();
    }

    fn perform_export(&mut self) {
        let table = self
            .tabs
            .active()
            .results
            .title
            .as_deref()
            .or_else(|| self.tables.get(self.selected_table).map(String::as_str))
            .unwrap_or("table");
        let results = &self.tabs.active().results;
        let path = std::path::Path::new(&self.export_path);
        match write_export(results, self.export_format, table, path) {
            Ok(()) => self.set_toast(
                format!(
                    "Exported {} rows to {}",
                    results.row_count(),
                    self.export_path
                ),
                false,
            ),
            Err(err) => self.set_toast(format!("Export failed: {err}"), true),
        }
        self.modal = ModalKind::None;
    }

    fn trigger_tab_complete(&mut self) {
        if let Some(ref mut comp) = self.completion {
            if comp.candidates.is_empty() {
                self.completion = None;
                return;
            }
            comp.index = (comp.index + 1) % comp.candidates.len();
            let next = comp.candidates[comp.index].clone();
            let tab = self.tabs.active_mut();
            apply_completion_slice(&mut tab.sql_input, comp, &next);
            let new_char = byte_to_char_index(&tab.sql_input, comp.end_byte);
            tab.cursor_char = new_char;
            self.pending.cursor_char = Some(new_char);
            return;
        }

        let (qualifier, start_byte, prefix, end_byte, sql_snapshot) = {
            let tab = self.tabs.active();
            let (qual, start, pfx) = qualified_word_before_cursor(&tab.sql_input, tab.cursor_char);
            let end = char_to_byte_index(&tab.sql_input, tab.cursor_char);
            (qual, start, pfx, end, tab.sql_input.clone())
        };
        for missing in missing_schemas_for_sql(&sql_snapshot, &self.tables, &self.schema_cache) {
            self.worker.send(DbCommand::LoadSchema(missing));
        }
        let candidates = if let Some(qual) = qualifier {
            build_qualified_candidates(
                &qual,
                &prefix,
                &sql_snapshot,
                &self.tables,
                &self.schema_cache,
            )
        } else {
            if prefix.is_empty() {
                return;
            }
            build_candidates(&prefix, &self.tables, &self.schema_cache)
        };
        if candidates.is_empty() {
            return;
        }
        let first = candidates[0].clone();
        let mut comp = Completion {
            start_byte,
            end_byte,
            candidates,
            index: 0,
        };
        let tab = self.tabs.active_mut();
        apply_completion_slice(&mut tab.sql_input, &mut comp, &first);
        let new_char = byte_to_char_index(&tab.sql_input, comp.end_byte);
        tab.cursor_char = new_char;
        self.pending.cursor_char = Some(new_char);
        self.completion = Some(comp);
    }

    fn apply_completion_index(&mut self, idx: usize) {
        let Some(ref mut comp) = self.completion else {
            return;
        };
        if let Some(choice) = comp.candidates.get(idx).cloned() {
            comp.index = idx;
            let tab = self.tabs.active_mut();
            apply_completion_slice(&mut tab.sql_input, comp, &choice);
            let new_char = byte_to_char_index(&tab.sql_input, comp.end_byte);
            tab.cursor_char = new_char;
            self.pending.cursor_char = Some(new_char);
        }
        self.completion = None;
        self.pending.focus_query = true;
    }

    fn handle_shortcuts(&mut self, ctx: &egui::Context) {
        match self.modal {
            ModalKind::Help => {
                if ctx.input_mut(|i| {
                    i.consume_key(Modifiers::NONE, Key::Escape)
                        || i.consume_key(Modifiers::NONE, Key::F1)
                        || i.consume_key(Modifiers::NONE, Key::Q)
                }) {
                    self.modal = ModalKind::None;
                }
                return;
            }
            ModalKind::Export => {
                if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Escape)) {
                    self.modal = ModalKind::None;
                } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Tab)) {
                    self.export_format = self.export_format.next();
                    self.export_path = replace_extension(&self.export_path, self.export_format);
                } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Enter)) {
                    self.perform_export();
                }
                return;
            }
            ModalKind::OpenDb
            | ModalKind::Settings
            | ModalKind::RowInspector
            | ModalKind::History
            | ModalKind::ConfirmDrop
            | ModalKind::Metrics => {
                if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Escape)) {
                    self.modal = ModalKind::None;
                }
                return;
            }
            ModalKind::None => {}
        }

        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::Q))
            || (self.focus != Focus::Query
                && ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Q)))
        {
            ctx.send_viewport_cmd(ViewportCommand::Close);
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::F1))
            || (self.focus != Focus::Query
                && ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Questionmark)))
        {
            self.modal = ModalKind::Help;
            return;
        }
        if self.handle_global_shortcuts(ctx) || self.handle_tab_shortcuts(ctx) {
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Escape)) {
            self.completion = None;
            return;
        }

        if ctx.input_mut(|i| i.consume_key(Modifiers::SHIFT, Key::Tab)) {
            self.completion = None;
            self.focus = self.focus.prev();
            if self.focus == Focus::Query {
                self.pending.focus_query = true;
            }
            return;
        }
        if self.focus != Focus::Query && ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Tab))
        {
            self.focus = self.focus.next();
            if self.focus == Focus::Query {
                self.pending.focus_query = true;
            }
            return;
        }

        match self.focus {
            Focus::Query => self.handle_query_shortcuts(ctx),
            Focus::Sidebar => self.handle_sidebar_shortcuts(ctx),
            Focus::Results => self.handle_results_shortcuts(ctx),
        }
    }

    fn handle_global_shortcuts(&mut self, ctx: &egui::Context) -> bool {
        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::Comma)) {
            self.preview_limit_draft = self.settings.get().preview_limit.to_string();
            self.modal = ModalKind::Settings;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::B)) {
            self.settings.get_mut().sidebar_visible = !self.settings.get().sidebar_visible;
            self.settings.save();
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::S)) {
            self.open_export_modal(None);
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::R)) {
            self.open_history_modal();
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::F)) {
            self.pending.focus_filter = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::L)) {
            self.clear_results();
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::O)) {
            self.open_dialog.error = None;
            self.modal = ModalKind::OpenDb;
        } else {
            return false;
        }
        true
    }

    fn handle_tab_shortcuts(&mut self, ctx: &egui::Context) -> bool {
        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::T)) {
            self.tabs.add();
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND | Modifiers::SHIFT, Key::W)) {
            let active = self.tabs.active_index();
            self.tabs.close(active);
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::CloseBracket)) {
            self.tabs.next();
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::OpenBracket)) {
            self.tabs.prev();
        } else {
            return false;
        }
        self.completion = None;
        self.pending.focus_query = true;
        true
    }

    fn handle_query_shortcuts(&mut self, ctx: &egui::Context) {
        if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Tab)) {
            self.trigger_tab_complete();
            self.pending.focus_query = true;
            return;
        }

        let exec_chord = ctx.input_mut(|i| {
            i.consume_key(Modifiers::NONE, Key::F5)
                || i.consume_key(Modifiers::COMMAND, Key::Enter)
                || i.consume_key(Modifiers::CTRL, Key::Enter)
                || i.consume_key(Modifiers::ALT, Key::Enter)
                || i.consume_key(Modifiers::CTRL, Key::J)
        });
        if exec_chord {
            self.execute_current_input();
            return;
        }

        if self.settings.get().execute_on_semicolon_enter
            && should_execute_on_enter(&self.tabs.active().sql_input)
            && ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Enter))
        {
            self.execute_current_input();
            return;
        }

        if ctx.input_mut(|i| i.consume_key(Modifiers::CTRL, Key::U)) {
            self.clear_to_line_start();
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::CTRL, Key::K)) {
            self.clear_to_line_end();
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::CTRL, Key::W)) {
            let tab = self.tabs.active_mut();
            tab.sql_input.clear();
            tab.cursor_char = 0;
            tab.selection_chars = None;
            self.pending.cursor_char = Some(0);
            self.completion = None;
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::CTRL, Key::D)) {
            self.describe_selected_table();
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::Slash)) {
            let tab = self.tabs.active_mut();
            let (updated, new_cursor) =
                toggle_line_comments(&tab.sql_input, tab.cursor_char, tab.selection_chars);
            tab.sql_input = updated;
            tab.cursor_char = new_cursor;
            tab.selection_chars = None;
            self.pending.cursor_char = Some(new_cursor);
            self.completion = None;
            return;
        }

        let (on_first_line, on_last_line) = {
            let tab = self.tabs.active();
            let cursor_byte = char_to_byte_index(&tab.sql_input, tab.cursor_char);
            (
                !tab.sql_input[..cursor_byte].contains('\n'),
                !tab.sql_input[cursor_byte..].contains('\n'),
            )
        };

        if on_first_line && ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowUp)) {
            if let Some(entry) = self.history.previous().map(str::to_string) {
                let len = entry.chars().count();
                let tab = self.tabs.active_mut();
                tab.cursor_char = len;
                tab.sql_input = entry;
                tab.selection_chars = None;
                self.pending.cursor_char = Some(len);
                self.completion = None;
            }
        } else if on_last_line && ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowDown))
        {
            match self.history.next_entry() {
                HistoryStep::Entry(entry) => {
                    let tab = self.tabs.active_mut();
                    tab.sql_input = entry.to_string();
                    tab.cursor_char = 0;
                    tab.selection_chars = None;
                    self.pending.cursor_char = Some(0);
                    self.completion = None;
                }
                HistoryStep::Cleared => {
                    let tab = self.tabs.active_mut();
                    tab.sql_input.clear();
                    tab.cursor_char = 0;
                    tab.selection_chars = None;
                    self.pending.cursor_char = Some(0);
                    self.completion = None;
                }
                HistoryStep::Inactive => {}
            }
        }
    }

    fn clear_to_line_start(&mut self) {
        let tab = self.tabs.active_mut();
        let cursor_byte = char_to_byte_index(&tab.sql_input, tab.cursor_char);
        let line_start = tab.sql_input[..cursor_byte]
            .rfind('\n')
            .map_or(0, |i| i + 1);
        tab.sql_input.replace_range(line_start..cursor_byte, "");
        tab.cursor_char = byte_to_char_index(&tab.sql_input, line_start);
        tab.selection_chars = None;
        self.pending.cursor_char = Some(tab.cursor_char);
        self.completion = None;
    }

    fn clear_to_line_end(&mut self) {
        let tab = self.tabs.active_mut();
        let cursor_byte = char_to_byte_index(&tab.sql_input, tab.cursor_char);
        let line_end = tab.sql_input[cursor_byte..]
            .find('\n')
            .map_or(tab.sql_input.len(), |i| cursor_byte + i);
        tab.sql_input.replace_range(cursor_byte..line_end, "");
        tab.selection_chars = None;
        self.pending.cursor_char = Some(tab.cursor_char);
        self.completion = None;
    }

    fn handle_sidebar_shortcuts(&mut self, ctx: &egui::Context) {
        if self.tables.is_empty() {
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowUp)) {
            self.selected_table = self.selected_table.saturating_sub(1);
            self.ensure_selected_schema_loaded();
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowDown)) {
            self.selected_table = (self.selected_table + 1).min(self.tables.len() - 1);
            self.ensure_selected_schema_loaded();
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Enter)) {
            self.preview_selected_table();
        }
    }

    fn ensure_selected_schema_loaded(&self) {
        if let Some(name) = self.tables.get(self.selected_table)
            && !self.schema_cache.contains_key(name)
        {
            self.worker.send(DbCommand::LoadSchema(name.clone()));
        }
    }

    fn handle_results_shortcuts(&mut self, ctx: &egui::Context) {
        let tab = self.tabs.active_mut();
        let row_count = tab.results.row_count();
        if row_count == 0 {
            return;
        }
        let max_row = row_count - 1;
        let page = 12usize;
        let mut moved = false;

        if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowUp)) {
            tab.selected_row = Some(tab.selected_row.unwrap_or(0).saturating_sub(1));
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowDown)) {
            tab.selected_row = Some(tab.selected_row.map_or(0, |r| (r + 1).min(max_row)));
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::PageUp)) {
            tab.selected_row = Some(tab.selected_row.unwrap_or(0).saturating_sub(page));
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::PageDown)) {
            tab.selected_row = Some(tab.selected_row.map_or(0, |r| (r + page).min(max_row)));
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Home)) {
            tab.selected_row = Some(0);
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::End)) {
            tab.selected_row = Some(max_row);
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowLeft)) {
            tab.results_h_scroll = tab.results_h_scroll.saturating_sub(1);
            if let Some(col) = tab.selected_col.as_mut() {
                *col = col.saturating_sub(1);
            }
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowRight)) {
            let max_col = tab.results.headers.len().saturating_sub(1);
            tab.results_h_scroll = (tab.results_h_scroll + 1).min(max_col);
            tab.selected_col = Some(tab.selected_col.map_or(0, |c| (c + 1).min(max_col)));
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::C))
            && let Some(row_idx) = tab.selected_row
        {
            let text = tab
                .selected_col
                .and_then(|c| tab.results.row(row_idx).and_then(|r| r.get(c)).cloned())
                .or_else(|| format_row_csv(&tab.results, row_idx));
            if let Some(val) = text {
                ctx.copy_text(val);
                self.set_toast("Copied to clipboard".to_string(), false);
            }
        }

        if moved {
            self.pending.scroll_to_selected_row = true;
        }
    }

    // ── Title bar ────────────────────────────────────────────────────────────

    fn draw_title_bar(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        let frame = Frame::NONE
            .fill(p.mantle)
            .inner_margin(Margin::symmetric(14, 0));

        let resp = Panel::top("top_title_bar")
            .exact_size(42.0)
            .show_separator_line(false)
            .frame(frame)
            .show(ui, |ui| {
                ui.horizontal_centered(|ui| {
                    if cfg!(target_os = "macos") {
                        ui.add_space(MAC_TRAFFIC_LIGHT_PAD);
                    }

                    // Minimal `pdb` badge (compact centered pill in dark, clean wordmark in light).
                    if p.is_light {
                        ui.label(RichText::new("pdb").color(p.accent1).strong().size(14.0));
                    } else {
                        let (badge_rect, _) =
                            ui.allocate_exact_size(vec2(38.0, 22.0), Sense::hover());
                        ui.painter()
                            .rect_filled(badge_rect, CornerRadius::same(5), p.accent2);
                        ui.painter().text(
                            badge_rect.center(),
                            egui::Align2::CENTER_CENTER,
                            "pdb",
                            FontId::monospace(12.0),
                            p.crust,
                        );
                    }

                    ui.add_space(6.0);
                    let db_label = if p.is_light {
                        format!("{} ▾", display_name(&self.data_url))
                    } else {
                        self.data_url.clone()
                    };
                    let crumb = ghost_button(ui, &db_label, p.subtext0, 13.0)
                        .on_hover_text("Switch database (⌘O / Ctrl+O)");
                    if crumb.clicked() {
                        self.open_dialog.error = None;
                        self.modal = ModalKind::OpenDb;
                    }

                    if self.busy {
                        ui.add_space(6.0);
                        ui.spinner();
                    }

                    self.draw_title_bar_actions(ui);
                });
            });

        // Paint hairline bottom divider and allow dragging the window from empty title bar space.
        let rect = resp.response.rect;
        ui.painter()
            .hline(rect.x_range(), rect.bottom(), Stroke::new(1.0, p.border));
        let drag_resp = ui.interact(
            rect.shrink2(vec2(160.0, 0.0)),
            Id::unique("title_bar_drag"),
            Sense::drag(),
        );
        if drag_resp.drag_started() {
            ui.ctx().send_viewport_cmd(ViewportCommand::StartDrag);
        }
    }

    fn draw_title_bar_actions(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            if ghost_button(ui, "?", p.subtext0, 14.0)
                .on_hover_text("Keybindings (F1)")
                .clicked()
            {
                self.modal = ModalKind::Help;
            }
            if ghost_button(ui, "⚙", p.subtext0, 14.0)
                .on_hover_text("Settings (Ctrl/Cmd+,)")
                .clicked()
            {
                self.preview_limit_draft = self.settings.get().preview_limit.to_string();
                self.modal = ModalKind::Settings;
            }
            if ghost_button(ui, self.settings.get().theme.glyph(), p.subtext0, 14.0)
                .on_hover_text(format!("Theme: {} (click to cycle)", p.name))
                .clicked()
            {
                let ctx = ui.ctx().clone();
                self.cycle_theme(&ctx);
            }
            if ghost_button(
                ui,
                self.settings.get().layout_order.glyph(),
                p.subtext0,
                13.5,
            )
            .on_hover_text("Toggle SQL position (top / bottom)")
            .clicked()
            {
                self.settings.get_mut().layout_order = self.settings.get().layout_order.toggle();
                self.settings.save();
            }
            if ghost_button(ui, "◫", p.subtext0, 14.0)
                .on_hover_text("Toggle sidebar (Ctrl/Cmd+B)")
                .clicked()
            {
                self.settings.get_mut().sidebar_visible = !self.settings.get().sidebar_visible;
                self.settings.save();
            }
            ui.add_space(2.0);
            if ghost_button(ui, "Open", p.subtext1, 12.5)
                .on_hover_text("Open database (Ctrl/Cmd+O)")
                .clicked()
            {
                self.open_dialog.error = None;
                self.modal = ModalKind::OpenDb;
            }
        });
    }

    // ── Status bar ───────────────────────────────────────────────────────────

    fn draw_status_bar(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        let frame = Frame::NONE
            .fill(p.mantle)
            .inner_margin(Margin::symmetric(14, 0));

        let resp = Panel::bottom("bottom_status_bar")
            .exact_size(26.0)
            .show_separator_line(false)
            .frame(frame)
            .show(ui, |ui| {
                ui.horizontal_centered(|ui| {
                    if let Some(toast) = &self.toast {
                        let color = if toast.is_error { p.error } else { p.success };
                        ui.label(RichText::new(&toast.message).color(color).size(11.5));
                    } else {
                        let active = self.tabs.active();
                        if !active.status.is_empty() {
                            let text = if active.elapsed.is_empty() {
                                active.status.clone()
                            } else {
                                format!("{} · {}", active.status, active.elapsed)
                            };
                            ui.label(RichText::new(text).color(p.subtext0).size(11.5));
                        }
                    }

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let hint = if cfg!(target_os = "macos") {
                            "F1 Help · ⌘T New Tab · ⌘O Open · ⌘S Export"
                        } else {
                            "F1 Help · Ctrl+T New Tab · Ctrl+O Open · Ctrl+S Export"
                        };
                        ui.label(RichText::new(hint).color(p.overlay0).size(11.0));

                        if self.tabs.active().results.has_tabular_data() {
                            ui.add_space(10.0);
                            ui.label(RichText::new("·").color(p.border).size(11.0));
                            for (i, fmt) in ExportFormat::ALL.iter().rev().enumerate() {
                                if i > 0 {
                                    ui.label(RichText::new("·").color(p.overlay0).size(11.0));
                                }
                                if ui
                                    .add(
                                        egui::Button::new(
                                            RichText::new(fmt.label()).color(p.subtext0).size(11.0),
                                        )
                                        .frame(false),
                                    )
                                    .clicked()
                                {
                                    self.open_export_modal(Some(*fmt));
                                }
                            }
                        }
                    });
                });
            });

        let rect = resp.response.rect;
        ui.painter()
            .hline(rect.x_range(), rect.top(), Stroke::new(1.0, p.border));
    }

    // ── Sidebar ──────────────────────────────────────────────────────────────

    fn draw_sidebar(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        let frame = Frame::NONE
            .fill(p.mantle)
            .inner_margin(Margin::symmetric(12, 12));

        let resp = Panel::left("left_sidebar")
            .resizable(true)
            .default_size(SIDEBAR_DEFAULT_WIDTH)
            .min_size(170.0)
            .max_size(380.0)
            .show_separator_line(false)
            .frame(frame)
            .show(ui, |ui| {
                // Quiet table filter input (from editorial light mockup).
                Frame::NONE
                    .fill(p.base)
                    .stroke(Stroke::new(1.0, p.border))
                    .corner_radius(CornerRadius::same(6))
                    .inner_margin(Margin::symmetric(8, 5))
                    .show(ui, |ui| {
                        ui.add(
                            TextEdit::singleline(&mut self.table_filter)
                                .id(Id::unique(TABLE_FILTER_ID))
                                .frame(Frame::NONE)
                                .desired_width(f32::INFINITY)
                                .font(FontId::proportional(12.0))
                                .hint_text("Filter tables…"),
                        );
                    });

                ui.add_space(12.0);
                let total_h = ui.available_height();
                let schema = self
                    .tables
                    .get(self.selected_table)
                    .and_then(|name| self.schema_cache.get(name))
                    .cloned();
                let has_schema = schema.as_ref().is_some_and(|s| !s.is_empty());
                let tables_h = if has_schema {
                    (total_h * 0.48).max(90.0)
                } else {
                    total_h
                };

                self.draw_sidebar_tables(ui, p, tables_h);

                if let Some(cols) = schema
                    && !cols.is_empty()
                {
                    let stats = self
                        .tables
                        .get(self.selected_table)
                        .and_then(|name| self.stats_cache.get(name))
                        .copied();
                    let mut run_vacuum = false;
                    let mut run_describe = false;
                    ui.add_space(8.0);
                    let r = ui.available_rect_before_wrap();
                    ui.painter()
                        .hline(r.x_range(), r.top(), Stroke::new(1.0, p.border));
                    ui.add_space(12.0);
                    draw_sidebar_schema(ui, p, &cols);
                    if let Some(st) = stats {
                        ui.add_space(8.0);
                        draw_sidebar_stats(ui, p, st, &mut run_vacuum, &mut run_describe);
                    }
                    if run_vacuum && let Some(name) = self.tables.get(self.selected_table).cloned()
                    {
                        let escaped = name.replace('"', "\"\"");
                        self.dispatch_execute(format!("VACUUM \"{escaped}\""));
                    } else if run_describe {
                        self.describe_selected_table();
                    }
                }
            });

        let rect = resp.response.rect;
        ui.painter()
            .vline(rect.right(), rect.y_range(), Stroke::new(1.0, p.border));
    }

    fn draw_sidebar_tables(&mut self, ui: &mut egui::Ui, p: Palette, height: f32) {
        ui.allocate_ui(vec2(ui.available_width(), height), |ui| {
            ui.label(
                RichText::new("TABLES")
                    .color(p.overlay0)
                    .strong()
                    .size(10.5),
            );
            ui.add_space(6.0);

            let needle = self.table_filter.trim().to_ascii_lowercase();
            let filtered: Vec<(usize, String)> = self
                .tables
                .iter()
                .enumerate()
                .filter(|(_, name)| {
                    needle.is_empty() || name.to_ascii_lowercase().contains(&needle)
                })
                .map(|(i, name)| (i, name.clone()))
                .collect();

            ScrollArea::vertical()
                .id_salt("sidebar_tables_scroll")
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    if filtered.is_empty() {
                        let msg = if self.tables.is_empty() {
                            "No tables"
                        } else {
                            "No matches"
                        };
                        ui.label(RichText::new(msg).color(p.overlay0).italics().size(12.5));
                        return;
                    }

                    let mut clicked_idx = None;
                    let mut table_action: Option<(usize, TableAction)> = None;
                    for (global_idx, name) in filtered {
                        let selected = global_idx == self.selected_table;
                        let row_w = ui.available_width();
                        let (row_rect, row_resp) =
                            ui.allocate_exact_size(vec2(row_w, 28.0), Sense::click());

                        if selected {
                            ui.painter()
                                .rect_filled(row_rect, CornerRadius::same(6), p.surface0);
                            // Crisp 3px left accent indicator bar matching the dark mockup.
                            let bar = egui::Rect::from_min_max(
                                pos2(row_rect.left(), row_rect.top() + 5.0),
                                pos2(row_rect.left() + 3.0, row_rect.bottom() - 5.0),
                            );
                            ui.painter()
                                .rect_filled(bar, CornerRadius::same(2), p.accent1);
                        } else if row_resp.hovered() {
                            ui.painter().rect_filled(
                                row_rect,
                                CornerRadius::same(6),
                                p.surface0.gamma_multiply(0.55),
                            );
                        }

                        let text_color = if selected { p.text } else { p.subtext1 };
                        let text_font = FontId::proportional(13.0);
                        ui.painter().text(
                            pos2(row_rect.left() + 12.0, row_rect.center().y),
                            egui::Align2::LEFT_CENTER,
                            &name,
                            text_font,
                            text_color,
                        );

                        if row_resp.clicked() || row_resp.double_clicked() {
                            clicked_idx = Some(global_idx);
                        }
                        row_resp.context_menu(|ui| {
                            if let Some(act) = draw_table_context_menu(ui, &name) {
                                table_action = Some((global_idx, act));
                                ui.close();
                            }
                        });
                    }

                    if let Some((idx, act)) = table_action {
                        self.apply_table_action(ui.ctx(), idx, act);
                    } else if let Some(idx) = clicked_idx {
                        self.focus = Focus::Sidebar;
                        self.selected_table = idx;
                        self.preview_selected_table();
                    }

                    self.draw_sidebar_other_objects(ui, &needle, p);
                });
        });
    }

    fn apply_table_action(&mut self, ctx: &egui::Context, idx: usize, action: TableAction) {
        let Some(name) = self.tables.get(idx).cloned() else {
            return;
        };
        self.focus = Focus::Sidebar;
        self.selected_table = idx;
        match action {
            TableAction::Preview => self.preview_table_page(name, 0),
            TableAction::Count => {
                let escaped = name.replace('"', "\"\"");
                self.dispatch_execute(format!("SELECT COUNT(*) AS row_count FROM \"{escaped}\""));
            }
            TableAction::Describe => self.describe_selected_table(),
            TableAction::CopyName => {
                ctx.copy_text(name.clone());
                self.set_toast(format!("Copied {name}"), false);
            }
            TableAction::Export => {
                self.preview_table_page(name, 0);
                self.open_export_modal(None);
            }
            TableAction::Drop => {
                self.drop_target = Some(name);
                self.modal = ModalKind::ConfirmDrop;
            }
        }
    }

    fn draw_sidebar_other_objects(&mut self, ui: &mut egui::Ui, needle: &str, p: Palette) {
        let mut preview_view: Option<String> = None;
        draw_object_section(ui, "VIEWS", &self.objects.views, needle, p, |v| {
            preview_view = Some(v.to_string());
        });
        let idx_labels: Vec<String> = self
            .objects
            .indexes
            .iter()
            .map(|(n, t)| format!("{n} ({t})"))
            .collect();
        draw_object_section(ui, "INDEXES", &idx_labels, needle, p, |_| {});
        draw_object_section(ui, "SEQUENCES", &self.objects.sequences, needle, p, |_| {});
        draw_object_section(ui, "FUNCTIONS", &self.objects.functions, needle, p, |_| {});
        let user_labels: Vec<String> = self
            .objects
            .users
            .iter()
            .map(|(u, roles)| {
                if roles.is_empty() {
                    u.clone()
                } else {
                    format!("{u} [{}]", roles.join(", "))
                }
            })
            .collect();
        draw_object_section(ui, "USERS", &user_labels, needle, p, |_| {});

        if let Some(view) = preview_view {
            self.preview_table_page(view, 0);
        }
    }

    // ── SQL Editor ───────────────────────────────────────────────────────────

    fn draw_query_panel(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        let frame = Frame::NONE
            .fill(p.base)
            .inner_margin(Margin::symmetric(16, 12));

        let layout_order = self.settings.get().layout_order;
        let panel = match layout_order {
            LayoutOrder::ResultsTop => Panel::bottom("query_panel"),
            LayoutOrder::QueryTop => Panel::top("query_panel"),
        };

        let resp = panel
            .resizable(true)
            .default_size(174.0)
            .min_size(120.0)
            .max_size(380.0)
            .show_separator_line(false)
            .frame(frame)
            .show(ui, |ui| {
                self.draw_tab_bar(ui, p);
                ui.add_space(6.0);

                let editor_h = (ui.available_height() - 34.0).max(48.0);
                self.draw_sql_editor(ui, p, editor_h);
                ui.add_space(6.0);
                self.draw_query_footer(ui, p);
            });

        let rect = resp.response.rect;
        let divider_y = match layout_order {
            LayoutOrder::ResultsTop => rect.top(),
            LayoutOrder::QueryTop => rect.bottom(),
        };
        ui.painter()
            .hline(rect.x_range(), divider_y, Stroke::new(1.0, p.border));
        self.query_rect = rect;
    }

    fn draw_query_footer(&mut self, ui: &mut egui::Ui, p: Palette) {
        ui.horizontal(|ui| {
            let has_selection = self
                .tabs
                .active()
                .selection_chars
                .is_some_and(|(a, b)| a != b);
            if has_selection {
                ui.label(
                    RichText::new("Selection active")
                        .color(p.accent1)
                        .size(11.0),
                );
            }
            ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                let run_label = if has_selection {
                    "Run sel"
                } else if cfg!(target_os = "macos") {
                    "Run ⌘↵"
                } else {
                    "Run Ctrl↵"
                };
                let can_run = !self.tabs.active().sql_input.trim().is_empty() && !self.busy;
                let run_btn =
                    egui::Button::new(RichText::new(run_label).color(p.run_fg).strong().size(12.5))
                        .fill(if can_run {
                            p.run_bg
                        } else {
                            p.run_bg.gamma_multiply(0.55)
                        })
                        .stroke(Stroke::NONE)
                        .corner_radius(CornerRadius::same(7))
                        .min_size(vec2(78.0, 28.0));

                if ui
                    .add_enabled(can_run, run_btn)
                    .on_hover_text("Execute selection or statement under cursor (F5 / ;+Enter)")
                    .clicked()
                {
                    self.execute_current_input();
                }

                let elapsed = self.tabs.active().elapsed.clone();
                if !elapsed.is_empty() {
                    ui.add_space(4.0);
                    if ui
                        .add(
                            egui::Button::new(
                                RichText::new(&elapsed)
                                    .color(p.subtext0)
                                    .monospace()
                                    .size(11.5),
                            )
                            .frame(false),
                        )
                        .on_hover_text("Click to view query metrics & plan cache stats")
                        .clicked()
                    {
                        self.modal = ModalKind::Metrics;
                    }
                }
                let active_sql = self.tabs.active().sql_input.trim().to_string();
                if !active_sql.is_empty()
                    && !self.busy
                    && ghost_button(ui, "Explain", p.subtext0, 11.5)
                        .on_hover_text("Run EXPLAIN on current query")
                        .clicked()
                {
                    let cleaned = strip_sql_comments(&active_sql);
                    if !cleaned.is_empty() {
                        let stmt = if cleaned.to_ascii_uppercase().starts_with("EXPLAIN") {
                            cleaned
                        } else {
                            format!("EXPLAIN {cleaned}")
                        };
                        self.dispatch_execute(stmt);
                    }
                }
            });
        });
    }

    fn draw_tab_bar(&mut self, ui: &mut egui::Ui, p: Palette) {
        let mut select_idx = None;
        let mut close_idx = None;
        let mut add_tab = false;
        let active_idx = self.tabs.active_index();
        let tab_count = self.tabs.len();

        ui.horizontal(|ui| {
            ui.spacing_mut().item_spacing.x = 4.0;
            ScrollArea::horizontal()
                .id_salt("query_tabs_scroll")
                .show(ui, |ui| {
                    ui.horizontal(|ui| {
                        for (idx, tab) in self.tabs.as_slice().iter().enumerate() {
                            let is_active = idx == active_idx;
                            Frame::NONE
                                .fill(if is_active {
                                    p.surface0
                                } else {
                                    Color32::TRANSPARENT
                                })
                                .stroke(Stroke::new(
                                    1.0,
                                    if is_active {
                                        p.border
                                    } else {
                                        Color32::TRANSPARENT
                                    },
                                ))
                                .corner_radius(CornerRadius::same(6))
                                .inner_margin(Margin::symmetric(8, 3))
                                .show(ui, |ui| {
                                    ui.horizontal(|ui| {
                                        ui.spacing_mut().item_spacing.x = 6.0;
                                        let label_resp = ui.add(
                                            egui::Button::new(
                                                RichText::new(&tab.title)
                                                    .color(if is_active {
                                                        p.text
                                                    } else {
                                                        p.subtext0
                                                    })
                                                    .size(11.5),
                                            )
                                            .frame(false),
                                        );
                                        if label_resp.clicked() {
                                            select_idx = Some(idx);
                                        }
                                        if tab_count > 1
                                            && ui
                                                .add(
                                                    egui::Button::new(
                                                        RichText::new("×")
                                                            .color(p.overlay0)
                                                            .size(11.5),
                                                    )
                                                    .frame(false),
                                                )
                                                .on_hover_text("Close tab")
                                                .clicked()
                                        {
                                            close_idx = Some(idx);
                                        }
                                    });
                                });
                        }
                        if ghost_button(ui, "+", p.subtext0, 13.0)
                            .on_hover_text("New query tab (Ctrl/Cmd+T)")
                            .clicked()
                        {
                            add_tab = true;
                        }
                    });
                });
            self.draw_tab_bar_right_actions(ui, p);
        });

        if let Some(idx) = close_idx {
            self.tabs.close(idx);
            self.completion = None;
            self.pending.focus_query = true;
        } else if let Some(idx) = select_idx {
            self.tabs.select(idx);
            self.completion = None;
            self.pending.focus_query = true;
        } else if add_tab {
            self.tabs.add();
            self.completion = None;
            self.pending.focus_query = true;
        }
    }

    fn draw_tab_bar_right_actions(&mut self, ui: &mut egui::Ui, p: Palette) {
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            if ghost_button(ui, "Run File", p.subtext0, 11.5)
                .on_hover_text("Open and execute a .sql script")
                .clicked()
                && let Some(path) = rfd::FileDialog::new()
                    .add_filter("SQL", &["sql"])
                    .pick_file()
            {
                let tab_id = self.tabs.active().id;
                self.busy = true;
                self.tabs.active_mut().status = "Running script…".to_string();
                self.worker.send(DbCommand::ExecuteFile {
                    path: path.display().to_string(),
                    tab_id: Some(tab_id),
                });
            }
            if ghost_button(ui, "Format", p.subtext0, 11.5)
                .on_hover_text("Format SQL in editor")
                .clicked()
            {
                let tab = self.tabs.active_mut();
                let formatted = format_sql(&tab.sql_input);
                if !formatted.is_empty() {
                    let len = formatted.chars().count();
                    tab.sql_input = formatted;
                    tab.cursor_char = len;
                    tab.selection_chars = None;
                    self.pending.cursor_char = Some(len);
                    self.pending.focus_query = true;
                }
            }
            if ghost_button(ui, "History", p.subtext0, 11.5)
                .on_hover_text("Search history & saved queries (Ctrl/Cmd+R)")
                .clicked()
            {
                self.open_history_modal();
            }
            let active_sql = self.tabs.active().sql_input.clone();
            if active_sql.trim().is_empty() {
                return;
            }
            let is_saved = self.saved_queries.contains_sql(&active_sql);
            let star = if is_saved { "★" } else { "☆" };
            let color = if is_saved { p.accent1 } else { p.subtext0 };
            let tip = if is_saved {
                "Remove from saved queries"
            } else {
                "Save current query"
            };
            if ghost_button(ui, star, color, 13.0)
                .on_hover_text(tip)
                .clicked()
            {
                if is_saved {
                    self.saved_queries.remove_by_sql(&active_sql);
                    self.set_toast("Removed saved query".to_string(), false);
                } else {
                    self.saved_queries.save_query("", &active_sql);
                    self.set_toast("Saved query".to_string(), false);
                }
            }
        });
    }

    fn draw_sql_editor(&mut self, ui: &mut egui::Ui, p: Palette, height: f32) {
        let font_size = self.settings.get().font_size;
        let font_id = FontId::monospace(font_size);
        let mut layouter = |ui: &egui::Ui, buf: &dyn egui::TextBuffer, wrap_width: f32| {
            let job = highlight_sql_job(buf.as_str(), &font_id, p, wrap_width);
            ui.ctx().fonts_mut(|f| f.layout_job(job))
        };

        let active_id = self.tabs.active().id;
        let editor_id = Id::unique(format!("{QUERY_EDITOR_ID}_{active_id}"));
        let tab = self.tabs.active_mut();
        let line_count =
            tab.sql_input.lines().count().max(1) + usize::from(tab.sql_input.ends_with('\n'));
        let gutter_text = (1..=line_count)
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join("\n");

        ui.allocate_ui(vec2(ui.available_width(), height), |ui| {
            ScrollArea::vertical()
                .id_salt("query_scroll")
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    ui.horizontal_top(|ui| {
                        ui.label(
                            RichText::new(gutter_text)
                                .font(FontId::monospace(font_size))
                                .color(p.overlay0),
                        );
                        ui.add_space(6.0);
                        let mut output = TextEdit::multiline(&mut tab.sql_input)
                            .id(editor_id)
                            .frame(Frame::NONE)
                            .desired_width(f32::INFINITY)
                            .desired_rows(3)
                            .font(FontId::monospace(font_size))
                            .hint_text("Write a SQL query…")
                            .lock_focus(true)
                            .layouter(&mut layouter)
                            .show(ui);

                        if let Some(target_char) = self.pending.cursor_char.take() {
                            let clamped = target_char.min(tab.sql_input.chars().count());
                            let range = CCursorRange::one(CCursor::new(clamped));
                            output.state.cursor.set_char_range(Some(range));
                            output.state.store(ui.ctx(), editor_id);
                            tab.cursor_char = clamped;
                            tab.selection_chars = None;
                        } else if let Some(range) = output.state.cursor.char_range() {
                            let a: usize = range.secondary.index.into();
                            let b: usize = range.primary.index.into();
                            tab.cursor_char = b;
                            tab.selection_chars = (a != b).then_some((a, b));
                        }

                        if self.pending.focus_query {
                            self.pending.focus_query = false;
                            output.response.request_focus();
                        }
                        if output.response.has_focus() || output.response.clicked() {
                            self.focus = Focus::Query;
                        }
                        if output.response.changed() {
                            self.completion = None;
                            self.history.reset_cursor();
                            for missing in missing_schemas_for_sql(
                                &tab.sql_input,
                                &self.tables,
                                &self.schema_cache,
                            ) {
                                self.worker.send(DbCommand::LoadSchema(missing));
                            }
                        }
                    });
                });
        });
    }

    // ── Results pane ─────────────────────────────────────────────────────────

    fn draw_results_panel(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        let frame = Frame::NONE
            .fill(p.base)
            .inner_margin(Margin::symmetric(0, 0));

        let resp = CentralPanel::default().frame(frame).show(ui, |ui| {
            let row_count = self.tabs.active().results.row_count();
            self.draw_results_header(ui, p);

            let h_rect = ui.available_rect_before_wrap();
            ui.painter()
                .hline(h_rect.x_range(), h_rect.top(), Stroke::new(1.0, p.border));

            if let Some(msg) = &self.tabs.active().results.message {
                let color = if self.tabs.active().results.is_error {
                    p.error
                } else {
                    p.success
                };
                Frame::NONE
                    .inner_margin(Margin::symmetric(16, 14))
                    .show(ui, |ui| {
                        ScrollArea::both()
                            .id_salt("results_message_scroll")
                            .show(ui, |ui| {
                                ui.label(RichText::new(msg).color(color).monospace().size(13.0));
                            });
                    });
                return;
            }

            if self.tabs.active().results.is_empty() {
                Frame::NONE
                    .inner_margin(Margin::symmetric(16, 18))
                    .show(ui, |ui| {
                        ui.label(
                            RichText::new("Select a table or run a query (end with ; or press F5)")
                                .color(p.overlay0)
                                .italics()
                                .size(13.0),
                        );
                    });
                return;
            }

            if self.show_explain_tree && is_explain_results(&self.tabs.active().results) {
                self.draw_explain_tree(ui, p);
                return;
            }

            self.draw_results_table(ui, p, row_count);
        });

        if resp.response.clicked() {
            self.focus = Focus::Results;
        }
    }

    fn draw_results_header(&mut self, ui: &mut egui::Ui, p: Palette) {
        let total_rows = self.tabs.active().results.unfiltered_row_count();
        let row_count = self.tabs.active().results.row_count();
        let has_data = self.tabs.active().results.has_tabular_data();
        let mut open_inspector = false;
        let mut open_export = false;
        let mut paginate_to: Option<(String, usize)> = None;

        Frame::NONE
            .fill(p.base)
            .inner_margin(Margin::symmetric(16, 10))
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    let name = self
                        .tabs
                        .active()
                        .results
                        .title
                        .as_deref()
                        .unwrap_or("Results");
                    ui.label(RichText::new(name).color(p.text).strong().size(13.5));
                    if total_rows > 0 {
                        let suffix = if self.tabs.active().results.truncated
                            && self.tabs.active().preview_table.is_none()
                        {
                            " (capped)"
                        } else {
                            ""
                        };
                        let label = if row_count == total_rows {
                            format!("·  {row_count} rows{suffix}")
                        } else {
                            format!("·  {row_count} / {total_rows} rows{suffix}")
                        };
                        ui.label(RichText::new(label).color(p.subtext0).size(12.5));
                    }
                    if let Some(tbl) = self.tabs.active().preview_table.clone() {
                        let page = self.tabs.active().preview_page;
                        let has_more = self.tabs.active().has_more_rows;
                        paginate_to = draw_pagination_controls(ui, &tbl, page, has_more, p);
                    }
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if ghost_button(ui, "Export", p.subtext0, 12.0)
                            .on_hover_text("Export results (Ctrl/Cmd+S)")
                            .clicked()
                        {
                            open_export = true;
                        }
                        if has_data
                            && self.tabs.active().selected_row.is_some()
                            && ghost_button(ui, "Inspect", p.subtext0, 12.0)
                                .on_hover_text("Inspect selected row (double-click any cell)")
                                .clicked()
                        {
                            open_inspector = true;
                        }
                        if has_data && is_explain_results(&self.tabs.active().results) {
                            let label = if self.show_explain_tree {
                                "Table view"
                            } else {
                                "Plan tree"
                            };
                            if ghost_button(ui, label, p.accent1, 11.5).clicked() {
                                self.show_explain_tree = !self.show_explain_tree;
                            }
                        }
                        if has_data {
                            self.draw_results_filter_box(ui, p);
                        }
                    });
                });
            });

        if let Some((tbl, next_page)) = paginate_to {
            self.preview_table_page(tbl, next_page);
        }
        if open_export {
            self.open_export_modal(None);
        }
        if open_inspector {
            self.modal = ModalKind::RowInspector;
        }
    }

    fn draw_results_filter_box(&mut self, ui: &mut egui::Ui, p: Palette) {
        let tab = self.tabs.active_mut();
        let filter_id = Id::unique(RESULTS_FILTER_ID);
        Frame::NONE
            .fill(p.mantle)
            .stroke(Stroke::new(1.0, p.border))
            .corner_radius(CornerRadius::same(6))
            .inner_margin(Margin::symmetric(8, 3))
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.spacing_mut().item_spacing.x = 4.0;
                    if !tab.results_filter.is_empty()
                        && ghost_button(ui, "×", p.overlay0, 11.5).clicked()
                    {
                        tab.results_filter.clear();
                    }
                    let resp = ui.add(
                        TextEdit::singleline(&mut tab.results_filter)
                            .id(filter_id)
                            .frame(Frame::NONE)
                            .desired_width(136.0)
                            .font(FontId::proportional(11.5))
                            .hint_text("Filter rows…"),
                    );
                    if self.pending.focus_filter {
                        self.pending.focus_filter = false;
                        resp.request_focus();
                    }
                });
            });
        let filter_val = tab.results_filter.clone();
        if tab.results.filter() != filter_val.trim() {
            tab.results.set_filter(&filter_val);
            tab.selected_row = (tab.results.row_count() > 0).then_some(0);
        }
    }

    fn draw_results_table(&mut self, ui: &mut egui::Ui, p: Palette, row_count: usize) {
        let table_name = self
            .tabs
            .active()
            .results
            .title
            .clone()
            .or_else(|| self.tables.get(self.selected_table).cloned())
            .unwrap_or_else(|| "table".to_string());
        let tab = self.tabs.active_mut();
        let h_skip = tab
            .results_h_scroll
            .min(tab.results.headers.len().saturating_sub(1));
        let scroll_row = if self.pending.scroll_to_selected_row {
            self.pending.scroll_to_selected_row = false;
            tab.selected_row
        } else {
            None
        };
        let (clicked_col, clicked_cell, inspect_cell, copy_toast) =
            render_results_table(ui, tab, &table_name, h_skip, scroll_row, p, row_count);

        if let Some(col) = clicked_col {
            let selected_raw = tab
                .selected_row
                .and_then(|idx| tab.results.raw_row_index(idx));
            tab.results.toggle_sort(col);
            if let Some(raw_idx) = selected_raw {
                tab.selected_row = tab.results.display_row_index(raw_idx);
                self.pending.scroll_to_selected_row = tab.selected_row.is_some();
            }
            self.focus = Focus::Results;
        } else if let Some((row_idx, col_idx)) = inspect_cell {
            tab.selected_row = Some(row_idx);
            tab.selected_col = Some(col_idx);
            self.focus = Focus::Results;
            self.modal = ModalKind::RowInspector;
        } else if let Some((row_idx, col_idx)) = clicked_cell {
            tab.selected_row = Some(row_idx);
            tab.selected_col = Some(col_idx);
            self.focus = Focus::Results;
        }
        if let Some(msg) = copy_toast {
            self.set_toast(msg, false);
        }
    }

    // ── Autocomplete popup ───────────────────────────────────────────────────

    fn draw_completion_popup(&mut self, ctx: &egui::Context) {
        if self.focus != Focus::Query || self.modal != ModalKind::None {
            return;
        }
        let Some(comp) = &self.completion else {
            return;
        };
        if comp.candidates.is_empty() {
            return;
        }

        let p = self.palette;
        let max_show = MAX_COMPLETION_ITEMS.min(comp.candidates.len());
        let start = if comp.index >= max_show {
            comp.index - max_show + 1
        } else {
            0
        };
        let visible: Vec<(usize, String)> = comp
            .candidates
            .iter()
            .enumerate()
            .skip(start)
            .take(max_show)
            .map(|(i, c)| (i, c.clone()))
            .collect();
        let active_idx = comp.index;

        let (pos, pivot) = match self.settings.get().layout_order {
            LayoutOrder::ResultsTop => (
                pos2(self.query_rect.left() + 40.0, self.query_rect.top() - 6.0),
                egui::Align2::LEFT_BOTTOM,
            ),
            LayoutOrder::QueryTop => (
                pos2(
                    self.query_rect.left() + 40.0,
                    self.query_rect.bottom() + 6.0,
                ),
                egui::Align2::LEFT_TOP,
            ),
        };
        let mut chosen = None;

        egui::Area::new(Id::unique("potatodb_completion_popup"))
            .order(egui::Order::Foreground)
            .fixed_pos(pos)
            .pivot(pivot)
            .show(ctx, |ui| {
                Frame::NONE
                    .fill(p.mantle)
                    .stroke(Stroke::new(1.0, p.border))
                    .corner_radius(CornerRadius::same(8))
                    .shadow(modal_shadow(p))
                    .inner_margin(Margin::same(6))
                    .show(ui, |ui| {
                        ui.set_min_width(180.0);
                        for (global_idx, candidate) in &visible {
                            let is_active = *global_idx == active_idx;
                            let btn = egui::Button::new(
                                RichText::new(candidate)
                                    .color(if is_active { p.run_fg } else { p.text })
                                    .monospace()
                                    .size(12.5),
                            )
                            .fill(if is_active {
                                p.accent2
                            } else {
                                Color32::TRANSPARENT
                            })
                            .stroke(Stroke::NONE)
                            .corner_radius(CornerRadius::same(5))
                            .min_size(vec2(ui.available_width(), 24.0));
                            if ui.add(btn).clicked() {
                                chosen = Some(*global_idx);
                            }
                        }
                    });
            });

        if let Some(idx) = chosen {
            self.apply_completion_index(idx);
        }
    }

    // ── Modals (command-palette card style from mockup 2) ────────────────────

    fn draw_modals(&mut self, ctx: &egui::Context) {
        match self.modal {
            ModalKind::None => {}
            ModalKind::Help => self.draw_help_modal(ctx),
            ModalKind::Export => self.draw_export_modal(ctx),
            ModalKind::OpenDb => self.draw_open_db_modal(ctx),
            ModalKind::Settings => self.draw_settings_modal(ctx),
            ModalKind::RowInspector => self.draw_row_inspector_modal(ctx),
            ModalKind::History => self.draw_history_modal(ctx),
            ModalKind::ConfirmDrop => self.draw_confirm_drop_modal(ctx),
            ModalKind::Metrics => self.draw_metrics_modal(ctx),
        }
    }

    fn draw_explain_tree(&self, ui: &mut egui::Ui, p: Palette) {
        let sections = parse_explain_results(&self.tabs.active().results);
        ScrollArea::both()
            .id_salt("explain_tree_scroll")
            .auto_shrink([false, false])
            .show(ui, |ui| {
                Frame::NONE
                    .inner_margin(Margin::symmetric(16, 12))
                    .show(ui, |ui| {
                        for (idx, (plan_type, roots)) in sections.iter().enumerate() {
                            egui::CollapsingHeader::new(
                                RichText::new(plan_type.to_ascii_uppercase())
                                    .color(p.accent1)
                                    .strong()
                                    .size(11.5),
                            )
                            .id_salt(format!("explain_section_{idx}_{plan_type}"))
                            .default_open(idx == 0)
                            .show(ui, |ui| {
                                for (node_idx, node) in roots.iter().enumerate() {
                                    draw_plan_node(ui, node, &format!("{idx}_{node_idx}"), p);
                                }
                            });
                            ui.add_space(6.0);
                        }
                    });
            });
    }

    fn draw_metrics_modal(&mut self, ctx: &egui::Context) {
        let p = self.palette;
        let mut close = false;
        let modal = egui::Modal::new(Id::unique("metrics_modal"))
            .backdrop_color(Color32::from_black_alpha(150))
            .frame(modal_frame(p))
            .show(ctx, |ui| {
                ui.set_min_width(580.0);
                draw_modal_header(ui, "Query Metrics & Plan Cache", p);
                ui.add_space(12.0);
                if let Some(latest) = self.metrics_history.last() {
                    ui.label(
                        RichText::new(format!(
                            "Plan cache: {} cached plans · {} hits",
                            latest.cached_plans, latest.cache_hits
                        ))
                        .color(p.accent1)
                        .monospace()
                        .size(12.0),
                    );
                    ui.add_space(10.0);
                }
                ScrollArea::vertical()
                    .id_salt("metrics_history_scroll")
                    .max_height(320.0)
                    .show(ui, |ui| {
                        if self.metrics_history.is_empty() {
                            ui.label(
                                RichText::new("No query metrics recorded yet.")
                                    .color(p.overlay0)
                                    .italics(),
                            );
                        }
                        for entry in self.metrics_history.iter().rev() {
                            Frame::NONE
                                .fill(p.base)
                                .stroke(Stroke::new(1.0, p.border))
                                .corner_radius(CornerRadius::same(6))
                                .inner_margin(Margin::symmetric(10, 7))
                                .show(ui, |ui| {
                                    ui.label(
                                        RichText::new(format!(
                                            "{:.2} ms · {} rows · {} files · {}",
                                            entry.elapsed_ms,
                                            entry.rows,
                                            entry.parquet_files_read,
                                            format_bytes(entry.bytes_scanned)
                                        ))
                                        .color(p.subtext0)
                                        .monospace()
                                        .size(11.0),
                                    );
                                    ui.label(
                                        RichText::new(&entry.sql)
                                            .color(p.text)
                                            .monospace()
                                            .size(11.5),
                                    );
                                });
                            ui.add_space(6.0);
                        }
                    });
                ui.add_space(12.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if primary_button(ui, "Done", p).clicked() {
                        close = true;
                    }
                });
            });
        if close || modal.should_close() {
            self.modal = ModalKind::None;
        }
    }

    fn draw_confirm_drop_modal(&mut self, ctx: &egui::Context) {
        let p = self.palette;
        let Some(target) = self.drop_target.clone() else {
            self.modal = ModalKind::None;
            return;
        };
        let mut confirm = false;
        let mut close = false;
        let modal = egui::Modal::new(Id::unique("confirm_drop_modal"))
            .backdrop_color(Color32::from_black_alpha(150))
            .frame(modal_frame(p))
            .show(ctx, |ui| {
                ui.set_min_width(400.0);
                draw_modal_header(ui, "Drop Table", p);
                ui.add_space(12.0);
                ui.label(
                    RichText::new(format!(
                        "Are you sure you want to permanently drop table \"{target}\"?"
                    ))
                    .color(p.text)
                    .size(13.0),
                );
                ui.add_space(18.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    let drop_btn = egui::Button::new(
                        RichText::new("Drop table").color(Color32::WHITE).strong(),
                    )
                    .fill(p.error)
                    .stroke(Stroke::NONE)
                    .corner_radius(CornerRadius::same(7))
                    .min_size(vec2(92.0, 32.0));
                    if ui.add(drop_btn).clicked() {
                        confirm = true;
                    }
                    if ghost_button(ui, "Cancel", p.subtext0, 13.0).clicked() {
                        close = true;
                    }
                });
            });
        if confirm {
            let escaped = target.replace('"', "\"\"");
            self.dispatch_execute(format!("DROP TABLE \"{escaped}\""));
            self.drop_target = None;
            self.modal = ModalKind::None;
        } else if close || modal.should_close() {
            self.drop_target = None;
            self.modal = ModalKind::None;
        }
    }

    fn draw_history_modal(&mut self, ctx: &egui::Context) {
        let p = self.palette;
        let mut actions = HistoryActions::default();
        let mut close = false;

        let modal = egui::Modal::new(Id::unique("history_modal"))
            .backdrop_color(Color32::from_black_alpha(150))
            .frame(modal_frame(p))
            .show(ctx, |ui| {
                ui.set_min_width(580.0);
                draw_modal_header(ui, "Query History & Saved", p);
                ui.add_space(12.0);
                segmented_control(
                    ui,
                    &HistoryTab::ALL,
                    &mut self.history_tab,
                    HistoryTab::label,
                    p,
                );
                ui.add_space(10.0);
                styled_input(ui, &mut self.history_search, None, 560.0, "Search SQL…", p);
                ui.add_space(10.0);
                ScrollArea::vertical()
                    .id_salt("history_modal_scroll")
                    .max_height(340.0)
                    .show(ui, |ui| {
                        self.draw_history_tab_body(ui, p, &mut actions);
                    });
                ui.add_space(12.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if primary_button(ui, "Done", p).clicked() {
                        close = true;
                    }
                });
            });

        self.apply_history_actions(actions, &mut close);
        if close || modal.should_close() {
            self.modal = ModalKind::None;
        }
    }

    fn draw_history_tab_body(&self, ui: &mut egui::Ui, p: Palette, actions: &mut HistoryActions) {
        let needle = self.history_search.trim().to_ascii_lowercase();
        match self.history_tab {
            HistoryTab::History => {
                let matches = self.history.search(&self.history_search);
                if matches.is_empty() {
                    ui.label(
                        RichText::new("No matching history entries.")
                            .color(p.overlay0)
                            .italics(),
                    );
                }
                for sql in matches.into_iter().take(100) {
                    let is_saved = self.saved_queries.contains_sql(sql);
                    draw_history_entry_row(ui, sql, None, is_saved, p, actions);
                }
            }
            HistoryTab::Saved => {
                let items: Vec<_> = self
                    .saved_queries
                    .entries()
                    .iter()
                    .enumerate()
                    .filter(|(_, q)| {
                        needle.is_empty()
                            || q.name.to_ascii_lowercase().contains(&needle)
                            || q.sql.to_ascii_lowercase().contains(&needle)
                    })
                    .collect();
                if items.is_empty() {
                    ui.label(
                        RichText::new(
                            "No saved queries yet. Click ☆ in the editor toolbar to save one.",
                        )
                        .color(p.overlay0)
                        .italics(),
                    );
                }
                for (idx, q) in items {
                    draw_saved_query_row(ui, idx, &q.name, &q.sql, p, actions);
                }
            }
            HistoryTab::EngineLog => {
                let items: Vec<_> = self
                    .engine_query_log
                    .iter()
                    .rev()
                    .filter(|e| needle.is_empty() || e.sql.to_ascii_lowercase().contains(&needle))
                    .collect();
                if items.is_empty() {
                    ui.label(
                        RichText::new("No engine query log entries yet.")
                            .color(p.overlay0)
                            .italics(),
                    );
                }
                for entry in items {
                    let meta = format!(
                        "{:.1}ms · {} rows",
                        entry.duration.as_secs_f64() * 1000.0,
                        entry.rows
                    );
                    let is_saved = self.saved_queries.contains_sql(&entry.sql);
                    draw_history_entry_row(ui, &entry.sql, Some(&meta), is_saved, p, actions);
                }
            }
        }
    }

    fn apply_history_actions(&mut self, actions: HistoryActions, close: &mut bool) {
        if let Some(idx) = actions.remove_saved {
            self.saved_queries.remove(idx);
        }
        if let Some(sql) = actions.save_sql {
            if self.saved_queries.contains_sql(&sql) {
                self.saved_queries.remove_by_sql(&sql);
            } else {
                self.saved_queries.save_query(&self.save_query_name, &sql);
                self.set_toast("Saved query".to_string(), false);
            }
        }
        if let Some(sql) = actions.insert_sql {
            let tab = self.tabs.active_mut();
            let len = sql.chars().count();
            tab.sql_input = sql;
            tab.cursor_char = len;
            tab.selection_chars = None;
            self.pending.cursor_char = Some(len);
            self.pending.focus_query = true;
            *close = true;
        } else if let Some(sql) = actions.run_sql {
            let tab = self.tabs.active_mut();
            tab.sql_input.clone_from(&sql);
            self.dispatch_execute(strip_sql_comments(&sql));
            *close = true;
        }
    }

    fn draw_row_inspector_modal(&mut self, ctx: &egui::Context) {
        let p = self.palette;
        let Some(row_idx) = self.tabs.active().selected_row else {
            self.modal = ModalKind::None;
            return;
        };
        let mut toast_msg = None;
        let mut close = false;
        let modal = egui::Modal::new(Id::unique("row_inspector_modal"))
            .backdrop_color(Color32::from_black_alpha(150))
            .frame(modal_frame(p))
            .show(ctx, |ui| {
                ui.set_min_width(540.0);
                draw_modal_header(ui, &format!("Row {} Inspector", row_idx + 1), p);
                ui.add_space(12.0);
                let results = &self.tabs.active().results;
                let Some(row) = results.row(row_idx) else {
                    ui.label(RichText::new("Row is no longer visible.").color(p.overlay0));
                    return;
                };
                ScrollArea::vertical()
                    .id_salt("row_inspector_scroll")
                    .max_height(420.0)
                    .show(ui, |ui| {
                        for (col_idx, header) in results.headers.iter().enumerate() {
                            let val = row.get(col_idx).map_or("", String::as_str);
                            let is_null = results.is_null_at(row_idx, col_idx);
                            let col_type = results.column_type(col_idx).unwrap_or("text");
                            ui.horizontal(|ui| {
                                ui.label(RichText::new(header).color(p.text).strong().size(12.0));
                                ui.label(
                                    RichText::new(col_type)
                                        .color(p.overlay0)
                                        .monospace()
                                        .size(10.5),
                                );
                                if is_null {
                                    ui.label(
                                        RichText::new("NULL")
                                            .color(p.overlay0)
                                            .italics()
                                            .size(10.5),
                                    );
                                }
                                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                                    if ghost_button(ui, "Copy", p.subtext0, 11.0).clicked() {
                                        ui.ctx().copy_text(val.to_string());
                                        toast_msg = Some(format!("Copied {header}"));
                                    }
                                });
                            });
                            Frame::NONE
                                .fill(p.base)
                                .stroke(Stroke::new(1.0, p.border))
                                .corner_radius(CornerRadius::same(6))
                                .inner_margin(Margin::symmetric(10, 6))
                                .show(ui, |ui| {
                                    ui.set_min_width(ui.available_width());
                                    let text = if is_null {
                                        RichText::new("NULL").color(p.overlay0).italics()
                                    } else {
                                        RichText::new(val).color(p.text)
                                    };
                                    ui.label(text.monospace().size(12.0));
                                });
                            ui.add_space(8.0);
                        }
                    });
                ui.add_space(12.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if primary_button(ui, "Done", p).clicked() {
                        close = true;
                    }
                });
            });
        if let Some(msg) = toast_msg {
            self.set_toast(msg, false);
        }
        if close || modal.should_close() {
            self.modal = ModalKind::None;
        }
    }

    fn draw_settings_modal(&mut self, ctx: &egui::Context) {
        let p = self.palette;
        let mut changed = false;
        let mut reset_requested = false;
        let mut new_theme = self.settings.get().theme;
        let mut timing_changed = None;
        let mut close = false;

        let modal = egui::Modal::new(Id::unique("settings_modal"))
            .backdrop_color(Color32::from_black_alpha(150))
            .frame(modal_frame(p))
            .show(ctx, |ui| {
                ui.set_min_width(480.0);
                draw_modal_header(ui, "Settings", p);
                ui.add_space(14.0);

                changed |= draw_appearance_settings(ui, self.settings.get_mut(), &mut new_theme, p);
                ui.add_space(14.0);
                draw_divider(ui, p);
                ui.add_space(12.0);

                let (query_changed, new_timing) = draw_query_settings(
                    ui,
                    self.settings.get_mut(),
                    &mut self.preview_limit_draft,
                    p,
                );
                changed |= query_changed;
                timing_changed = new_timing;
                ui.add_space(14.0);
                draw_divider(ui, p);
                ui.add_space(12.0);

                ui.label(
                    RichText::new("STARTUP")
                        .color(p.overlay0)
                        .strong()
                        .size(10.5),
                );
                ui.add_space(6.0);
                changed |= ui
                    .checkbox(
                        &mut self.settings.get_mut().reopen_last_database,
                        "Reopen last database on launch",
                    )
                    .changed();

                ui.add_space(18.0);
                ui.horizontal(|ui| {
                    if ghost_button(ui, "Reset defaults", p.subtext0, 12.5).clicked() {
                        reset_requested = true;
                    }
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        if primary_button(ui, "Done", p).clicked() {
                            close = true;
                        }
                    });
                });
            });

        if reset_requested {
            self.settings.reset();
            let defaults = self.settings.get().clone();
            self.preview_limit_draft = defaults.preview_limit.to_string();
            self.export_format = defaults.default_export_format;
            self.export_path = replace_extension(&self.export_path, defaults.default_export_format);
            self.apply_theme(ctx, defaults.theme);
            self.worker.send(DbCommand::SetTiming(defaults.show_timing));
            self.set_toast("Settings reset to defaults".to_string(), false);
        } else if changed || new_theme != self.settings.get().theme {
            if new_theme != self.settings.get().theme {
                self.apply_theme(ctx, new_theme);
            }
            if let Some(enabled) = timing_changed {
                self.worker.send(DbCommand::SetTiming(enabled));
            }
            self.export_format = self.settings.get().default_export_format;
            self.export_path = replace_extension(&self.export_path, self.export_format);
            self.settings.save();
        }

        if close || modal.should_close() {
            self.modal = ModalKind::None;
        }
    }

    fn draw_help_modal(&mut self, ctx: &egui::Context) {
        let p = self.palette;
        let modal = egui::Modal::new(Id::unique("help_modal"))
            .backdrop_color(Color32::from_black_alpha(150))
            .frame(modal_frame(p))
            .show(ctx, |ui| {
                ui.set_min_width(460.0);
                draw_modal_header(ui, "Keybindings", p);
                ui.add_space(12.0);

                let sections: &[(&str, &[(&str, &str)])] = &[
                    (
                        "GLOBAL",
                        &[
                            ("Tab / Shift+Tab", "Switch focus"),
                            ("⌘O / Ctrl+O", "Open database"),
                            ("⌘, / Ctrl+,", "Settings"),
                            ("⌘B / Ctrl+B", "Toggle sidebar"),
                            ("⌘T / Ctrl+T", "New query tab"),
                            ("⌘⇧W / Ctrl+⇧W", "Close query tab"),
                            ("⌘[ / ⌘]", "Previous / next tab"),
                            ("⌘S / Ctrl+S", "Export results"),
                            ("⌘C / Ctrl+C", "Copy selected cell / row"),
                            ("⌘F / Ctrl+F", "Filter loaded rows"),
                            ("⌘R / Ctrl+R", "Search history & saved queries"),
                            ("⌘L / Ctrl+L", "Clear results"),
                            ("F1 / ?", "Toggle help"),
                            ("⌘Q / Ctrl+Q", "Quit"),
                        ],
                    ),
                    (
                        "QUERY EDITOR",
                        &[
                            ("⌘↵ / Ctrl↵ / F5", "Run query"),
                            ("; + Enter", "Run query (configurable)"),
                            ("Tab", "Autocomplete (cycle)"),
                            ("⌘/ / Ctrl+/", "Toggle line comments"),
                            ("Up / Down", "History navigation"),
                            ("Ctrl+U / K / W", "Clear line start / end / all"),
                            ("Ctrl+D", "Describe selected table"),
                        ],
                    ),
                ];

                for (title, rows) in sections {
                    ui.label(RichText::new(*title).color(p.overlay0).strong().size(10.5));
                    ui.add_space(4.0);
                    egui::Grid::new(*title)
                        .num_columns(2)
                        .spacing([28.0, 5.0])
                        .show(ui, |ui| {
                            for (key, desc) in *rows {
                                ui.label(RichText::new(*key).color(p.text).monospace().size(12.0));
                                ui.label(RichText::new(*desc).color(p.subtext0).size(12.5));
                                ui.end_row();
                            }
                        });
                    ui.add_space(10.0);
                }

                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if primary_button(ui, "Done", p).clicked() {
                        self.modal = ModalKind::None;
                    }
                });
            });

        if modal.should_close() {
            self.modal = ModalKind::None;
        }
    }

    fn draw_export_modal(&mut self, ctx: &egui::Context) {
        let p = self.palette;
        let modal = egui::Modal::new(Id::unique("export_modal"))
            .backdrop_color(Color32::from_black_alpha(150))
            .frame(modal_frame(p))
            .show(ctx, |ui| {
                ui.set_min_width(460.0);
                draw_modal_header(ui, "Export Results", p);
                ui.add_space(14.0);

                // Segmented format control matching the Open modal style.
                let mut next_fmt = self.export_format;
                segmented_control(
                    ui,
                    &ExportFormat::ALL,
                    &mut next_fmt,
                    ExportFormat::label,
                    p,
                );
                if next_fmt != self.export_format {
                    self.export_format = next_fmt;
                    self.export_path = replace_extension(&self.export_path, next_fmt);
                }

                ui.add_space(14.0);
                ui.label(RichText::new("Destination").color(p.subtext0).size(12.0));
                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    styled_input(
                        ui,
                        &mut self.export_path,
                        Some(EXPORT_PATH_ID),
                        330.0,
                        "",
                        p,
                    );
                    if secondary_button(ui, "Browse…", p).clicked()
                        && let Some(path) = rfd::FileDialog::new()
                            .set_file_name(&self.export_path)
                            .add_filter(
                                self.export_format.label(),
                                &[self.export_format.extension()],
                            )
                            .save_file()
                    {
                        self.export_path = path.display().to_string();
                    }
                });

                ui.add_space(18.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if primary_button(ui, "Save", p).clicked() {
                        self.perform_export();
                    }
                    if ghost_button(ui, "Cancel", p.subtext0, 13.0).clicked() {
                        self.modal = ModalKind::None;
                    }
                });
            });

        if modal.should_close() {
            self.modal = ModalKind::None;
        }
    }

    fn draw_open_db_modal(&mut self, ctx: &egui::Context) {
        let p = self.palette;
        let mut quick_open: Option<ConnectionConfig> = None;

        let modal = egui::Modal::new(Id::unique("open_db_modal"))
            .backdrop_color(Color32::from_black_alpha(160))
            .frame(modal_frame(p))
            .show(ctx, |ui| {
                ui.set_min_width(500.0);
                draw_modal_header(ui, "Open Database", p);
                ui.add_space(14.0);

                // Segmented control: Local Folder | In-Memory | S3 / MinIO.
                segmented_control(ui, &ALL_MODES, &mut self.open_dialog.mode, mode_label, p);

                ui.add_space(16.0);
                match self.open_dialog.mode {
                    ConnectionMode::Local => {
                        ui.label(RichText::new("Directory").color(p.subtext0).size(12.0));
                        ui.add_space(5.0);
                        ui.horizontal(|ui| {
                            styled_input(
                                ui,
                                &mut self.open_dialog.local_path,
                                None,
                                380.0,
                                "./potatodb_data",
                                p,
                            );
                            if secondary_button(ui, "Browse…", p).clicked()
                                && let Some(folder) = rfd::FileDialog::new().pick_folder()
                            {
                                self.open_dialog.local_path = folder.display().to_string();
                            }
                        });
                    }
                    ConnectionMode::InMemory => {
                        ui.label(
                            RichText::new("Starts a temporary in-memory session (:memory:).")
                                .color(p.subtext0)
                                .size(13.0),
                        );
                    }
                    ConnectionMode::S3 => draw_s3_fields(ui, &mut self.open_dialog, p),
                }

                if let Some(entry) = draw_recent_databases(ui, self.recent.entries(), p) {
                    quick_open = Some(ConnectionConfig {
                        data_dir: entry,
                        ..ConnectionConfig::default()
                    });
                }

                if let Some(err) = &self.open_dialog.error {
                    ui.add_space(10.0);
                    ui.label(RichText::new(err).color(p.error).size(12.5));
                }

                ui.add_space(18.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    let can_open = !self.open_dialog.connecting;
                    let open_btn = egui::Button::new(
                        RichText::new("Open").color(p.run_fg).strong().size(13.0),
                    )
                    .fill(p.run_bg)
                    .stroke(Stroke::NONE)
                    .corner_radius(CornerRadius::same(7))
                    .min_size(vec2(74.0, 32.0));
                    if ui.add_enabled(can_open, open_btn).clicked() {
                        match self.open_dialog.build_config() {
                            Ok(cfg) => quick_open = Some(cfg),
                            Err(msg) => self.open_dialog.error = Some(msg),
                        }
                    }
                    if self.open_dialog.connecting {
                        ui.spinner();
                    }
                    if ghost_button(ui, "Cancel", p.subtext0, 13.0).clicked() {
                        self.modal = ModalKind::None;
                    }
                });
            });

        if let Some(cfg) = quick_open {
            self.open_config(cfg);
        } else if modal.should_close() {
            self.modal = ModalKind::None;
        }
    }
}

impl eframe::App for PotatoApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let ctx = ui.ctx().clone();
        self.drain_worker_events();
        self.tick_toast(&ctx);
        self.handle_shortcuts(&ctx);

        let show_sidebar =
            self.settings.get().sidebar_visible && ui.available_width() >= SIDEBAR_HIDE_WIDTH;

        self.draw_title_bar(ui);
        self.draw_status_bar(ui);
        if show_sidebar {
            self.draw_sidebar(ui);
        }
        self.draw_query_panel(ui);
        self.draw_results_panel(ui);

        self.draw_completion_popup(&ctx);
        self.draw_modals(&ctx);
    }
}

// ── Rendering helpers ────────────────────────────────────────────────────────

const ALL_MODES: [ConnectionMode; 3] = [
    ConnectionMode::Local,
    ConnectionMode::InMemory,
    ConnectionMode::S3,
];

const fn mode_label(mode: ConnectionMode) -> &'static str {
    match mode {
        ConnectionMode::Local => "Local Folder",
        ConnectionMode::InMemory => "In-Memory",
        ConnectionMode::S3 => "S3 / MinIO",
    }
}

const fn modal_shadow(p: Palette) -> Shadow {
    Shadow {
        offset: [0, 12],
        blur: 32,
        spread: 0,
        color: Color32::from_black_alpha(if p.is_light { 45 } else { 140 }),
    }
}

fn modal_frame(p: Palette) -> Frame {
    Frame::NONE
        .fill(p.mantle)
        .stroke(Stroke::new(1.0, p.border))
        .corner_radius(CornerRadius::same(12))
        .shadow(modal_shadow(p))
        .inner_margin(Margin::same(22))
}

fn draw_modal_header(ui: &mut egui::Ui, title: &str, p: Palette) {
    ui.horizontal(|ui| {
        ui.label(RichText::new(title).color(p.text).strong().size(17.5));
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            Frame::NONE
                .fill(p.surface0)
                .stroke(Stroke::new(1.0, p.border))
                .corner_radius(CornerRadius::same(5))
                .inner_margin(Margin::symmetric(7, 2))
                .show(ui, |ui| {
                    ui.label(
                        RichText::new("Esc")
                            .color(p.subtext0)
                            .monospace()
                            .size(11.0),
                    );
                });
        });
    });
}

fn segmented_control<T: Copy + PartialEq>(
    ui: &mut egui::Ui,
    items: &[T],
    selected: &mut T,
    label_fn: fn(T) -> &'static str,
    p: Palette,
) {
    Frame::NONE
        .fill(p.crust)
        .stroke(Stroke::new(1.0, p.border))
        .corner_radius(CornerRadius::same(8))
        .inner_margin(Margin::same(3))
        .show(ui, |ui| {
            let count = items.len();
            #[expect(clippy::cast_precision_loss, reason = "segmented control has 3 items")]
            let item_w = (4.0f32.mul_add(-(count.saturating_sub(1) as f32), ui.available_width())
                / count.max(1) as f32)
                .max(60.0);
            ui.horizontal(|ui| {
                ui.spacing_mut().item_spacing.x = 4.0;
                for &item in items {
                    let active = *selected == item;
                    let btn = egui::Button::new(
                        RichText::new(label_fn(item))
                            .color(if active { p.text } else { p.subtext0 })
                            .size(12.5),
                    )
                    .fill(if active {
                        if p.is_light { p.base } else { p.surface1 }
                    } else {
                        Color32::TRANSPARENT
                    })
                    .stroke(Stroke::NONE)
                    .corner_radius(CornerRadius::same(6))
                    .min_size(vec2(item_w, 28.0));
                    if ui.add(btn).clicked() {
                        *selected = item;
                    }
                }
            });
        });
}

fn styled_input(
    ui: &mut egui::Ui,
    value: &mut String,
    id: Option<&str>,
    width: f32,
    hint: &str,
    p: Palette,
) {
    Frame::NONE
        .fill(p.base)
        .stroke(Stroke::new(1.0, p.border))
        .corner_radius(CornerRadius::same(7))
        .inner_margin(Margin::symmetric(10, 7))
        .show(ui, |ui| {
            let mut edit = TextEdit::singleline(value)
                .frame(Frame::NONE)
                .desired_width(width - 20.0)
                .font(FontId::monospace(12.5))
                .hint_text(hint);
            if let Some(id_str) = id {
                edit = edit.id(Id::unique(id_str));
            }
            ui.add(edit);
        });
}

fn ghost_button(ui: &mut egui::Ui, label: &str, color: Color32, size: f32) -> egui::Response {
    ui.add(
        egui::Button::new(RichText::new(label).color(color).size(size))
            .fill(Color32::TRANSPARENT)
            .stroke(Stroke::NONE)
            .corner_radius(CornerRadius::same(6)),
    )
}

fn secondary_button(ui: &mut egui::Ui, label: &str, p: Palette) -> egui::Response {
    ui.add(
        egui::Button::new(RichText::new(label).color(p.text).size(12.5))
            .fill(p.surface0)
            .stroke(Stroke::new(1.0, p.border))
            .corner_radius(CornerRadius::same(7))
            .min_size(vec2(76.0, 31.0)),
    )
}

fn primary_button(ui: &mut egui::Ui, label: &str, p: Palette) -> egui::Response {
    ui.add(
        egui::Button::new(RichText::new(label).color(p.run_fg).strong().size(13.0))
            .fill(p.run_bg)
            .stroke(Stroke::NONE)
            .corner_radius(CornerRadius::same(7))
            .min_size(vec2(74.0, 32.0)),
    )
}

#[derive(Debug, Clone, Copy)]
enum TableAction {
    Preview,
    Count,
    Describe,
    CopyName,
    Export,
    Drop,
}

fn draw_table_context_menu(ui: &mut egui::Ui, _name: &str) -> Option<TableAction> {
    if ui.button("Preview rows").clicked() {
        return Some(TableAction::Preview);
    }
    if ui.button("SELECT COUNT(*)").clicked() {
        return Some(TableAction::Count);
    }
    if ui.button("Describe schema").clicked() {
        return Some(TableAction::Describe);
    }
    if ui.button("Copy table name").clicked() {
        return Some(TableAction::CopyName);
    }
    if ui.button("Export table…").clicked() {
        return Some(TableAction::Export);
    }
    ui.separator();
    if ui.button("Drop table…").clicked() {
        return Some(TableAction::Drop);
    }
    None
}

fn draw_object_section(
    ui: &mut egui::Ui,
    title: &str,
    items: &[String],
    needle: &str,
    p: Palette,
    mut on_click: impl FnMut(&str),
) {
    let filtered: Vec<&String> = items
        .iter()
        .filter(|s| needle.is_empty() || s.to_ascii_lowercase().contains(needle))
        .collect();
    if filtered.is_empty() {
        return;
    }
    ui.add_space(10.0);
    egui::CollapsingHeader::new(
        RichText::new(format!("{title} ({})", filtered.len()))
            .color(p.overlay0)
            .strong()
            .size(10.5),
    )
    .id_salt(format!("sidebar_section_{title}"))
    .default_open(false)
    .show(ui, |ui| {
        for item in filtered {
            let resp = ui.add(
                egui::Button::new(RichText::new(item).color(p.subtext1).size(12.0)).frame(false),
            );
            if resp.clicked() {
                on_click(item);
            }
        }
    });
}

fn draw_pagination_controls(
    ui: &mut egui::Ui,
    table: &str,
    page: usize,
    has_more: bool,
    p: Palette,
) -> Option<(String, usize)> {
    if page == 0 && !has_more {
        return None;
    }
    let mut target = None;
    ui.add_space(6.0);
    if page > 0
        && ghost_button(ui, "‹ Prev", p.subtext1, 11.5)
            .on_hover_text("Previous page")
            .clicked()
    {
        target = Some((table.to_string(), page - 1));
    }
    ui.label(
        RichText::new(format!("Page {}", page + 1))
            .color(p.overlay0)
            .monospace()
            .size(11.0),
    );
    if has_more
        && ghost_button(ui, "Next ›", p.subtext1, 11.5)
            .on_hover_text("Next page")
            .clicked()
    {
        target = Some((table.to_string(), page + 1));
    }
    target
}

fn draw_plan_node(ui: &mut egui::Ui, node: &PlanNode, salt: &str, p: Palette) {
    let header = egui::RichText::new(&node.operator)
        .color(p.keyword)
        .monospace()
        .strong()
        .size(12.0);
    if node.children.is_empty() {
        ui.horizontal(|ui| {
            ui.label(header);
            if !node.detail.is_empty() {
                ui.label(
                    RichText::new(&node.detail)
                        .color(p.subtext0)
                        .monospace()
                        .size(11.5),
                );
            }
        });
    } else {
        egui::CollapsingHeader::new(header)
            .id_salt(format!("plan_node_{salt}"))
            .default_open(true)
            .show(ui, |ui| {
                if !node.detail.is_empty() {
                    ui.label(
                        RichText::new(&node.detail)
                            .color(p.subtext0)
                            .monospace()
                            .size(11.0),
                    );
                }
                for (i, child) in node.children.iter().enumerate() {
                    draw_plan_node(ui, child, &format!("{salt}_{i}"), p);
                }
            });
    }
}

fn draw_sidebar_stats(
    ui: &mut egui::Ui,
    p: Palette,
    st: TableStats,
    run_vacuum: &mut bool,
    run_describe: &mut bool,
) {
    let r = ui.available_rect_before_wrap();
    ui.painter()
        .hline(r.x_range(), r.top(), Stroke::new(1.0, p.border));
    ui.add_space(8.0);
    ui.label(
        RichText::new("STORAGE")
            .color(p.overlay0)
            .strong()
            .size(10.5),
    );
    ui.add_space(4.0);
    ui.label(
        RichText::new(format!(
            "{} files · {} · age {}",
            st.file_count,
            format_bytes(st.total_bytes),
            format_age(st.oldest_file_age_secs)
        ))
        .color(p.subtext0)
        .monospace()
        .size(10.5),
    );
    if st.deletion_vectors > 0 {
        ui.label(
            RichText::new(format!("{} deletion vectors", st.deletion_vectors))
                .color(p.number)
                .monospace()
                .size(10.5),
        );
    }
    ui.add_space(4.0);
    ui.horizontal(|ui| {
        if ghost_button(ui, "Describe", p.subtext1, 11.0).clicked() {
            *run_describe = true;
        }
        if ghost_button(ui, "VACUUM", p.accent1, 11.0)
            .on_hover_text("Compact Parquet files for this table")
            .clicked()
        {
            *run_vacuum = true;
        }
    });
}

#[expect(
    clippy::cast_precision_loss,
    reason = "human-readable display formatting of byte counts"
)]
fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.1} GB", b / GB)
    } else if b >= MB {
        format!("{:.1} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

fn format_age(secs: u64) -> String {
    if secs >= 86_400 {
        format!("{}d", secs / 86_400)
    } else if secs >= 3_600 {
        format!("{}h", secs / 3_600)
    } else if secs >= 60 {
        format!("{}m", secs / 60)
    } else {
        format!("{secs}s")
    }
}

fn draw_sidebar_schema(ui: &mut egui::Ui, p: Palette, cols: &[(String, String)]) {
    ui.label(
        RichText::new("SCHEMA")
            .color(p.overlay0)
            .strong()
            .size(10.5),
    );
    ui.add_space(6.0);

    ScrollArea::vertical()
        .id_salt("sidebar_schema_scroll")
        .auto_shrink([false, false])
        .show(ui, |ui| {
            for (col_name, dtype) in cols {
                ui.horizontal(|ui| {
                    ui.label(RichText::new(col_name).color(p.text).monospace().size(12.0));
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(
                            RichText::new(dtype.to_ascii_uppercase())
                                .color(p.overlay0)
                                .monospace()
                                .size(10.5),
                        );
                    });
                });
                ui.add_space(2.0);
            }
        });
}

fn draw_s3_fields(ui: &mut egui::Ui, dialog: &mut OpenDbDialog, p: Palette) {
    egui::Grid::new("s3_conn_grid")
        .num_columns(2)
        .spacing([12.0, 8.0])
        .show(ui, |ui| {
            ui.label(RichText::new("S3 URL").color(p.subtext0).size(12.0));
            styled_input(ui, &mut dialog.s3_url, None, 380.0, "s3://bucket/prefix", p);
            ui.end_row();

            ui.label(RichText::new("Endpoint").color(p.subtext0).size(12.0));
            styled_input(
                ui,
                &mut dialog.s3_endpoint,
                None,
                380.0,
                "http://localhost:9000 (optional)",
                p,
            );
            ui.end_row();

            ui.label(RichText::new("Region").color(p.subtext0).size(12.0));
            styled_input(ui, &mut dialog.s3_region, None, 180.0, "us-east-1", p);
            ui.end_row();

            ui.label(RichText::new("WAL Dir").color(p.subtext0).size(12.0));
            ui.horizontal(|ui| {
                styled_input(
                    ui,
                    &mut dialog.wal_dir,
                    None,
                    290.0,
                    "optional local directory",
                    p,
                );
                if secondary_button(ui, "Browse…", p).clicked()
                    && let Some(folder) = rfd::FileDialog::new().pick_folder()
                {
                    dialog.wal_dir = folder.display().to_string();
                }
            });
            ui.end_row();

            ui.label("");
            ui.checkbox(&mut dialog.s3_allow_http, "Allow plain HTTP");
            ui.end_row();
        });
}

struct TableInteraction {
    clicked_col: Option<usize>,
    clicked_cell: Option<(usize, usize)>,
    inspect_cell: Option<(usize, usize)>,
    copy_toast: Option<String>,
}

type TableResult = (
    Option<usize>,
    Option<(usize, usize)>,
    Option<(usize, usize)>,
    Option<String>,
);

fn render_results_table(
    ui: &mut egui::Ui,
    tab: &crate::tabs::QueryTab,
    table_name: &str,
    h_skip: usize,
    scroll_row: Option<usize>,
    p: Palette,
    row_count: usize,
) -> TableResult {
    let visible_headers = &tab.results.headers[h_skip..];
    let visible_widths = &tab.results.column_char_widths[h_skip..];
    let visible_numeric = &tab.results.numeric_columns[h_skip..];
    let active_sort = tab.results.sort();
    let mut act = TableInteraction {
        clicked_col: None,
        clicked_cell: None,
        inspect_cell: None,
        copy_toast: None,
    };

    ScrollArea::horizontal()
        .id_salt("results_h_scroll")
        .auto_shrink([false, false])
        .show(ui, |ui| {
            let mut builder = TableBuilder::new(ui)
                .id_salt("results_table")
                .striped(false)
                .resizable(true)
                .sense(Sense::click())
                .cell_layout(Layout::left_to_right(Align::Center));

            for &char_w in visible_widths {
                #[expect(
                    clippy::cast_precision_loss,
                    reason = "column width heuristic in logical pixels"
                )]
                let px = (char_w.clamp(4, 48) as f32).mul_add(8.6, 36.0);
                builder = builder.column(Column::initial(px).at_least(64.0).clip(true));
            }
            if let Some(row_idx) = scroll_row {
                builder = builder.scroll_to_row(row_idx, None);
            }

            builder
                .header(HEADER_HEIGHT, |mut header| {
                    for (col_idx, col_name) in visible_headers.iter().enumerate() {
                        let abs_col = h_skip + col_idx;
                        let is_num = visible_numeric.get(col_idx).copied().unwrap_or(false);
                        let sort_dir = active_sort
                            .filter(|s| s.column == abs_col)
                            .map(|s| s.direction);
                        let col_type = tab.results.column_type(abs_col);
                        let (_, header_resp) = header.col(|ui| {
                            draw_header_cell(ui, col_name, col_type, is_num, sort_dir, p);
                        });
                        let resp = header_resp
                            .on_hover_cursor(egui::CursorIcon::PointingHand)
                            .on_hover_text(header_tooltip(col_name, col_type, sort_dir));
                        if resp.clicked() {
                            act.clicked_col = Some(abs_col);
                        }
                        resp.context_menu(|ui| {
                            draw_header_context_menu(ui, col_name, abs_col, &mut act);
                        });
                    }
                })
                .body(|body| {
                    body.rows(ROW_HEIGHT, row_count, |mut row| {
                        render_result_row(
                            &mut row,
                            tab,
                            table_name,
                            h_skip,
                            visible_numeric,
                            p,
                            &mut act,
                        );
                    });
                });
        });

    (
        act.clicked_col,
        act.clicked_cell,
        act.inspect_cell,
        act.copy_toast,
    )
}

fn render_result_row(
    row: &mut egui_extras::TableRow<'_, '_>,
    tab: &crate::tabs::QueryTab,
    table_name: &str,
    h_skip: usize,
    visible_numeric: &[bool],
    p: Palette,
    act: &mut TableInteraction,
) {
    let row_idx = row.index();
    let is_selected = tab.selected_row == Some(row_idx);
    let Some(data_row) = tab.results.row(row_idx) else {
        return;
    };
    for (col_idx, val) in data_row.iter().skip(h_skip).enumerate() {
        let abs_col = h_skip + col_idx;
        let is_num = visible_numeric.get(col_idx).copied().unwrap_or(false);
        let is_active_cell = is_selected && tab.selected_col == Some(abs_col);
        let (_, cell_resp) = row.col(|ui| {
            let rect = ui.max_rect();
            if is_selected {
                let bg = if is_active_cell {
                    p.surface1
                } else {
                    p.surface0
                };
                ui.painter().rect_filled(rect, CornerRadius::ZERO, bg);
            }
            ui.painter().hline(
                rect.x_range(),
                rect.bottom(),
                Stroke::new(1.0, p.border.gamma_multiply(0.7)),
            );
            let layout = if is_num {
                Layout::right_to_left(Align::Center)
            } else {
                Layout::left_to_right(Align::Center)
            };
            ui.with_layout(layout, |ui| {
                ui.add_space(12.0);
                let kind = tab.results.cell_kind_at(row_idx, abs_col, val);
                draw_cell(ui, val, kind, p);
            });
        });
        if cell_resp.double_clicked() {
            act.inspect_cell = Some((row_idx, abs_col));
        } else if cell_resp.clicked() {
            act.clicked_cell = Some((row_idx, abs_col));
        }
        cell_resp.context_menu(|ui| {
            if ui.button("Inspect row").clicked() {
                act.inspect_cell = Some((row_idx, abs_col));
                ui.close();
            }
            if let Some(msg) =
                draw_cell_context_menu(ui, &tab.results, row_idx, abs_col, val, table_name)
            {
                act.copy_toast = Some(msg);
                ui.close();
            }
        });
    }
}

fn draw_header_context_menu(
    ui: &mut egui::Ui,
    col_name: &str,
    abs_col: usize,
    act: &mut TableInteraction,
) {
    if ui.button("Copy column name").clicked() {
        ui.ctx().copy_text(col_name.to_string());
        act.copy_toast = Some(format!("Copied column {col_name}"));
        ui.close();
    }
    if ui.button("Toggle sort").clicked() {
        act.clicked_col = Some(abs_col);
        ui.close();
    }
}

fn draw_cell_context_menu(
    ui: &mut egui::Ui,
    results: &QueryResults,
    row_idx: usize,
    col_idx: usize,
    value: &str,
    table_name: &str,
) -> Option<String> {
    if ui.button("Copy cell").clicked() {
        ui.ctx().copy_text(value.to_string());
        return Some("Copied cell".to_string());
    }
    if ui.button("Copy row as CSV").clicked()
        && let Some(csv) = format_row_csv(results, row_idx)
    {
        ui.ctx().copy_text(csv);
        return Some("Copied row as CSV".to_string());
    }
    if ui.button("Copy row as JSON").clicked()
        && let Some(json) = format_row_json(results, row_idx)
    {
        ui.ctx().copy_text(json);
        return Some("Copied row as JSON".to_string());
    }
    if ui.button("Copy row as SQL INSERT").clicked()
        && let Some(sql) = format_row_sql(results, row_idx, table_name)
    {
        ui.ctx().copy_text(sql);
        return Some("Copied row as SQL INSERT".to_string());
    }
    if let Some(col_name) = results.headers.get(col_idx)
        && ui.button("Copy column name").clicked()
    {
        ui.ctx().copy_text(col_name.clone());
        return Some(format!("Copied column {col_name}"));
    }
    None
}

fn header_tooltip(
    col_name: &str,
    col_type: Option<&str>,
    sort_dir: Option<SortDirection>,
) -> String {
    let action = match sort_dir {
        None => "Click to sort ascending",
        Some(SortDirection::Ascending) => "Click to sort descending",
        Some(SortDirection::Descending) => "Click to clear sort",
    };
    col_type.map_or_else(
        || action.to_string(),
        |ty| format!("{col_name}: {ty}\n{action}"),
    )
}

fn draw_header_cell(
    ui: &mut egui::Ui,
    col_name: &str,
    col_type: Option<&str>,
    is_num: bool,
    sort_dir: Option<SortDirection>,
    p: Palette,
) {
    let rect = ui.max_rect();
    let hovered = ui.rect_contains_pointer(rect);
    if hovered {
        ui.painter()
            .rect_filled(rect, CornerRadius::ZERO, p.surface0.gamma_multiply(0.6));
    } else if p.is_light {
        ui.painter().rect_filled(rect, CornerRadius::ZERO, p.mantle);
    }
    let border_color = if sort_dir.is_some() {
        p.accent1
    } else {
        p.border
    };
    ui.painter().hline(
        rect.x_range(),
        rect.bottom(),
        Stroke::new(1.0, border_color),
    );
    let label_color = if sort_dir.is_some() || hovered {
        p.text
    } else {
        p.subtext0
    };
    let name_text = RichText::new(col_name)
        .color(label_color)
        .monospace()
        .size(11.5);
    let name_text = if sort_dir.is_some() {
        name_text.strong()
    } else {
        name_text
    };

    if is_num {
        ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
            ui.add_space(12.0);
            if let Some(dir) = sort_dir {
                ui.label(RichText::new(dir.indicator()).color(p.accent1).size(10.0));
                ui.add_space(4.0);
            }
            ui.label(name_text);
            if let Some(ty) = col_type {
                ui.add_space(4.0);
                ui.label(RichText::new(ty).color(p.overlay0).monospace().size(9.5));
            }
        });
    } else {
        ui.with_layout(Layout::left_to_right(Align::Center), |ui| {
            ui.add_space(12.0);
            ui.label(name_text);
            if let Some(ty) = col_type {
                ui.add_space(4.0);
                ui.label(RichText::new(ty).color(p.overlay0).monospace().size(9.5));
            }
            if let Some(dir) = sort_dir {
                ui.add_space(4.0);
                ui.label(RichText::new(dir.indicator()).color(p.accent1).size(10.0));
            }
        });
    }
}

fn draw_recent_databases(ui: &mut egui::Ui, entries: &[String], p: Palette) -> Option<String> {
    if entries.is_empty() {
        return None;
    }
    ui.add_space(16.0);
    let r = ui.available_rect_before_wrap();
    ui.painter()
        .hline(r.x_range(), r.top(), Stroke::new(1.0, p.border));
    ui.add_space(12.0);
    ui.label(
        RichText::new("RECENT")
            .color(p.overlay0)
            .strong()
            .size(10.5),
    );
    ui.add_space(6.0);

    let mut chosen = None;
    for entry in entries.iter().take(5) {
        let name = display_name(entry);
        let sub = display_subtitle(entry);
        let (row_rect, row_resp) =
            ui.allocate_exact_size(vec2(ui.available_width(), 32.0), Sense::click());
        if row_resp.hovered() {
            ui.painter()
                .rect_filled(row_rect, CornerRadius::same(6), p.surface0);
        }
        let is_mem = entry == ":memory:";
        let icon = if is_mem { "◌" } else { "□" };
        ui.painter().text(
            pos2(row_rect.left() + 8.0, row_rect.center().y),
            egui::Align2::LEFT_CENTER,
            icon,
            FontId::proportional(13.0),
            p.subtext0,
        );
        ui.painter().text(
            pos2(row_rect.left() + 28.0, row_rect.center().y),
            egui::Align2::LEFT_CENTER,
            &name,
            FontId::proportional(13.0),
            p.text,
        );
        ui.painter().text(
            pos2(row_rect.right() - 8.0, row_rect.center().y),
            egui::Align2::RIGHT_CENTER,
            &sub,
            FontId::monospace(11.5),
            if is_mem { p.overlay0 } else { p.accent1 },
        );
        if row_resp.clicked() {
            chosen = Some(entry.clone());
        }
    }
    chosen
}

#[derive(Default)]
struct HistoryActions {
    insert_sql: Option<String>,
    run_sql: Option<String>,
    save_sql: Option<String>,
    remove_saved: Option<usize>,
}

fn draw_saved_query_row(
    ui: &mut egui::Ui,
    idx: usize,
    name: &str,
    sql: &str,
    p: Palette,
    actions: &mut HistoryActions,
) {
    Frame::NONE
        .fill(p.base)
        .stroke(Stroke::new(1.0, p.border))
        .corner_radius(CornerRadius::same(6))
        .inner_margin(Margin::symmetric(10, 8))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                ui.label(RichText::new(name).color(p.accent1).strong().size(12.0));
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if ghost_button(ui, "Delete", p.error, 11.0).clicked() {
                        actions.remove_saved = Some(idx);
                    }
                    if ghost_button(ui, "Run", p.success, 11.0).clicked() {
                        actions.run_sql = Some(sql.to_string());
                    }
                    if ghost_button(ui, "Insert", p.subtext1, 11.0).clicked() {
                        actions.insert_sql = Some(sql.to_string());
                    }
                });
            });
            ui.label(RichText::new(sql).color(p.text).monospace().size(11.5));
        });
    ui.add_space(6.0);
}

fn draw_history_entry_row(
    ui: &mut egui::Ui,
    sql: &str,
    meta: Option<&str>,
    is_saved: bool,
    p: Palette,
    actions: &mut HistoryActions,
) {
    Frame::NONE
        .fill(p.base)
        .stroke(Stroke::new(1.0, p.border))
        .corner_radius(CornerRadius::same(6))
        .inner_margin(Margin::symmetric(10, 7))
        .show(ui, |ui| {
            ui.horizontal(|ui| {
                if let Some(m) = meta {
                    ui.label(RichText::new(m).color(p.overlay0).monospace().size(10.5));
                }
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if ghost_button(ui, "Run", p.success, 11.0).clicked() {
                        actions.run_sql = Some(sql.to_string());
                    }
                    if ghost_button(ui, "Insert", p.subtext1, 11.0).clicked() {
                        actions.insert_sql = Some(sql.to_string());
                    }
                    let star = if is_saved { "★" } else { "☆" };
                    let color = if is_saved { p.accent1 } else { p.overlay0 };
                    if ghost_button(ui, star, color, 12.0).clicked() {
                        actions.save_sql = Some(sql.to_string());
                    }
                });
            });
            ui.label(RichText::new(sql).color(p.text).monospace().size(11.5));
        });
    ui.add_space(6.0);
}

fn draw_divider(ui: &egui::Ui, p: Palette) {
    let r = ui.available_rect_before_wrap();
    ui.painter()
        .hline(r.x_range(), r.top(), Stroke::new(1.0, p.border));
}

const fn theme_short_label(theme: ThemeChoice) -> &'static str {
    match theme {
        ThemeChoice::Potato => "Potato",
        ThemeChoice::CatppuccinMocha => "Catppuccin",
        ThemeChoice::EditorialLight => "Light",
    }
}

const ALL_THEMES: [ThemeChoice; 3] = [
    ThemeChoice::Potato,
    ThemeChoice::CatppuccinMocha,
    ThemeChoice::EditorialLight,
];

const ALL_LAYOUTS: [LayoutOrder; 2] = [LayoutOrder::ResultsTop, LayoutOrder::QueryTop];

fn draw_appearance_settings(
    ui: &mut egui::Ui,
    settings: &mut crate::settings::AppSettings,
    new_theme: &mut ThemeChoice,
    p: Palette,
) -> bool {
    let mut changed = false;
    ui.label(
        RichText::new("APPEARANCE")
            .color(p.overlay0)
            .strong()
            .size(10.5),
    );
    ui.add_space(6.0);

    ui.label(RichText::new("Theme").color(p.subtext0).size(12.0));
    ui.add_space(3.0);
    segmented_control(ui, &ALL_THEMES, new_theme, theme_short_label, p);
    ui.add_space(8.0);

    ui.label(RichText::new("SQL position").color(p.subtext0).size(12.0));
    ui.add_space(3.0);
    let prev_layout = settings.layout_order;
    segmented_control(
        ui,
        &ALL_LAYOUTS,
        &mut settings.layout_order,
        LayoutOrder::label,
        p,
    );
    changed |= settings.layout_order != prev_layout;
    ui.add_space(8.0);

    ui.horizontal(|ui| {
        changed |= ui
            .checkbox(&mut settings.sidebar_visible, "Show sidebar")
            .changed();
        ui.add_space(24.0);
        ui.label(RichText::new("Editor font").color(p.subtext0).size(12.0));
        if secondary_button_compact(ui, "−", p).clicked() {
            settings.font_size = (settings.font_size - 0.5).clamp(MIN_FONT_SIZE, MAX_FONT_SIZE);
            changed = true;
        }
        ui.label(
            RichText::new(format!("{:.1} px", settings.font_size))
                .color(p.text)
                .monospace()
                .size(12.0),
        );
        if secondary_button_compact(ui, "+", p).clicked() {
            settings.font_size = (settings.font_size + 0.5).clamp(MIN_FONT_SIZE, MAX_FONT_SIZE);
            changed = true;
        }
    });
    changed
}

fn draw_query_settings(
    ui: &mut egui::Ui,
    settings: &mut crate::settings::AppSettings,
    preview_limit_draft: &mut String,
    p: Palette,
) -> (bool, Option<bool>) {
    let mut changed = false;
    let mut timing_changed = None;
    ui.label(
        RichText::new("QUERY & DATA")
            .color(p.overlay0)
            .strong()
            .size(10.5),
    );
    ui.add_space(6.0);

    ui.horizontal(|ui| {
        ui.label(
            RichText::new("Preview row limit")
                .color(p.subtext0)
                .size(12.0),
        );
        styled_input(ui, preview_limit_draft, None, 96.0, "100", p);
        if let Ok(parsed) = preview_limit_draft.trim().parse::<usize>() {
            let clamped = parsed.clamp(MIN_PREVIEW_LIMIT, MAX_PREVIEW_LIMIT);
            if clamped != settings.preview_limit {
                settings.preview_limit = clamped;
                changed = true;
            }
        }
        for preset in [100usize, 500, 1000] {
            if ghost_button(ui, &preset.to_string(), p.subtext0, 11.5).clicked() {
                settings.preview_limit = preset;
                *preview_limit_draft = preset.to_string();
                changed = true;
            }
        }
    });
    ui.add_space(6.0);

    if ui
        .checkbox(
            &mut settings.show_timing,
            "Show detailed I/O timing (files & bytes scanned)",
        )
        .changed()
    {
        timing_changed = Some(settings.show_timing);
        changed = true;
    }

    changed |= ui
        .checkbox(
            &mut settings.execute_on_semicolon_enter,
            "Run query when pressing Enter after ';'",
        )
        .changed();

    changed |= ui
        .checkbox(
            &mut settings.keep_sql_after_run,
            "Keep SQL in editor after running",
        )
        .changed();

    ui.add_space(8.0);
    ui.label(
        RichText::new("Default export format")
            .color(p.subtext0)
            .size(12.0),
    );
    ui.add_space(3.0);
    let prev_fmt = settings.default_export_format;
    segmented_control(
        ui,
        &ExportFormat::ALL,
        &mut settings.default_export_format,
        ExportFormat::label,
        p,
    );
    changed |= settings.default_export_format != prev_fmt;

    (changed, timing_changed)
}

fn secondary_button_compact(ui: &mut egui::Ui, label: &str, p: Palette) -> egui::Response {
    ui.add(
        egui::Button::new(RichText::new(label).color(p.text).size(13.0))
            .fill(p.surface0)
            .stroke(Stroke::new(1.0, p.border))
            .corner_radius(CornerRadius::same(6))
            .min_size(vec2(26.0, 24.0)),
    )
}

fn draw_cell(ui: &mut egui::Ui, value: &str, kind: CellKind, p: Palette) {
    match kind {
        CellKind::Null => {
            ui.label(
                RichText::new(value)
                    .color(p.overlay0)
                    .italics()
                    .monospace()
                    .size(12.5),
            );
        }
        CellKind::Bool if p.is_light => {
            Frame::NONE
                .fill(p.success_pill_bg)
                .corner_radius(CornerRadius::same(10))
                .inner_margin(Margin::symmetric(8, 2))
                .show(ui, |ui| {
                    ui.label(RichText::new(value).color(p.success).monospace().size(11.5));
                });
        }
        CellKind::Bool => {
            ui.label(RichText::new(value).color(p.success).monospace().size(12.5));
        }
        CellKind::Number => {
            ui.label(RichText::new(value).color(p.number).monospace().size(12.5));
        }
        CellKind::Text => {
            ui.label(RichText::new(value).color(p.text).monospace().size(12.5));
        }
    }
}

fn apply_completion_slice(text: &mut String, comp: &mut Completion, replacement: &str) {
    let start = comp.start_byte.min(text.len());
    let end = comp.end_byte.min(text.len()).max(start);
    text.replace_range(start..end, replacement);
    comp.end_byte = start + replacement.len();
}
