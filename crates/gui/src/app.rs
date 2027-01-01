//! Main `eframe::App` implementation for the `PotatoDB` desktop GUI.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use egui::text::{CCursor, CCursorRange};
use egui::{
    Align, CentralPanel, Color32, CornerRadius, FontId, Frame, Id, Key, Layout, Margin, Modifiers,
    Panel, RichText, ScrollArea, Stroke, TextEdit, Vec2, ViewportCommand,
};
use egui_extras::{Column, TableBuilder};

use crate::completion::{
    Completion, build_candidates, byte_to_char_index, char_to_byte_index, word_before_cursor,
};
use crate::connection::{ConnectionConfig, ConnectionMode};
use crate::error::Error;
use crate::export::{ExportFormat, format_export, replace_extension};
use crate::history::{History, HistoryStep};
use crate::results::{CellKind, QueryResults, classify_cell};
use crate::sql::{highlight_sql_job, should_execute_on_enter, strip_sql_comments};
use crate::theme::{Palette, ThemeChoice, apply_palette};
use crate::worker::{DbCommand, DbEvent, DbHandle};

const TOAST_DURATION: Duration = Duration::from_secs(3);
const SIDEBAR_HIDE_WIDTH: f32 = 520.0;
const SIDEBAR_DEFAULT_WIDTH: f32 = 240.0;
const MAX_COMPLETION_ITEMS: usize = 8;
const QUERY_EDITOR_ID: &str = "potatodb_sql_input";
const EXPORT_PATH_ID: &str = "potatodb_export_path";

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

#[derive(Default)]
struct PendingUi {
    cursor_char: Option<usize>,
    focus_query: bool,
    scroll_to_selected_row: bool,
}

/// Interactive desktop GUI state for `PotatoDB`.
pub struct PotatoApp {
    worker: DbHandle,
    focus: Focus,
    sql_input: String,
    cursor_char: usize,
    pending: PendingUi,
    results: QueryResults,
    selected_row: Option<usize>,
    results_h_scroll: usize,
    history: History,
    status: String,
    elapsed: String,
    busy: bool,
    show_timing: bool,
    tables: Vec<String>,
    selected_table: usize,
    schema_cache: HashMap<String, Vec<(String, String)>>,
    data_url: String,
    theme_choice: ThemeChoice,
    palette: Palette,
    modal: ModalKind,
    toast: Option<Toast>,
    export_path: String,
    export_format: ExportFormat,
    open_dialog: OpenDbDialog,
    completion: Option<Completion>,
    query_rect: egui::Rect,
}

impl PotatoApp {
    /// Creates the GUI application and starts connecting to `initial_config`.
    pub fn new(
        cc: &eframe::CreationContext<'_>,
        initial_config: ConnectionConfig,
        theme_choice: ThemeChoice,
    ) -> Result<Self, Error> {
        let palette = Palette::from_choice(theme_choice);
        apply_palette(&cc.egui_ctx, palette);

        let worker = DbHandle::spawn(cc.egui_ctx.clone())?;
        let data_url = initial_config.data_dir.clone();
        let open_dialog = OpenDbDialog::from_config(&initial_config);
        worker.send(DbCommand::Open(initial_config));

        Ok(Self {
            worker,
            focus: Focus::Query,
            sql_input: String::new(),
            cursor_char: 0,
            pending: PendingUi {
                focus_query: true,
                ..PendingUi::default()
            },
            results: QueryResults::default(),
            selected_row: None,
            results_h_scroll: 0,
            history: History::load_default(),
            status: "Opening database...".to_string(),
            elapsed: String::new(),
            busy: true,
            show_timing: false,
            tables: Vec::new(),
            selected_table: 0,
            schema_cache: HashMap::new(),
            data_url,
            theme_choice,
            palette,
            modal: ModalKind::None,
            toast: None,
            export_path: "results.csv".to_string(),
            export_format: ExportFormat::Csv,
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

    fn toggle_theme(&mut self, ctx: &egui::Context) {
        self.theme_choice = self.theme_choice.toggle();
        self.palette = Palette::from_choice(self.theme_choice);
        apply_palette(ctx, self.palette);
    }

    fn drain_worker_events(&mut self) {
        while let Some(event) = self.worker.try_recv() {
            match event {
                DbEvent::Opened { data_url, tables } => {
                    let has_tables = !tables.is_empty();
                    self.data_url.clone_from(&data_url);
                    self.tables = tables;
                    self.selected_table = 0;
                    self.schema_cache.clear();
                    self.results = QueryResults::default();
                    self.selected_row = None;
                    self.results_h_scroll = 0;
                    self.open_dialog.error = None;
                    self.open_dialog.connecting = false;
                    if self.modal == ModalKind::OpenDb {
                        self.modal = ModalKind::None;
                    }
                    self.busy = has_tables;
                    self.status = if has_tables {
                        "Loading...".to_string()
                    } else {
                        "Connected".to_string()
                    };
                    self.elapsed.clear();
                    self.set_toast(format!("Opened {data_url}"), false);
                }
                DbEvent::OpenFailed { data_url, error } => {
                    self.busy = false;
                    self.open_dialog.connecting = false;
                    let msg = if data_url.is_empty() {
                        error
                    } else {
                        format!("Failed to open {data_url}: {error}")
                    };
                    self.open_dialog.error = Some(msg.clone());
                    self.status = "Open failed".to_string();
                    self.results = QueryResults::from_error(&msg);
                    self.set_toast("Failed to open database".to_string(), true);
                }
                DbEvent::QueryFinished {
                    results,
                    status,
                    elapsed,
                    toast,
                    tables,
                    clear_schema_cache,
                } => {
                    self.busy = false;
                    self.selected_row = if results.row_count() > 0 {
                        Some(0)
                    } else {
                        None
                    };
                    self.pending.scroll_to_selected_row = self.selected_row.is_some();
                    self.results_h_scroll = 0;
                    self.results = results;
                    self.status = status;
                    self.elapsed = elapsed;
                    if let Some(msg) = toast {
                        self.set_toast(msg, false);
                    }
                    if clear_schema_cache {
                        self.schema_cache.clear();
                    }
                    if let Some(new_tables) = tables {
                        self.tables = new_tables;
                        if self.selected_table >= self.tables.len() {
                            self.selected_table = self.tables.len().saturating_sub(1);
                        }
                        if clear_schema_cache
                            && let Some(name) = self.tables.get(self.selected_table)
                        {
                            self.worker.send(DbCommand::LoadSchema(name.clone()));
                        }
                    }
                }
                DbEvent::SchemaLoaded {
                    table_name,
                    columns,
                } => {
                    self.schema_cache.insert(table_name, columns);
                }
                DbEvent::TimingChanged { enabled } => {
                    self.show_timing = enabled;
                }
            }
        }
    }

    fn execute_current_input(&mut self) {
        let raw = self.sql_input.clone();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return;
        }
        self.history.push(&raw);
        self.sql_input.clear();
        self.cursor_char = 0;
        self.pending.cursor_char = Some(0);
        self.completion = None;

        if trimmed.starts_with('\\') {
            self.dispatch_execute(trimmed.to_string());
            return;
        }
        let sql = strip_sql_comments(&raw);
        if !sql.is_empty() {
            self.dispatch_execute(sql);
        }
    }

    fn dispatch_execute(&mut self, sql: String) {
        self.busy = true;
        self.status = "Running...".to_string();
        self.worker.send(DbCommand::Execute(sql));
    }

    fn preview_selected_table(&mut self) {
        if let Some(name) = self.tables.get(self.selected_table).cloned() {
            self.busy = true;
            self.status = "Loading...".to_string();
            self.worker.send(DbCommand::PreviewTable(name));
        }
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

    fn open_export_modal(&mut self) {
        if self.results.has_tabular_data() {
            self.modal = ModalKind::Export;
        } else {
            self.set_toast("No results to export".to_string(), false);
        }
    }

    fn clear_results(&mut self) {
        self.results = QueryResults::default();
        self.selected_row = None;
        self.results_h_scroll = 0;
        self.status.clear();
        self.elapsed.clear();
    }

    fn perform_export(&mut self) {
        let table = self
            .tables
            .get(self.selected_table)
            .map_or("table", String::as_str);
        let content = format_export(&self.results, self.export_format, table);
        match std::fs::write(&self.export_path, content) {
            Ok(()) => self.set_toast(
                format!(
                    "Exported {} rows to {}",
                    self.results.row_count(),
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
            apply_completion_slice(&mut self.sql_input, comp, &next);
            let new_char = byte_to_char_index(&self.sql_input, comp.end_byte);
            self.cursor_char = new_char;
            self.pending.cursor_char = Some(new_char);
            return;
        }

        let (start_byte, prefix) = word_before_cursor(&self.sql_input, self.cursor_char);
        if prefix.is_empty() {
            return;
        }
        let candidates = build_candidates(&prefix, &self.tables, &self.schema_cache);
        if candidates.is_empty() {
            return;
        }
        let first = candidates[0].clone();
        let end_byte = char_to_byte_index(&self.sql_input, self.cursor_char);
        let mut comp = Completion {
            start_byte,
            end_byte,
            candidates,
            index: 0,
        };
        apply_completion_slice(&mut self.sql_input, &mut comp, &first);
        let new_char = byte_to_char_index(&self.sql_input, comp.end_byte);
        self.cursor_char = new_char;
        self.pending.cursor_char = Some(new_char);
        self.completion = Some(comp);
    }

    fn apply_completion_index(&mut self, idx: usize) {
        let Some(ref mut comp) = self.completion else {
            return;
        };
        if let Some(choice) = comp.candidates.get(idx).cloned() {
            comp.index = idx;
            apply_completion_slice(&mut self.sql_input, comp, &choice);
            let new_char = byte_to_char_index(&self.sql_input, comp.end_byte);
            self.cursor_char = new_char;
            self.pending.cursor_char = Some(new_char);
        }
        self.completion = None;
        self.pending.focus_query = true;
    }

    fn handle_shortcuts(&mut self, ctx: &egui::Context) {
        // Modal-specific shortcuts run first.
        match self.modal {
            ModalKind::Help => {
                let close = ctx.input_mut(|i| {
                    i.consume_key(Modifiers::NONE, Key::Escape)
                        || i.consume_key(Modifiers::NONE, Key::F1)
                        || i.consume_key(Modifiers::NONE, Key::Q)
                });
                if close {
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
            ModalKind::OpenDb => {
                if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Escape)) {
                    self.modal = ModalKind::None;
                }
                return;
            }
            ModalKind::None => {}
        }

        // Global shortcuts.
        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::Q)) {
            ctx.send_viewport_cmd(ViewportCommand::Close);
            return;
        }
        if self.focus != Focus::Query && ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Q)) {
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
        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::S)) {
            self.open_export_modal();
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::L)) {
            self.clear_results();
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::COMMAND, Key::O)) {
            self.open_dialog.error = None;
            self.modal = ModalKind::OpenDb;
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Escape)) {
            self.completion = None;
            return;
        }

        // Focus switching (Tab cycles in Sidebar/Results; Shift+Tab cycles backward everywhere).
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

        if should_execute_on_enter(&self.sql_input)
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
            self.sql_input.clear();
            self.cursor_char = 0;
            self.pending.cursor_char = Some(0);
            self.completion = None;
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::CTRL, Key::D)) {
            self.describe_selected_table();
            return;
        }

        // Navigate history when the cursor is on the first or last line.
        let cursor_byte = char_to_byte_index(&self.sql_input, self.cursor_char);
        let on_first_line = !self.sql_input[..cursor_byte].contains('\n');
        let on_last_line = !self.sql_input[cursor_byte..].contains('\n');

        if on_first_line && ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowUp)) {
            if let Some(entry) = self.history.previous().map(str::to_string) {
                self.cursor_char = entry.chars().count();
                self.sql_input = entry;
                self.pending.cursor_char = Some(self.cursor_char);
                self.completion = None;
            }
        } else if on_last_line && ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowDown))
        {
            match self.history.next_entry() {
                HistoryStep::Entry(entry) => {
                    self.sql_input = entry.to_string();
                    self.cursor_char = 0;
                    self.pending.cursor_char = Some(0);
                    self.completion = None;
                }
                HistoryStep::Cleared => {
                    self.sql_input.clear();
                    self.cursor_char = 0;
                    self.pending.cursor_char = Some(0);
                    self.completion = None;
                }
                HistoryStep::Inactive => {}
            }
        }
    }

    fn clear_to_line_start(&mut self) {
        let cursor_byte = char_to_byte_index(&self.sql_input, self.cursor_char);
        let line_start = self.sql_input[..cursor_byte]
            .rfind('\n')
            .map_or(0, |i| i + 1);
        self.sql_input.replace_range(line_start..cursor_byte, "");
        self.cursor_char = byte_to_char_index(&self.sql_input, line_start);
        self.pending.cursor_char = Some(self.cursor_char);
        self.completion = None;
    }

    fn clear_to_line_end(&mut self) {
        let cursor_byte = char_to_byte_index(&self.sql_input, self.cursor_char);
        let line_end = self.sql_input[cursor_byte..]
            .find('\n')
            .map_or(self.sql_input.len(), |i| cursor_byte + i);
        self.sql_input.replace_range(cursor_byte..line_end, "");
        self.pending.cursor_char = Some(self.cursor_char);
        self.completion = None;
    }

    fn handle_sidebar_shortcuts(&mut self, ctx: &egui::Context) {
        if self.tables.is_empty() {
            return;
        }
        if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowUp)) {
            self.selected_table = self.selected_table.saturating_sub(1);
            if let Some(name) = self.tables.get(self.selected_table)
                && !self.schema_cache.contains_key(name)
            {
                self.worker.send(DbCommand::LoadSchema(name.clone()));
            }
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowDown)) {
            self.selected_table = (self.selected_table + 1).min(self.tables.len() - 1);
            if let Some(name) = self.tables.get(self.selected_table)
                && !self.schema_cache.contains_key(name)
            {
                self.worker.send(DbCommand::LoadSchema(name.clone()));
            }
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Enter)) {
            self.preview_selected_table();
        }
    }

    fn handle_results_shortcuts(&mut self, ctx: &egui::Context) {
        let row_count = self.results.row_count();
        if row_count == 0 {
            return;
        }
        let max_row = row_count - 1;
        let page = 12usize;

        let mut moved = false;
        if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowUp)) {
            self.selected_row = Some(self.selected_row.unwrap_or(0).saturating_sub(1));
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowDown)) {
            self.selected_row = Some(self.selected_row.map_or(0, |r| (r + 1).min(max_row)));
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::PageUp)) {
            self.selected_row = Some(self.selected_row.unwrap_or(0).saturating_sub(page));
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::PageDown)) {
            self.selected_row = Some(self.selected_row.map_or(0, |r| (r + page).min(max_row)));
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::Home)) {
            self.selected_row = Some(0);
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::End)) {
            self.selected_row = Some(max_row);
            moved = true;
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowLeft)) {
            self.results_h_scroll = self.results_h_scroll.saturating_sub(1);
        } else if ctx.input_mut(|i| i.consume_key(Modifiers::NONE, Key::ArrowRight)) {
            let max_col = self.results.headers.len().saturating_sub(1);
            self.results_h_scroll = (self.results_h_scroll + 1).min(max_col);
        }

        if moved {
            self.pending.scroll_to_selected_row = true;
        }
    }

    fn draw_title_bar(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        let frame = Frame::NONE
            .fill(p.mantle)
            .inner_margin(Margin::symmetric(10, 6))
            .stroke(Stroke::new(1.0, p.surface1));

        Panel::top("top_title_bar").frame(frame).show(ui, |ui| {
            ui.horizontal(|ui| {
                // Brand badge matching TUI's `pdb` pill.
                Frame::NONE
                    .fill(p.accent2)
                    .corner_radius(CornerRadius::same(3))
                    .inner_margin(Margin::symmetric(6, 2))
                    .show(ui, |ui| {
                        ui.label(
                            RichText::new("pdb")
                                .color(p.crust)
                                .strong()
                                .monospace()
                                .size(13.0),
                        );
                    });

                ui.add_space(6.0);
                ui.label(
                    RichText::new(format!("PotatoDB: {}", self.data_url))
                        .color(p.subtext0)
                        .size(13.0),
                );

                if self.busy {
                    ui.add_space(6.0);
                    ui.spinner();
                }

                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if ui.button(format!("[{}]", p.name)).clicked() {
                        let ctx = ui.ctx().clone();
                        self.toggle_theme(&ctx);
                    }
                    if ui
                        .button("Help")
                        .on_hover_text("Keybindings (F1)")
                        .clicked()
                    {
                        self.modal = ModalKind::Help;
                    }
                    if ui
                        .button("Export")
                        .on_hover_text("Export results (Ctrl+S)")
                        .clicked()
                    {
                        self.open_export_modal();
                    }
                    let timing_label = if self.show_timing {
                        "Timing: ON"
                    } else {
                        "Timing: OFF"
                    };
                    if ui
                        .button(timing_label)
                        .on_hover_text("Toggle query I/O metrics (\\timing)")
                        .clicked()
                    {
                        self.worker.send(DbCommand::ToggleTiming);
                    }
                    if ui
                        .button("Open...")
                        .on_hover_text("Open a local, in-memory, or S3 PotatoDB (Ctrl+O)")
                        .clicked()
                    {
                        self.open_dialog.error = None;
                        self.modal = ModalKind::OpenDb;
                    }
                });
            });
        });
    }

    fn draw_status_bar(&self, ui: &mut egui::Ui) {
        let p = self.palette;
        let frame = Frame::NONE
            .fill(p.mantle)
            .inner_margin(Margin::symmetric(10, 4))
            .stroke(Stroke::new(1.0, p.surface1));

        Panel::bottom("bottom_status_bar")
            .frame(frame)
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    if let Some(toast) = &self.toast {
                        let color = if toast.is_error { p.error } else { p.success };
                        ui.label(
                            RichText::new(&toast.message)
                                .color(color)
                                .strong()
                                .size(12.0),
                        );
                    } else if !self.status.is_empty() {
                        let text = if self.elapsed.is_empty() {
                            self.status.clone()
                        } else {
                            format!("{} ({})", self.status, self.elapsed)
                        };
                        ui.label(RichText::new(text).color(p.subtext0).strong().size(12.0));
                    }

                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        ui.label(
                            RichText::new(
                                "F1:help  Tab:focus  Ctrl+S:export  Ctrl+O:open  Ctrl+Q:quit",
                            )
                            .color(p.overlay0)
                            .size(11.5),
                        );
                    });
                });
            });
    }

    fn draw_query_panel(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        let focused = self.focus == Focus::Query;
        let border_color = if focused { p.accent2 } else { p.surface1 };
        let frame = Frame::NONE
            .fill(p.base)
            .inner_margin(Margin::symmetric(8, 6))
            .stroke(Stroke::new(1.0, border_color));

        let resp = Panel::bottom("bottom_query_panel")
            .resizable(true)
            .default_size(120.0)
            .min_size(80.0)
            .max_size(320.0)
            .frame(frame)
            .show(ui, |ui| {
                ui.horizontal(|ui| {
                    ui.label(
                        RichText::new(format!(
                            "SQL (history: {}) [; or F5 to run]",
                            self.history.len()
                        ))
                        .color(if focused { p.accent2 } else { p.subtext0 })
                        .strong()
                        .size(12.0),
                    );
                    ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                        let can_run = !self.sql_input.trim().is_empty() && !self.busy;
                        if ui
                            .add_enabled(can_run, egui::Button::new("Run"))
                            .on_hover_text("Execute query (F5 / Ctrl+Enter)")
                            .clicked()
                        {
                            self.execute_current_input();
                        }
                        if ui
                            .button("Clear")
                            .on_hover_text("Clear SQL input (Ctrl+W)")
                            .clicked()
                        {
                            self.sql_input.clear();
                            self.cursor_char = 0;
                            self.pending.cursor_char = Some(0);
                            self.completion = None;
                        }
                    });
                });

                ui.add_space(4.0);

                let font_id = FontId::monospace(13.5);
                let mut layouter = |ui: &egui::Ui, buf: &dyn egui::TextBuffer, wrap_width: f32| {
                    let job = highlight_sql_job(buf.as_str(), &font_id, p, wrap_width);
                    ui.ctx().fonts_mut(|f| f.layout_job(job))
                };

                let editor_id = Id::unique(QUERY_EDITOR_ID);
                let mut output = ScrollArea::vertical()
                    .id_salt("query_scroll")
                    .auto_shrink([false, false])
                    .show(ui, |ui| {
                        TextEdit::multiline(&mut self.sql_input)
                            .id(editor_id)
                            .desired_width(f32::INFINITY)
                            .desired_rows(3)
                            .font(FontId::monospace(13.5))
                            .hint_text("Type a SQL query here...")
                            .lock_focus(true)
                            .layouter(&mut layouter)
                            .show(ui)
                    })
                    .inner;

                if let Some(target_char) = self.pending.cursor_char.take() {
                    let clamped = target_char.min(self.sql_input.chars().count());
                    let range = CCursorRange::one(CCursor::new(clamped));
                    output.state.cursor.set_char_range(Some(range));
                    output.state.store(ui.ctx(), editor_id);
                } else if let Some(range) = output.state.cursor.char_range() {
                    self.cursor_char = range.primary.index.into();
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
                }
            });

        self.query_rect = resp.response.rect;
    }

    fn draw_sidebar(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        let focused = self.focus == Focus::Sidebar;
        let border_color = if focused { p.accent2 } else { p.surface1 };
        let frame = Frame::NONE
            .fill(p.base)
            .inner_margin(Margin::symmetric(8, 6))
            .stroke(Stroke::new(1.0, border_color));

        Panel::left("left_sidebar")
            .resizable(true)
            .default_size(SIDEBAR_DEFAULT_WIDTH)
            .min_size(160.0)
            .max_size(460.0)
            .frame(frame)
            .show(ui, |ui| {
                let total_h = ui.available_height();
                let schema = self
                    .tables
                    .get(self.selected_table)
                    .and_then(|name| self.schema_cache.get(name))
                    .cloned();
                let has_schema = schema.as_ref().is_some_and(|s| !s.is_empty());
                let tables_h = if has_schema {
                    (total_h * 0.5).max(80.0)
                } else {
                    total_h
                };

                // Tables section
                ui.allocate_ui(Vec2::new(ui.available_width(), tables_h), |ui| {
                    ui.label(
                        RichText::new(format!("Tables ({})", self.tables.len()))
                            .color(if focused { p.accent2 } else { p.subtext0 })
                            .strong()
                            .size(12.5),
                    );
                    ui.add_space(4.0);

                    ScrollArea::vertical()
                        .id_salt("sidebar_tables_scroll")
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            if self.tables.is_empty() {
                                ui.label(
                                    RichText::new("  (no tables)").color(p.overlay0).italics(),
                                );
                                return;
                            }
                            let mut clicked_idx = None;
                            for (i, name) in self.tables.iter().enumerate() {
                                let selected = i == self.selected_table;
                                let label = if selected {
                                    RichText::new(format!("► {name}")).color(p.accent2).strong()
                                } else {
                                    RichText::new(format!("  {name}")).color(p.subtext1)
                                };
                                let resp = ui.selectable_label(selected, label);
                                if resp.clicked() || resp.double_clicked() {
                                    clicked_idx = Some(i);
                                }
                            }
                            if let Some(i) = clicked_idx {
                                self.focus = Focus::Sidebar;
                                self.selected_table = i;
                                self.preview_selected_table();
                            }
                        });
                });

                // Schema section
                if let Some(cols) = schema
                    && !cols.is_empty()
                {
                    ui.separator();
                    ui.label(
                        RichText::new("Schema")
                            .color(if focused { p.accent2 } else { p.subtext0 })
                            .strong()
                            .size(12.5),
                    );
                    ui.add_space(4.0);

                    ScrollArea::vertical()
                        .id_salt("sidebar_schema_scroll")
                        .auto_shrink([false, false])
                        .show(ui, |ui| {
                            for (col_name, dtype) in &cols {
                                ui.horizontal_wrapped(|ui| {
                                    ui.spacing_mut().item_spacing.x = 0.0;
                                    ui.label(RichText::new(col_name).color(p.accent1).monospace());
                                    ui.label(RichText::new(" : ").color(p.overlay0).monospace());
                                    ui.label(RichText::new(dtype).color(p.subtext0).monospace());
                                });
                            }
                        });
                }
            });
    }

    fn draw_results_panel(&mut self, ui: &mut egui::Ui) {
        let p = self.palette;
        let focused = self.focus == Focus::Results;
        let border_color = if focused { p.accent2 } else { p.surface1 };
        let frame = Frame::NONE
            .fill(p.base)
            .inner_margin(Margin::symmetric(8, 6))
            .stroke(Stroke::new(1.0, border_color));

        let resp = CentralPanel::default().frame(frame).show(ui, |ui| {
            let row_count = self.results.row_count();
            let title = self.results_title(row_count);
            ui.label(
                RichText::new(title)
                    .color(if focused { p.accent2 } else { p.subtext0 })
                    .strong()
                    .size(12.5),
            );
            ui.add_space(4.0);

            if let Some(msg) = &self.results.message {
                let color = if self.results.is_error {
                    p.error
                } else {
                    p.success
                };
                ScrollArea::both()
                    .id_salt("results_message_scroll")
                    .show(ui, |ui| {
                        let mut text = RichText::new(msg).color(color).monospace().size(13.0);
                        if self.results.is_error {
                            text = text.strong();
                        }
                        ui.label(text);
                    });
                return;
            }

            if self.results.is_empty() {
                ui.label(
                    RichText::new("Select a table or run a query (end with ; or press F5)")
                        .color(p.overlay0)
                        .italics(),
                );
                return;
            }

            self.draw_results_table(ui, p, row_count);
        });

        if resp.response.clicked() {
            self.focus = Focus::Results;
        }
    }

    fn draw_results_table(&mut self, ui: &mut egui::Ui, p: Palette, row_count: usize) {
        let h_skip = self
            .results_h_scroll
            .min(self.results.headers.len().saturating_sub(1));
        let visible_headers = &self.results.headers[h_skip..];
        let visible_widths = &self.results.column_char_widths[h_skip..];

        let mut clicked_row = None;
        let scroll_row = if self.pending.scroll_to_selected_row {
            self.pending.scroll_to_selected_row = false;
            self.selected_row
        } else {
            None
        };

        ScrollArea::horizontal()
            .id_salt("results_h_scroll")
            .auto_shrink([false, false])
            .show(ui, |ui| {
                let mut builder = TableBuilder::new(ui)
                    .id_salt("results_table")
                    .striped(true)
                    .resizable(true)
                    .sense(egui::Sense::click())
                    .cell_layout(Layout::left_to_right(Align::Center));

                for &char_w in visible_widths {
                    #[expect(
                        clippy::cast_precision_loss,
                        reason = "column width heuristic in logical pixels"
                    )]
                    let px = (char_w.clamp(4, 48) as f32).mul_add(8.2, 24.0);
                    builder = builder.column(Column::initial(px).at_least(56.0).clip(true));
                }

                if let Some(row_idx) = scroll_row {
                    builder = builder.scroll_to_row(row_idx, None);
                }

                builder
                    .header(24.0, |mut header| {
                        for col_name in visible_headers {
                            header.col(|ui| {
                                ui.label(
                                    RichText::new(col_name)
                                        .color(p.accent1)
                                        .strong()
                                        .monospace()
                                        .size(12.5),
                                );
                            });
                        }
                    })
                    .body(|body| {
                        body.rows(22.0, row_count, |mut row| {
                            let row_idx = row.index();
                            row.set_selected(self.selected_row == Some(row_idx));

                            if let Some(data_row) = self.results.rows.get(row_idx) {
                                for val in data_row.iter().skip(h_skip) {
                                    row.col(|ui| {
                                        if ui.label(style_cell_text(val, p)).clicked() {
                                            clicked_row = Some(row_idx);
                                        }
                                    });
                                }
                            }

                            if row.response().clicked() {
                                clicked_row = Some(row_idx);
                            }
                        });
                    });
            });

        if let Some(idx) = clicked_row {
            self.selected_row = Some(idx);
            self.focus = Focus::Results;
        }
    }

    fn results_title(&self, row_count: usize) -> String {
        self.tables.get(self.selected_table).map_or_else(
            || {
                if row_count > 0 {
                    format!("Results ({row_count} rows)")
                } else {
                    "Results".to_string()
                }
            },
            |name| {
                if row_count > 0 {
                    format!("{name} ({row_count} rows)")
                } else {
                    name.clone()
                }
            },
        )
    }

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

        let pos = egui::pos2(self.query_rect.left() + 12.0, self.query_rect.top() - 4.0);
        let mut chosen = None;

        egui::Area::new(Id::unique("potatodb_completion_popup"))
            .order(egui::Order::Foreground)
            .fixed_pos(pos)
            .pivot(egui::Align2::LEFT_BOTTOM)
            .show(ctx, |ui| {
                Frame::NONE
                    .fill(p.mantle)
                    .stroke(Stroke::new(1.0, p.accent2))
                    .corner_radius(CornerRadius::same(4))
                    .inner_margin(Margin::same(4))
                    .show(ui, |ui| {
                        ui.set_min_width(160.0);
                        for (global_idx, candidate) in &visible {
                            let is_active = *global_idx == active_idx;
                            let text = if is_active {
                                RichText::new(candidate).color(p.crust).strong().monospace()
                            } else {
                                RichText::new(candidate).color(p.text).monospace()
                            };
                            let fill = if is_active {
                                p.accent2
                            } else {
                                Color32::TRANSPARENT
                            };
                            let item_resp = ui
                                .scope(|ui| {
                                    ui.visuals_mut().widgets.inactive.weak_bg_fill = fill;
                                    ui.visuals_mut().widgets.hovered.weak_bg_fill = p.surface1;
                                    ui.selectable_label(is_active, text)
                                })
                                .inner;
                            if item_resp.clicked() {
                                chosen = Some(*global_idx);
                            }
                        }
                    });
            });

        if let Some(idx) = chosen {
            self.apply_completion_index(idx);
        }
    }

    fn draw_modals(&mut self, ctx: &egui::Context) {
        match self.modal {
            ModalKind::None => {}
            ModalKind::Help => self.draw_help_modal(ctx),
            ModalKind::Export => self.draw_export_modal(ctx),
            ModalKind::OpenDb => self.draw_open_db_modal(ctx),
        }
    }

    fn draw_help_modal(&mut self, ctx: &egui::Context) {
        let p = self.palette;
        let modal = egui::Modal::new(Id::unique("help_modal"))
            .backdrop_color(Color32::from_black_alpha(140))
            .show(ctx, |ui| {
                ui.set_min_width(440.0);
                ui.heading(RichText::new("Keybindings").color(p.accent2));
                ui.separator();

                let sections: &[(&str, &[(&str, &str)])] = &[
                    (
                        "GLOBAL",
                        &[
                            ("Tab / Shift+Tab", "Switch focus"),
                            ("Ctrl+O", "Open database"),
                            ("Ctrl+Q / q", "Quit (q outside query input)"),
                            ("F1 / ?", "Toggle this help (? outside query)"),
                            ("Ctrl+S", "Export results"),
                            ("Ctrl+L", "Clear results"),
                            ("Esc", "Dismiss popup / completion"),
                        ],
                    ),
                    (
                        "QUERY INPUT",
                        &[
                            ("; + Enter / F5", "Execute query"),
                            ("Ctrl+Enter / Ctrl+J / Alt+Enter", "Execute query (alt)"),
                            ("Enter", "New line"),
                            ("Up / Down", "History / move cursor"),
                            ("Ctrl+U", "Clear to start of line"),
                            ("Ctrl+K", "Clear to end of line"),
                            ("Ctrl+W", "Clear all input"),
                            ("Tab", "Autocomplete (cycle)"),
                            ("Ctrl+D", "Describe selected table"),
                        ],
                    ),
                    (
                        "RESULTS",
                        &[
                            ("Up / Down", "Select row"),
                            ("Left / Right", "Horizontal column scroll"),
                            ("PgUp / PgDn", "Page scroll"),
                            ("Home / End", "First / last row"),
                        ],
                    ),
                    (
                        "META-COMMANDS",
                        &[
                            ("\\dt \\dv \\di \\ds \\df \\du", "List catalog objects"),
                            ("\\d <table>", "Describe table"),
                            ("\\timing", "Toggle query I/O metrics"),
                        ],
                    ),
                ];

                for (title, rows) in sections {
                    ui.add_space(6.0);
                    ui.label(RichText::new(*title).color(p.accent1).strong());
                    egui::Grid::new(*title)
                        .num_columns(2)
                        .spacing([24.0, 4.0])
                        .show(ui, |ui| {
                            for (key, desc) in *rows {
                                ui.label(RichText::new(*key).color(p.text).monospace());
                                ui.label(RichText::new(*desc).color(p.subtext0));
                                ui.end_row();
                            }
                        });
                }

                ui.add_space(10.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if ui.button("Close").clicked() {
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
            .backdrop_color(Color32::from_black_alpha(140))
            .show(ctx, |ui| {
                ui.set_min_width(420.0);
                ui.heading(RichText::new("Export Results").color(p.accent2));
                ui.separator();

                ui.horizontal(|ui| {
                    ui.label("Format:");
                    for fmt in ExportFormat::ALL {
                        let selected = self.export_format == fmt;
                        if ui.selectable_label(selected, fmt.label()).clicked() {
                            self.export_format = fmt;
                            self.export_path = replace_extension(&self.export_path, fmt);
                        }
                    }
                });

                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    ui.label("Path:");
                    ui.add(
                        TextEdit::singleline(&mut self.export_path)
                            .id(Id::unique(EXPORT_PATH_ID))
                            .desired_width(280.0),
                    );
                    if ui.button("Browse...").clicked()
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

                ui.add_space(6.0);
                ui.label(
                    RichText::new("Tab: cycle format  Enter: save  Esc: cancel")
                        .color(p.overlay0)
                        .size(11.5),
                );
                ui.add_space(8.0);

                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    if ui.button("Save").clicked() {
                        self.perform_export();
                    }
                    if ui.button("Cancel").clicked() {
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
        let modal = egui::Modal::new(Id::unique("open_db_modal"))
            .backdrop_color(Color32::from_black_alpha(140))
            .show(ctx, |ui| {
                ui.set_min_width(480.0);
                ui.heading(RichText::new("Open PotatoDB").color(p.accent2));
                ui.separator();

                ui.horizontal(|ui| {
                    ui.selectable_value(
                        &mut self.open_dialog.mode,
                        ConnectionMode::Local,
                        "Local Folder",
                    );
                    ui.selectable_value(
                        &mut self.open_dialog.mode,
                        ConnectionMode::InMemory,
                        "In-Memory",
                    );
                    ui.selectable_value(
                        &mut self.open_dialog.mode,
                        ConnectionMode::S3,
                        "S3 / MinIO",
                    );
                });

                ui.add_space(8.0);
                match self.open_dialog.mode {
                    ConnectionMode::Local => {
                        ui.horizontal(|ui| {
                            ui.label("Directory:");
                            ui.add(
                                TextEdit::singleline(&mut self.open_dialog.local_path)
                                    .desired_width(300.0)
                                    .hint_text("./potatodb_data"),
                            );
                            if ui.button("Browse...").clicked()
                                && let Some(folder) = rfd::FileDialog::new().pick_folder()
                            {
                                self.open_dialog.local_path = folder.display().to_string();
                            }
                        });
                    }
                    ConnectionMode::InMemory => {
                        ui.label(
                            RichText::new("Opens a temporary in-memory database (:memory:).")
                                .color(p.subtext0),
                        );
                    }
                    ConnectionMode::S3 => draw_s3_fields(ui, &mut self.open_dialog),
                }

                if let Some(err) = &self.open_dialog.error {
                    ui.add_space(6.0);
                    ui.label(RichText::new(err).color(p.error).strong());
                }

                ui.add_space(10.0);
                ui.with_layout(Layout::right_to_left(Align::Center), |ui| {
                    let can_open = !self.open_dialog.connecting;
                    if ui
                        .add_enabled(can_open, egui::Button::new("Open"))
                        .clicked()
                    {
                        match self.open_dialog.build_config() {
                            Ok(cfg) => {
                                self.open_dialog.error = None;
                                self.open_dialog.connecting = true;
                                self.busy = true;
                                self.status = format!("Opening {}...", cfg.data_dir);
                                self.worker.send(DbCommand::Open(cfg));
                            }
                            Err(msg) => {
                                self.open_dialog.error = Some(msg);
                            }
                        }
                    }
                    if self.open_dialog.connecting {
                        ui.spinner();
                    }
                    if ui.button("Cancel").clicked() {
                        self.modal = ModalKind::None;
                    }
                });
            });

        if modal.should_close() {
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

        let show_sidebar = ui.available_width() >= SIDEBAR_HIDE_WIDTH;

        self.draw_title_bar(ui);
        self.draw_status_bar(ui);
        self.draw_query_panel(ui);
        if show_sidebar {
            self.draw_sidebar(ui);
        }
        self.draw_results_panel(ui);

        // Paint overlays last.
        self.draw_completion_popup(&ctx);
        self.draw_modals(&ctx);
    }
}

fn draw_s3_fields(ui: &mut egui::Ui, dialog: &mut OpenDbDialog) {
    egui::Grid::new("s3_conn_grid")
        .num_columns(2)
        .spacing([12.0, 6.0])
        .show(ui, |ui| {
            ui.label("S3 URL:");
            ui.add(
                TextEdit::singleline(&mut dialog.s3_url)
                    .desired_width(330.0)
                    .hint_text("s3://bucket/prefix"),
            );
            ui.end_row();

            ui.label("Endpoint:");
            ui.add(
                TextEdit::singleline(&mut dialog.s3_endpoint)
                    .desired_width(330.0)
                    .hint_text("http://localhost:9000 (optional)"),
            );
            ui.end_row();

            ui.label("Region:");
            ui.add(TextEdit::singleline(&mut dialog.s3_region).desired_width(160.0));
            ui.end_row();

            ui.label("WAL Dir:");
            ui.horizontal(|ui| {
                ui.add(
                    TextEdit::singleline(&mut dialog.wal_dir)
                        .desired_width(240.0)
                        .hint_text("optional local directory"),
                );
                if ui.button("Browse...").clicked()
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

fn apply_completion_slice(text: &mut String, comp: &mut Completion, replacement: &str) {
    let start = comp.start_byte.min(text.len());
    let end = comp.end_byte.min(text.len()).max(start);
    text.replace_range(start..end, replacement);
    comp.end_byte = start + replacement.len();
}

fn style_cell_text(value: &str, p: Palette) -> RichText {
    let text = RichText::new(value).monospace().size(12.5);
    match classify_cell(value) {
        CellKind::Null => text.color(p.overlay0).italics(),
        CellKind::Bool => text.color(p.success).strong(),
        CellKind::Number => text.color(p.number),
        CellKind::Text => text.color(p.text),
    }
}
