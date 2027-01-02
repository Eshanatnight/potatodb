//! Global persistent settings for the `PotatoDB` GUI (`~/.potatodb_settings.json`).

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::export::ExportFormat;
use crate::theme::ThemeChoice;

/// Minimum supported editor font size in logical pixels.
pub const MIN_FONT_SIZE: f32 = 11.0;
/// Maximum supported editor font size in logical pixels.
pub const MAX_FONT_SIZE: f32 = 20.0;
/// Default editor font size in logical pixels.
pub const DEFAULT_FONT_SIZE: f32 = 13.5;

/// Minimum table preview row limit.
pub const MIN_PREVIEW_LIMIT: usize = 10;
/// Maximum table preview row limit.
pub const MAX_PREVIEW_LIMIT: usize = 10_000;
/// Default table preview row limit.
pub const DEFAULT_PREVIEW_LIMIT: usize = 100;

/// Vertical arrangement of the results grid and SQL editor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LayoutOrder {
    /// Results grid above, SQL editor below (default).
    #[default]
    ResultsTop,
    /// SQL editor above, results grid below.
    QueryTop,
}

impl LayoutOrder {
    /// Toggles between `ResultsTop` and `QueryTop`.
    #[must_use]
    pub const fn toggle(self) -> Self {
        match self {
            Self::ResultsTop => Self::QueryTop,
            Self::QueryTop => Self::ResultsTop,
        }
    }

    /// Short icon glyph representing the active layout.
    #[must_use]
    pub const fn glyph(self) -> &'static str {
        match self {
            Self::ResultsTop => "⊟",
            Self::QueryTop => "⊞",
        }
    }

    /// Concise human-readable label for settings controls.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::ResultsTop => "SQL Bottom",
            Self::QueryTop => "SQL Top",
        }
    }
}

/// User-configurable preferences persisted across GUI sessions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "flat serde config struct mirroring user-facing toggle settings"
)]
pub struct AppSettings {
    /// Active color theme.
    pub theme: ThemeChoice,
    /// Whether the SQL editor sits below or above the results table.
    pub layout_order: LayoutOrder,
    /// Whether the left tables/schema sidebar is shown.
    pub sidebar_visible: bool,
    /// Whether to display detailed I/O timing (`ms | files | scanned KB`).
    pub show_timing: bool,
    /// SQL editor font size in logical pixels.
    pub font_size: f32,
    /// Row limit used when previewing a table from the sidebar.
    pub preview_limit: usize,
    /// Default format pre-selected in the export modal.
    pub default_export_format: ExportFormat,
    /// Whether plain Enter executes a query ending in `;`.
    pub execute_on_semicolon_enter: bool,
    /// Whether to preserve the SQL text in the editor after running a query.
    pub keep_sql_after_run: bool,
    /// Whether to reopen the most recent database when `--data-dir` is omitted.
    pub reopen_last_database: bool,
}

impl Default for AppSettings {
    fn default() -> Self {
        Self {
            theme: ThemeChoice::Potato,
            layout_order: LayoutOrder::ResultsTop,
            sidebar_visible: true,
            show_timing: false,
            font_size: DEFAULT_FONT_SIZE,
            preview_limit: DEFAULT_PREVIEW_LIMIT,
            default_export_format: ExportFormat::Csv,
            execute_on_semicolon_enter: true,
            keep_sql_after_run: true,
            reopen_last_database: false,
        }
    }
}

impl AppSettings {
    /// Clamps numeric fields to supported ranges.
    pub fn sanitize(&mut self) {
        self.font_size = self.font_size.clamp(MIN_FONT_SIZE, MAX_FONT_SIZE);
        self.preview_limit = self
            .preview_limit
            .clamp(MIN_PREVIEW_LIMIT, MAX_PREVIEW_LIMIT);
    }
}

/// Wrapper managing persistent loading and saving of [`AppSettings`].
#[derive(Debug)]
pub struct SettingsStore {
    values: AppSettings,
    file: Option<PathBuf>,
}

impl SettingsStore {
    /// Loads settings from `~/.potatodb_settings.json`, falling back to defaults.
    #[must_use]
    pub fn load_default() -> Self {
        Self::load_from(default_settings_path())
    }

    /// Loads settings from an explicit path (or keeps them in memory when `None`).
    #[must_use]
    pub fn load_from(file: Option<PathBuf>) -> Self {
        let mut values = file
            .as_deref()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|raw| serde_json::from_str::<AppSettings>(&raw).ok())
            .unwrap_or_default();
        values.sanitize();
        Self { values, file }
    }

    /// Returns a shared reference to the current settings.
    #[must_use]
    pub const fn get(&self) -> &AppSettings {
        &self.values
    }

    /// Returns a mutable reference to the current settings.
    pub const fn get_mut(&mut self) -> &mut AppSettings {
        &mut self.values
    }

    /// Replaces settings with defaults and writes them to disk.
    pub fn reset(&mut self) {
        self.values = AppSettings::default();
        self.save();
    }

    /// Sanitizes and persists current settings to disk.
    pub fn save(&mut self) {
        self.values.sanitize();
        let Some(path) = self.file.as_deref() else {
            return;
        };
        write_settings(path, &self.values);
    }
}

fn write_settings(path: &Path, settings: &AppSettings) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let Ok(json) = serde_json::to_string_pretty(settings) else {
        return;
    };
    let _ = std::fs::write(path, json);
}

fn default_settings_path() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|h| PathBuf::from(h).join(".potatodb_settings.json"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_and_clamps_out_of_range_values() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("settings.json");

        let mut store = SettingsStore::load_from(Some(path.clone()));
        assert_eq!(store.get(), &AppSettings::default());

        let s = store.get_mut();
        s.theme = ThemeChoice::EditorialLight;
        s.layout_order = LayoutOrder::QueryTop;
        s.sidebar_visible = false;
        s.show_timing = true;
        s.font_size = 99.0;
        s.preview_limit = 2;
        s.default_export_format = ExportFormat::Json;
        s.execute_on_semicolon_enter = false;
        s.keep_sql_after_run = false;
        s.reopen_last_database = true;
        store.save();

        let reloaded = SettingsStore::load_from(Some(path));
        let r = reloaded.get();
        assert_eq!(r.theme, ThemeChoice::EditorialLight);
        assert_eq!(r.layout_order, LayoutOrder::QueryTop);
        assert!(!r.sidebar_visible);
        assert!(r.show_timing);
        assert!((r.font_size - MAX_FONT_SIZE).abs() < f32::EPSILON);
        assert_eq!(r.preview_limit, MIN_PREVIEW_LIMIT);
        assert_eq!(r.default_export_format, ExportFormat::Json);
        assert!(!r.execute_on_semicolon_enter);
        assert!(!r.keep_sql_after_run);
        assert!(r.reopen_last_database);
    }

    #[test]
    fn corrupt_or_partial_json_falls_back_cleanly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let corrupt = dir.path().join("bad.json");
        std::fs::write(&corrupt, "{ not valid json").expect("write corrupt");
        assert_eq!(
            SettingsStore::load_from(Some(corrupt)).get(),
            &AppSettings::default()
        );

        let partial = dir.path().join("partial.json");
        std::fs::write(&partial, r#"{"theme":"catppuccin-mocha"}"#).expect("write partial");
        let loaded = SettingsStore::load_from(Some(partial));
        assert_eq!(loaded.get().theme, ThemeChoice::CatppuccinMocha);
        assert_eq!(loaded.get().preview_limit, DEFAULT_PREVIEW_LIMIT);
    }
}
