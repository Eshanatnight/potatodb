//! Native `egui` desktop GUI for `PotatoDB`.
//!
//! Connects directly to [`potatodb_engine::PotatoDB`] via a background Tokio
//! worker thread and provides full feature parity with `potatodb-tui`, plus
//! native file dialogs for opening databases and exporting query results.

mod app;
mod completion;
mod connection;
mod error;
mod explain;
mod export;
mod fonts;
mod history;
mod recent;
mod results;
mod saved_queries;
mod settings;
mod sql;
mod tabs;
mod theme;
mod worker;

use eframe::egui;

pub use connection::ConnectionConfig;
pub use error::Error;
pub use theme::ThemeChoice;

/// Options passed to [`run`] when launching the desktop GUI.
#[derive(Debug, Clone, Default)]
pub struct LaunchOptions {
    /// Initial database connection parameters (`None` uses persistent settings or default path).
    pub connection: Option<ConnectionConfig>,
    /// Initial color theme override (`None` uses the persisted theme setting).
    pub theme: Option<ThemeChoice>,
}

/// Launches the `PotatoDB` desktop GUI window.
///
/// # Errors
///
/// Returns an error if the background database worker or `eframe` window fails to start.
pub fn run(options: LaunchOptions) -> Result<(), Error> {
    let mut viewport = egui::ViewportBuilder::default()
        .with_title("PotatoDB")
        .with_app_id("potatodb-gui")
        .with_inner_size([1200.0, 720.0])
        .with_min_inner_size([520.0, 380.0]);
    if cfg!(target_os = "macos") {
        viewport = viewport
            .with_fullsize_content_view(true)
            .with_titlebar_shown(false)
            .with_title_shown(false);
    }

    let native_options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };

    let LaunchOptions { connection, theme } = options;

    eframe::run_native(
        "PotatoDB",
        native_options,
        Box::new(move |cc| {
            let app = app::PotatoApp::new(cc, connection, theme)?;
            Ok(Box::new(app))
        }),
    )?;

    Ok(())
}
