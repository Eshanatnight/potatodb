//! Native `egui` desktop GUI for `PotatoDB`.
//!
//! Connects directly to [`potatodb_engine::PotatoDB`] via a background Tokio
//! worker thread and provides full feature parity with `potatodb-tui`, plus
//! native file dialogs for opening databases and exporting query results.

mod app;
mod completion;
mod connection;
mod error;
mod export;
mod history;
mod results;
mod sql;
mod theme;
mod worker;

use eframe::egui;

pub use connection::ConnectionConfig;
pub use error::Error;
pub use theme::ThemeChoice;

/// Options passed to [`run`] when launching the desktop GUI.
#[derive(Debug, Clone, Default)]
pub struct LaunchOptions {
    /// Initial database connection parameters.
    pub connection: ConnectionConfig,
    /// Initial color theme.
    pub theme: ThemeChoice,
}

/// Launches the `PotatoDB` desktop GUI window.
///
/// # Errors
///
/// Returns an error if the background database worker or `eframe` window fails to start.
pub fn run(options: LaunchOptions) -> Result<(), Error> {
    let native_options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_title("PotatoDB")
            .with_app_id("potatodb-gui")
            .with_inner_size([1180.0, 760.0])
            .with_min_inner_size([480.0, 360.0]),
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
