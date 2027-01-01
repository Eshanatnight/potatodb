//! Error types for the `PotatoDB` GUI.

use std::fmt;

/// Error returned when launching or running the GUI fails.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// Windowing or graphics framework error from `eframe`.
    Gui(eframe::Error),
    /// Failed to spawn the background database worker thread.
    WorkerSpawn(std::io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gui(err) => write!(f, "gui error: {err}"),
            Self::WorkerSpawn(err) => write!(f, "failed to start database worker: {err}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Gui(err) => Some(err),
            Self::WorkerSpawn(err) => Some(err),
        }
    }
}

impl From<eframe::Error> for Error {
    fn from(err: eframe::Error) -> Self {
        Self::Gui(err)
    }
}
