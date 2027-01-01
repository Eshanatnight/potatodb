//! Persistent list of recently opened `PotatoDB` locations (`~/.potatodb_recent`).

use std::io::Write as _;
use std::path::{Path, PathBuf};

const RECENT_MAX: usize = 6;

/// Recently opened database locations, ordered most-recent-first.
#[derive(Debug)]
pub struct RecentDatabases {
    entries: Vec<String>,
    file: Option<PathBuf>,
}

impl RecentDatabases {
    /// Loads recent databases from `~/.potatodb_recent`.
    #[must_use]
    pub fn load_default() -> Self {
        Self::load_from(default_recent_path())
    }

    /// Loads recent databases from an explicit file (or memory-only when `None`).
    #[must_use]
    pub fn load_from(file: Option<PathBuf>) -> Self {
        let entries = file
            .as_deref()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .map_or_default(|contents| {
                contents
                    .lines()
                    .map(str::trim)
                    .filter(|l| !l.is_empty())
                    .map(String::from)
                    .collect()
            });
        Self { entries, file }
    }

    /// Returns the ordered list of recent database paths/URLs.
    #[must_use]
    pub fn entries(&self) -> &[String] {
        &self.entries
    }

    /// Moves `data_dir` to the front of the list, capping length, and persists to disk.
    pub fn record(&mut self, data_dir: &str) {
        let trimmed = data_dir.trim();
        if trimmed.is_empty() {
            return;
        }
        self.entries.retain(|e| e != trimmed);
        self.entries.insert(0, trimmed.to_string());
        self.entries.truncate(RECENT_MAX);
        self.persist();
    }

    fn persist(&self) {
        let Some(path) = self.file.as_deref() else {
            return;
        };
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let Ok(mut file) = std::fs::File::create(path) else {
            return;
        };
        for entry in &self.entries {
            let _ = writeln!(file, "{entry}");
        }
    }
}

/// Returns a concise display label for a database location.
#[must_use]
pub fn display_name(data_dir: &str) -> String {
    let trimmed = data_dir.trim().trim_end_matches('/');
    if trimmed == ":memory:" || trimmed.starts_with("memory://") {
        return ":memory:".to_string();
    }
    if trimmed.starts_with("s3://") {
        return trimmed
            .rsplit('/')
            .find(|s| !s.is_empty())
            .unwrap_or(trimmed)
            .to_string();
    }
    Path::new(trimmed)
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(trimmed)
        .to_string()
}

/// Shortens the user's home directory prefix to `~`, or labels `:memory:`.
#[must_use]
pub fn display_subtitle(data_dir: &str) -> String {
    let trimmed = data_dir.trim();
    if trimmed == ":memory:" || trimmed.starts_with("memory://") {
        return "Temporary session".to_string();
    }
    if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
        && let Some(home_str) = home.to_str()
        && let Some(rest) = trimmed.strip_prefix(home_str)
    {
        return format!("~{rest}");
    }
    trimmed.to_string()
}

fn default_recent_path() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|h| PathBuf::from(h).join(".potatodb_recent"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_dedups_orders_and_persists() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("recent");

        let mut recent = RecentDatabases::load_from(Some(path.clone()));
        recent.record("./alpha");
        recent.record(":memory:");
        recent.record("./alpha");
        assert_eq!(recent.entries(), &["./alpha", ":memory:"]);

        let reloaded = RecentDatabases::load_from(Some(path));
        assert_eq!(reloaded.entries(), &["./alpha", ":memory:"]);
        assert_eq!(display_name("./alpha"), "alpha");
        assert_eq!(display_name(":memory:"), ":memory:");
        assert_eq!(display_subtitle(":memory:"), "Temporary session");
    }
}
