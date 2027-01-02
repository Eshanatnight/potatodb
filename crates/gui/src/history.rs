//! Persistent SQL query history compatible with the `PotatoDB` TUI (`~/.potatodb_history`).

use std::io::Write as _;
use std::path::{Path, PathBuf};

const HISTORY_MAX: usize = 1000;

/// Outcome of stepping forward in query history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryStep<'a> {
    /// Moved to a newer entry.
    Entry(&'a str),
    /// Advanced past the newest entry; clear the editor.
    Cleared,
    /// Not currently navigating history.
    Inactive,
}

/// Persistent query history buffer with up/down navigation.
#[derive(Debug)]
pub struct History {
    entries: Vec<String>,
    cursor: Option<usize>,
    file: Option<PathBuf>,
}

impl History {
    /// Loads history from the default `~/.potatodb_history` path.
    #[must_use]
    pub fn load_default() -> Self {
        Self::load_from(default_history_path())
    }

    /// Loads history from an explicit path (or keeps it in memory when `None`).
    #[must_use]
    pub fn load_from(file: Option<PathBuf>) -> Self {
        let entries = file
            .as_deref()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .map_or_default(|contents| contents.lines().map(|l| l.replace("\\n", "\n")).collect());
        Self {
            entries,
            cursor: None,
            file,
        }
    }

    #[cfg(test)]
    #[must_use]
    pub const fn len(&self) -> usize {
        self.entries.len()
    }

    /// Records a query, deduplicating consecutive identical entries and persisting to disk.
    pub fn push(&mut self, sql: &str) {
        let entry = sql.trim().to_string();
        if entry.is_empty() {
            return;
        }
        if self.entries.last().map(String::as_str) != Some(entry.as_str()) {
            self.entries.push(entry);
        }
        if self.entries.len() > HISTORY_MAX {
            self.entries.drain(0..self.entries.len() - HISTORY_MAX);
        }
        self.cursor = None;
        self.persist();
    }

    /// Returns history entries matching `query` (case-insensitive), most-recent-first.
    #[must_use]
    pub fn search(&self, query: &str) -> Vec<&str> {
        let needle = query.trim().to_ascii_lowercase();
        self.entries
            .iter()
            .rev()
            .filter(|entry| needle.is_empty() || entry.to_ascii_lowercase().contains(&needle))
            .map(String::as_str)
            .collect()
    }

    /// Resets active up/down navigation state.
    pub const fn reset_cursor(&mut self) {
        self.cursor = None;
    }

    /// Steps backward (older) in history and returns the entry, if available.
    pub fn previous(&mut self) -> Option<&str> {
        if self.entries.is_empty() {
            return None;
        }
        let idx = match self.cursor {
            Some(i) if i > 0 => i - 1,
            Some(i) => i,
            None => self.entries.len() - 1,
        };
        self.cursor = Some(idx);
        self.entries.get(idx).map(String::as_str)
    }

    /// Steps forward (newer) in history.
    pub fn next_entry(&mut self) -> HistoryStep<'_> {
        let Some(idx) = self.cursor else {
            return HistoryStep::Inactive;
        };
        if idx + 1 < self.entries.len() {
            self.cursor = Some(idx + 1);
            self.entries
                .get(idx + 1)
                .map_or(HistoryStep::Cleared, |s| HistoryStep::Entry(s.as_str()))
        } else {
            self.cursor = None;
            HistoryStep::Cleared
        }
    }

    fn persist(&self) {
        let Some(path) = self.file.as_deref() else {
            return;
        };
        write_history(path, &self.entries);
    }
}

fn write_history(path: &Path, entries: &[String]) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let Ok(mut file) = std::fs::File::create(path) else {
        return;
    };
    for entry in entries {
        let _ = writeln!(file, "{}", entry.replace('\n', "\\n"));
    }
}

fn default_history_path() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|h| PathBuf::from(h).join(".potatodb_history"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_dedups_persists_multiline_and_navigates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("history");

        let mut h = History::load_from(Some(path.clone()));
        h.push("SELECT 1;");
        h.push("SELECT 1;");
        h.push("SELECT *\nFROM users;");
        assert_eq!(h.len(), 2);

        let mut reloaded = History::load_from(Some(path));
        assert_eq!(reloaded.len(), 2);
        assert_eq!(reloaded.previous(), Some("SELECT *\nFROM users;"));
        assert_eq!(reloaded.previous(), Some("SELECT 1;"));
        assert_eq!(reloaded.previous(), Some("SELECT 1;"));
        assert_eq!(
            reloaded.next_entry(),
            HistoryStep::Entry("SELECT *\nFROM users;")
        );
        assert_eq!(reloaded.next_entry(), HistoryStep::Cleared);
        assert_eq!(reloaded.next_entry(), HistoryStep::Inactive);
        assert_eq!(reloaded.search("users"), vec!["SELECT *\nFROM users;"]);
        assert_eq!(
            reloaded.search(""),
            vec!["SELECT *\nFROM users;", "SELECT 1;"]
        );
    }
}
