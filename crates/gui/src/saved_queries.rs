//! Persistent favorite / saved SQL queries (`~/.potatodb_saved_queries.json`).

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// A user-saved SQL snippet displayed in the History & Saved modal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedQuery {
    /// Short label for the saved query.
    pub name: String,
    /// SQL text inserted or executed when chosen.
    pub sql: String,
}

/// Persistent list of saved/favorite SQL queries.
#[derive(Debug)]
pub struct SavedQueries {
    entries: Vec<SavedQuery>,
    file: Option<PathBuf>,
}

impl SavedQueries {
    /// Loads saved queries from `~/.potatodb_saved_queries.json`.
    #[must_use]
    pub fn load_default() -> Self {
        Self::load_from(default_saved_path())
    }

    /// Loads saved queries from an explicit path (or keeps them in memory when `None`).
    #[must_use]
    pub fn load_from(file: Option<PathBuf>) -> Self {
        let entries = file
            .as_deref()
            .and_then(|p| std::fs::read_to_string(p).ok())
            .and_then(|raw| serde_json::from_str::<Vec<SavedQuery>>(&raw).ok())
            .unwrap_or_default();
        Self { entries, file }
    }

    /// Returns all saved queries.
    #[must_use]
    pub fn entries(&self) -> &[SavedQuery] {
        &self.entries
    }

    /// Returns `true` if `sql` (trimmed) is already saved.
    #[must_use]
    pub fn contains_sql(&self, sql: &str) -> bool {
        let trimmed = sql.trim();
        self.entries.iter().any(|q| q.sql.trim() == trimmed)
    }

    /// Saves a query (updating its name if the exact SQL already exists) and persists to disk.
    pub fn save_query(&mut self, name: &str, sql: &str) {
        let sql_trimmed = sql.trim();
        if sql_trimmed.is_empty() {
            return;
        }
        let label = if name.trim().is_empty() {
            default_query_name(sql_trimmed)
        } else {
            name.trim().to_string()
        };
        if let Some(existing) = self
            .entries
            .iter_mut()
            .find(|q| q.sql.trim() == sql_trimmed)
        {
            existing.name = label;
        } else {
            self.entries.insert(
                0,
                SavedQuery {
                    name: label,
                    sql: sql_trimmed.to_string(),
                },
            );
        }
        self.persist();
    }

    /// Removes the saved query at `index` if present and persists to disk.
    pub fn remove(&mut self, index: usize) {
        if index < self.entries.len() {
            self.entries.remove(index);
            self.persist();
        }
    }

    /// Removes any saved query matching `sql` (trimmed) and persists to disk.
    pub fn remove_by_sql(&mut self, sql: &str) {
        let trimmed = sql.trim();
        let before = self.entries.len();
        self.entries.retain(|q| q.sql.trim() != trimmed);
        if self.entries.len() != before {
            self.persist();
        }
    }

    fn persist(&self) {
        let Some(path) = self.file.as_deref() else {
            return;
        };
        write_saved(path, &self.entries);
    }
}

fn default_query_name(sql: &str) -> String {
    let single_line = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut chars = single_line.chars();
    let head: String = chars.by_ref().take(36).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

fn write_saved(path: &Path, entries: &[SavedQuery]) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_string_pretty(entries) {
        let _ = std::fs::write(path, json);
    }
}

fn default_saved_path() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(|h| PathBuf::from(h).join(".potatodb_saved_queries.json"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn save_dedups_persists_and_removes_queries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("saved.json");

        let mut store = SavedQueries::load_from(Some(path.clone()));
        store.save_query("", "SELECT   *\nFROM users;");
        assert_eq!(store.entries().len(), 1);
        assert_eq!(store.entries()[0].name, "SELECT * FROM users;");
        assert!(store.contains_sql("SELECT   *\nFROM users;"));

        store.save_query("All users", "SELECT   *\nFROM users;");
        assert_eq!(store.entries().len(), 1);
        assert_eq!(store.entries()[0].name, "All users");

        let mut reloaded = SavedQueries::load_from(Some(path));
        assert_eq!(reloaded.entries().len(), 1);
        reloaded.remove_by_sql("SELECT   *\nFROM users;");
        assert!(reloaded.entries().is_empty());
    }
}
