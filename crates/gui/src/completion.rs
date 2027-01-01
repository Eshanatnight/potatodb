//! Tab completion for table names, cached column names, and SQL keywords.

use std::collections::{HashMap, HashSet};

use crate::sql::SQL_KEYWORDS;

/// Active tab-completion popup state.
#[derive(Debug, Clone)]
pub struct Completion {
    /// Byte offset in the SQL buffer where the replaced word begins.
    pub start_byte: usize,
    /// Current byte offset at the end of the inserted candidate.
    pub end_byte: usize,
    /// Sorted, deduplicated matching candidates.
    pub candidates: Vec<String>,
    /// Index of the currently selected candidate.
    pub index: usize,
}

/// Extracts `(start_byte, prefix)` for the identifier fragment immediately before `cursor_char`.
#[must_use]
pub fn word_before_cursor(text: &str, cursor_char: usize) -> (usize, String) {
    let cursor_byte = char_to_byte_index(text, cursor_char);
    let before = &text[..cursor_byte];
    let start = before
        .rfind(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .map_or(0, |i| i + 1);
    (start, before[start..].to_string())
}

/// Converts a character index into a safe UTF-8 byte offset within `text`.
#[must_use]
pub fn char_to_byte_index(text: &str, char_idx: usize) -> usize {
    text.char_indices()
        .nth(char_idx)
        .map_or(text.len(), |(b, _)| b)
}

/// Converts a byte offset into a character index within `text`.
#[must_use]
pub fn byte_to_char_index(text: &str, byte_idx: usize) -> usize {
    let clamped = byte_idx.min(text.len());
    text[..clamped].chars().count()
}

/// Builds sorted, deduplicated completion candidates matching `prefix` (case-insensitive).
///
/// Table names are prioritized ahead of columns and SQL keywords, matching the TUI.
#[must_use]
pub fn build_candidates(
    prefix: &str,
    tables: &[String],
    schema_cache: &HashMap<String, Vec<(String, String)>>,
) -> Vec<String> {
    let upper = prefix.to_ascii_uppercase();
    let lower_style = prefix.chars().next().is_some_and(char::is_lowercase);
    let mut seen = HashSet::new();
    let mut out = Vec::new();

    for table in tables {
        if table.to_ascii_uppercase().starts_with(&upper) && seen.insert(table.clone()) {
            out.push(table.clone());
        }
    }
    for cols in schema_cache.values() {
        for (col_name, _) in cols {
            if col_name.to_ascii_uppercase().starts_with(&upper) && seen.insert(col_name.clone()) {
                out.push(col_name.clone());
            }
        }
    }
    for &kw in SQL_KEYWORDS.iter() {
        if kw.starts_with(&upper) {
            let display = if lower_style {
                kw.to_ascii_lowercase()
            } else {
                kw.to_string()
            };
            if seen.insert(display.clone()) {
                out.push(display);
            }
        }
    }

    let table_set: HashSet<&str> = tables.iter().map(String::as_str).collect();
    out.sort_by(|a, b| {
        let a_is_table = table_set.contains(a.as_str());
        let b_is_table = table_set.contains(b.as_str());
        b_is_table.cmp(&a_is_table).then_with(|| a.cmp(b))
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn word_before_cursor_handles_unicode_prefix() {
        let text = "SELECT 'café', us";
        let (start, prefix) = word_before_cursor(text, text.chars().count());
        assert_eq!(prefix, "us");
        assert_eq!(&text[start..], "us");
    }

    #[test]
    fn candidates_prioritize_tables_and_preserve_keyword_case() {
        let tables = vec!["users".to_string(), "orders".to_string()];
        let mut schema = HashMap::new();
        schema.insert(
            "users".to_string(),
            vec![("updated_at".to_string(), "Timestamp".to_string())],
        );

        let lower = build_candidates("u", &tables, &schema);
        assert_eq!(lower.first().map(String::as_str), Some("users"));
        assert!(lower.contains(&"updated_at".to_string()));
        assert!(lower.contains(&"union".to_string()));

        let upper = build_candidates("U", &tables, &schema);
        assert!(upper.contains(&"UNION".to_string()));
    }
}
