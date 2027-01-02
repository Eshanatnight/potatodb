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
#[cfg(test)]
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

/// Returns `(qualifier, prefix)` when the cursor is typing `table.col` or `alias.col`.
#[must_use]
pub fn qualified_word_before_cursor(
    text: &str,
    cursor_char: usize,
) -> (Option<String>, usize, String) {
    let cursor_byte = char_to_byte_index(text, cursor_char);
    let before = &text[..cursor_byte];
    let col_start = before
        .rfind(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .map_or(0, |i| i + 1);
    let col_prefix = before[col_start..].to_string();
    if col_start > 0 && before.as_bytes()[col_start - 1] == b'.' {
        let qual_end = col_start - 1;
        let qual_start = before[..qual_end]
            .rfind(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .map_or(0, |i| i + 1);
        let qualifier = before[qual_start..qual_end].to_string();
        if !qualifier.is_empty() {
            return (Some(qualifier), col_start, col_prefix);
        }
    }
    (None, col_start, col_prefix)
}

/// Extracts table names (and optional aliases) referenced after `FROM` or `JOIN` clauses.
#[must_use]
pub fn extract_table_aliases(sql: &str, known_tables: &[String]) -> HashMap<String, String> {
    let known_lower: HashMap<String, String> = known_tables
        .iter()
        .map(|t| (t.to_ascii_lowercase(), t.clone()))
        .collect();
    let mut aliases = HashMap::new();
    let tokens: Vec<&str> = sql
        .split(|c: char| c.is_ascii_whitespace() || matches!(c, ',' | ';' | '(' | ')'))
        .filter(|t| !t.is_empty())
        .collect();

    for i in 0..tokens.len() {
        let upper = tokens[i].to_ascii_uppercase();
        if !matches!(upper.as_str(), "FROM" | "JOIN") {
            continue;
        }
        let Some(raw_table) = tokens.get(i + 1) else {
            continue;
        };
        let cleaned = raw_table.trim_matches('"').to_ascii_lowercase();
        let Some(canonical) = known_lower.get(&cleaned) else {
            continue;
        };
        aliases.insert(cleaned, canonical.clone());
        if let Some(next) = tokens.get(i + 2) {
            let alias = if next.eq_ignore_ascii_case("AS") {
                tokens.get(i + 3).copied()
            } else {
                let next_upper = next.to_ascii_uppercase();
                if matches!(
                    next_upper.as_str(),
                    "WHERE"
                        | "ON"
                        | "JOIN"
                        | "LEFT"
                        | "RIGHT"
                        | "INNER"
                        | "OUTER"
                        | "CROSS"
                        | "GROUP"
                        | "ORDER"
                        | "HAVING"
                        | "LIMIT"
                        | "OFFSET"
                        | "UNION"
                        | "SET"
                        | "VALUES"
                ) {
                    None
                } else {
                    Some(*next)
                }
            };
            if let Some(a) = alias {
                aliases.insert(a.trim_matches('"').to_ascii_lowercase(), canonical.clone());
            }
        }
    }
    aliases
}

/// Builds completion candidates for a `qualifier.prefix` expression (scoped to one table).
#[must_use]
pub fn build_qualified_candidates(
    qualifier: &str,
    prefix: &str,
    sql: &str,
    tables: &[String],
    schema_cache: &HashMap<String, Vec<(String, String)>>,
) -> Vec<String> {
    let aliases = extract_table_aliases(sql, tables);
    let q_lower = qualifier.to_ascii_lowercase();
    let table_name = aliases.get(&q_lower).map(String::as_str).or_else(|| {
        tables
            .iter()
            .find(|t| t.eq_ignore_ascii_case(qualifier))
            .map(String::as_str)
    });
    let Some(cols) = table_name.and_then(|t| schema_cache.get(t)) else {
        return Vec::new();
    };
    let upper = prefix.to_ascii_uppercase();
    let mut out: Vec<String> = cols
        .iter()
        .filter(|(name, _)| name.to_ascii_uppercase().starts_with(&upper))
        .map(|(name, _)| name.clone())
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Returns known tables referenced in `sql` that are missing from `schema_cache`.
#[must_use]
pub fn missing_schemas_for_sql(
    sql: &str,
    tables: &[String],
    schema_cache: &HashMap<String, Vec<(String, String)>>,
) -> Vec<String> {
    let mut missing: Vec<String> = extract_table_aliases(sql, tables)
        .into_values()
        .filter(|t| !schema_cache.contains_key(t))
        .collect();
    missing.sort();
    missing.dedup();
    missing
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

    #[test]
    fn qualified_completion_resolves_table_and_alias() {
        let tables = vec!["users".to_string(), "orders".to_string()];
        let mut schema = HashMap::new();
        schema.insert(
            "users".to_string(),
            vec![
                ("id".to_string(), "INT".to_string()),
                ("email".to_string(), "TEXT".to_string()),
            ],
        );
        let sql = "SELECT u.em FROM users AS u JOIN orders o ON u.id = o.user_id";
        let (qual, _, pfx) = qualified_word_before_cursor(sql, 11);
        assert_eq!(qual.as_deref(), Some("u"));
        assert_eq!(pfx, "em");

        let matches = build_qualified_candidates("u", "em", sql, &tables, &schema);
        assert_eq!(matches, vec!["email".to_string()]);
        assert_eq!(
            missing_schemas_for_sql(sql, &tables, &schema),
            vec!["orders".to_string()]
        );
    }
}
