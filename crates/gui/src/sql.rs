//! SQL keywords, comment stripping, and syntax highlighting.

use std::collections::HashSet;
use std::sync::LazyLock;

use egui::text::{LayoutJob, TextFormat};
use egui::{Color32, FontId};

use crate::theme::Palette;

/// SQL keywords used for syntax highlighting and tab completion.
pub static SQL_KEYWORDS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    [
        "SELECT",
        "FROM",
        "WHERE",
        "INSERT",
        "INTO",
        "VALUES",
        "UPDATE",
        "SET",
        "DELETE",
        "CREATE",
        "DROP",
        "ALTER",
        "TABLE",
        "INDEX",
        "VIEW",
        "JOIN",
        "LEFT",
        "RIGHT",
        "INNER",
        "OUTER",
        "CROSS",
        "ON",
        "AND",
        "OR",
        "NOT",
        "IN",
        "IS",
        "NULL",
        "AS",
        "ORDER",
        "BY",
        "GROUP",
        "HAVING",
        "LIMIT",
        "OFFSET",
        "ASC",
        "DESC",
        "DISTINCT",
        "COUNT",
        "SUM",
        "AVG",
        "MIN",
        "MAX",
        "CASE",
        "WHEN",
        "THEN",
        "ELSE",
        "END",
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "PRIMARY",
        "KEY",
        "UNIQUE",
        "CHECK",
        "FOREIGN",
        "REFERENCES",
        "CONSTRAINT",
        "DEFAULT",
        "IF",
        "EXISTS",
        "LIKE",
        "ILIKE",
        "BETWEEN",
        "UNION",
        "ALL",
        "ANY",
        "SOME",
        "WITH",
        "RECURSIVE",
        "RETURNING",
        "EXPLAIN",
        "ANALYZE",
        "VACUUM",
        "TRUNCATE",
        "COPY",
        "GRANT",
        "REVOKE",
        "CASCADE",
        "RESTRICT",
        "INT",
        "INTEGER",
        "BIGINT",
        "SMALLINT",
        "VARCHAR",
        "TEXT",
        "BOOL",
        "BOOLEAN",
        "FLOAT",
        "DOUBLE",
        "DECIMAL",
        "DATE",
        "TIMESTAMP",
        "UUID",
        "SERIAL",
        "TRUE",
        "FALSE",
        "COALESCE",
        "CAST",
        "EXTRACT",
        "INTERVAL",
        "SEQUENCE",
        "FUNCTION",
        "PROCEDURE",
        "CALL",
        "DO",
        "PREPARE",
        "EXECUTE",
        "MATERIALIZED",
        "REFRESH",
        "FLUSH",
        "SHOW",
        "USE",
        "DESCRIBE",
        "NOTIFY",
        "LISTEN",
        "OVER",
        "PARTITION",
        "ROW_NUMBER",
        "RANK",
        "LAG",
        "LEAD",
        "NTILE",
        "WINDOW",
        "ROWS",
        "RANGE",
        "PRECEDING",
        "FOLLOWING",
        "UNBOUNDED",
        "CURRENT",
        "CONFLICT",
        "NOTHING",
        "UPSERT",
    ]
    .into_iter()
    .collect()
});

/// Semantic token category for SQL syntax highlighting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenKind {
    Keyword,
    StringLiteral,
    Comment,
    Number,
    Identifier,
    Punctuation,
    Whitespace,
}

/// Tokenizes a SQL string into contiguous slices preserving every byte.
#[must_use]
pub fn tokenize_sql(text: &str) -> Vec<(TokenKind, &str)> {
    let mut tokens = Vec::new();
    let bytes = text.as_bytes();
    let len = bytes.len();
    let mut pos = 0;

    while pos < len {
        let ch = bytes[pos];
        let start = pos;
        if ch == b'\'' {
            pos += 1;
            while pos < len {
                if bytes[pos] == b'\'' {
                    pos += 1;
                    if pos < len && bytes[pos] == b'\'' {
                        pos += 1;
                    } else {
                        break;
                    }
                } else {
                    pos += 1;
                }
            }
            tokens.push((TokenKind::StringLiteral, &text[start..pos]));
        } else if ch == b'-' && pos + 1 < len && bytes[pos + 1] == b'-' {
            while pos < len && bytes[pos] != b'\n' {
                pos += 1;
            }
            tokens.push((TokenKind::Comment, &text[start..pos]));
        } else if ch == b'/' && pos + 1 < len && bytes[pos + 1] == b'*' {
            pos += 2;
            let mut depth = 1u32;
            while pos < len && depth > 0 {
                if bytes[pos] == b'/' && pos + 1 < len && bytes[pos + 1] == b'*' {
                    pos += 2;
                    depth += 1;
                } else if bytes[pos] == b'*' && pos + 1 < len && bytes[pos + 1] == b'/' {
                    pos += 2;
                    depth -= 1;
                } else {
                    pos += 1;
                }
            }
            tokens.push((TokenKind::Comment, &text[start..pos]));
        } else if ch.is_ascii_whitespace() {
            while pos < len && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            tokens.push((TokenKind::Whitespace, &text[start..pos]));
        } else if ch.is_ascii_digit()
            || (ch == b'-' && pos + 1 < len && bytes[pos + 1].is_ascii_digit())
        {
            if ch == b'-' {
                pos += 1;
            }
            while pos < len && (bytes[pos].is_ascii_digit() || bytes[pos] == b'.') {
                pos += 1;
            }
            tokens.push((TokenKind::Number, &text[start..pos]));
        } else if ch.is_ascii_alphanumeric() || ch == b'_' {
            while pos < len && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'_') {
                pos += 1;
            }
            let word = &text[start..pos];
            let kind = if SQL_KEYWORDS.contains(word.to_ascii_uppercase().as_str()) {
                TokenKind::Keyword
            } else {
                TokenKind::Identifier
            };
            tokens.push((kind, word));
        } else {
            // Keep consecutive punctuation characters in one section so `harfrust`
            // shapes multi-character SQL ligatures (`<=`, `>=`, `!=`, `<>`, `->`, `::`, `=>`).
            while pos < len {
                let c = bytes[pos];
                if c == b'\''
                    || c.is_ascii_whitespace()
                    || c.is_ascii_alphanumeric()
                    || c == b'_'
                    || (c == b'-' && pos + 1 < len && bytes[pos + 1] == b'-')
                    || (c == b'/' && pos + 1 < len && bytes[pos + 1] == b'*')
                    || (c == b'-' && pos + 1 < len && bytes[pos + 1].is_ascii_digit())
                {
                    break;
                }
                let ch_len = text[pos..].chars().next().map_or(1, char::len_utf8);
                pos += ch_len;
            }
            tokens.push((TokenKind::Punctuation, &text[start..pos]));
        }
    }

    tokens
}

/// Builds an `egui::text::LayoutJob` with SQL syntax highlighting.
#[must_use]
pub fn highlight_sql_job(
    text: &str,
    font_id: &FontId,
    palette: Palette,
    wrap_width: f32,
) -> LayoutJob {
    let mut job = LayoutJob::default();
    job.wrap.max_width = wrap_width;

    for (kind, slice) in tokenize_sql(text) {
        let (color, italics) = match kind {
            TokenKind::Keyword => (palette.keyword, false),
            TokenKind::StringLiteral => (palette.string_lit, false),
            TokenKind::Comment => (palette.overlay0, true),
            TokenKind::Number => (palette.number, false),
            TokenKind::Identifier | TokenKind::Whitespace => (palette.text, false),
            TokenKind::Punctuation => (palette.overlay0, false),
        };
        let format = TextFormat {
            font_id: font_id.clone(),
            color,
            italics,
            background: Color32::TRANSPARENT,
            ..Default::default()
        };
        job.append(slice, 0.0, format);
    }

    job
}

/// Strips `--` line comments and nested `/* ... */` block comments outside single-quoted strings.
#[must_use]
pub fn strip_sql_comments(sql: &str) -> String {
    let mut result = String::with_capacity(sql.len());
    let mut chars = sql.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '\'' => {
                result.push(ch);
                loop {
                    match chars.next() {
                        Some('\'') => {
                            result.push('\'');
                            if chars.next_if_eq(&'\'').is_some() {
                                result.push('\'');
                            } else {
                                break;
                            }
                        }
                        Some(c) => result.push(c),
                        None => break,
                    }
                }
            }
            '-' => {
                if chars.peek() == Some(&'-') {
                    chars.next();
                    for c in chars.by_ref() {
                        if c == '\n' {
                            result.push(' ');
                            break;
                        }
                    }
                } else {
                    result.push('-');
                }
            }
            '/' => {
                if chars.peek() == Some(&'*') {
                    chars.next();
                    let mut depth = 1u32;
                    while depth > 0 {
                        match chars.next() {
                            Some('*') if chars.peek() == Some(&'/') => {
                                chars.next();
                                depth -= 1;
                            }
                            Some('/') if chars.peek() == Some(&'*') => {
                                chars.next();
                                depth += 1;
                            }
                            Some(_) => {}
                            None => break,
                        }
                    }
                    result.push(' ');
                } else {
                    result.push('/');
                }
            }
            _ => result.push(ch),
        }
    }

    result.trim().to_string()
}

/// Returns `true` if `sql` should be executed immediately on plain Enter (ends with `;`).
#[must_use]
pub fn should_execute_on_enter(sql: &str) -> bool {
    let trimmed = sql.trim();
    !trimmed.is_empty() && trimmed.ends_with(';')
}

/// Splits `sql` into byte ranges separated by top-level semicolons outside quotes and comments.
#[must_use]
pub fn statement_spans(sql: &str) -> Vec<(usize, usize)> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut spans = Vec::new();
    let mut pos = 0;
    let mut stmt_start = 0;

    while pos < len {
        let ch = bytes[pos];
        if ch == b'\'' {
            pos += 1;
            while pos < len {
                if bytes[pos] == b'\'' {
                    pos += 1;
                    if pos < len && bytes[pos] == b'\'' {
                        pos += 1;
                    } else {
                        break;
                    }
                } else {
                    pos += 1;
                }
            }
        } else if ch == b'"' {
            pos += 1;
            while pos < len {
                if bytes[pos] == b'"' {
                    pos += 1;
                    if pos < len && bytes[pos] == b'"' {
                        pos += 1;
                    } else {
                        break;
                    }
                } else {
                    pos += 1;
                }
            }
        } else if ch == b'-' && pos + 1 < len && bytes[pos + 1] == b'-' {
            while pos < len && bytes[pos] != b'\n' {
                pos += 1;
            }
        } else if ch == b'/' && pos + 1 < len && bytes[pos + 1] == b'*' {
            pos += 2;
            let mut depth = 1u32;
            while pos < len && depth > 0 {
                if bytes[pos] == b'/' && pos + 1 < len && bytes[pos + 1] == b'*' {
                    pos += 2;
                    depth += 1;
                } else if bytes[pos] == b'*' && pos + 1 < len && bytes[pos + 1] == b'/' {
                    pos += 2;
                    depth -= 1;
                } else {
                    pos += 1;
                }
            }
        } else if ch == b';' {
            spans.push((stmt_start, pos + 1));
            pos += 1;
            stmt_start = pos;
        } else {
            pos += 1;
        }
    }

    if stmt_start < len {
        spans.push((stmt_start, len));
    }
    spans
}

/// Returns the non-empty SQL statement containing `cursor_byte`, falling back to the nearest prior statement.
#[must_use]
pub fn statement_at_cursor(sql: &str, cursor_byte: usize) -> Option<&str> {
    let clamped = cursor_byte.min(sql.len());
    let spans = statement_spans(sql);
    let mut non_empty = Vec::new();
    for (start, end) in spans {
        let slice = &sql[start..end];
        if !strip_sql_comments(slice).is_empty() {
            non_empty.push((start, end, slice.trim()));
        }
    }
    if non_empty.is_empty() {
        return None;
    }
    if let Some((_, _, text)) = non_empty
        .iter()
        .find(|(start, end, _)| clamped >= *start && clamped <= *end)
    {
        return Some(*text);
    }
    non_empty
        .iter()
        .rfind(|(start, _, _)| *start <= clamped)
        .or_else(|| non_empty.first())
        .map(|(_, _, text)| *text)
}

/// Returns the selected substring for `(start_char, end_char)` when non-empty, else the statement at cursor.
#[must_use]
pub fn sql_to_execute(
    sql: &str,
    cursor_char: usize,
    selection_chars: Option<(usize, usize)>,
) -> Option<&str> {
    if let Some((a, b)) = selection_chars {
        let (lo, hi) = if a <= b { (a, b) } else { (b, a) };
        if lo < hi {
            let start = char_to_byte(sql, lo);
            let end = char_to_byte(sql, hi);
            let selected = sql[start..end].trim();
            if !selected.is_empty() {
                return Some(selected);
            }
        }
    }
    statement_at_cursor(sql, char_to_byte(sql, cursor_char))
}

fn char_to_byte(text: &str, char_idx: usize) -> usize {
    text.char_indices()
        .nth(char_idx)
        .map_or(text.len(), |(b, _)| b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_comments_preserves_strings_and_strips_nested_blocks() {
        let sql = "SELECT '--not a comment', 'it''s /* still string */' /* outer /* inner */ */ FROM t; -- trailing";
        assert_eq!(
            strip_sql_comments(sql),
            "SELECT '--not a comment', 'it''s /* still string */'   FROM t;"
        );
    }

    #[test]
    fn tokenize_preserves_all_bytes_including_unicode() {
        let sql = "SELECT 'café''s' AS col, 42, -3.5 -- note\n/* block */ FROM users;";
        let tokens = tokenize_sql(sql);
        let reconstructed: String = tokens.iter().map(|(_, s)| *s).collect();
        assert_eq!(reconstructed, sql);
        assert!(tokens.contains(&(TokenKind::Keyword, "SELECT")));
        assert!(tokens.contains(&(TokenKind::StringLiteral, "'café''s'")));
        assert!(tokens.contains(&(TokenKind::Number, "42")));
        assert!(tokens.contains(&(TokenKind::Number, "-3.5")));
        assert!(tokens.contains(&(TokenKind::Comment, "-- note")));
        assert!(tokens.contains(&(TokenKind::Comment, "/* block */")));
    }

    #[test]
    fn tokenize_preserves_multi_char_operators_for_ligatures() {
        let sql = "a != b AND c <= 1 AND d >= 2 AND e <> f AND g->>'k' AND h::int";
        let tokens = tokenize_sql(sql);
        let reconstructed: String = tokens.iter().map(|(_, s)| *s).collect();
        assert_eq!(reconstructed, sql);
        for op in ["!=", "<=", ">=", "<>", "->>", "::"] {
            assert!(
                tokens.contains(&(TokenKind::Punctuation, op)),
                "expected contiguous punctuation token {op:?}, got {tokens:?}"
            );
        }
    }

    #[test]
    fn execute_on_enter_rules() {
        assert!(should_execute_on_enter("SELECT 1;"));
        assert!(should_execute_on_enter("  SELECT 1;  "));
        assert!(!should_execute_on_enter("\\dt"));
        assert!(!should_execute_on_enter("SELECT 1"));
        assert!(!should_execute_on_enter("   "));
    }

    #[test]
    fn statement_at_cursor_respects_quotes_and_comments() {
        let sql = "SELECT 'a;b'; -- comment;\nSELECT 2; /* ; */ SELECT 3";
        assert_eq!(statement_at_cursor(sql, 3), Some("SELECT 'a;b';"));
        let pos_second = sql.find("SELECT 2").expect("second select");
        assert_eq!(
            statement_at_cursor(sql, pos_second + 2),
            Some("-- comment;\nSELECT 2;")
        );
        let pos_third = sql.find("SELECT 3").expect("third select");
        assert_eq!(
            statement_at_cursor(sql, pos_third + 2),
            Some("/* ; */ SELECT 3")
        );
    }

    #[test]
    fn sql_to_execute_prefers_non_empty_selection() {
        let sql = "SELECT 1;\nSELECT 2;";
        assert_eq!(sql_to_execute(sql, 0, Some((10, 19))), Some("SELECT 2;"));
        assert_eq!(sql_to_execute(sql, 0, Some((19, 10))), Some("SELECT 2;"));
        assert_eq!(sql_to_execute(sql, 12, Some((5, 5))), Some("SELECT 2;"));
        assert_eq!(sql_to_execute("   -- only comment", 0, None), None);
    }
}
