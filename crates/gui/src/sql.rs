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
}
