//! Structured query results formatted for tabular display and export.

use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};

/// Display classification of a cell value for syntax-like cell coloring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CellKind {
    Null,
    Bool,
    Number,
    Text,
}

/// Classifies a formatted cell value for coloring in the results grid.
#[must_use]
pub fn classify_cell(value: &str) -> CellKind {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("null") {
        return CellKind::Null;
    }
    if trimmed.eq_ignore_ascii_case("true") || trimmed.eq_ignore_ascii_case("false") {
        return CellKind::Bool;
    }
    if !trimmed.is_empty()
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_digit() || b == b'.' || b == b'-')
        && trimmed.bytes().any(|b| b.is_ascii_digit())
    {
        return CellKind::Number;
    }
    CellKind::Text
}

/// Materialized tabular query result or status/error message.
#[derive(Debug, Clone, Default)]
pub struct QueryResults {
    pub headers: Vec<String>,
    pub rows: Vec<Vec<String>>,
    /// Character width estimates per column (header and sampled values).
    pub column_char_widths: Vec<usize>,
    /// True when every non-null value in the column is numeric.
    pub numeric_columns: Vec<bool>,
    pub message: Option<String>,
    pub is_error: bool,
}

impl QueryResults {
    /// Converts Arrow record batches into display strings.
    #[must_use]
    pub fn from_batches(batches: &[RecordBatch]) -> Self {
        if batches.is_empty() || batches.iter().all(|b| b.num_rows() == 0) {
            let headers: Vec<String> = batches.first().map_or_default(|b| {
                b.schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect()
            });
            let widths = headers.iter().map(String::len).collect();
            let numeric_columns = vec![false; headers.len()];
            return Self {
                headers,
                rows: Vec::new(),
                column_char_widths: widths,
                numeric_columns,
                message: None,
                is_error: false,
            };
        }

        let schema = batches[0].schema();
        let headers: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let num_cols = headers.len();
        let mut widths: Vec<usize> = headers.iter().map(String::len).collect();
        let mut rows = Vec::new();
        let fmt_opts = FormatOptions::default();

        for batch in batches {
            let formatters: Vec<_> = (0..num_cols)
                .filter_map(|c| ArrayFormatter::try_new(batch.column(c).as_ref(), &fmt_opts).ok())
                .collect();
            if formatters.len() != num_cols {
                continue;
            }
            for row_idx in 0..batch.num_rows() {
                let mut row = Vec::with_capacity(num_cols);
                for (col_idx, fmt) in formatters.iter().enumerate() {
                    let val = fmt.value(row_idx).to_string();
                    widths[col_idx] = widths[col_idx].max(val.chars().count());
                    row.push(val);
                }
                rows.push(row);
            }
        }

        let numeric_columns = detect_numeric_columns(num_cols, &rows);
        Self {
            headers,
            rows,
            column_char_widths: widths,
            numeric_columns,
            message: None,
            is_error: false,
        }
    }

    /// Constructs a table directly from headers and rows (used by meta-commands).
    #[must_use]
    pub fn from_table(headers: Vec<String>, rows: Vec<Vec<String>>) -> Self {
        let widths = headers
            .iter()
            .enumerate()
            .map(|(i, h)| {
                let max_data = rows
                    .iter()
                    .map(|r| r.get(i).map_or(0, |s| s.chars().count()))
                    .max()
                    .unwrap_or(0);
                h.chars().count().max(max_data)
            })
            .collect();
        let numeric_columns = detect_numeric_columns(headers.len(), &rows);
        Self {
            headers,
            rows,
            column_char_widths: widths,
            numeric_columns,
            message: None,
            is_error: false,
        }
    }

    /// Constructs a non-error status message result.
    #[must_use]
    pub const fn from_message(msg: String) -> Self {
        Self {
            headers: Vec::new(),
            rows: Vec::new(),
            column_char_widths: Vec::new(),
            numeric_columns: Vec::new(),
            message: Some(msg),
            is_error: false,
        }
    }

    /// Constructs an error message result.
    #[must_use]
    pub fn from_error(err: &str) -> Self {
        Self {
            headers: Vec::new(),
            rows: Vec::new(),
            column_char_widths: Vec::new(),
            numeric_columns: Vec::new(),
            message: Some(format!("ERROR: {err}")),
            is_error: true,
        }
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.headers.is_empty() && self.message.is_none()
    }

    #[must_use]
    pub const fn has_tabular_data(&self) -> bool {
        !self.headers.is_empty()
    }

    #[must_use]
    pub const fn row_count(&self) -> usize {
        self.rows.len()
    }
}

fn detect_numeric_columns(num_cols: usize, rows: &[Vec<String>]) -> Vec<bool> {
    (0..num_cols)
        .map(|col| {
            let mut saw_number = false;
            for row in rows.iter().take(64) {
                let Some(val) = row.get(col) else { continue };
                match classify_cell(val) {
                    CellKind::Null => {}
                    CellKind::Number => saw_number = true,
                    CellKind::Bool | CellKind::Text => return false,
                }
            }
            saw_number
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_cell_variants() {
        assert_eq!(classify_cell("NULL"), CellKind::Null);
        assert_eq!(classify_cell(" null "), CellKind::Null);
        assert_eq!(classify_cell("true"), CellKind::Bool);
        assert_eq!(classify_cell("FALSE"), CellKind::Bool);
        assert_eq!(classify_cell("123"), CellKind::Number);
        assert_eq!(classify_cell("-45.67"), CellKind::Number);
        assert_eq!(classify_cell("-"), CellKind::Text);
        assert_eq!(classify_cell("hello"), CellKind::Text);
    }
}
