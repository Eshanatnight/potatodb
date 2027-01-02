//! Structured query results formatted for tabular display and export.

use std::cmp::Ordering;

use arrow::array::UInt64Array;
use arrow::compute::{concat_batches, take};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};

/// Coarse logical column type derived from the Arrow schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
    Integer,
    Float,
    Bool,
    Text,
}

impl ColumnKind {
    /// Classifies an Arrow [`DataType`] into a coarse display/export category.
    #[must_use]
    pub const fn from_arrow(dt: &DataType) -> Self {
        match dt {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => Self::Integer,
            DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _) => Self::Float,
            DataType::Boolean => Self::Bool,
            _ => Self::Text,
        }
    }
}

/// Display classification of a cell value for syntax-like cell coloring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CellKind {
    Null,
    Bool,
    Number,
    Text,
}

/// Sort direction applied to a result column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    /// Smallest values first, with nulls last.
    Ascending,
    /// Largest values first, with nulls last.
    Descending,
}

impl SortDirection {
    /// Short directional indicator rendered next to a sorted column header.
    #[must_use]
    pub const fn indicator(self) -> &'static str {
        match self {
            Self::Ascending => "▲",
            Self::Descending => "▼",
        }
    }
}

/// Active column sort specification for a [`QueryResults`] table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnSort {
    pub column: usize,
    pub direction: SortDirection,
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
    /// Optional human-readable label for the source of these results (e.g. table name or SQL verb).
    pub title: Option<String>,
    pub headers: Vec<String>,
    /// Formatted Arrow type names parallel to `headers`.
    pub column_types: Vec<String>,
    /// Coarse column kinds parallel to `headers` for typed exports and formatting.
    pub column_kinds: Vec<ColumnKind>,
    pub rows: Vec<Vec<String>>,
    /// True where the original Arrow cell was SQL `NULL`, parallel to `rows`.
    pub null_mask: Vec<Vec<bool>>,
    /// Original Arrow record batches retained for lossless Parquet export.
    pub batches: Vec<RecordBatch>,
    /// Character width estimates per column (header and sampled values).
    pub column_char_widths: Vec<usize>,
    /// True when every non-null value in the column is numeric.
    pub numeric_columns: Vec<bool>,
    /// Display order mapping into `rows`; empty represents original unfiltered/unsorted order.
    row_order: Vec<usize>,
    /// Case-insensitive substring filter applied across all cells in a row.
    filter_text: String,
    sort: Option<ColumnSort>,
    /// True when the query stream was truncated at the display row cap or more pages exist.
    pub truncated: bool,
    pub message: Option<String>,
    pub is_error: bool,
}

impl QueryResults {
    /// Converts Arrow record batches into display strings while retaining schema and null metadata.
    #[must_use]
    pub fn from_batches(batches: &[RecordBatch]) -> Self {
        if batches.is_empty() || batches.iter().all(|b| b.num_rows() == 0) {
            let (headers, column_types, column_kinds) = batches.first().map_or_default(|b| {
                let fields = b.schema().fields().clone();
                let headers = fields.iter().map(|f| f.name().clone()).collect::<Vec<_>>();
                let types = fields
                    .iter()
                    .map(|f| format_data_type(f.data_type()))
                    .collect::<Vec<_>>();
                let kinds = fields
                    .iter()
                    .map(|f| ColumnKind::from_arrow(f.data_type()))
                    .collect::<Vec<_>>();
                (headers, types, kinds)
            });
            let widths = headers.iter().map(String::len).collect();
            let numeric_columns = column_kinds
                .iter()
                .map(|k| matches!(k, ColumnKind::Integer | ColumnKind::Float))
                .collect();
            return Self {
                title: None,
                headers,
                column_types,
                column_kinds,
                rows: Vec::new(),
                null_mask: Vec::new(),
                batches: batches.to_vec(),
                column_char_widths: widths,
                numeric_columns,
                row_order: Vec::new(),
                filter_text: String::new(),
                sort: None,
                truncated: false,
                message: None,
                is_error: false,
            };
        }

        let schema = batches[0].schema();
        let headers: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        let column_types: Vec<String> = schema
            .fields()
            .iter()
            .map(|f| format_data_type(f.data_type()))
            .collect();
        let column_kinds: Vec<ColumnKind> = schema
            .fields()
            .iter()
            .map(|f| ColumnKind::from_arrow(f.data_type()))
            .collect();
        let num_cols = headers.len();
        let mut widths: Vec<usize> = headers.iter().map(String::len).collect();
        let mut rows = Vec::new();
        let mut null_mask = Vec::new();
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
                let mut nulls = Vec::with_capacity(num_cols);
                for (col_idx, fmt) in formatters.iter().enumerate() {
                    let is_null = batch.column(col_idx).is_null(row_idx);
                    let val = if is_null {
                        "NULL".to_string()
                    } else {
                        fmt.value(row_idx).to_string()
                    };
                    widths[col_idx] = widths[col_idx].max(val.chars().count());
                    row.push(val);
                    nulls.push(is_null);
                }
                rows.push(row);
                null_mask.push(nulls);
            }
        }

        let numeric_columns = column_kinds
            .iter()
            .map(|k| matches!(k, ColumnKind::Integer | ColumnKind::Float))
            .collect();
        Self {
            title: None,
            headers,
            column_types,
            column_kinds,
            rows,
            null_mask,
            batches: batches.to_vec(),
            column_char_widths: widths,
            numeric_columns,
            row_order: Vec::new(),
            filter_text: String::new(),
            sort: None,
            truncated: false,
            message: None,
            is_error: false,
        }
    }

    /// Attaches a display title describing the origin of these results.
    #[must_use]
    pub fn with_title(mut self, title: impl Into<String>) -> Self {
        self.title = Some(title.into());
        self
    }

    /// Marks whether additional rows were withheld past the display/page cap.
    #[must_use]
    pub const fn with_truncated(mut self, truncated: bool) -> Self {
        self.truncated = truncated;
        self
    }

    /// Constructs a table directly from headers and rows.
    #[cfg(test)]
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
        let column_kinds = (0..headers.len())
            .map(|col| match detect_sort_kind(&rows, col) {
                SortKind::Integer => ColumnKind::Integer,
                SortKind::Float => ColumnKind::Float,
                SortKind::Bool => ColumnKind::Bool,
                SortKind::Text => ColumnKind::Text,
            })
            .collect();
        let column_types = vec!["text".to_string(); headers.len()];
        let null_mask = vec![vec![false; headers.len()]; rows.len()];
        Self {
            title: None,
            headers,
            column_types,
            column_kinds,
            rows,
            null_mask,
            batches: Vec::new(),
            column_char_widths: widths,
            numeric_columns,
            row_order: Vec::new(),
            filter_text: String::new(),
            sort: None,
            truncated: false,
            message: None,
            is_error: false,
        }
    }

    /// Constructs a non-error status message result.
    #[must_use]
    pub const fn from_message(msg: String) -> Self {
        Self {
            title: None,
            headers: Vec::new(),
            column_types: Vec::new(),
            column_kinds: Vec::new(),
            rows: Vec::new(),
            null_mask: Vec::new(),
            batches: Vec::new(),
            column_char_widths: Vec::new(),
            numeric_columns: Vec::new(),
            row_order: Vec::new(),
            filter_text: String::new(),
            sort: None,
            truncated: false,
            message: Some(msg),
            is_error: false,
        }
    }

    /// Constructs an error message result.
    #[must_use]
    pub fn from_error(err: &str) -> Self {
        Self {
            title: None,
            headers: Vec::new(),
            column_types: Vec::new(),
            column_kinds: Vec::new(),
            rows: Vec::new(),
            null_mask: Vec::new(),
            batches: Vec::new(),
            column_char_widths: Vec::new(),
            numeric_columns: Vec::new(),
            row_order: Vec::new(),
            filter_text: String::new(),
            sort: None,
            truncated: false,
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

    /// Returns the number of currently visible rows (after applying any active filter).
    #[must_use]
    pub const fn row_count(&self) -> usize {
        if self.filter_text.is_empty() {
            self.rows.len()
        } else {
            self.row_order.len()
        }
    }

    /// Returns the total number of rows before filtering.
    #[must_use]
    pub const fn unfiltered_row_count(&self) -> usize {
        self.rows.len()
    }

    /// Returns the active case-insensitive row filter string.
    #[must_use]
    pub fn filter(&self) -> &str {
        &self.filter_text
    }

    /// Sets a case-insensitive substring filter across all cells in each row.
    pub fn set_filter(&mut self, query: &str) {
        let trimmed = query.trim();
        if self.filter_text == trimmed {
            return;
        }
        self.filter_text = trimmed.to_string();
        self.rebuild_row_order();
    }

    /// Returns the active column sort, if any.
    #[must_use]
    pub const fn sort(&self) -> Option<ColumnSort> {
        self.sort
    }

    /// Cycles the sort state for `column`: ascending → descending → unsorted.
    ///
    /// Selecting a different column starts at ascending order. Out-of-bounds
    /// column indices are ignored.
    pub fn toggle_sort(&mut self, column: usize) {
        if column >= self.headers.len() {
            return;
        }
        let next = match self.sort {
            Some(s) if s.column == column && s.direction == SortDirection::Ascending => {
                Some(ColumnSort {
                    column,
                    direction: SortDirection::Descending,
                })
            }
            Some(s) if s.column == column && s.direction == SortDirection::Descending => None,
            _ => Some(ColumnSort {
                column,
                direction: SortDirection::Ascending,
            }),
        };
        self.sort = next;
        self.rebuild_row_order();
    }

    fn rebuild_row_order(&mut self) {
        if self.rows.is_empty() || (self.sort.is_none() && self.filter_text.is_empty()) {
            self.row_order.clear();
            return;
        }
        let mut indices = match self.sort {
            Some(sort) => sort_indices(&self.rows, sort),
            None => (0..self.rows.len()).collect(),
        };
        if !self.filter_text.is_empty() {
            let needle = self.filter_text.to_ascii_lowercase();
            indices.retain(|&raw_idx| {
                self.rows[raw_idx]
                    .iter()
                    .any(|cell| cell.to_ascii_lowercase().contains(&needle))
            });
        }
        self.row_order = indices;
    }

    /// Maps a display row index to its underlying index in `rows`.
    #[must_use]
    pub fn raw_row_index(&self, display_idx: usize) -> Option<usize> {
        if display_idx >= self.row_count() {
            return None;
        }
        if self.row_order.is_empty() {
            Some(display_idx)
        } else {
            self.row_order.get(display_idx).copied()
        }
    }

    /// Maps an underlying index in `rows` to its current display row index.
    #[must_use]
    pub fn display_row_index(&self, raw_idx: usize) -> Option<usize> {
        if raw_idx >= self.rows.len() {
            return None;
        }
        if self.row_order.is_empty() && self.filter_text.is_empty() {
            Some(raw_idx)
        } else {
            self.row_order.iter().position(|&idx| idx == raw_idx)
        }
    }

    /// Returns the row at `display_idx` in the current sort/filter order.
    #[must_use]
    pub fn row(&self, display_idx: usize) -> Option<&[String]> {
        let raw_idx = self.raw_row_index(display_idx)?;
        self.rows.get(raw_idx).map(Vec::as_slice)
    }

    /// Iterates over visible rows in the current sort/filter order.
    pub fn iter_rows(&self) -> impl Iterator<Item = &[String]> {
        (0..self.row_count()).filter_map(|i| self.row(i))
    }

    /// Returns `true` when the cell at `(display_row, col)` is an Arrow SQL `NULL`.
    #[must_use]
    pub fn is_null_at(&self, display_row: usize, col: usize) -> bool {
        let Some(raw_idx) = self.raw_row_index(display_row) else {
            return false;
        };
        self.null_mask
            .get(raw_idx)
            .and_then(|r| r.get(col))
            .copied()
            .unwrap_or(false)
    }

    /// Returns the display [`CellKind`] for `(display_row, col)`, distinguishing real SQL `NULL`
    /// from the literal string `"NULL"`.
    #[must_use]
    pub fn cell_kind_at(&self, display_row: usize, col: usize, value: &str) -> CellKind {
        if self.is_null_at(display_row, col) {
            return CellKind::Null;
        }
        if !self.batches.is_empty() {
            return match self.column_kinds.get(col) {
                Some(ColumnKind::Integer | ColumnKind::Float) => CellKind::Number,
                Some(ColumnKind::Bool) => CellKind::Bool,
                Some(ColumnKind::Text) | None => CellKind::Text,
            };
        }
        classify_cell(value)
    }

    /// Returns the Arrow type label for `col`, if known.
    #[must_use]
    pub fn column_type(&self, col: usize) -> Option<&str> {
        self.column_types.get(col).map(String::as_str)
    }

    /// Returns the coarse [`ColumnKind`] for `col`.
    #[must_use]
    pub fn column_kind(&self, col: usize) -> ColumnKind {
        self.column_kinds
            .get(col)
            .copied()
            .unwrap_or(ColumnKind::Text)
    }

    /// Returns Arrow [`RecordBatch`]es ordered according to the active column sort.
    ///
    /// # Errors
    ///
    /// Returns an error message if concatenating or reordering Arrow batches fails.
    pub fn ordered_batches(&self) -> Result<Vec<RecordBatch>, String> {
        if self.batches.is_empty() {
            return Err("no Arrow record batches available for Parquet export".to_string());
        }
        if self.row_order.is_empty() && self.filter_text.is_empty() {
            return Ok(self.batches.clone());
        }
        let schema = self.batches[0].schema();
        let combined = concat_batches(&schema, &self.batches)
            .map_err(|err| format!("failed to combine record batches: {err}"))?;
        let indices =
            UInt64Array::from(self.row_order.iter().map(|&i| i as u64).collect::<Vec<_>>());
        let columns = combined
            .columns()
            .iter()
            .map(|col| take(col.as_ref(), &indices, None))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|err| format!("failed to reorder record batch: {err}"))?;
        let batch = RecordBatch::try_new(schema, columns)
            .map_err(|err| format!("failed to build sorted record batch: {err}"))?;
        Ok(vec![batch])
    }
}

fn format_data_type(dt: &DataType) -> String {
    match dt {
        DataType::Int8 => "TINYINT".to_string(),
        DataType::Int16 => "SMALLINT".to_string(),
        DataType::Int32 => "INT".to_string(),
        DataType::Int64 => "BIGINT".to_string(),
        DataType::UInt8 => "UTINYINT".to_string(),
        DataType::UInt16 => "USMALLINT".to_string(),
        DataType::UInt32 => "UINT".to_string(),
        DataType::UInt64 => "UBIGINT".to_string(),
        DataType::Float32 => "FLOAT".to_string(),
        DataType::Float64 => "DOUBLE".to_string(),
        DataType::Boolean => "BOOL".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 => "TEXT".to_string(),
        other => other.to_string(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortKind {
    Integer,
    Float,
    Bool,
    Text,
}

fn is_null_value(value: &str) -> bool {
    value.is_empty() || matches!(classify_cell(value), CellKind::Null)
}

fn non_null_trimmed(cell: Option<&str>) -> Option<&str> {
    let raw = cell?;
    if is_null_value(raw) {
        None
    } else {
        Some(raw.trim())
    }
}

const fn parse_bool(value: &str) -> Option<bool> {
    if value.eq_ignore_ascii_case("true") {
        Some(true)
    } else if value.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

fn detect_sort_kind(rows: &[Vec<String>], column: usize) -> SortKind {
    let mut all_int = true;
    let mut all_float = true;
    let mut all_bool = true;
    let mut saw_value = false;

    for row in rows {
        let Some(trimmed) = non_null_trimmed(row.get(column).map(String::as_str)) else {
            continue;
        };
        saw_value = true;
        if all_int && trimmed.parse::<i128>().is_err() {
            all_int = false;
        }
        if all_float && !trimmed.parse::<f64>().is_ok_and(f64::is_finite) {
            all_float = false;
        }
        if all_bool && parse_bool(trimmed).is_none() {
            all_bool = false;
        }
        if !all_int && !all_float && !all_bool {
            return SortKind::Text;
        }
    }

    if !saw_value {
        return SortKind::Text;
    }
    if all_int {
        SortKind::Integer
    } else if all_float {
        SortKind::Float
    } else if all_bool {
        SortKind::Bool
    } else {
        SortKind::Text
    }
}

fn sort_indices(rows: &[Vec<String>], sort: ColumnSort) -> Vec<usize> {
    let kind = detect_sort_kind(rows, sort.column);
    let mut indices: Vec<usize> = (0..rows.len()).collect();

    match kind {
        SortKind::Integer => {
            let keys: Vec<Option<i128>> = rows
                .iter()
                .map(|r| {
                    non_null_trimmed(r.get(sort.column).map(String::as_str))
                        .and_then(|s| s.parse::<i128>().ok())
                })
                .collect();
            indices.sort_by(|&a, &b| cmp_option_dir(keys[a], keys[b], sort.direction, Ord::cmp));
        }
        SortKind::Float => {
            let keys: Vec<Option<f64>> = rows
                .iter()
                .map(|r| {
                    non_null_trimmed(r.get(sort.column).map(String::as_str))
                        .and_then(|s| s.parse::<f64>().ok().filter(|v| v.is_finite()))
                        .map(|v| if v == 0.0 { 0.0 } else { v })
                })
                .collect();
            indices
                .sort_by(|&a, &b| cmp_option_dir(keys[a], keys[b], sort.direction, f64::total_cmp));
        }
        SortKind::Bool => {
            let keys: Vec<Option<bool>> = rows
                .iter()
                .map(|r| {
                    non_null_trimmed(r.get(sort.column).map(String::as_str)).and_then(parse_bool)
                })
                .collect();
            indices.sort_by(|&a, &b| cmp_option_dir(keys[a], keys[b], sort.direction, Ord::cmp));
        }
        SortKind::Text => {
            let keys: Vec<Option<&str>> = rows
                .iter()
                .map(|r| non_null_trimmed(r.get(sort.column).map(String::as_str)))
                .collect();
            indices.sort_by(|&a, &b| {
                cmp_option_dir(keys[a], keys[b], sort.direction, |lhs, rhs| {
                    compare_text_ci(lhs, rhs)
                })
            });
        }
    }

    indices
}

fn cmp_option_dir<T: Copy>(
    a: Option<T>,
    b: Option<T>,
    direction: SortDirection,
    cmp: impl FnOnce(&T, &T) -> Ordering,
) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(va), Some(vb)) => {
            let ord = cmp(&va, &vb);
            match direction {
                SortDirection::Ascending => ord,
                SortDirection::Descending => ord.reverse(),
            }
        }
    }
}

fn compare_text_ci(a: &str, b: &str) -> Ordering {
    a.chars()
        .flat_map(char::to_lowercase)
        .cmp(b.chars().flat_map(char::to_lowercase))
        .then_with(|| a.cmp(b))
}

#[cfg(test)]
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

    fn col_values(results: &QueryResults, col: usize) -> Vec<&str> {
        results
            .iter_rows()
            .map(|r| r.get(col).map_or("", String::as_str))
            .collect()
    }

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

    #[test]
    fn toggle_sort_cycles_asc_desc_and_resets_to_original_order() {
        let mut results = QueryResults::from_table(
            vec!["id".to_string(), "name".to_string()],
            vec![
                vec!["10".to_string(), "charlie".to_string()],
                vec!["2".to_string(), "Alpha".to_string()],
                vec!["-5".to_string(), "bravo".to_string()],
            ],
        );

        results.toggle_sort(0);
        assert_eq!(
            results.sort(),
            Some(ColumnSort {
                column: 0,
                direction: SortDirection::Ascending,
            })
        );
        assert_eq!(col_values(&results, 0), vec!["-5", "2", "10"]);
        assert_eq!(col_values(&results, 1), vec!["bravo", "Alpha", "charlie"]);

        results.toggle_sort(0);
        assert_eq!(
            results.sort(),
            Some(ColumnSort {
                column: 0,
                direction: SortDirection::Descending,
            })
        );
        assert_eq!(col_values(&results, 0), vec!["10", "2", "-5"]);

        results.toggle_sort(0);
        assert_eq!(results.sort(), None);
        assert_eq!(col_values(&results, 0), vec!["10", "2", "-5"]);
        assert_eq!(col_values(&results, 1), vec!["charlie", "Alpha", "bravo"]);
    }

    #[test]
    fn sort_numeric_floats_and_large_integers() {
        let mut results = QueryResults::from_table(
            vec!["big_id".to_string(), "score".to_string()],
            vec![
                vec!["9007199254740993".to_string(), "10.5".to_string()],
                vec!["9007199254740992".to_string(), "-2.0".to_string()],
                vec!["9007199254740994".to_string(), "2.25".to_string()],
            ],
        );

        results.toggle_sort(0);
        assert_eq!(
            col_values(&results, 0),
            vec!["9007199254740992", "9007199254740993", "9007199254740994"]
        );

        // Switching to a different column starts at ascending.
        results.toggle_sort(1);
        assert_eq!(
            results.sort(),
            Some(ColumnSort {
                column: 1,
                direction: SortDirection::Ascending,
            })
        );
        assert_eq!(col_values(&results, 1), vec!["-2.0", "2.25", "10.5"]);
        results.toggle_sort(1);
        assert_eq!(col_values(&results, 1), vec!["10.5", "2.25", "-2.0"]);
    }

    #[test]
    fn sort_puts_nulls_last_in_both_directions() {
        let mut results = QueryResults::from_table(
            vec!["n".to_string(), "label".to_string()],
            vec![
                vec!["NULL".to_string(), "c".to_string()],
                vec!["20".to_string(), String::new()],
                vec![String::new(), "Alpha".to_string()],
                vec!["3".to_string(), "beta".to_string()],
            ],
        );

        results.toggle_sort(0);
        assert_eq!(col_values(&results, 0), vec!["3", "20", "NULL", ""]);

        results.toggle_sort(0);
        assert_eq!(col_values(&results, 0), vec!["20", "3", "NULL", ""]);

        results.toggle_sort(1);
        assert_eq!(col_values(&results, 1), vec!["Alpha", "beta", "c", ""]);

        results.toggle_sort(1);
        assert_eq!(col_values(&results, 1), vec!["c", "beta", "Alpha", ""]);
    }

    #[test]
    fn sort_booleans_and_mixed_text_columns_are_total_ordered() {
        let mut results = QueryResults::from_table(
            vec!["flag".to_string(), "mixed".to_string()],
            vec![
                vec!["true".to_string(), "2".to_string()],
                vec!["NULL".to_string(), "1a".to_string()],
                vec!["false".to_string(), "10".to_string()],
            ],
        );

        results.toggle_sort(0);
        assert_eq!(col_values(&results, 0), vec!["false", "true", "NULL"]);

        results.toggle_sort(0);
        assert_eq!(col_values(&results, 0), vec!["true", "false", "NULL"]);

        // Mixed numeric and non-numeric values fall back to text ordering without cycles.
        results.toggle_sort(1);
        assert_eq!(col_values(&results, 1), vec!["10", "1a", "2"]);
    }

    #[test]
    fn sort_tracks_raw_and_display_row_indices() {
        let mut results = QueryResults::from_table(
            vec!["id".to_string()],
            vec![
                vec!["30".to_string()],
                vec!["10".to_string()],
                vec!["20".to_string()],
            ],
        );

        let selected_raw = results.raw_row_index(0).expect("row 0 exists");
        assert_eq!(selected_raw, 0);

        results.toggle_sort(0);
        assert_eq!(results.display_row_index(selected_raw), Some(2));
        assert_eq!(results.row(2), Some(&["30".to_string()][..]));

        results.toggle_sort(99);
        assert_eq!(
            results.sort(),
            Some(ColumnSort {
                column: 0,
                direction: SortDirection::Ascending,
            })
        );
    }

    #[test]
    fn filter_composes_with_sort_and_tracks_counts() {
        let mut results = QueryResults::from_table(
            vec!["id".to_string(), "name".to_string()],
            vec![
                vec!["3".to_string(), "Russet Potato".to_string()],
                vec!["1".to_string(), "Sweet Corn".to_string()],
                vec!["2".to_string(), "Yukon potato".to_string()],
            ],
        );

        results.set_filter("POTATO");
        assert_eq!(results.unfiltered_row_count(), 3);
        assert_eq!(results.row_count(), 2);
        assert_eq!(col_values(&results, 0), vec!["3", "2"]);

        results.toggle_sort(0);
        assert_eq!(col_values(&results, 0), vec!["2", "3"]);

        results.set_filter("missing");
        assert_eq!(results.row_count(), 0);
        assert!(results.row(0).is_none());

        results.set_filter("");
        assert_eq!(results.row_count(), 3);
        assert_eq!(col_values(&results, 0), vec!["1", "2", "3"]);
    }
}
