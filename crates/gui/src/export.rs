//! Export query results as CSV, JSON, SQL INSERT statements, or Parquet.

use std::fmt::{self, Write as _};
use std::fs::File;
use std::path::Path;

use parquet::arrow::ArrowWriter;
use serde::{Deserialize, Serialize};

use crate::results::{ColumnKind, QueryResults};

/// Supported result export formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExportFormat {
    #[default]
    Csv,
    Json,
    Sql,
    Parquet,
}

impl ExportFormat {
    pub const ALL: [Self; 4] = [Self::Csv, Self::Json, Self::Sql, Self::Parquet];

    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Csv => Self::Json,
            Self::Json => Self::Sql,
            Self::Sql => Self::Parquet,
            Self::Parquet => Self::Csv,
        }
    }

    #[must_use]
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Json => "json",
            Self::Sql => "sql",
            Self::Parquet => "parquet",
        }
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Csv => "CSV",
            Self::Json => "JSON",
            Self::Sql => "SQL",
            Self::Parquet => "Parquet",
        }
    }
}

impl fmt::Display for ExportFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.label())
    }
}

/// Replaces the extension on a file path string, or appends one if absent.
#[must_use]
pub fn replace_extension(path: &str, format: ExportFormat) -> String {
    let ext = format.extension();
    path.rfind('.').map_or_else(
        || {
            if path.is_empty() {
                format!("results.{ext}")
            } else {
                format!("{path}.{ext}")
            }
        },
        |dot| {
            let mut out = path[..=dot].to_string();
            out.push_str(ext);
            out
        },
    )
}

/// Writes `results` to `path` in the selected `format`.
///
/// # Errors
///
/// Returns an error message if writing the file or encoding Parquet fails.
pub fn write_export(
    results: &QueryResults,
    format: ExportFormat,
    table: &str,
    path: &Path,
) -> Result<(), String> {
    if format == ExportFormat::Parquet {
        return export_parquet(results, path);
    }
    let content = format_export(results, format, table);
    std::fs::write(path, content).map_err(|err| err.to_string())
}

/// Serializes text-based `results` in the selected `format`.
#[must_use]
pub fn format_export(results: &QueryResults, format: ExportFormat, table: &str) -> String {
    match format {
        ExportFormat::Csv | ExportFormat::Parquet => export_csv(results),
        ExportFormat::Json => export_json(results),
        ExportFormat::Sql => export_sql(results, table),
    }
}

/// Writes `results` as a Parquet file at `path`, preserving Arrow schema and sort order.
///
/// # Errors
///
/// Returns an error message if no Arrow batches exist or encoding/I/O fails.
pub fn export_parquet(results: &QueryResults, path: &Path) -> Result<(), String> {
    let batches = results.ordered_batches()?;
    let schema = batches[0].schema();
    let file = File::create(path).map_err(|err| format!("failed to create file: {err}"))?;
    let mut writer = ArrowWriter::try_new(file, schema, None)
        .map_err(|err| format!("failed to create parquet writer: {err}"))?;
    for batch in &batches {
        writer
            .write(batch)
            .map_err(|err| format!("failed to write parquet batch: {err}"))?;
    }
    writer
        .close()
        .map_err(|err| format!("failed to finalize parquet file: {err}"))?;
    Ok(())
}

/// Formats `results` as RFC 4180-style CSV.
#[must_use]
pub fn export_csv(results: &QueryResults) -> String {
    let mut out = results
        .headers
        .iter()
        .map(|h| escape_csv_field(h))
        .collect::<Vec<_>>()
        .join(",");
    out.push('\n');
    for row in results.iter_rows() {
        let line: Vec<String> = row.iter().map(|c| escape_csv_field(c)).collect();
        out.push_str(&line.join(","));
        out.push('\n');
    }
    out
}

fn escape_csv_field(field: &str) -> String {
    if field.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

/// Formats a single display row as RFC 4180 CSV (without header or trailing newline).
#[must_use]
pub fn format_row_csv(results: &QueryResults, display_row: usize) -> Option<String> {
    let row = results.row(display_row)?;
    Some(
        row.iter()
            .map(|c| escape_csv_field(c))
            .collect::<Vec<_>>()
            .join(","),
    )
}

/// Formats a single display row as a pretty-printed typed JSON object.
#[must_use]
pub fn format_row_json(results: &QueryResults, display_row: usize) -> Option<String> {
    let row = results.row(display_row)?;
    let mut map = serde_json::Map::with_capacity(results.headers.len());
    for (col_idx, (header, value)) in results.headers.iter().zip(row.iter()).enumerate() {
        map.insert(
            header.clone(),
            cell_to_json(results, display_row, col_idx, value),
        );
    }
    serde_json::to_string_pretty(&serde_json::Value::Object(map)).ok()
}

/// Formats a single display row as a SQL `INSERT INTO` statement targeting `table`.
#[must_use]
pub fn format_row_sql(results: &QueryResults, display_row: usize, table: &str) -> Option<String> {
    let row = results.row(display_row)?;
    let escaped_table = table.replace('"', "\"\"");
    let cols = results.headers.join(", ");
    let vals: Vec<String> = row
        .iter()
        .enumerate()
        .map(|(col_idx, v)| format_sql_value(results, display_row, col_idx, v))
        .collect();
    Some(format!(
        "INSERT INTO \"{escaped_table}\" ({cols}) VALUES ({});",
        vals.join(", ")
    ))
}

/// Formats `results` as a pretty-printed JSON array of typed objects.
#[must_use]
pub fn export_json(results: &QueryResults) -> String {
    let objects: Vec<serde_json::Value> = (0..results.row_count())
        .filter_map(|display_row| {
            let row = results.row(display_row)?;
            let mut map = serde_json::Map::with_capacity(results.headers.len());
            for (col_idx, (header, value)) in results.headers.iter().zip(row.iter()).enumerate() {
                let json_val = cell_to_json(results, display_row, col_idx, value);
                map.insert(header.clone(), json_val);
            }
            Some(serde_json::Value::Object(map))
        })
        .collect();
    serde_json::to_string_pretty(&objects).unwrap_or_else(|_| "[]".to_string())
}

fn cell_to_json(
    results: &QueryResults,
    display_row: usize,
    col_idx: usize,
    value: &str,
) -> serde_json::Value {
    if results.is_null_at(display_row, col_idx) {
        return serde_json::Value::Null;
    }
    match results.column_kind(col_idx) {
        ColumnKind::Integer => value
            .trim()
            .parse::<i64>()
            .map(serde_json::Value::from)
            .or_else(|_| value.trim().parse::<u64>().map(serde_json::Value::from))
            .unwrap_or_else(|_| serde_json::Value::String(value.to_string())),
        ColumnKind::Float => value
            .trim()
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map_or_else(
                || serde_json::Value::String(value.to_string()),
                serde_json::Value::Number,
            ),
        ColumnKind::Bool => {
            if value.eq_ignore_ascii_case("true") {
                serde_json::Value::Bool(true)
            } else if value.eq_ignore_ascii_case("false") {
                serde_json::Value::Bool(false)
            } else {
                serde_json::Value::String(value.to_string())
            }
        }
        ColumnKind::Text => serde_json::Value::String(value.to_string()),
    }
}

/// Formats `results` as SQL `INSERT INTO` statements targeting `table`.
#[must_use]
pub fn export_sql(results: &QueryResults, table: &str) -> String {
    let mut out = String::new();
    let escaped_table = table.replace('"', "\"\"");
    let cols = results.headers.join(", ");
    for display_row in 0..results.row_count() {
        let Some(row) = results.row(display_row) else {
            continue;
        };
        let vals: Vec<String> = row
            .iter()
            .enumerate()
            .map(|(col_idx, v)| format_sql_value(results, display_row, col_idx, v))
            .collect();
        let _ = writeln!(
            out,
            "INSERT INTO \"{escaped_table}\" ({cols}) VALUES ({});",
            vals.join(", ")
        );
    }
    out
}

fn format_sql_value(
    results: &QueryResults,
    display_row: usize,
    col_idx: usize,
    value: &str,
) -> String {
    if results.is_null_at(display_row, col_idx)
        || (results.batches.is_empty() && value.eq_ignore_ascii_case("null"))
    {
        return "NULL".to_string();
    }
    match results.column_kind(col_idx) {
        ColumnKind::Integer | ColumnKind::Float if !results.batches.is_empty() => {
            value.trim().to_string()
        }
        ColumnKind::Bool if !results.batches.is_empty() => {
            if value.eq_ignore_ascii_case("true") {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        _ => format!("'{}'", value.replace('\'', "''")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_results() -> QueryResults {
        QueryResults::from_table(
            vec!["id".to_string(), "name".to_string(), "note".to_string()],
            vec![
                vec![
                    "1".to_string(),
                    "O'Brien".to_string(),
                    "a, \"b\"\nc".to_string(),
                ],
                vec!["2".to_string(), "NULL".to_string(), "plain".to_string()],
            ],
        )
    }

    #[test]
    fn csv_escapes_quotes_commas_and_newlines() {
        let csv = export_csv(&sample_results());
        assert_eq!(
            csv,
            "id,name,note\n1,O'Brien,\"a, \"\"b\"\"\nc\"\n2,NULL,plain\n"
        );
    }

    #[test]
    fn json_is_valid_and_escaped() {
        let json = export_json(&sample_results());
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid json output");
        assert_eq!(parsed[0]["note"], "a, \"b\"\nc");
        assert_eq!(parsed[1]["name"], "NULL");
    }

    #[test]
    fn sql_formats_nulls_and_escapes_identifiers_and_literals() {
        let sql = export_sql(&sample_results(), "my\"table");
        assert!(sql.contains(
            "INSERT INTO \"my\"\"table\" (id, name, note) VALUES ('1', 'O''Brien', 'a, \"b\"\nc');"
        ));
        assert!(sql.contains("VALUES ('2', NULL, 'plain');"));
    }

    #[test]
    fn replace_extension_handles_existing_and_missing() {
        assert_eq!(replace_extension("out.csv", ExportFormat::Json), "out.json");
        assert_eq!(replace_extension("out", ExportFormat::Sql), "out.sql");
        assert_eq!(replace_extension("", ExportFormat::Csv), "results.csv");
    }

    #[test]
    fn exports_respect_active_sort_order() {
        let mut results = sample_results();
        results.toggle_sort(0); // ascending
        results.toggle_sort(0); // descending

        let csv = export_csv(&results);
        assert!(
            csv.starts_with("id,name,note\n2,NULL,plain\n1,"),
            "unexpected sorted csv: {csv}"
        );

        let json = export_json(&results);
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid json output");
        assert_eq!(parsed[0]["id"], 2);
        assert_eq!(parsed[1]["id"], 1);

        let sql = export_sql(&results, "items");
        let first_line = sql.lines().next().expect("at least one insert line");
        assert!(first_line.contains("VALUES ('2', NULL, 'plain');"));
    }

    #[test]
    fn typed_json_sql_and_parquet_preserve_nulls_and_types() {
        use std::sync::Arc;

        use arrow::array::{BooleanArray, Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
            Field::new("active", DataType::Boolean, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![10, 2])),
                Arc::new(StringArray::from(vec![Some("NULL"), None])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
            ],
        )
        .expect("record batch");

        let mut results = QueryResults::from_batches(&[batch]).with_title("items");
        assert_eq!(results.title.as_deref(), Some("items"));
        assert!(!results.is_null_at(0, 1));
        assert!(results.is_null_at(1, 1));

        let json = export_json(&results);
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid json");
        assert_eq!(parsed[0]["id"], 10);
        assert_eq!(parsed[0]["label"], "NULL");
        assert_eq!(parsed[0]["active"], true);
        assert!(parsed[1]["label"].is_null());

        let sql = export_sql(&results, "items");
        assert!(sql.contains("VALUES (10, 'NULL', TRUE);"), "sql: {sql}");
        assert!(sql.contains("VALUES (2, NULL, FALSE);"), "sql: {sql}");

        results.toggle_sort(0);
        let dir = tempfile::tempdir().expect("tempdir");
        let parquet_path = dir.path().join("out.parquet");
        export_parquet(&results, &parquet_path).expect("export parquet");
        assert!(
            std::fs::metadata(&parquet_path).expect("metadata").len() > 0,
            "parquet file should be non-empty"
        );
    }

    #[test]
    fn row_formatters_produce_valid_csv_json_and_sql() {
        let results = sample_results();
        assert_eq!(
            format_row_csv(&results, 0).as_deref(),
            Some("1,O'Brien,\"a, \"\"b\"\"\nc\"")
        );
        let json = format_row_json(&results, 1).expect("row json");
        let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid json");
        assert_eq!(parsed["id"], 2);
        assert_eq!(parsed["name"], "NULL");
        assert_eq!(
            format_row_sql(&results, 1, "items").as_deref(),
            Some("INSERT INTO \"items\" (id, name, note) VALUES ('2', NULL, 'plain');")
        );
        assert!(format_row_csv(&results, 99).is_none());
    }
}
