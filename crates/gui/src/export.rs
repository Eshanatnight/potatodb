//! Export query results as CSV, JSON, or SQL INSERT statements.

use std::fmt::{self, Write as _};

use serde::{Deserialize, Serialize};

use crate::results::QueryResults;

/// Supported result export formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExportFormat {
    #[default]
    Csv,
    Json,
    Sql,
}

impl ExportFormat {
    pub const ALL: [Self; 3] = [Self::Csv, Self::Json, Self::Sql];

    #[must_use]
    pub const fn next(self) -> Self {
        match self {
            Self::Csv => Self::Json,
            Self::Json => Self::Sql,
            Self::Sql => Self::Csv,
        }
    }

    #[must_use]
    pub const fn extension(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Json => "json",
            Self::Sql => "sql",
        }
    }

    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Csv => "CSV",
            Self::Json => "JSON",
            Self::Sql => "SQL",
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

/// Serializes `results` in the selected `format`.
#[must_use]
pub fn format_export(results: &QueryResults, format: ExportFormat, table: &str) -> String {
    match format {
        ExportFormat::Csv => export_csv(results),
        ExportFormat::Json => export_json(results),
        ExportFormat::Sql => export_sql(results, table),
    }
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

/// Formats `results` as a pretty-printed JSON array of objects.
#[must_use]
pub fn export_json(results: &QueryResults) -> String {
    let objects: Vec<serde_json::Value> = results
        .iter_rows()
        .map(|row| {
            let mut map = serde_json::Map::with_capacity(results.headers.len());
            for (header, value) in results.headers.iter().zip(row.iter()) {
                map.insert(header.clone(), serde_json::Value::String(value.clone()));
            }
            serde_json::Value::Object(map)
        })
        .collect();
    serde_json::to_string_pretty(&objects).unwrap_or_else(|_| "[]".to_string())
}

/// Formats `results` as SQL `INSERT INTO` statements targeting `table`.
#[must_use]
pub fn export_sql(results: &QueryResults, table: &str) -> String {
    let mut out = String::new();
    let escaped_table = table.replace('"', "\"\"");
    let cols = results.headers.join(", ");
    for row in results.iter_rows() {
        let vals: Vec<String> = row
            .iter()
            .map(|v| {
                if v.eq_ignore_ascii_case("null") {
                    "NULL".to_string()
                } else {
                    format!("'{}'", v.replace('\'', "''"))
                }
            })
            .collect();
        let _ = writeln!(
            out,
            "INSERT INTO \"{escaped_table}\" ({cols}) VALUES ({});",
            vals.join(", ")
        );
    }
    out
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
        assert_eq!(parsed[0]["id"], "2");
        assert_eq!(parsed[1]["id"], "1");

        let sql = export_sql(&results, "items");
        let first_line = sql.lines().next().expect("at least one insert line");
        assert!(first_line.contains("VALUES ('2', NULL, 'plain');"));
    }
}
