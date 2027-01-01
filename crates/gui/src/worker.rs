//! Background Tokio worker owning the `PotatoDB` instance.

use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;
use potatodb_engine::{PotatoDB, QueryResult};

use crate::connection::ConnectionConfig;
use crate::error::Error;
use crate::results::QueryResults;

/// Commands dispatched from the GUI thread to the database worker.
#[derive(Debug)]
pub enum DbCommand {
    /// Opens a database (replacing any currently open instance) and previews its first table.
    Open(ConnectionConfig),
    /// Executes a SQL statement or `\`-prefixed meta-command.
    Execute(String),
    /// Loads schema (if needed) and runs `SELECT * FROM "<table>" LIMIT 100`.
    PreviewTable(String),
    /// Fetches column names and types for `table_name`.
    LoadSchema(String),
    /// Toggles detailed query timing output (same as `\timing`).
    ToggleTiming,
}

/// Events sent from the database worker back to the GUI thread.
#[derive(Debug)]
pub enum DbEvent {
    /// A database connection succeeded.
    Opened {
        data_url: String,
        tables: Vec<String>,
    },
    /// Opening a database failed; the previous connection (if any) remains active.
    OpenFailed { data_url: String, error: String },
    /// A query or meta-command finished.
    QueryFinished {
        results: QueryResults,
        status: String,
        elapsed: String,
        toast: Option<String>,
        tables: Option<Vec<String>>,
        clear_schema_cache: bool,
    },
    /// Schema columns loaded for a table.
    SchemaLoaded {
        table_name: String,
        columns: Vec<(String, String)>,
    },
    /// Detailed timing mode changed.
    TimingChanged { enabled: bool },
}

/// Handle to the background database worker thread.
pub struct DbHandle {
    tx: Option<Sender<DbCommand>>,
    rx: Receiver<DbEvent>,
    thread: Option<JoinHandle<()>>,
}

impl DbHandle {
    /// Spawns the worker thread with a Tokio runtime and wakes `ctx` when events arrive.
    pub fn spawn(ctx: egui::Context) -> Result<Self, Error> {
        let (cmd_tx, cmd_rx) = mpsc::channel();
        let (evt_tx, evt_rx) = mpsc::channel();

        let thread = thread::Builder::new()
            .name("potatodb-gui-worker".to_string())
            .spawn(move || run_worker(&cmd_rx, evt_tx, ctx))
            .map_err(Error::WorkerSpawn)?;

        Ok(Self {
            tx: Some(cmd_tx),
            rx: evt_rx,
            thread: Some(thread),
        })
    }

    /// Sends a command to the worker. Returns `false` if the worker has stopped.
    pub fn send(&self, cmd: DbCommand) -> bool {
        self.tx.as_ref().is_some_and(|tx| tx.send(cmd).is_ok())
    }

    /// Drains all currently queued events from the worker.
    pub fn try_recv(&self) -> Option<DbEvent> {
        self.rx.try_recv().ok()
    }
}

impl Drop for DbHandle {
    fn drop(&mut self) {
        // Closing the channel lets the worker exit its loop promptly.
        drop(self.tx.take());
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

struct WorkerState {
    db: Option<PotatoDB>,
    show_timing: bool,
    evt_tx: Sender<DbEvent>,
    ctx: egui::Context,
}

impl WorkerState {
    fn emit(&self, event: DbEvent) {
        let _ = self.evt_tx.send(event);
        self.ctx.request_repaint();
    }

    async fn handle_command(&mut self, cmd: DbCommand) {
        match cmd {
            DbCommand::Open(cfg) => self.open_database(cfg).await,
            DbCommand::Execute(sql) => self.run_query(&sql).await,
            DbCommand::PreviewTable(name) => self.preview_table(&name).await,
            DbCommand::LoadSchema(name) => self.load_schema(&name).await,
            DbCommand::ToggleTiming => {
                self.show_timing = !self.show_timing;
                self.emit(DbEvent::TimingChanged {
                    enabled: self.show_timing,
                });
            }
        }
    }

    async fn open_database(&mut self, cfg: ConnectionConfig) {
        let requested_url = cfg.data_dir.clone();
        let (data_url, s3_config) = cfg.into_engine_args();

        match PotatoDB::new(data_url, s3_config).await {
            Ok(mut db) => {
                let url = db.data_url().to_string();
                let tables = fetch_tables(&mut db).await;
                let first = tables.first().cloned();
                self.db = Some(db);
                self.emit(DbEvent::Opened {
                    data_url: url,
                    tables,
                });
                if let Some(first_table) = first {
                    self.preview_table(&first_table).await;
                }
            }
            Err(err) => {
                self.emit(DbEvent::OpenFailed {
                    data_url: requested_url,
                    error: err.to_string(),
                });
            }
        }
    }

    async fn preview_table(&mut self, name: &str) {
        self.load_schema(name).await;
        let escaped = name.replace('"', "\"\"");
        let sql = format!("SELECT * FROM \"{escaped}\" LIMIT 100");
        self.execute_sql(&sql, false).await;
    }

    async fn load_schema(&mut self, table_name: &str) {
        let Some(db) = self.db.as_mut() else {
            return;
        };
        if let Some(columns) = fetch_schema(db, table_name).await {
            self.emit(DbEvent::SchemaLoaded {
                table_name: table_name.to_string(),
                columns,
            });
        }
    }

    async fn run_query(&mut self, sql: &str) {
        let trimmed = sql.trim();
        if trimmed.starts_with('\\') {
            self.run_meta_command(trimmed).await;
        } else {
            self.execute_sql(sql, true).await;
        }
    }

    async fn run_meta_command(&mut self, cmd: &str) {
        let start = Instant::now();
        if self.db.is_none() {
            self.emit_no_db_error(start);
            return;
        }

        match cmd {
            "\\timing" => {
                self.show_timing = !self.show_timing;
                let msg = format!("Timing is {}.", if self.show_timing { "on" } else { "off" });
                self.emit(DbEvent::TimingChanged {
                    enabled: self.show_timing,
                });
                self.emit(DbEvent::QueryFinished {
                    results: QueryResults::from_message(msg.clone()),
                    status: "OK".to_string(),
                    elapsed: format_elapsed(start.elapsed()),
                    toast: Some(msg),
                    tables: None,
                    clear_schema_cache: false,
                });
            }
            "\\dt" => {
                self.execute_sql(
                    "SELECT table_name FROM information_schema.tables \
                     WHERE table_schema = 'public' ORDER BY table_name",
                    false,
                )
                .await;
            }
            "\\dv" => {
                let mut views = self.db.as_ref().map_or_else(Vec::new, PotatoDB::view_names);
                views.sort();
                let rows = views.into_iter().map(|v| vec![v]).collect();
                self.emit_meta_table(vec!["view_name".to_string()], rows, start);
            }
            "\\di" => {
                let mut idx = self.db.as_ref().map_or_else(Vec::new, PotatoDB::indexes);
                idx.sort();
                let rows = idx.into_iter().map(|(n, t)| vec![n, t]).collect();
                self.emit_meta_table(
                    vec!["index_name".to_string(), "table_name".to_string()],
                    rows,
                    start,
                );
            }
            "\\ds" => {
                let mut seqs = self
                    .db
                    .as_ref()
                    .map_or_else(Vec::new, PotatoDB::sequence_names);
                seqs.sort();
                let rows = seqs.into_iter().map(|s| vec![s]).collect();
                self.emit_meta_table(vec!["sequence_name".to_string()], rows, start);
            }
            "\\df" => {
                let mut fns = self
                    .db
                    .as_ref()
                    .map_or_else(Vec::new, PotatoDB::function_names);
                fns.sort();
                let rows = fns.into_iter().map(|f| vec![f]).collect();
                self.emit_meta_table(vec!["function_name".to_string()], rows, start);
            }
            "\\du" => {
                let mut users = self.db.as_ref().map_or_else(Vec::new, PotatoDB::user_info);
                users.sort_by(|a, b| a.0.cmp(&b.0));
                let rows = users
                    .into_iter()
                    .map(|(u, r)| vec![u, r.join(", ")])
                    .collect();
                self.emit_meta_table(
                    vec!["user_name".to_string(), "roles".to_string()],
                    rows,
                    start,
                );
            }
            s if s.starts_with("\\d ") => {
                let table = s[3..].trim().trim_matches('"');
                let sql = format!("DESCRIBE {table}");
                self.execute_sql(&sql, false).await;
            }
            _ => {
                self.emit(DbEvent::QueryFinished {
                    results: QueryResults::from_error(&format!("Unknown command: {cmd}")),
                    status: "Error".to_string(),
                    elapsed: format_elapsed(start.elapsed()),
                    toast: None,
                    tables: None,
                    clear_schema_cache: false,
                });
            }
        }
    }

    fn emit_meta_table(&self, headers: Vec<String>, rows: Vec<Vec<String>>, start: Instant) {
        let count = rows.len();
        self.emit(DbEvent::QueryFinished {
            results: QueryResults::from_table(headers, rows),
            status: format!("{count} row(s)"),
            elapsed: format_elapsed(start.elapsed()),
            toast: None,
            tables: None,
            clear_schema_cache: false,
        });
    }

    fn emit_no_db_error(&self, start: Instant) {
        self.emit(DbEvent::QueryFinished {
            results: QueryResults::from_error("No database open. Click Open (Ctrl+O)."),
            status: "No database".to_string(),
            elapsed: format_elapsed(start.elapsed()),
            toast: None,
            tables: None,
            clear_schema_cache: false,
        });
    }

    async fn execute_sql(&mut self, sql: &str, refresh_tables: bool) {
        let start = Instant::now();
        let Some(db) = self.db.as_mut() else {
            self.emit_no_db_error(start);
            return;
        };

        let clear_schema_cache = is_schema_mutating_sql(sql);
        let (results, status, elapsed, toast) = match db.execute(sql).await {
            Ok(QueryResult::Records(batches)) => {
                let count: usize = batches.iter().map(RecordBatch::num_rows).sum();
                let res = QueryResults::from_batches(&batches);
                let elapsed = format_timing(self.show_timing, db, start.elapsed());
                (res, format!("{count} rows"), elapsed, None)
            }
            Ok(QueryResult::Message(msg)) => {
                let elapsed = format_timing(self.show_timing, db, start.elapsed());
                let res = QueryResults::from_message(msg.clone());
                (res, msg.clone(), elapsed, Some(msg))
            }
            Ok(_) => {
                let elapsed = format_timing(self.show_timing, db, start.elapsed());
                (
                    QueryResults::from_message("OK".to_string()),
                    "OK".to_string(),
                    elapsed,
                    None,
                )
            }
            Err(err) => {
                let elapsed = format_timing(self.show_timing, db, start.elapsed());
                (
                    QueryResults::from_error(&err.to_string()),
                    "Query failed".to_string(),
                    elapsed,
                    None,
                )
            }
        };

        let tables = if refresh_tables {
            Some(fetch_tables(db).await)
        } else {
            None
        };

        self.emit(DbEvent::QueryFinished {
            results,
            status,
            elapsed,
            toast,
            tables,
            clear_schema_cache,
        });
    }
}

fn run_worker(cmd_rx: &Receiver<DbCommand>, evt_tx: Sender<DbEvent>, ctx: egui::Context) {
    let Ok(rt) = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(2)
        .build()
    else {
        let _ = evt_tx.send(DbEvent::OpenFailed {
            data_url: String::new(),
            error: "failed to initialize tokio runtime".to_string(),
        });
        ctx.request_repaint();
        return;
    };

    let mut state = WorkerState {
        db: None,
        show_timing: false,
        evt_tx,
        ctx,
    };

    while let Ok(cmd) = cmd_rx.recv() {
        rt.block_on(state.handle_command(cmd));
    }
}

async fn fetch_tables(db: &mut PotatoDB) -> Vec<String> {
    let sql = "SELECT table_name FROM information_schema.tables \
               WHERE table_schema = 'public' \
               ORDER BY table_name";
    let Ok(QueryResult::Records(batches)) = db.execute(sql).await else {
        return Vec::new();
    };

    let mut tables = Vec::new();
    for batch in &batches {
        let col_idx = batch
            .schema()
            .fields()
            .iter()
            .position(|f| f.name() == "table_name")
            .unwrap_or(0);
        if let Some(arr) = batch.column(col_idx).as_any().downcast_ref::<StringArray>() {
            for i in 0..arr.len() {
                if !arr.is_null(i) {
                    tables.push(arr.value(i).to_string());
                }
            }
        }
    }
    tables.sort();
    tables
}

async fn fetch_schema(db: &mut PotatoDB, table_name: &str) -> Option<Vec<(String, String)>> {
    let escaped = table_name.replace('\'', "''");
    let sql = format!(
        "SELECT column_name, data_type \
         FROM information_schema.columns \
         WHERE table_name = '{escaped}' \
         ORDER BY ordinal_position"
    );
    let Ok(QueryResult::Records(batches)) = db.execute(&sql).await else {
        return None;
    };

    let mut cols = Vec::new();
    for batch in &batches {
        if batch.num_columns() < 2 {
            continue;
        }
        if let (Some(names), Some(types)) = (
            batch.column(0).as_any().downcast_ref::<StringArray>(),
            batch.column(1).as_any().downcast_ref::<StringArray>(),
        ) {
            for i in 0..names.len() {
                if !names.is_null(i) && !types.is_null(i) {
                    cols.push((names.value(i).to_string(), types.value(i).to_string()));
                }
            }
        }
    }
    Some(cols)
}

fn is_schema_mutating_sql(sql: &str) -> bool {
    let first = sql.split_whitespace().next().map(str::to_ascii_uppercase);
    matches!(first.as_deref(), Some("CREATE" | "DROP" | "ALTER"))
}

#[expect(
    clippy::cast_precision_loss,
    reason = "display formatting of byte counts as KB"
)]
fn format_timing(show_timing: bool, db: &PotatoDB, d: Duration) -> String {
    if !show_timing {
        return format_elapsed(d);
    }
    let ms = d.as_secs_f64() * 1000.0;
    let metrics = db.last_query_metrics();
    if metrics.parquet_files_read > 0 || metrics.bytes_scanned > 0 {
        let kb = metrics.bytes_scanned as f64 / 1024.0;
        format!(
            "{ms:.3} ms | files: {} | scanned: {kb:.1} KB",
            metrics.parquet_files_read
        )
    } else {
        format!("{ms:.3} ms")
    }
}

fn format_elapsed(d: Duration) -> String {
    let ms = d.as_secs_f64() * 1000.0;
    if ms < 1000.0 {
        format!("{ms:.1}ms")
    } else {
        format!("{:.2}s", d.as_secs_f64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recv_event(handle: &DbHandle) -> DbEvent {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(evt) = handle.try_recv() {
                return evt;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for worker event"
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn worker_opens_in_memory_db_and_runs_queries_and_meta_commands() {
        let handle = DbHandle::spawn(egui::Context::default()).expect("spawn worker");
        handle.send(DbCommand::Open(ConnectionConfig {
            data_dir: ":memory:".to_string(),
            ..ConnectionConfig::default()
        }));

        match recv_event(&handle) {
            DbEvent::Opened { data_url, tables } => {
                assert!(data_url.contains("memory"));
                assert!(tables.is_empty());
            }
            other => panic!("expected Opened, got {other:?}"),
        }

        handle.send(DbCommand::Execute(
            "CREATE TABLE items (id INT, name TEXT)".to_string(),
        ));
        match recv_event(&handle) {
            DbEvent::QueryFinished {
                results,
                tables,
                clear_schema_cache,
                ..
            } => {
                assert!(!results.is_error, "create failed: {:?}", results.message);
                assert!(clear_schema_cache);
                assert_eq!(tables, Some(vec!["items".to_string()]));
            }
            other => panic!("expected QueryFinished, got {other:?}"),
        }

        handle.send(DbCommand::Execute(
            "INSERT INTO items VALUES (1, 'spud'), (2, 'fry')".to_string(),
        ));
        match recv_event(&handle) {
            DbEvent::QueryFinished { results, .. } => {
                assert!(!results.is_error, "insert failed: {:?}", results.message);
            }
            other => panic!("expected QueryFinished, got {other:?}"),
        }

        handle.send(DbCommand::PreviewTable("items".to_string()));
        match recv_event(&handle) {
            DbEvent::SchemaLoaded {
                table_name,
                columns,
            } => {
                assert_eq!(table_name, "items");
                assert_eq!(columns.len(), 2);
            }
            other => panic!("expected SchemaLoaded, got {other:?}"),
        }
        match recv_event(&handle) {
            DbEvent::QueryFinished { results, .. } => {
                assert_eq!(results.row_count(), 2);
                assert_eq!(results.headers, vec!["id", "name"]);
            }
            other => panic!("expected QueryFinished, got {other:?}"),
        }

        // Toggle timing via meta-command.
        handle.send(DbCommand::Execute("\\timing".to_string()));
        assert!(matches!(
            recv_event(&handle),
            DbEvent::TimingChanged { enabled: true }
        ));
        assert!(matches!(recv_event(&handle), DbEvent::QueryFinished { .. }));

        // Meta-commands matching TUI.
        for cmd in ["\\dt", "\\dv", "\\di", "\\ds", "\\df", "\\du", "\\d items"] {
            handle.send(DbCommand::Execute(cmd.to_string()));
            match recv_event(&handle) {
                DbEvent::QueryFinished { results, .. } => {
                    assert!(
                        !results.is_error,
                        "meta command {cmd} failed: {:?}",
                        results.message
                    );
                }
                other => panic!("expected QueryFinished for {cmd}, got {other:?}"),
            }
        }

        // Unknown meta-command produces an error.
        handle.send(DbCommand::Execute("\\nope".to_string()));
        match recv_event(&handle) {
            DbEvent::QueryFinished { results, .. } => {
                assert!(results.is_error);
                assert!(
                    results
                        .message
                        .as_deref()
                        .is_some_and(|m| m.contains("Unknown command"))
                );
            }
            other => panic!("expected QueryFinished, got {other:?}"),
        }
    }
}
