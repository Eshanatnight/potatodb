//! Background Tokio worker owning the `PotatoDB` instance.

use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;
use futures::StreamExt as _;
use potatodb_engine::{ErrorPolicy, PotatoDB, QueryLogEntry, QueryResult, QueryResultStream};

/// Maximum rows materialized into the GUI from arbitrary streaming queries.
pub const MAX_STREAM_ROWS: usize = 5_000;

use crate::connection::ConnectionConfig;
use crate::error::Error;
use crate::results::QueryResults;

/// Commands dispatched from the GUI thread to the database worker.
#[derive(Debug)]
pub enum DbCommand {
    /// Opens a database (replacing any currently open instance) and previews its first table.
    Open {
        config: ConnectionConfig,
        preview_limit: usize,
    },
    /// Executes a SQL statement, optionally tagging the result for a specific tab.
    Execute { sql: String, tab_id: Option<usize> },
    /// Loads schema (if needed) and runs a paginated `SELECT * FROM "<table>" LIMIT/OFFSET`.
    PreviewTable {
        name: String,
        limit: usize,
        offset: usize,
        tab_id: Option<usize>,
    },
    /// Fetches column names and types for `table_name`.
    LoadSchema(String),
    /// Executes all statements in a `.sql` file on disk.
    ExecuteFile { path: String, tab_id: Option<usize> },
    /// Enables or disables detailed query I/O timing output.
    SetTiming(bool),
    /// Fetches the engine's in-memory recent query log.
    LoadRecentQueries,
}

/// Storage and compaction health stats for a single table.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableStats {
    pub file_count: usize,
    pub total_bytes: u64,
    pub oldest_file_age_secs: u64,
    pub deletion_vectors: usize,
}

/// Per-query execution metrics plus plan cache stats.
#[derive(Debug, Clone, Default)]
pub struct QueryMetricsSnapshot {
    pub sql: String,
    pub elapsed_ms: f64,
    pub rows: usize,
    pub parquet_files_read: usize,
    pub bytes_scanned: u64,
    pub cached_plans: usize,
    pub cache_hits: u64,
}

/// Catalog metadata exposed by `PotatoDB` for the sidebar object browser.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogObjects {
    pub views: Vec<String>,
    pub indexes: Vec<(String, String)>,
    pub sequences: Vec<String>,
    pub functions: Vec<String>,
    pub users: Vec<(String, Vec<String>)>,
}

/// Events sent from the database worker back to the GUI thread.
#[derive(Debug)]
pub enum DbEvent {
    /// A database connection succeeded.
    Opened {
        data_url: String,
        tables: Vec<String>,
        objects: CatalogObjects,
    },
    /// Opening a database failed; the previous connection (if any) remains active.
    OpenFailed { data_url: String, error: String },
    /// A query finished.
    QueryFinished {
        tab_id: Option<usize>,
        results: Box<QueryResults>,
        status: String,
        elapsed: String,
        metrics: QueryMetricsSnapshot,
        toast: Option<String>,
        tables: Option<Vec<String>>,
        objects: Option<CatalogObjects>,
        clear_schema_cache: bool,
        preview_context: Option<(String, usize, bool)>,
    },
    /// Schema columns loaded for a table.
    SchemaLoaded {
        table_name: String,
        columns: Vec<(String, String)>,
        stats: TableStats,
    },
    /// Engine in-memory recent query log entries.
    RecentQueriesLoaded(Vec<QueryLogEntry>),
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
            DbCommand::Open {
                config,
                preview_limit,
            } => self.open_database(config, preview_limit).await,
            DbCommand::Execute { sql, tab_id } => {
                self.execute_sql(&sql, true, tab_id, None, None).await;
            }
            DbCommand::PreviewTable {
                name,
                limit,
                offset,
                tab_id,
            } => self.preview_table(&name, limit, offset, tab_id).await,
            DbCommand::LoadSchema(name) => self.load_schema(&name).await,
            DbCommand::ExecuteFile { path, tab_id } => self.execute_file(&path, tab_id).await,
            DbCommand::SetTiming(enabled) => {
                self.show_timing = enabled;
            }
            DbCommand::LoadRecentQueries => {
                let entries = self.db.as_ref().map_or_default(PotatoDB::recent_queries);
                self.emit(DbEvent::RecentQueriesLoaded(entries));
            }
        }
    }

    async fn open_database(&mut self, cfg: ConnectionConfig, preview_limit: usize) {
        let requested_url = cfg.data_dir.clone();
        let (data_url, s3_config) = cfg.into_engine_args();

        match PotatoDB::new(data_url, s3_config).await {
            Ok(mut db) => {
                let url = db.data_url().to_string();
                let tables = fetch_tables(&mut db).await;
                let objects = fetch_objects(&db);
                let first = tables.first().cloned();
                self.db = Some(db);
                self.emit(DbEvent::Opened {
                    data_url: url,
                    tables,
                    objects,
                });
                if let Some(first_table) = first {
                    self.preview_table(&first_table, preview_limit, 0, None)
                        .await;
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

    async fn preview_table(
        &mut self,
        name: &str,
        limit: usize,
        offset: usize,
        tab_id: Option<usize>,
    ) {
        self.load_schema(name).await;
        let escaped = name.replace('"', "\"\"");
        let page_size = limit.max(1);
        let page_idx = offset / page_size;
        // Fetch one extra row to detect whether another page exists without a COUNT(*) scan.
        let sql = format!(
            "SELECT * FROM \"{escaped}\" LIMIT {} OFFSET {offset}",
            page_size + 1
        );
        self.execute_sql(
            &sql,
            false,
            tab_id,
            Some(name.to_string()),
            Some((name.to_string(), page_idx, page_size)),
        )
        .await;
    }

    async fn load_schema(&mut self, table_name: &str) {
        let Some(db) = self.db.as_mut() else {
            return;
        };
        if let Some(columns) = fetch_schema(db, table_name).await {
            let stats = fetch_table_stats(db, table_name).await;
            self.emit(DbEvent::SchemaLoaded {
                table_name: table_name.to_string(),
                columns,
                stats,
            });
        }
    }

    fn emit_no_db_error(&self, start: Instant, tab_id: Option<usize>) {
        self.emit(DbEvent::QueryFinished {
            tab_id,
            results: Box::new(QueryResults::from_error(
                "No database open. Click Open (Ctrl+O).",
            )),
            status: "No database".to_string(),
            elapsed: format_elapsed(start.elapsed()),
            metrics: QueryMetricsSnapshot::default(),
            toast: None,
            tables: None,
            objects: None,
            clear_schema_cache: false,
            preview_context: None,
        });
    }

    async fn execute_file(&mut self, path: &str, tab_id: Option<usize>) {
        let start = Instant::now();
        let Some(db) = self.db.as_mut() else {
            self.emit_no_db_error(start, tab_id);
            return;
        };
        let (results, status, toast) = match db.execute_file(path, ErrorPolicy::StopOnError).await {
            Ok(outcomes) => {
                let total = outcomes.len();
                let mut ok_count = 0usize;
                let mut err_msg = None;
                let mut last_records = None;
                for (stmt, res) in outcomes {
                    match res {
                        Ok(QueryResult::Records(batches)) => {
                            ok_count += 1;
                            last_records = Some(batches);
                        }
                        Ok(_) => ok_count += 1,
                        Err(err) => {
                            err_msg = Some(format!("Failed on `{stmt}`: {err}"));
                            break;
                        }
                    }
                }
                err_msg.map_or_else(
                    || {
                        let msg = format!("Executed {ok_count}/{total} statements");
                        let res = last_records.map_or_else(
                            || QueryResults::from_message(msg.clone()),
                            |batches| {
                                QueryResults::from_batches(&batches).with_title(path.to_string())
                            },
                        );
                        (res, msg.clone(), Some(msg))
                    },
                    |err| {
                        (
                            QueryResults::from_error(&err),
                            format!("Script failed ({ok_count}/{total})"),
                            None,
                        )
                    },
                )
            }
            Err(err) => (
                QueryResults::from_error(&err.to_string()),
                "Script failed".to_string(),
                None,
            ),
        };
        let duration = start.elapsed();
        let elapsed = format_timing(self.show_timing, db, duration);
        let metrics = snapshot_metrics(db, path, duration, results.row_count());
        let tables = Some(fetch_tables(db).await);
        let objects = Some(fetch_objects(db));
        self.emit(DbEvent::QueryFinished {
            tab_id,
            results: Box::new(results),
            status,
            elapsed,
            metrics,
            toast,
            tables,
            objects,
            clear_schema_cache: true,
            preview_context: None,
        });
    }

    async fn execute_sql(
        &mut self,
        sql: &str,
        refresh_tables: bool,
        tab_id: Option<usize>,
        title_override: Option<String>,
        preview_page_info: Option<(String, usize, usize)>,
    ) {
        let start = Instant::now();
        let Some(db) = self.db.as_mut() else {
            self.emit_no_db_error(start, tab_id);
            return;
        };

        let result_title = title_override.unwrap_or_else(|| derive_result_title(sql));
        let clear_schema_cache = is_schema_mutating_sql(sql);
        let row_cap = preview_page_info
            .as_ref()
            .map_or(MAX_STREAM_ROWS, |(_, _, page_size)| *page_size);

        let stream_res = if should_use_stream(sql) {
            Some(db.execute_stream(sql).await)
        } else {
            None
        };

        let (results, status, elapsed, toast, has_more) = match stream_res {
            Some(Ok(QueryResultStream::Stream(stream))) => {
                let (res, status, toast, truncated) = collect_stream_batches(
                    stream,
                    row_cap,
                    result_title,
                    preview_page_info.is_none(),
                )
                .await;
                let elapsed = format_timing(self.show_timing, db, start.elapsed());
                (res, status, elapsed, toast, truncated)
            }
            Some(Ok(QueryResultStream::Message(msg))) => {
                let elapsed = format_timing(self.show_timing, db, start.elapsed());
                (
                    QueryResults::from_message(msg.clone()),
                    msg.clone(),
                    elapsed,
                    Some(msg),
                    false,
                )
            }
            Some(Ok(_)) => {
                let elapsed = format_timing(self.show_timing, db, start.elapsed());
                (
                    QueryResults::from_message("OK".to_string()),
                    "OK".to_string(),
                    elapsed,
                    None,
                    false,
                )
            }
            Some(Err(err)) => {
                let elapsed = format_timing(self.show_timing, db, start.elapsed());
                (
                    QueryResults::from_error(&err.to_string()),
                    "Query failed".to_string(),
                    elapsed,
                    None,
                    false,
                )
            }
            None => {
                let outcome = db.execute(sql).await;
                let elapsed = format_timing(self.show_timing, db, start.elapsed());
                let (res, status, toast) = map_query_result(outcome, result_title);
                (res, status, elapsed, toast, false)
            }
        };

        let (tables, objects) = if refresh_tables {
            (Some(fetch_tables(db).await), Some(fetch_objects(db)))
        } else {
            (None, None)
        };
        let metrics = snapshot_metrics(db, sql, start.elapsed(), results.row_count());
        let preview_context = preview_page_info.map(|(name, page, _)| (name, page, has_more));

        self.emit(DbEvent::QueryFinished {
            tab_id,
            results: Box::new(results),
            status,
            elapsed,
            metrics,
            toast,
            tables,
            objects,
            clear_schema_cache,
            preview_context,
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

fn snapshot_metrics(
    db: &PotatoDB,
    sql: &str,
    duration: Duration,
    rows: usize,
) -> QueryMetricsSnapshot {
    let m = db.last_query_metrics();
    let (cached_plans, cache_hits) = db.plan_cache_stats();
    QueryMetricsSnapshot {
        sql: sql.to_string(),
        elapsed_ms: duration.as_secs_f64() * 1000.0,
        rows,
        parquet_files_read: m.parquet_files_read,
        bytes_scanned: m.bytes_scanned,
        cached_plans,
        cache_hits,
    }
}

fn fetch_objects(db: &PotatoDB) -> CatalogObjects {
    let mut views = db.view_names();
    views.sort();
    let mut indexes = db.indexes();
    indexes.sort();
    let mut sequences = db.sequence_names();
    sequences.sort();
    let mut functions = db.function_names();
    functions.sort();
    let mut users = db.user_info();
    users.sort_by(|a, b| a.0.cmp(&b.0));
    CatalogObjects {
        views,
        indexes,
        sequences,
        functions,
        users,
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

async fn fetch_table_stats(db: &PotatoDB, table_name: &str) -> TableStats {
    TableStats {
        file_count: db.parquet_file_count(table_name).await.unwrap_or(0),
        total_bytes: db.table_total_bytes(table_name).await.unwrap_or(0),
        oldest_file_age_secs: db.table_oldest_file_age_secs(table_name).await.unwrap_or(0),
        deletion_vectors: db.deletion_vector_count(table_name),
    }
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

fn map_query_result(
    outcome: Result<QueryResult, potatodb_engine::Error>,
    result_title: String,
) -> (QueryResults, String, Option<String>) {
    match outcome {
        Ok(QueryResult::Records(batches)) => {
            let count: usize = batches.iter().map(RecordBatch::num_rows).sum();
            let res = QueryResults::from_batches(&batches).with_title(result_title);
            (res, format!("{count} rows"), None)
        }
        Ok(QueryResult::Message(msg)) => {
            let res = QueryResults::from_message(msg.clone());
            (res, msg.clone(), Some(msg))
        }
        Ok(_) => (
            QueryResults::from_message("OK".to_string()),
            "OK".to_string(),
            None,
        ),
        Err(err) => (
            QueryResults::from_error(&err.to_string()),
            "Query failed".to_string(),
            None,
        ),
    }
}

fn is_schema_mutating_sql(sql: &str) -> bool {
    let first = sql.split_whitespace().next().map(str::to_ascii_uppercase);
    matches!(first.as_deref(), Some("CREATE" | "DROP" | "ALTER"))
}

async fn collect_stream_batches<E: std::fmt::Display>(
    mut stream: impl futures::Stream<Item = Result<RecordBatch, E>> + Unpin,
    row_cap: usize,
    result_title: String,
    label_capped: bool,
) -> (QueryResults, String, Option<String>, bool) {
    let mut batches = Vec::new();
    let mut total_rows = 0usize;
    let mut truncated = false;
    let mut stream_err = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(batch) => {
                let remaining = row_cap.saturating_sub(total_rows);
                if batch.num_rows() > remaining {
                    if remaining > 0 {
                        batches.push(batch.slice(0, remaining));
                        total_rows += remaining;
                    }
                    truncated = true;
                    break;
                }
                total_rows += batch.num_rows();
                batches.push(batch);
            }
            Err(err) => {
                stream_err = Some(err.to_string());
                break;
            }
        }
    }
    stream_err.map_or_else(
        || {
            let res = QueryResults::from_batches(&batches)
                .with_title(result_title)
                .with_truncated(truncated);
            let status = if truncated && label_capped {
                format!("{total_rows}+ rows (capped)")
            } else {
                format!("{total_rows} rows")
            };
            (res, status, None, truncated)
        },
        |err| {
            (
                QueryResults::from_error(&err),
                "Query failed".to_string(),
                None,
                false,
            )
        },
    )
}

fn should_use_stream(sql: &str) -> bool {
    let first = sql.split_whitespace().next().map(str::to_ascii_uppercase);
    matches!(first.as_deref(), Some("SELECT" | "WITH" | "VALUES"))
}

fn derive_result_title(sql: &str) -> String {
    let mut words = sql.split_whitespace();
    let Some(first) = words.next() else {
        return "Results".to_string();
    };
    let upper = first.to_ascii_uppercase();
    match upper.as_str() {
        "SELECT" | "WITH" => "Query Results".to_string(),
        "EXPLAIN" => "EXPLAIN Plan".to_string(),
        "DESCRIBE" | "DESC" => words.next().map_or_else(
            || "Schema".to_string(),
            |t| format!("DESCRIBE {}", t.trim_matches(';').trim_matches('"')),
        ),
        "SHOW" => words.next().map_or_else(
            || "SHOW".to_string(),
            |t| format!("SHOW {}", t.trim_matches(';')),
        ),
        _ => "Results".to_string(),
    }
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
    fn worker_opens_in_memory_db_runs_queries_and_applies_timing() {
        let handle = DbHandle::spawn(egui::Context::default()).expect("spawn worker");
        handle.send(DbCommand::Open {
            config: ConnectionConfig {
                data_dir: ":memory:".to_string(),
                ..ConnectionConfig::default()
            },
            preview_limit: crate::settings::DEFAULT_PREVIEW_LIMIT,
        });

        match recv_event(&handle) {
            DbEvent::Opened {
                data_url, tables, ..
            } => {
                assert!(data_url.contains("memory"));
                assert!(tables.is_empty());
            }
            other => panic!("expected Opened, got {other:?}"),
        }

        handle.send(DbCommand::Execute {
            sql: "CREATE TABLE items (id INT, name TEXT)".to_string(),
            tab_id: Some(1),
        });
        match recv_event(&handle) {
            DbEvent::QueryFinished {
                tab_id,
                results,
                tables,
                clear_schema_cache,
                ..
            } => {
                assert_eq!(tab_id, Some(1));
                assert!(!results.is_error, "create failed: {:?}", results.message);
                assert!(clear_schema_cache);
                assert_eq!(tables, Some(vec!["items".to_string()]));
            }
            other => panic!("expected QueryFinished, got {other:?}"),
        }

        handle.send(DbCommand::Execute {
            sql: "INSERT INTO items VALUES (1, 'spud'), (2, 'fry'), (3, 'mash')".to_string(),
            tab_id: None,
        });
        match recv_event(&handle) {
            DbEvent::QueryFinished { results, .. } => {
                assert!(!results.is_error, "insert failed: {:?}", results.message);
            }
            other => panic!("expected QueryFinished, got {other:?}"),
        }

        // Preview honors the configured row limit.
        handle.send(DbCommand::PreviewTable {
            name: "items".to_string(),
            limit: 2,
            offset: 0,
            tab_id: Some(2),
        });
        match recv_event(&handle) {
            DbEvent::SchemaLoaded {
                table_name,
                columns,
                ..
            } => {
                assert_eq!(table_name, "items");
                assert_eq!(columns.len(), 2);
            }
            other => panic!("expected SchemaLoaded, got {other:?}"),
        }
        match recv_event(&handle) {
            DbEvent::QueryFinished {
                tab_id,
                results,
                preview_context,
                ..
            } => {
                assert_eq!(tab_id, Some(2));
                assert_eq!(results.row_count(), 2);
                assert!(results.truncated);
                assert_eq!(preview_context, Some(("items".to_string(), 0, true)));
                assert_eq!(results.headers, vec!["id", "name"]);
            }
            other => panic!("expected QueryFinished, got {other:?}"),
        }

        // Detailed timing controlled via SetTiming instead of `\timing`.
        handle.send(DbCommand::SetTiming(true));
        handle.send(DbCommand::Execute {
            sql: "SELECT COUNT(*) FROM items".to_string(),
            tab_id: None,
        });
        match recv_event(&handle) {
            DbEvent::QueryFinished {
                results, elapsed, ..
            } => {
                assert!(!results.is_error);
                assert!(
                    elapsed.contains(" ms"),
                    "expected detailed ms timing, got {elapsed:?}"
                );
            }
            other => panic!("expected QueryFinished, got {other:?}"),
        }
    }
}
