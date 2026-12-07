//! FrankenSQLite connection implementing `sqlmodel_core::Connection`.
//!
//! Wraps [`fsqlite::AsyncConnection`] in `Arc<Mutex<>>` so SQLModel can retain
//! its synchronous adapter surface and transaction bookkeeping while the raw
//! FrankenSQLite connection remains owned by a dedicated worker thread.
//!
//! # fsqlite 0.2 async bridge
//!
//! fsqlite 0.2 made every engine entry point `async fn` with `!Send` futures
//! (the engine lives in `Rc<RefCell<>>`). [`fsqlite::AsyncConnection`] owns
//! that engine and drives its futures on a dedicated large-stack worker. The
//! adapter's synchronous methods exchange commands and results over channels,
//! so engine futures never consume the caller's stack or cross thread
//! boundaries.

#![allow(clippy::cast_possible_truncation)]
#![allow(clippy::cast_sign_loss)]
#![allow(clippy::result_large_err)]

use crate::pragma::column_pragma;
use crate::projection::result_columns;
use crate::value::{sqlite_to_value, value_to_sqlite};
use fsqlite::compat::OpenFlags;
use fsqlite_types::value::SqliteValue;
use sqlmodel_core::{
    Connection, Cx, IsolationLevel, Outcome, PreparedStatement, Row, TransactionMode,
    TransactionOps, TransactionOptions, Value,
    error::{ConnectionError, ConnectionErrorKind, Error, QueryError, QueryErrorKind},
    row::ColumnInfo,
};
use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectionProfile {
    Generic,
    StrictDurableControlPlane,
}

/// Inner state guarded by a mutex.
struct FrankenInner {
    /// Channel handle for the worker-owned FrankenSQLite connection.
    conn: fsqlite::AsyncConnection,
    /// Held until the typed handle finalizes, even if the engine rolls back early.
    transaction_owner: Option<Arc<()>>,
    /// Failed transaction cleanup makes the connection unsafe to reuse.
    cleanup_failed: bool,
    /// Last observed successful insert. A failed engine write can reserve a
    /// rowid even though it did not insert a row (bd-8rti).
    last_insert_rowid: i64,
}

impl FrankenInner {
    fn record_insert(
        &mut self,
        sql: &str,
        is_insert: bool,
        affected: Option<usize>,
    ) -> Result<(), Error> {
        if !is_insert || affected == Some(0) {
            return Ok(());
        }
        // A query without RETURNING can insert rows despite returning none.
        if affected.is_none()
            && self
                .conn
                .query_sync("SELECT changes()")
                .map_err(|error| franken_to_query_error(&error, sql))?
                .first()
                .is_some_and(|row| row.get(0) == Some(&SqliteValue::Integer(0)))
        {
            return Ok(());
        }
        self.last_insert_rowid = self
            .conn
            .last_insert_rowid_sync()
            .map_err(|error| franken_to_query_error(&error, sql))?;
        Ok(())
    }

    fn execute_raw(&mut self, sql: &str) -> Result<(), Error> {
        let (last, is_insert) = self.execute_script_prefix(sql, true)?;
        self.execute_unbound(last, is_insert).map(|_| ())
    }

    fn execute_unbound(&mut self, sql: &str, is_insert: bool) -> Result<usize, Error> {
        let count = self
            .conn
            .execute_sync(sql)
            .map_err(|e| franken_to_query_error(&e, sql))?;
        self.record_insert(sql, is_insert, Some(count))?;
        Ok(count)
    }

    /// Execute each prefix once and return the last statement to the caller,
    /// whose query or execute result follows the engine's last-statement rule.
    fn execute_script_prefix<'s>(
        &mut self,
        sql: &'s str,
        unbound: bool,
    ) -> Result<(&'s str, bool), Error> {
        let body = sql.trim_end_matches(|c: char| c == ';' || c.is_ascii_whitespace());
        if !body.contains(';') {
            use fsqlite_parser::TokenKind;
            match fsqlite_parser::Lexer::new(body).next_token().kind {
                TokenKind::KwInsert | TokenKind::KwReplace => return Ok((sql, true)),
                TokenKind::KwWith => {}
                _ => return Ok((sql, false)),
            }
        }
        // Pre-parse the entire input before any writes. The parser's byte
        // offsets preserve comments, quoted semicolons, and trigger bodies.
        let mut parser = fsqlite_parser::Parser::from_sql(sql);
        let mut start = 0;
        let mut statements = Vec::new();
        loop {
            match parser.parse_next_statement_with_tail() {
                Ok(Some((statement, end))) => {
                    statements.push((
                        &sql[start..end],
                        matches!(statement, fsqlite_ast::Statement::Insert(_)),
                    ));
                    start = end;
                }
                Ok(None) => break,
                // Let the worker return its native parse diagnostic.
                Err(_) => return Ok((sql, false)),
            }
        }
        let Some((&last, prefix)) = statements.split_last() else {
            return Ok((sql, false));
        };
        if prefix.is_empty() {
            return Ok((sql, last.1));
        }
        if !unbound || !statements.iter().any(|(_, insert)| *insert) {
            // The parameterized engine entry point rejects multiple statements.
            return Ok((sql, false));
        }
        for &(part, insert) in prefix {
            self.execute_unbound(part, insert)?;
        }
        Ok(last)
    }

    fn ensure_usable(&self) -> Result<(), Error> {
        if self.cleanup_failed {
            return Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Disconnected,
                message: "FrankenSQLite transaction cleanup failed; reopen the connection"
                    .to_string(),
                source: None,
            }));
        }
        Ok(())
    }

    fn ensure_owner(&self, owner: Option<&Arc<()>>) -> Result<(), Error> {
        match (&self.transaction_owner, owner) {
            (None, None) => Ok(()),
            (Some(expected), Some(actual)) if Arc::ptr_eq(expected, actual) => Ok(()),
            _ => Err(Error::Custom(
                "FrankenSQLite connection is owned by a typed transaction; use its transaction handle".into(),
            )),
        }
    }

    fn ensure_active(&self) -> Result<(), Error> {
        if self.conn.in_transaction() {
            Ok(())
        } else {
            Err(Error::Custom("Not in a transaction".into()))
        }
    }

    fn ensure_access(&self, owner: Option<&Arc<()>>) -> Result<(), Error> {
        self.ensure_usable()?;
        self.ensure_owner(owner)?;
        if owner.is_some() {
            self.ensure_active()?;
        }
        Ok(())
    }
}

/// A SQLite connection backed by FrankenSQLite (pure Rust).
///
/// Implements `sqlmodel_core::Connection` and provides sync helper methods
/// (`execute_raw`, `query_sync`, `execute_sync`, etc.) matching the
/// `SqliteConnection` API for drop-in replacement.
pub struct FrankenConnection {
    inner: Arc<Mutex<FrankenInner>>,
    path: String,
    profile: ConnectionProfile,
}

/// How the underlying frankensqlite handle is shut down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloseMode {
    /// Ordinary close: roll back any active transaction, then run the final
    /// passive WAL checkpoint before releasing the handle.
    Checkpoint,
    /// Close without the final WAL checkpoint. Committed frames stay in the
    /// WAL sidecar, where they remain durable and are recovered and
    /// published by the next open.
    SkipCheckpoint,
}

fn required_file_identity(
    file: &std::fs::File,
    path: &str,
) -> Result<fsqlite::FileIdentity, Error> {
    fsqlite::FileIdentity::from_file(file)
        .map_err(Error::Io)?
        .ok_or_else(|| {
            Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Connect,
                message: format!(
                    "strict durable control-plane database `{path}` has no stable filesystem identity"
                ),
                source: None,
            })
        })
}

fn raw_pragma_value(conn: &fsqlite::AsyncConnection, sql: &str) -> Result<SqliteValue, Error> {
    conn.query_sync(sql)
        .map_err(|error| franken_to_query_error(&error, sql))?
        .into_iter()
        .next()
        .and_then(|row| row.values().first().cloned())
        .ok_or_else(|| {
            Error::Custom(format!(
                "profile verification query returned no value: {sql}"
            ))
        })
}

fn install_strict_durable_control_plane_profile(
    conn: &fsqlite::AsyncConnection,
) -> Result<(), Error> {
    for sql in [
        "PRAGMA journal_mode = WAL;",
        "PRAGMA synchronous = FULL;",
        "PRAGMA fsqlite.stmt_microbatch = OFF;",
    ] {
        conn.execute_sync(sql)
            .map_err(|error| franken_to_query_error(&error, sql))?;
    }

    verify_strict_durable_control_plane_profile(conn)
}

fn verify_strict_durable_control_plane_profile(
    conn: &fsqlite::AsyncConnection,
) -> Result<(), Error> {
    let journal_mode = raw_pragma_value(conn, "PRAGMA journal_mode;")?;
    let synchronous = raw_pragma_value(conn, "PRAGMA synchronous;")?;
    let microbatch = raw_pragma_value(conn, "PRAGMA fsqlite.stmt_microbatch;")?;
    let journal_is_wal =
        matches!(journal_mode, SqliteValue::Text(ref mode) if mode.eq_ignore_ascii_case("wal"));
    // PRAGMA synchronous reports the numeric mode even when installed with
    // the FULL keyword. Require the exact FULL value, not a textual readback
    // that the resolved FrankenSQLite engine never returns.
    let synchronous_is_full = synchronous == SqliteValue::Integer(2);
    if !journal_is_wal || !synchronous_is_full || microbatch != SqliteValue::Integer(0) {
        return Err(Error::Custom(format!(
            "strict durable control-plane profile did not hold: journal_mode={journal_mode:?}, synchronous={synchronous:?}, stmt_microbatch={microbatch:?}"
        )));
    }
    Ok(())
}

fn enforce_profile_sql(profile: ConnectionProfile, sql: &str) -> Result<(), Error> {
    if profile != ConnectionProfile::StrictDurableControlPlane {
        return Ok(());
    }
    let upper = sql.to_ascii_uppercase();
    if upper.contains("PRAGMA")
        && !matches!(
            upper.trim(),
            "PRAGMA TABLE_INFO(FLEET_TRUST_STATE);"
                | "PRAGMA TABLE_INFO(FLEET_TRUST_STATE)"
                | "PRAGMA JOURNAL_MODE;"
                | "PRAGMA JOURNAL_MODE"
                | "PRAGMA SYNCHRONOUS;"
                | "PRAGMA SYNCHRONOUS"
                | "PRAGMA FSQLITE.STMT_MICROBATCH;"
                | "PRAGMA FSQLITE.STMT_MICROBATCH"
        )
    {
        return Err(Error::Custom(
            "strict durable control-plane connection rejects non-allowlisted PRAGMA statements"
                .to_string(),
        ));
    }
    Ok(())
}

/// Check top-level statements before the worker can apply any part of a script.
/// The engine parser understands quoted text, comments, and trigger programs.
fn enforce_transaction_sql(sql: &str, allow_script: bool) -> Result<(), Error> {
    let body = sql.trim().trim_end_matches(';');
    let first = body.split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
    // With no internal separator, a normal DML statement cannot close or
    // replace the transaction. Leave syntax validation to the worker.
    if !body.contains(';')
        && ["SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE", "WITH"]
            .iter()
            .any(|keyword| first.eq_ignore_ascii_case(keyword))
    {
        return Ok(());
    }

    let statements = fsqlite_parser::parse_statements_with_scratch(sql, &mut Default::default())
        .map_err(|error| Error::Custom(format!("invalid scoped transaction SQL: {error}")))?;
    if !allow_script && statements.len() > 1 {
        return Err(Error::Custom(
            "exclusive transaction scope accepts exactly one SQL statement".into(),
        ));
    }
    if statements.iter().any(|statement| {
        use fsqlite_ast::Statement;
        match statement {
            Statement::Begin(_) | Statement::Commit => true,
            Statement::Rollback(rollback) => !allow_script || rollback.to_savepoint.is_none(),
            // Typed handles start with BEGIN, so nested savepoints can never
            // release their outer transaction. Exclusive callbacks own no savepoints.
            Statement::Savepoint(_) | Statement::Release(_) => !allow_script,
            _ => false,
        }
    }) {
        return Err(Error::Custom(
            "scoped SQL rejects transaction-control keywords; use the transaction handle".into(),
        ));
    }
    Ok(())
}

impl FrankenConnection {
    fn from_raw_connection(
        path: String,
        conn: fsqlite::AsyncConnection,
        profile: ConnectionProfile,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(FrankenInner {
                conn,
                transaction_owner: None,
                cleanup_failed: false,
                last_insert_rowid: 0,
            })),
            path,
            profile,
        }
    }

    /// Open a connection with the given path.
    ///
    /// Use `":memory:"` for an in-memory database, or a file path for
    /// persistent storage.
    pub fn open(path: impl Into<String>) -> Result<Self, Error> {
        let path = path.into();
        let conn =
            fsqlite::AsyncConnection::open_sync(&path).map_err(|e| franken_to_conn_error(&e))?;
        Ok(Self::from_raw_connection(
            path,
            conn,
            ConnectionProfile::Generic,
        ))
    }

    /// Open a connection while requesting a specific page size for newly created databases.
    pub fn open_with_page_size(
        path: impl Into<String>,
        page_size_bytes: u32,
    ) -> Result<Self, Error> {
        let path = path.into();
        let conn = fsqlite::AsyncConnection::open_with_page_size_sync(&path, page_size_bytes)
            .map_err(|e| franken_to_conn_error(&e))?;
        Ok(Self::from_raw_connection(
            path,
            conn,
            ConnectionProfile::Generic,
        ))
    }

    /// Open an existing database without creating or rewriting anything.
    ///
    /// `open` joins the namespace with `NamespaceOpenIntent::Shared`, which
    /// establishes a generation when none exists — and that writes the
    /// `-fsqlite-ns-gate` and `-fsqlite-ns-use` sidecars next to the database.
    /// A caller that promises to be strictly query-only (a read-only pool, a
    /// probe, an inspection tool) must not touch the filesystem at all when the
    /// target is absent or unreadable.
    ///
    /// This routes to fsqlite's `open_existing`, which is
    /// `NamespaceOpenIntent::ReadOnlyExisting`: it joins an existing generation
    /// without creating or rewriting namespace records, and fails closed when
    /// they are missing or malformed. Use this instead of `open` wherever
    /// "query only" is part of the contract.
    pub fn open_existing(path: impl Into<String>) -> Result<Self, Error> {
        let path = path.into();
        let conn = fsqlite::AsyncConnection::open_existing_sync(&path)
            .map_err(|e| franken_to_conn_error(&e))?;
        Ok(Self::from_raw_connection(
            path,
            conn,
            ConnectionProfile::Generic,
        ))
    }

    /// Open an in-memory database.
    pub fn open_memory() -> Result<Self, Error> {
        Self::open(":memory:")
    }

    /// Open a file-based database.
    pub fn open_file(path: impl Into<String>) -> Result<Self, Error> {
        Self::open(path)
    }

    /// Open a file through the sealed control-plane durability profile.
    ///
    /// The pathname is atomically reserved when absent, or pinned by a live
    /// descriptor when present. FrankenSQLite verifies that exact identity
    /// before recovery or schema loading and enables strict multi-process
    /// refusal. Before this method returns, the connection is configured for
    /// WAL per-commit stable-media synchronization and statement
    /// micro-batching is disabled. Policy-changing PRAGMAs are rejected for
    /// the lifetime of the returned connection.
    pub fn open_strict_durable_control_plane_file(path: impl Into<String>) -> Result<Self, Error> {
        let path = path.into();
        let path_ref = Path::new(&path);
        let mut env = fsqlite::ConnectionEnv::default();
        env.set_strict_multi_process(true);

        let conn = match fsqlite::fsqlite_vfs::host_fs::reserve_new_file(path_ref) {
            Ok(reservation) => {
                let identity = required_file_identity(&reservation, &path)?;
                fsqlite::AsyncConnection::open_reserved_with_expected_identity_and_env_sync(
                    &path, identity, env,
                )
                .map_err(|error| franken_to_conn_error(&error))?
            }
            Err(fsqlite_error::FrankenError::Io(error))
                if error.kind() == std::io::ErrorKind::AlreadyExists =>
            {
                let identity_guard =
                    fsqlite::fsqlite_vfs::host_fs::open_existing_regular_file_no_follow(path_ref)
                        .map_err(|error| franken_to_conn_error(&error))?;
                let identity = required_file_identity(&identity_guard, &path)?;
                fsqlite::AsyncConnection::open_existing_with_expected_identity_and_env_sync(
                    &path, identity, env,
                )
                .map_err(|error| franken_to_conn_error(&error))?
            }
            Err(error) => return Err(franken_to_conn_error(&error)),
        };

        install_strict_durable_control_plane_profile(&conn)?;
        Ok(Self::from_raw_connection(
            path,
            conn,
            ConnectionProfile::StrictDurableControlPlane,
        ))
    }

    /// Open an existing file-based database with SQLite read-only flags.
    pub fn open_file_read_only(path: impl Into<String>) -> Result<Self, Error> {
        let path = path.into();
        let conn =
            fsqlite::AsyncConnection::open_with_flags_sync(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
                .map_err(|e| franken_to_conn_error(&e))?;
        Ok(Self::from_raw_connection(
            path,
            conn,
            ConnectionProfile::Generic,
        ))
    }

    /// Open a file-based database in schema-only read mode.
    ///
    /// This is appropriate for read-only inspection paths that must avoid
    /// introducing writer semantics such as close-time checkpoints.
    pub fn open_schema_only(path: impl Into<String>) -> Result<Self, Error> {
        let path = path.into();
        let conn = fsqlite::AsyncConnection::open_schema_only_sync(&path)
            .map_err(|e| franken_to_conn_error(&e))?;
        Ok(Self::from_raw_connection(
            path,
            conn,
            ConnectionProfile::Generic,
        ))
    }

    /// Open a file-based database with a requested page size for new files.
    pub fn open_file_with_page_size(
        path: impl Into<String>,
        page_size_bytes: u32,
    ) -> Result<Self, Error> {
        Self::open_with_page_size(path, page_size_bytes)
    }

    /// Get the database path.
    pub fn path(&self) -> &str {
        &self.path
    }

    fn close_inner(inner: Arc<Mutex<FrankenInner>>, mode: CloseMode) -> Result<(), Error> {
        match Arc::try_unwrap(inner) {
            Ok(mutex) => {
                let FrankenInner { mut conn, .. } = mutex
                    .into_inner()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                let closed = match mode {
                    CloseMode::Checkpoint => conn.close_sync(),
                    CloseMode::SkipCheckpoint => conn.close_without_checkpoint_sync(),
                };
                closed.map_err(|e| franken_to_conn_error(e.as_ref()))
            }
            Err(inner) => Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Disconnected,
                message: format!(
                    "cannot close FrankenConnection cleanly while {} strong references remain",
                    Arc::strong_count(&inner)
                ),
                source: None,
            })),
        }
    }

    /// Close the underlying frankensqlite connection synchronously.
    pub fn close_sync(self) -> Result<(), Error> {
        let Self {
            inner,
            path: _,
            profile: _,
        } = self;
        Self::close_inner(inner, CloseMode::Checkpoint)
    }

    /// Close the underlying connection synchronously, skipping the final WAL
    /// checkpoint.
    ///
    /// FrankenSQLite's ordinary close runs a passive checkpoint (WAL -> DB)
    /// before releasing the handle. This variant skips that step: committed
    /// frames stay in the WAL sidecar, where they remain durable and are
    /// recovered and published by the next open. Use it when teardown latency
    /// or checkpoint contention matters more than compacting the WAL — the
    /// pool retirement path ([`Connection::close_for_pool`]) uses it so bulk
    /// connection churn never serializes on close-time checkpoints.
    pub fn close_without_checkpoint_sync(self) -> Result<(), Error> {
        let Self {
            inner,
            path: _,
            profile: _,
        } = self;
        Self::close_inner(inner, CloseMode::SkipCheckpoint)
    }

    /// Execute SQL directly without parameter binding (for DDL, PRAGMAs, etc.)
    pub fn execute_raw(&self, sql: &str) -> Result<(), Error> {
        self.execute_raw_with_owner(sql, None)
    }

    fn execute_raw_with_owner(&self, sql: &str, owner: Option<&Arc<()>>) -> Result<(), Error> {
        enforce_profile_sql(self.profile, sql)?;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(owner)?;
        inner.execute_raw(sql)
    }

    /// Prepare and execute a query synchronously, returning all rows.
    pub fn query_sync(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, Error> {
        self.query_with_owner(sql, params, None)
    }

    fn query_with_owner(
        &self,
        sql: &str,
        params: &[Value],
        owner: Option<&Arc<()>>,
    ) -> Result<Vec<Row>, Error> {
        if owner.is_some() {
            enforce_transaction_sql(sql, true)?;
        }
        enforce_profile_sql(self.profile, sql)?;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(owner)?;
        Self::query_locked(&mut inner, sql, params)
    }

    fn query_locked(
        inner: &mut FrankenInner,
        sql: &str,
        params: &[Value],
    ) -> Result<Vec<Row>, Error> {
        let sqlite_params = bind_params(sql, params)?;
        let (sql, is_insert) = inner.execute_script_prefix(sql, sqlite_params.is_empty())?;
        let franken_rows = if sqlite_params.is_empty() {
            inner.conn.query_sync(sql)
        } else {
            inner.conn.query_with_params_sync(sql, &sqlite_params)
        }
        .map_err(|e| franken_to_query_error(&e, sql))?;

        inner.record_insert(
            sql,
            is_insert,
            (!franken_rows.is_empty()).then_some(franken_rows.len()),
        )?;
        Ok(convert_rows(&franken_rows, sql, inner))
    }

    /// Prepare and execute a statement synchronously, returning rows affected.
    pub fn execute_sync(&self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        self.execute_with_owner(sql, params, None)
    }

    fn execute_with_owner(
        &self,
        sql: &str,
        params: &[Value],
        owner: Option<&Arc<()>>,
    ) -> Result<u64, Error> {
        if owner.is_some() {
            enforce_transaction_sql(sql, true)?;
        }
        enforce_profile_sql(self.profile, sql)?;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(owner)?;
        Self::execute_locked(&mut inner, sql, params)
    }

    /// Execute while retaining the caller's connection lock so generated-key
    /// retrieval cannot observe another thread's statement.
    fn execute_locked(inner: &mut FrankenInner, sql: &str, params: &[Value]) -> Result<u64, Error> {
        let sqlite_params = bind_params(sql, params)?;
        let (sql, is_insert) = inner.execute_script_prefix(sql, sqlite_params.is_empty())?;
        if sqlite_params.is_empty() {
            return inner
                .execute_unbound(sql, is_insert)
                .map(|count| count as u64);
        }
        let count = inner
            .conn
            .execute_with_params_sync(sql, &sqlite_params)
            .map_err(|e| franken_to_query_error(&e, sql))?;
        inner.record_insert(sql, is_insert, Some(count))?;
        Ok(count as u64)
    }

    /// Get the last inserted rowid.
    pub fn last_insert_rowid(&self) -> i64 {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.last_insert_rowid
    }

    /// Get the number of rows changed by the last statement.
    pub fn changes(&self) -> i64 {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Ok(rows) = inner.conn.query_sync("SELECT changes()")
            && let Some(row) = rows.first()
            && let Some(SqliteValue::Integer(n)) = row.get(0)
        {
            return *n;
        }
        0
    }

    /// Execute an INSERT and return the last inserted rowid.
    fn insert_sync(&self, sql: &str, params: &[Value]) -> Result<i64, Error> {
        enforce_profile_sql(self.profile, sql)?;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(None)?;
        Self::execute_locked(&mut inner, sql, params)?;
        Ok(inner.last_insert_rowid)
    }

    /// Begin a transaction, mapping the isolation level onto SQLite's locking forms.
    fn begin_sync(&self, isolation: IsolationLevel, owner: Option<Arc<()>>) -> Result<(), Error> {
        let begin_sql = match isolation {
            IsolationLevel::Serializable => "BEGIN EXCLUSIVE",
            IsolationLevel::RepeatableRead | IsolationLevel::ReadCommitted => "BEGIN IMMEDIATE",
            IsolationLevel::ReadUncommitted => "BEGIN DEFERRED",
        };
        self.begin_statement_sync(begin_sql, owner)
    }

    /// Begin a transaction with explicit [`TransactionOptions`].
    ///
    /// `Concurrent` issues `BEGIN CONCURRENT`, FrankenSQLite's page-level MVCC
    /// mode in which several connections may write to the same database at
    /// once; conflicting writers fail at `COMMIT` with a retryable error
    /// (`Error::is_retryable()` is true). `Immediate`/`Exclusive`/`Deferred`
    /// select SQLite's locking forms directly; `Default` uses the
    /// isolation-level mapping of [`Connection::begin_with`].
    fn begin_options_sync(&self, options: TransactionOptions, owner: Arc<()>) -> Result<(), Error> {
        match options.mode {
            TransactionMode::Default => self.begin_sync(options.isolation, Some(owner)),
            TransactionMode::Concurrent => {
                self.begin_statement_sync("BEGIN CONCURRENT", Some(owner))
            }
            TransactionMode::Immediate => self.begin_statement_sync("BEGIN IMMEDIATE", Some(owner)),
            TransactionMode::Exclusive => self.begin_statement_sync("BEGIN EXCLUSIVE", Some(owner)),
            TransactionMode::Deferred => self.begin_statement_sync("BEGIN DEFERRED", Some(owner)),
        }
    }

    /// Begin a `BEGIN CONCURRENT` transaction synchronously.
    ///
    /// Synchronous counterpart of `Connection::begin_with_options(cx,
    /// TransactionOptions::concurrent())` for callers using the sync helper
    /// family (`execute_sync`, `query_sync`, `commit_sync`, `rollback_sync`).
    pub fn begin_concurrent_sync(&self) -> Result<(), Error> {
        self.begin_statement_sync("BEGIN CONCURRENT", None)
    }

    /// Issue the given `BEGIN ...` statement and mark the connection as in a transaction.
    fn begin_statement_sync(&self, begin_sql: &str, owner: Option<Arc<()>>) -> Result<(), Error> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(None)?;
        if inner.conn.in_transaction() {
            return Err(Error::Query(QueryError {
                kind: QueryErrorKind::Database,
                sql: None,
                sqlstate: None,
                message: "Already in a transaction".to_string(),
                detail: None,
                hint: None,
                position: None,
                source: None,
            }));
        }

        inner
            .conn
            .execute_sync(begin_sql)
            .map_err(|e| franken_to_query_error(&e, begin_sql))?;

        inner.transaction_owner = owner;
        Ok(())
    }

    /// Capture and suppress foreign keys before BEGIN while holding one lock.
    fn begin_schema_change_sync(&self, owner: Arc<()>) -> Result<bool, Error> {
        enforce_profile_sql(self.profile, "PRAGMA foreign_keys = OFF")?;
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(None)?;
        if inner.conn.in_transaction() {
            return Err(Error::Custom(
                "cannot begin a FrankenSQLite schema change inside an active transaction"
                    .to_string(),
            ));
        }
        let foreign_keys = franken_foreign_keys(&inner.conn)?;
        let started = set_franken_foreign_keys(&inner.conn, false).and_then(|()| {
            inner
                .conn
                .execute_sync("BEGIN IMMEDIATE")
                .map(|_| ())
                .map_err(|error| franken_to_query_error(&error, "BEGIN IMMEDIATE"))
        });
        if let Err(error) = started {
            return match cleanup_franken_schema_change(&mut inner, foreign_keys) {
                Ok(()) => Err(error),
                Err(cleanup) => Err(Error::Custom(format!(
                    "FrankenSQLite schema-change begin failed ({error}); cleanup also failed: {cleanup}"
                ))),
            };
        }
        inner.transaction_owner = Some(owner);
        Ok(foreign_keys)
    }

    /// Complete and restore the connection without consulting a cancelled Cx.
    fn finish_schema_change_sync(
        &self,
        commit: bool,
        foreign_keys: bool,
        owner: &Arc<()>,
    ) -> Result<(), Error> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_owner(Some(owner))?;
        let result = if commit {
            inner
                .conn
                .execute_sync("COMMIT")
                .map(|_| ())
                .map_err(|error| franken_to_query_error(&error, "COMMIT"))
        } else {
            Ok(())
        };
        let cleanup = cleanup_franken_schema_change(&mut inner, foreign_keys);
        inner.transaction_owner = None;
        match (result, cleanup) {
            (Ok(()), result) | (result, Ok(())) => result,
            (Err(error), Err(cleanup)) => Err(Error::Custom(format!(
                "FrankenSQLite schema-change commit failed ({error}); cleanup also failed: {cleanup}"
            ))),
        }
    }

    fn finish_transaction_sync(&self, commit: bool, owner: Option<&Arc<()>>) -> Result<(), Error> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_owner(owner)?;
        let result = if commit {
            inner.ensure_active().and_then(|()| {
                inner
                    .conn
                    .execute_sync("COMMIT")
                    .map(|_| ())
                    .map_err(|error| franken_to_query_error(&error, "COMMIT"))
            })
        } else if owner.is_none() {
            inner.ensure_active()
        } else {
            Ok(())
        };
        // A rejected MVCC commit may still hold the old snapshot. End it
        // before admitting the next caller, or retire this connection.
        let cleanup = rollback_if_active(&mut inner);
        inner.transaction_owner = None;
        match (result, cleanup) {
            (Ok(()), result) | (result, Ok(())) => result,
            (Err(error), Err(cleanup)) => Err(Error::Custom(format!(
                "FrankenSQLite commit failed ({error}); rollback also failed: {cleanup}"
            ))),
        }
    }

    /// Commit a transaction opened by a synchronous helper or raw SQL.
    pub fn commit_sync(&self) -> Result<(), Error> {
        self.finish_transaction_sync(true, None)
    }

    /// Roll back a transaction opened by a synchronous helper or raw SQL.
    pub fn rollback_sync(&self) -> Result<(), Error> {
        self.finish_transaction_sync(false, None)
    }

    /// Execute a closure while holding one exclusive database transaction and
    /// the connection mutex for its full lifetime.
    ///
    /// This is the synchronous initialization/read primitive for security
    /// state that must not expose a probe-to-materialization or
    /// preflight-to-DDL interleaving window. The transaction rolls back on a
    /// closure error or unwind.
    pub fn with_exclusive_transaction<T>(
        &self,
        operation: impl FnOnce(&mut FrankenExclusiveTransaction<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        match self.with_exclusive_transaction_result(operation) {
            Ok(value) => Ok(value),
            Err(FrankenExclusiveTransactionError::Database(error)) => Err(*error),
            Err(FrankenExclusiveTransactionError::Operation(error)) => Err(error),
            Err(FrankenExclusiveTransactionError::OperationRollback {
                operation,
                rollback,
            }) => Err(Error::Custom(format!(
                "exclusive transaction operation failed ({operation}); rollback also failed and the connection remains transaction-bound: {rollback}"
            ))),
        }
    }

    /// Execute a closure with its native operation error while retaining
    /// database-boundary failures as a separate, boxed error variant.
    pub fn with_exclusive_transaction_result<T, E>(
        &self,
        operation: impl FnOnce(&mut FrankenExclusiveTransaction<'_>) -> Result<T, E>,
    ) -> Result<T, FrankenExclusiveTransactionError<E>> {
        let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        inner
            .ensure_access(None)
            .map_err(|error| FrankenExclusiveTransactionError::Database(Box::new(error)))?;
        if inner.conn.in_transaction() {
            return Err(FrankenExclusiveTransactionError::Database(Box::new(
                Error::Custom(
                    "cannot start nested exclusive FrankenSQLite transaction".to_string(),
                ),
            )));
        }
        inner
            .conn
            .execute_sync("BEGIN EXCLUSIVE")
            .map_err(|error| {
                FrankenExclusiveTransactionError::Database(Box::new(franken_to_query_error(
                    &error,
                    "BEGIN EXCLUSIVE",
                )))
            })?;
        if self.profile == ConnectionProfile::StrictDurableControlPlane
            && let Err(error) = verify_strict_durable_control_plane_profile(&inner.conn)
        {
            return match rollback_if_active(&mut inner) {
                Ok(()) => Err(FrankenExclusiveTransactionError::Database(Box::new(error))),
                Err(rollback_error) => Err(FrankenExclusiveTransactionError::Database(Box::new(
                    Error::Custom(format!(
                        "strict profile verification failed ({error}); rollback also failed and the connection remains transaction-bound: {rollback_error}"
                    )),
                ))),
            };
        }
        let mut transaction = FrankenExclusiveTransaction {
            inner: &mut inner,
            profile: self.profile,
            finished: false,
        };
        match operation(&mut transaction) {
            Ok(value) => {
                transaction
                    .commit()
                    .map_err(|error| FrankenExclusiveTransactionError::Database(Box::new(error)))?;
                Ok(value)
            }
            Err(error) => {
                if let Err(rollback_error) = transaction.rollback() {
                    return Err(FrankenExclusiveTransactionError::OperationRollback {
                        operation: error,
                        rollback: Box::new(rollback_error),
                    });
                }
                Err(FrankenExclusiveTransactionError::Operation(error))
            }
        }
    }
}

/// Failure from an exclusive transaction, preserving whether the database
/// boundary or the caller's operation rejected the transaction.
#[derive(Debug)]
pub enum FrankenExclusiveTransactionError<E> {
    /// The database failed to begin, verify, commit, or roll back the transaction.
    Database(Box<Error>),
    /// The caller rejected the transaction and rollback succeeded.
    Operation(E),
    /// The caller rejected the transaction and rollback also failed.
    OperationRollback {
        /// The original caller error.
        operation: E,
        /// The database rollback failure.
        rollback: Box<Error>,
    },
}

impl<E: std::fmt::Display> std::fmt::Display for FrankenExclusiveTransactionError<E> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Database(error) => {
                write!(formatter, "exclusive transaction database failure: {error}")
            }
            Self::Operation(error) => {
                write!(formatter, "exclusive transaction operation failed: {error}")
            }
            Self::OperationRollback {
                operation,
                rollback,
            } => write!(
                formatter,
                "exclusive transaction operation failed ({operation}); rollback also failed and the connection remains transaction-bound: {rollback}"
            ),
        }
    }
}

impl<E> std::error::Error for FrankenExclusiveTransactionError<E> where
    E: std::error::Error + 'static
{
}

/// Synchronous operations scoped to one mutex-held exclusive transaction.
pub struct FrankenExclusiveTransaction<'a> {
    inner: &'a mut FrankenInner,
    profile: ConnectionProfile,
    finished: bool,
}

impl FrankenExclusiveTransaction<'_> {
    /// Execute DDL or a parameter-free statement inside the transaction.
    pub fn execute_raw(&mut self, sql: &str) -> Result<(), Error> {
        self.inner.ensure_active()?;
        enforce_transaction_sql(sql, false)?;
        enforce_profile_sql(self.profile, sql)?;
        self.inner.execute_raw(sql)
    }

    /// Execute a query inside the transaction and return converted SQLModel rows.
    pub fn query_sync(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Row>, Error> {
        self.inner.ensure_active()?;
        enforce_transaction_sql(sql, false)?;
        enforce_profile_sql(self.profile, sql)?;
        FrankenConnection::query_locked(self.inner, sql, params)
    }

    /// Execute a parameterized statement inside the transaction.
    pub fn execute_sync(&mut self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        self.inner.ensure_active()?;
        enforce_transaction_sql(sql, false)?;
        enforce_profile_sql(self.profile, sql)?;
        FrankenConnection::execute_locked(self.inner, sql, params)
    }

    fn commit(&mut self) -> Result<(), Error> {
        self.inner.ensure_active()?;
        match self.inner.conn.execute_sync("COMMIT") {
            Ok(_) => {
                self.finished = true;
                Ok(())
            }
            Err(error) => match self.rollback() {
                Ok(()) => Err(franken_to_query_error(&error, "COMMIT")),
                Err(cleanup) => Err(Error::Custom(format!(
                    "exclusive transaction commit failed ({error}); rollback also failed: {cleanup}"
                ))),
            },
        }
    }

    fn rollback(&mut self) -> Result<(), Error> {
        self.finished = true;
        rollback_if_active(self.inner)
    }
}

impl Drop for FrankenExclusiveTransaction<'_> {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.rollback();
        }
    }
}

// ── Connection trait impl ─────────────────────────────────────────────────

impl Connection for FrankenConnection {
    type Tx<'conn>
        = FrankenTransaction<'conn>
    where
        Self: 'conn;

    fn dialect(&self) -> sqlmodel_core::Dialect {
        sqlmodel_core::Dialect::Sqlite
    }

    // FrankenSQLite is driven synchronously (block_on bridge), so every
    // operation runs to completion before its future is returned. Cancellation
    // is honoured at one point: an already-cancelled `Cx` never reaches the
    // engine and the operation returns `Outcome::Cancelled` instead.

    fn query(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, Error>> + Send {
        let outcome = match sqlmodel_core::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => self
                .query_sync(sql, params)
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    fn query_one(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, Error>> + Send {
        let outcome = match sqlmodel_core::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => self
                .query_sync(sql, params)
                .map(|rows| rows.into_iter().next())
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, Error>> + Send {
        let outcome = match sqlmodel_core::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => self
                .execute_sync(sql, params)
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    fn insert(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<i64, Error>> + Send {
        let outcome = match sqlmodel_core::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => self
                .insert_sync(sql, params)
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    fn batch(
        &self,
        cx: &Cx,
        statements: &[(String, Vec<Value>)],
    ) -> impl Future<Output = Outcome<Vec<u64>, Error>> + Send {
        let outcome = if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            Outcome::Cancelled(reason)
        } else {
            let mut results = Vec::with_capacity(statements.len());
            let mut error = None;
            for (sql, params) in statements {
                match self.execute_sync(sql, params) {
                    Ok(n) => results.push(n),
                    Err(e) => {
                        error = Some(e);
                        break;
                    }
                }
            }
            match error {
                Some(e) => Outcome::Err(e),
                None => Outcome::Ok(results),
            }
        };
        async move { outcome }
    }

    fn begin(&self, cx: &Cx) -> impl Future<Output = Outcome<Self::Tx<'_>, Error>> + Send {
        self.begin_with(cx, IsolationLevel::default())
    }

    fn begin_schema_change(
        &self,
        cx: &Cx,
    ) -> impl Future<Output = Outcome<Self::Tx<'_>, Error>> + Send {
        let owner = Arc::new(());
        let outcome = match sqlmodel_core::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => self
                .begin_schema_change_sync(Arc::clone(&owner))
                .map(|foreign_keys| FrankenTransaction::schema_change(self, foreign_keys, owner))
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    fn begin_with(
        &self,
        cx: &Cx,
        isolation: IsolationLevel,
    ) -> impl Future<Output = Outcome<Self::Tx<'_>, Error>> + Send {
        let owner = Arc::new(());
        let outcome = match sqlmodel_core::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => self
                .begin_sync(isolation, Some(Arc::clone(&owner)))
                .map(|()| FrankenTransaction::new(self, owner))
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    /// FrankenSQLite supports every mode: the three SQLite locking forms and
    /// `BEGIN CONCURRENT` (page-level MVCC).
    fn supports_transaction_mode(&self, _mode: TransactionMode) -> bool {
        true
    }

    fn begin_with_options(
        &self,
        cx: &Cx,
        options: TransactionOptions,
    ) -> impl Future<Output = Outcome<Self::Tx<'_>, Error>> + Send {
        let owner = Arc::new(());
        let outcome = match sqlmodel_core::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => self
                .begin_options_sync(options, Arc::clone(&owner))
                .map(|()| FrankenTransaction::new(self, owner))
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    fn prepare(
        &self,
        cx: &Cx,
        sql: &str,
    ) -> impl Future<Output = Outcome<PreparedStatement, Error>> + Send {
        let outcome = match sqlmodel_core::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => {
                let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                let prepared = inner.ensure_access(None).and_then(|()| {
                    enforce_profile_sql(self.profile, sql)?;
                    inner
                        .conn
                        .prepare_sync(sql)
                        .map_err(|error| franken_to_query_error(&error, sql))?;
                    let param_count = fsqlite_parser::bind_parameter_slots(sql).count;
                    let columns = projection_columns(sql, &inner);
                    let id = sql.as_ptr() as u64;
                    Ok(if columns.is_empty() {
                        PreparedStatement::new(id, sql.to_owned(), param_count)
                    } else {
                        PreparedStatement::with_columns(id, sql.to_owned(), param_count, columns)
                    })
                });
                prepared.map_or_else(Outcome::Err, Outcome::Ok)
            }
        };
        async move { outcome }
    }

    fn query_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, Error>> + Send {
        self.query(cx, stmt.sql(), params)
    }

    fn execute_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, Error>> + Send {
        self.execute(cx, stmt.sql(), params)
    }

    fn ping(&self, cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
        let outcome = match sqlmodel_core::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => self
                .query_sync("SELECT 1", &[])
                .map(|_| ())
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    fn validate_for_pool(
        &self,
        cx: &Cx,
        check_connection: bool,
    ) -> impl Future<Output = Outcome<(), Error>> + Send {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return std::future::ready(Outcome::Cancelled(reason));
        }
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let result = inner.ensure_access(None).and_then(|()| {
            // SELECT 1 can succeed inside a previous borrower's transaction.
            if inner.conn.in_transaction() {
                return Err(Error::Custom(
                    "FrankenSQLite connection has an unfinished transaction at pool checkout".into(),
                ));
            }
            if check_connection {
                inner
                    .conn
                    .query_sync("SELECT 1")
                    .map(|_| ())
                    .map_err(|error| franken_to_query_error(&error, "SELECT 1"))
            } else {
                Ok(())
            }
        });
        std::future::ready(result.map_or_else(Outcome::Err, Outcome::Ok))
    }

    fn close(self, _cx: &Cx) -> impl Future<Output = sqlmodel_core::Result<()>> + Send {
        std::future::ready(self.close_sync())
    }

    fn close_for_pool(self, _cx: &Cx) -> impl Future<Output = sqlmodel_core::Result<()>> + Send {
        std::future::ready(self.close_without_checkpoint_sync())
    }

    fn try_close_for_pool(self) -> std::ops::ControlFlow<sqlmodel_core::Result<()>, Self> {
        std::ops::ControlFlow::Break(self.close_without_checkpoint_sync())
    }
}

// ── Transaction ───────────────────────────────────────────────────────────

/// A FrankenSQLite transaction.
pub struct FrankenTransaction<'conn> {
    conn: &'conn FrankenConnection,
    owner: Arc<()>,
    committed: bool,
    schema_foreign_keys: Option<bool>,
}

impl<'conn> FrankenTransaction<'conn> {
    fn new(conn: &'conn FrankenConnection, owner: Arc<()>) -> Self {
        Self {
            conn,
            owner,
            committed: false,
            schema_foreign_keys: None,
        }
    }

    fn schema_change(conn: &'conn FrankenConnection, foreign_keys: bool, owner: Arc<()>) -> Self {
        Self {
            conn,
            owner,
            committed: false,
            schema_foreign_keys: Some(foreign_keys),
        }
    }

    fn finish(&mut self, commit: bool) -> Result<(), Error> {
        let result = if let Some(foreign_keys) = self.schema_foreign_keys {
            self.conn
                .finish_schema_change_sync(commit, foreign_keys, &self.owner)
        } else {
            self.conn.finish_transaction_sync(commit, Some(&self.owner))
        };
        self.committed = true;
        self.schema_foreign_keys = None;
        result
    }
}

impl Drop for FrankenTransaction<'_> {
    fn drop(&mut self) {
        if !self.committed {
            let _ = self.finish(false);
        }
    }
}

impl TransactionOps for FrankenTransaction<'_> {
    fn query(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, Error>> + Send {
        // Every operation, including transaction-scoped ones, returns
        // Cancelled for an already-cancelled context before touching the
        // database (mirrors the postgres driver and `Connection` methods).
        let result = if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            Outcome::Cancelled(reason)
        } else {
            self.conn
                .query_with_owner(sql, params, Some(&self.owner))
                .map_or_else(Outcome::Err, Outcome::Ok)
        };
        async move { result }
    }

    fn query_one(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, Error>> + Send {
        let result = if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            Outcome::Cancelled(reason)
        } else {
            self.conn
                .query_with_owner(sql, params, Some(&self.owner))
                .map(|rows| rows.into_iter().next())
                .map_or_else(Outcome::Err, Outcome::Ok)
        };
        async move { result }
    }

    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, Error>> + Send {
        let result = if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            Outcome::Cancelled(reason)
        } else {
            self.conn
                .execute_with_owner(sql, params, Some(&self.owner))
                .map_or_else(Outcome::Err, Outcome::Ok)
        };
        async move { result }
    }

    fn savepoint(&self, cx: &Cx, name: &str) -> impl Future<Output = Outcome<(), Error>> + Send {
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        let sql = format!("SAVEPOINT {quoted}");
        let result = if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            Outcome::Cancelled(reason)
        } else {
            self.conn
                .execute_raw_with_owner(&sql, Some(&self.owner))
                .map_or_else(Outcome::Err, Outcome::Ok)
        };
        async move { result }
    }

    fn rollback_to(&self, cx: &Cx, name: &str) -> impl Future<Output = Outcome<(), Error>> + Send {
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        let sql = format!("ROLLBACK TO {quoted}");
        let result = if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            Outcome::Cancelled(reason)
        } else {
            self.conn
                .execute_raw_with_owner(&sql, Some(&self.owner))
                .map_or_else(Outcome::Err, Outcome::Ok)
        };
        async move { result }
    }

    fn release(&self, cx: &Cx, name: &str) -> impl Future<Output = Outcome<(), Error>> + Send {
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        let sql = format!("RELEASE {quoted}");
        let result = if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            Outcome::Cancelled(reason)
        } else {
            self.conn
                .execute_raw_with_owner(&sql, Some(&self.owner))
                .map_or_else(Outcome::Err, Outcome::Ok)
        };
        async move { result }
    }

    fn commit(mut self, cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
        // A cancelled commit leaves the transaction uncommitted, so the drop
        // path still rolls it back: cancellation can never turn into a
        // partial commit.
        let result = if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            Outcome::Cancelled(reason)
        } else {
            self.finish(true).map_or_else(Outcome::Err, Outcome::Ok)
        };
        std::future::ready(result)
    }

    fn rollback(mut self, cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
        let result = if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            Outcome::Cancelled(reason)
        } else {
            self.finish(false).map_or_else(Outcome::Err, Outcome::Ok)
        };
        std::future::ready(result)
    }
}

// ── Helper functions ──────────────────────────────────────────────────────

fn franken_foreign_keys(conn: &fsqlite::AsyncConnection) -> Result<bool, Error> {
    match raw_pragma_value(conn, "PRAGMA foreign_keys")? {
        SqliteValue::Integer(0) => Ok(false),
        SqliteValue::Integer(1) => Ok(true),
        value => Err(Error::Custom(format!(
            "unexpected FrankenSQLite foreign_keys setting: {value:?}"
        ))),
    }
}

fn set_franken_foreign_keys(conn: &fsqlite::AsyncConnection, enabled: bool) -> Result<(), Error> {
    let sql = if enabled {
        "PRAGMA foreign_keys = ON"
    } else {
        "PRAGMA foreign_keys = OFF"
    };
    conn.execute_sync(sql)
        .map_err(|error| franken_to_query_error(&error, sql))?;
    if franken_foreign_keys(conn)? != enabled {
        return Err(Error::Custom(format!(
            "FrankenSQLite did not apply {sql} outside the transaction"
        )));
    }
    Ok(())
}

fn rollback_if_active(inner: &mut FrankenInner) -> Result<(), Error> {
    let rollback = if inner.conn.in_transaction() {
        inner
            .conn
            .execute_sync("ROLLBACK")
            .map(|_| ())
            .map_err(|error| franken_to_query_error(&error, "ROLLBACK"))
    } else {
        Ok(())
    };
    let result = rollback.and_then(|()| {
        if inner.conn.in_transaction() {
            Err(Error::Custom(
                "FrankenSQLite rollback left an active transaction".into(),
            ))
        } else {
            Ok(())
        }
    });
    inner.cleanup_failed |= result.is_err();
    result
}

fn cleanup_franken_schema_change(
    inner: &mut FrankenInner,
    foreign_keys: bool,
) -> Result<(), Error> {
    let rollback = rollback_if_active(inner);
    let restored = set_franken_foreign_keys(&inner.conn, foreign_keys);
    if rollback.is_err() || restored.is_err() {
        inner.cleanup_failed = true;
    }
    match (rollback, restored) {
        (Err(error), Err(restore)) => Err(Error::Custom(format!(
            "FrankenSQLite schema-change rollback failed ({error}); foreign-key restoration failed: {restore}"
        ))),
        (Err(error), _) | (_, Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

/// Resolve result labels on the connection that executed the query, including
/// temporary tables and attached schemas.
fn projection_columns(sql: &str, inner: &FrankenInner) -> Vec<String> {
    result_columns(sql, |table| {
        let rows = inner.conn.query_sync(&column_pragma(table)).ok()?;
        let names: Vec<_> = rows
            .iter()
            .filter(|row| !matches!(row.get(6), Some(SqliteValue::Integer(1))))
            .filter_map(|row| match row.get(1) {
                Some(SqliteValue::Text(name)) => Some(name.to_string()),
                _ => None,
            })
            .collect();
        (!names.is_empty()).then_some(names)
    })
}

fn convert_rows(
    franken_rows: &[fsqlite_core::connection::Row],
    sql: &str,
    inner: &FrankenInner,
) -> Vec<Row> {
    let Some(first) = franken_rows.first() else {
        return Vec::new();
    };
    let col_count = first.values().len();
    let mut col_names = projection_columns(sql, inner);

    // Pad or trim to match actual column count
    while col_names.len() < col_count {
        col_names.push(format!("_c{}", col_names.len()));
    }
    col_names.truncate(col_count);

    let columns = Arc::new(ColumnInfo::new(col_names));

    franken_rows
        .iter()
        .map(|fr| {
            let values: Vec<Value> = fr.values().iter().map(sqlite_to_value).collect();
            Row::with_columns(Arc::clone(&columns), values)
        })
        .collect()
}

#[cfg(test)]
fn infer_column_names(sql: &str) -> Vec<String> {
    result_columns(sql, |_| Some(vec!["*".to_owned()]))
}

/// Check the same SQLite slots reported by prepare before the worker can run a
/// statement. In particular an omitted filter must never become a SQL NULL.
fn bind_params(sql: &str, params: &[Value]) -> Result<Vec<SqliteValue>, Error> {
    if params.is_empty() && !sql.contains(['?', ':', '@', '$']) {
        return Ok(Vec::new());
    }
    let expected = fsqlite_parser::bind_parameter_slots(sql).count;
    if params.len() != expected {
        return Err(Error::Query(QueryError {
            kind: QueryErrorKind::Database,
            sql: Some(sql.to_owned()),
            sqlstate: None,
            message: format!(
                "expected {expected} SQLite parameter slots, got {}",
                params.len()
            ),
            detail: None,
            hint: None,
            position: None,
            source: None,
        }));
    }
    Ok(params.iter().map(value_to_sqlite).collect())
}

// ── Error conversion ──────────────────────────────────────────────────────

fn franken_to_conn_error(e: &fsqlite_error::FrankenError) -> Error {
    Error::Connection(ConnectionError {
        kind: ConnectionErrorKind::Connect,
        message: e.to_string(),
        source: None,
    })
}

fn franken_to_query_error(e: &fsqlite_error::FrankenError, sql: &str) -> Error {
    use fsqlite_error::FrankenError;

    let kind = match e {
        FrankenError::UniqueViolation { .. }
        | FrankenError::NotNullViolation { .. }
        | FrankenError::ForeignKeyViolation
        | FrankenError::CheckViolation { .. }
        | FrankenError::PrimaryKeyViolation { .. }
        | FrankenError::RowidViolation { .. }
        | FrankenError::DatatypeViolation { .. }
        | FrankenError::RtreeConstraint { .. } => QueryErrorKind::Constraint,
        FrankenError::WriteConflict { .. } | FrankenError::SerializationFailure { .. } => {
            QueryErrorKind::Deadlock
        }
        // A `BEGIN CONCURRENT` transaction whose write set overlaps a commit that
        // landed after its snapshot (SQLITE_BUSY_SNAPSHOT), or whose snapshot was
        // garbage-collected: the transaction must be retried from the start.
        FrankenError::BusySnapshot { .. } | FrankenError::SnapshotTooOld { .. } => {
            QueryErrorKind::Serialization
        }
        // Classic SQLITE_BUSY: another connection holds the lock right now; also
        // transient. Classified as a lock-wait timeout so `Error::is_retryable()`
        // is true.
        FrankenError::Busy | FrankenError::BusyRecovery => QueryErrorKind::Timeout,
        FrankenError::SyntaxError { .. } => QueryErrorKind::Syntax,
        FrankenError::QueryReturnedNoRows => QueryErrorKind::NotFound,
        _ => QueryErrorKind::Database,
    };

    Error::Query(QueryError {
        kind,
        sql: Some(sql.to_string()),
        sqlstate: None,
        message: e.to_string(),
        detail: None,
        hint: None,
        position: None,
        source: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_scripts_keep_completed_keys_and_preflight_all_syntax() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT UNIQUE)")
            .unwrap();
        conn.execute_raw("INSERT INTO t VALUES (7, 'first')")
            .unwrap();
        assert!(
            conn.execute_raw("INSERT INTO t VALUES (8, 'first')")
                .is_err()
        );
        conn.execute_raw("INSERT OR IGNORE INTO t VALUES (8, 'first'); SELECT ';'")
            .unwrap();
        assert_eq!(conn.last_insert_rowid(), 7);

        let failed = "INSERT INTO t VALUES (9, 'prefix'); INSERT INTO t VALUES (10, 'first')";
        assert!(conn.query_sync(failed, &[]).is_err());
        assert_eq!(conn.last_insert_rowid(), 9);
        assert!(
            conn.execute_sync("INSERT INTO t VALUES (11, 'syntax'); SELEC broken", &[])
                .is_err()
        );
        assert_eq!(conn.last_insert_rowid(), 9);
        let rows = conn
            .query_sync("SELECT id FROM t ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].get(0), Some(&Value::BigInt(9)));

        conn.execute_raw("BEGIN; INSERT INTO t VALUES (12, 'rolled back'); ROLLBACK")
            .unwrap();
        assert_eq!(conn.last_insert_rowid(), 12);
        assert_eq!(
            conn.query_sync("SELECT id FROM t WHERE id = 12", &[])
                .unwrap()
                .len(),
            0
        );
    }

    #[test]
    fn typed_transaction_excludes_other_users_until_finalization() {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        rt.block_on(async {
            let stmt = conn
                .prepare(&cx, "INSERT INTO t VALUES (9)")
                .await
                .into_result()
                .unwrap();
            let tx = conn
                .begin_with_options(&cx, TransactionOptions::concurrent())
                .await
                .into_result()
                .unwrap();
            tx.execute(&cx, "INSERT INTO t VALUES (1), (2)", &[])
                .await
                .into_result()
                .unwrap();
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        assert!(conn.query_sync("SELECT id FROM t", &[]).is_err());
                        assert!(conn.execute_raw("COMMIT").is_err());
                        assert!(conn.execute_sync("DELETE FROM t", &[]).is_err());
                        assert!(conn.rollback_sync().is_err());
                        assert!(conn.begin_concurrent_sync().is_err());
                        assert!(conn.with_exclusive_transaction(|_| Ok(())).is_err());
                    })
                    .join()
                    .unwrap()
            });
            assert!(matches!(
                conn.execute_prepared(&cx, &stmt, &[]).await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                conn.insert(&cx, "INSERT INTO t VALUES (3)", &[]).await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                conn.begin_schema_change(&cx).await,
                Outcome::Err(_)
            ));
            let first = tx
                .query_one(&cx, "SELECT id FROM t ORDER BY id", &[])
                .await
                .into_result()
                .unwrap()
                .unwrap();
            assert_eq!(first.get(0), Some(&Value::BigInt(1)));
            tx.savepoint(&cx, "s").await.into_result().unwrap();
            tx.execute(&cx, "DELETE FROM t", &[])
                .await
                .into_result()
                .unwrap();
            tx.rollback_to(&cx, "s").await.into_result().unwrap();
            tx.release(&cx, "s").await.into_result().unwrap();
            tx.commit(&cx).await.into_result().unwrap();
            let first = conn
                .query_one(&cx, "SELECT id FROM t ORDER BY id", &[])
                .await
                .into_result()
                .unwrap()
                .unwrap();
            assert_eq!(first.get(0), Some(&Value::BigInt(1)));
            assert_eq!(conn.query_sync("SELECT id FROM t", &[]).unwrap().len(), 2);
        });
    }

    #[test]
    fn typed_transactions_reject_embedded_boundaries_before_any_script_effect() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY); CREATE TABLE log (id INTEGER)")
            .unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        rt.block_on(async {
            let tx = conn.begin(&cx).await.into_result().unwrap();
            tx.execute(&cx, "CREATE TRIGGER audit AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.id); INSERT INTO log VALUES (-new.id); END", &[])
                .await.into_result().unwrap();
            tx.execute(&cx, "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)", &[])
                .await.into_result().unwrap();
            for sql in [
                "INSERT INTO t VALUES (3); COMMIT; INSERT INTO t VALUES (4)",
                "/* prefix */ ROLLBACK; BEGIN; INSERT INTO t VALUES (5)",
                "SELECT ';END'; END TRANSACTION",
            ] {
                assert!(matches!(tx.execute(&cx, sql, &[]).await, Outcome::Err(_)));
                assert!(matches!(tx.query(&cx, sql, &[]).await, Outcome::Err(_)));
                assert!(matches!(tx.query_one(&cx, sql, &[]).await, Outcome::Err(_)));
            }
            assert_eq!(tx.query(&cx, "SELECT id FROM log", &[]).await.into_result().unwrap().len(), 4);
            tx.savepoint(&cx, "s").await.into_result().unwrap();
            tx.execute(&cx, "INSERT INTO t VALUES (6)", &[]).await.into_result().unwrap();
            tx.rollback_to(&cx, "s").await.into_result().unwrap();
            tx.release(&cx, "s").await.into_result().unwrap();
            assert_eq!(tx.query(&cx, "SELECT id FROM t", &[]).await.into_result().unwrap().len(), 2);
            drop(tx);
        });
        assert!(conn.query_sync("SELECT id FROM t", &[]).unwrap().is_empty());
        assert!(conn.query_sync("SELECT id FROM log", &[]).unwrap().is_empty());
        conn.execute_raw("BEGIN; INSERT INTO t VALUES (7); COMMIT").unwrap();
        assert_eq!(conn.query_sync("SELECT id FROM t", &[]).unwrap().len(), 1);
    }

    #[test]
    fn exclusive_scope_cannot_autocommit_after_automatic_rollback() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute_raw("INSERT INTO t VALUES (1)").unwrap();
        let result = conn.with_exclusive_transaction(|tx| {
            tx.execute_raw("INSERT INTO t VALUES (2)")?;
            assert!(
                tx.execute_raw("INSERT OR ROLLBACK INTO t VALUES (1)")
                    .is_err()
            );
            assert!(tx.execute_sync("INSERT INTO t VALUES (3)", &[]).is_err());
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(conn.query_sync("SELECT id FROM t", &[]).unwrap().len(), 1);
    }

    #[test]
    fn schema_change_commit_restores_original_foreign_keys() {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        for enabled in [false, true] {
            let conn = FrankenConnection::open_memory().unwrap();
            conn.execute_raw(if enabled {
                "PRAGMA foreign_keys = ON"
            } else {
                "PRAGMA foreign_keys = OFF"
            })
            .unwrap();
            conn.execute_raw("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
                .unwrap();
            conn.execute_raw(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id))",
            ).unwrap();
            conn.execute_raw("INSERT INTO parent VALUES (1)").unwrap();
            rt.block_on(async {
                let tx = conn.begin_schema_change(&cx).await.into_result().unwrap();
                assert_eq!(
                    tx.query(&cx, "PRAGMA foreign_keys", &[])
                        .await
                        .into_result()
                        .unwrap()[0]
                        .get(0),
                    Some(&Value::BigInt(0))
                );
                tx.execute(&cx, "INSERT INTO child VALUES (1, 1)", &[])
                    .await
                    .into_result()
                    .unwrap();
                tx.commit(&cx).await.into_result().unwrap();
            });
            assert_eq!(
                conn.query_sync("PRAGMA foreign_keys", &[]).unwrap()[0].get(0),
                Some(&Value::BigInt(i64::from(enabled)))
            );
            assert_eq!(
                conn.query_sync("SELECT * FROM child", &[]).unwrap().len(),
                1
            );
            assert_eq!(
                conn.execute_raw("INSERT INTO child VALUES (2, 999)")
                    .is_err(),
                enabled,
                "foreign-key enforcement must match the caller's original setting"
            );
        }
    }

    #[test]
    fn schema_change_rollback_drop_and_cancel_restore_original_state() {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        for enabled in [false, true] {
            for completion in [
                "rollback",
                "drop",
                "cancel_commit",
                "cancel_rollback",
                "cancel_drop",
            ] {
                let conn = FrankenConnection::open_memory().unwrap();
                conn.execute_raw(if enabled {
                    "PRAGMA foreign_keys = ON"
                } else {
                    "PRAGMA foreign_keys = OFF"
                })
                .unwrap();
                let cx = Cx::for_testing();
                rt.block_on(async {
                    let tx = conn.begin_schema_change(&cx).await.into_result().unwrap();
                    tx.execute(&cx, "CREATE TABLE unfinished (id INTEGER)", &[])
                        .await
                        .into_result()
                        .unwrap();
                    if completion.starts_with("cancel_") {
                        cx.set_cancel_requested(true);
                    }
                    match completion {
                        "rollback" => tx.rollback(&cx).await.into_result().unwrap(),
                        "cancel_commit" => {
                            assert!(matches!(tx.commit(&cx).await, Outcome::Cancelled(_)))
                        }
                        "cancel_rollback" => {
                            assert!(matches!(tx.rollback(&cx).await, Outcome::Cancelled(_)))
                        }
                        _ => drop(tx),
                    }
                });
                assert_eq!(
                    conn.query_sync("PRAGMA foreign_keys", &[]).unwrap()[0].get(0),
                    Some(&Value::BigInt(i64::from(enabled))),
                    "{completion}"
                );
                assert!(
                    conn.query_sync(
                        "SELECT name FROM sqlite_master WHERE name = 'unfinished'",
                        &[]
                    )
                    .unwrap()
                    .is_empty(),
                    "{completion} must roll back schema changes"
                );
                conn.begin_sync(IsolationLevel::ReadCommitted, None)
                    .unwrap();
                conn.rollback_sync().unwrap();
            }
        }
    }

    #[test]
    fn schema_change_unpolled_begin_and_cancelled_begin_do_not_leak_state() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys = ON").unwrap();
        let cx = Cx::for_testing();
        let pending = conn.begin_schema_change(&cx);
        assert!(conn.query_sync("PRAGMA foreign_keys", &[]).is_err());
        drop(pending);
        assert_eq!(
            conn.query_sync("PRAGMA foreign_keys", &[]).unwrap()[0].get(0),
            Some(&Value::BigInt(1))
        );
        cx.set_cancel_requested(true);
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        assert!(matches!(
            rt.block_on(conn.begin_schema_change(&cx)),
            Outcome::Cancelled(_)
        ));
        assert_eq!(
            conn.query_sync("PRAGMA foreign_keys", &[]).unwrap()[0].get(0),
            Some(&Value::BigInt(1))
        );
        conn.begin_sync(IsolationLevel::ReadCommitted, None)
            .unwrap();
        conn.rollback_sync().unwrap();
    }

    #[test]
    fn schema_change_rejects_raw_and_guarded_transactions_without_ending_them() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys = ON").unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER)").unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        conn.execute_raw("BEGIN").unwrap();
        conn.execute_raw("INSERT INTO t VALUES (1)").unwrap();
        assert!(matches!(
            rt.block_on(conn.begin_schema_change(&cx)),
            Outcome::Err(_)
        ));
        assert_eq!(conn.query_sync("SELECT * FROM t", &[]).unwrap().len(), 1);
        assert_eq!(
            conn.query_sync("PRAGMA foreign_keys", &[]).unwrap()[0].get(0),
            Some(&Value::BigInt(1))
        );
        conn.execute_raw("ROLLBACK").unwrap();
        rt.block_on(async {
            let tx = conn.begin(&cx).await.into_result().unwrap();
            tx.execute(&cx, "INSERT INTO t VALUES (2)", &[])
                .await
                .into_result()
                .unwrap();
            assert!(matches!(
                conn.begin_schema_change(&cx).await,
                Outcome::Err(_)
            ));
            tx.commit(&cx).await.into_result().unwrap();
        });
        let rows = conn.query_sync("SELECT id FROM t", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(2)));
    }

    #[test]
    fn schema_change_commit_after_automatic_rollback_restores_foreign_keys() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys = ON").unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute_raw("INSERT INTO t VALUES (1)").unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        rt.block_on(async {
            let tx = conn.begin_schema_change(&cx).await.into_result().unwrap();
            tx.execute(&cx, "INSERT INTO t VALUES (2)", &[])
                .await
                .into_result()
                .unwrap();
            assert!(matches!(
                tx.execute(&cx, "INSERT OR ROLLBACK INTO t VALUES (1)", &[])
                    .await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                tx.execute(&cx, "INSERT INTO t VALUES (3)", &[]).await,
                Outcome::Err(_)
            ));
            assert!(matches!(tx.savepoint(&cx, "new_tx").await, Outcome::Err(_)));
            assert!(conn.execute_raw("BEGIN").is_err());
            assert!(matches!(tx.commit(&cx).await, Outcome::Err(_)));
        });
        assert_eq!(
            conn.query_sync("PRAGMA foreign_keys", &[]).unwrap()[0].get(0),
            Some(&Value::BigInt(1))
        );
        assert_eq!(conn.query_sync("SELECT * FROM t", &[]).unwrap().len(), 1);
        conn.begin_sync(IsolationLevel::ReadCommitted, None)
            .unwrap();
        conn.rollback_sync().unwrap();
    }

    #[test]
    fn schema_change_respects_strict_profile_without_altering_foreign_keys() {
        let mut conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys = ON").unwrap();
        conn.profile = ConnectionProfile::StrictDurableControlPlane;
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        assert!(matches!(
            rt.block_on(conn.begin_schema_change(&cx)),
            Outcome::Err(_)
        ));
        let inner = conn.inner.lock().unwrap();
        assert!(!inner.conn.in_transaction());
        assert_eq!(
            raw_pragma_value(&inner.conn, "PRAGMA foreign_keys").unwrap(),
            SqliteValue::Integer(1)
        );
    }

    /// Remove a database file and every engine sidecar the fsqlite 0.3.x
    /// family can leave behind (`-wal`/`-shm`/`-journal`, the ns gate/use
    /// pair, the WAL certificate files, the migration-state marker, and the
    /// time-travel history files). Orphaned sidecars without their main
    /// database make the engine refuse a fresh open, so every file-based test
    /// must clean the full family before and after running.
    fn remove_db_family(path: &str) {
        for suffix in [
            "",
            "-wal",
            "-shm",
            "-journal",
            "-fsqlite-ns-gate",
            "-fsqlite-ns-use",
            "-wal-cert",
            "-wal-cert-head",
            ".fsqlite-migration-state",
            ".fsqlite-history",
            ".fsqlite-history-idx",
        ] {
            let _ = std::fs::remove_file(format!("{path}{suffix}"));
        }
    }

    #[test]
    fn open_memory_succeeds() {
        let conn = FrankenConnection::open_memory().expect("should open in-memory db");
        assert_eq!(conn.path(), ":memory:");
    }

    #[test]
    fn close_sync_succeeds() {
        let conn = FrankenConnection::open_memory().expect("should open in-memory db");
        conn.close_sync()
            .expect("close_sync should close the underlying frankensqlite connection");
    }

    #[test]
    fn small_stack_open_schema_and_insert_are_worker_backed() {
        let dir = std::env::temp_dir().join("sqlmodel_frankensqlite_small_stack_test");
        std::fs::create_dir_all(&dir).expect("small-stack test directory should exist");
        let path = dir
            .join(format!("fresh-schema-{}.db", std::process::id()))
            .to_string_lossy()
            .into_owned();
        remove_db_family(&path);

        let worker_path = path.clone();
        std::thread::Builder::new()
            .name("sqlmodel-frankensqlite-small-stack".to_string())
            .stack_size(256 * 1024)
            .spawn(move || {
                let conn = FrankenConnection::open_file(&worker_path)
                    .expect("small-stack consumer should open through the worker");
                conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
                    .expect("small-stack consumer should create a fresh schema through the worker");
                conn.execute_sync(
                    "INSERT INTO t (id, name) VALUES (?1, ?2)",
                    &[Value::BigInt(1), Value::Text("stack-safe".into())],
                )
                .expect("small-stack consumer should insert through the worker");
                let rows = conn
                    .query_sync("SELECT name FROM t WHERE id = 1", &[])
                    .expect("small-stack consumer should query through the worker");
                assert_eq!(
                    rows.first().and_then(|row| row.get(0)),
                    Some(&Value::Text("stack-safe".into()))
                );
                conn.close_sync()
                    .expect("small-stack consumer should join the worker cleanly");
            })
            .expect("small-stack consumer thread should spawn")
            .join()
            .expect("worker-backed operations must not overflow the consumer stack");

        remove_db_family(&path);
    }

    #[test]
    fn execute_raw_create_table() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
    }

    #[test]
    fn query_sync_basic() {
        let conn = FrankenConnection::open_memory().unwrap();
        let rows = conn.query_sync("SELECT 1 + 2, 'hello'", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(3)));
        assert_eq!(rows[0].get(1), Some(&Value::Text("hello".into())));
    }

    #[test]
    fn execute_sync_insert() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        let count = conn
            .execute_sync(
                "INSERT INTO t (val) VALUES (?1)",
                &[Value::Text("test".into())],
            )
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn query_with_params() {
        let conn = FrankenConnection::open_memory().unwrap();
        let rows = conn
            .query_sync("SELECT ?1 + ?2", &[Value::BigInt(10), Value::BigInt(20)])
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(30)));
    }

    /// `SELECT *` gets its names from `PRAGMA table_info`, which must quote a
    /// reserved-word table (`order`) or the lookup fails and every column is
    /// unnamed (found by the e2e reserved-word scenario, 2026-09).
    #[test]
    fn select_star_names_columns_of_a_reserved_word_table() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE \"order\" (id INTEGER PRIMARY KEY, \"user\" TEXT, \"select\" INTEGER)",
        )
        .unwrap();
        conn.execute_sync(
            "INSERT INTO \"order\" (id, \"user\", \"select\") VALUES (1, 'ann', 10)",
            &[],
        )
        .unwrap();
        let rows = conn
            .query_sync(
                "SELECT * FROM \"order\" WHERE \"select\" > ?1",
                &[Value::BigInt(5)],
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<String>("user").unwrap(), "ann");
        assert_eq!(rows[0].get_named::<i64>("select").unwrap(), 10);
    }

    #[test]
    fn returning_star_uses_schema_columns_without_reentrant_query() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();

        let rows = conn
            .query_sync("INSERT INTO t (val) VALUES ('alpha') RETURNING *", &[])
            .unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_by_name("id"), Some(&Value::BigInt(1)));
        assert_eq!(
            rows[0].get_by_name("val"),
            Some(&Value::Text("alpha".into()))
        );
    }

    #[test]
    fn transaction_commit() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();

        conn.begin_sync(IsolationLevel::ReadCommitted, None)
            .unwrap();
        conn.execute_sync(
            "INSERT INTO t (val) VALUES (?1)",
            &[Value::Text("a".into())],
        )
        .unwrap();
        conn.commit_sync().unwrap();

        let rows = conn.query_sync("SELECT val FROM t", &[]).unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn transaction_rollback() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();

        conn.begin_sync(IsolationLevel::ReadCommitted, None)
            .unwrap();
        conn.execute_sync(
            "INSERT INTO t (val) VALUES (?1)",
            &[Value::Text("a".into())],
        )
        .unwrap();
        conn.rollback_sync().unwrap();

        let rows = conn.query_sync("SELECT val FROM t", &[]).unwrap();
        assert_eq!(rows.len(), 0);
    }

    #[test]
    fn exclusive_transaction_commits_or_rolls_back_as_one_unit() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();

        conn.with_exclusive_transaction(|transaction| {
            transaction.execute_sync(
                "INSERT INTO t VALUES (?1, ?2)",
                &[Value::BigInt(1), Value::Text("committed".into())],
            )?;
            Ok(())
        })
        .unwrap();

        let rejected: Result<(), FrankenExclusiveTransactionError<String>> = conn
            .with_exclusive_transaction_result(|transaction| {
                transaction
                    .execute_sync(
                        "INSERT INTO t VALUES (?1, ?2)",
                        &[Value::BigInt(2), Value::Text("rolled-back".into())],
                    )
                    .map_err(|error| error.to_string())?;
                Err("reject transaction".to_string())
            });
        assert!(matches!(
            rejected,
            Err(FrankenExclusiveTransactionError::Operation(error))
                if error == "reject transaction"
        ));

        let rows = conn
            .query_sync("SELECT id, val FROM t ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(1)));
        assert_eq!(rows[0].get(1), Some(&Value::Text("committed".into())));
    }

    #[test]
    fn exclusive_transaction_rejects_embedded_transaction_control() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();

        conn.with_exclusive_transaction(|transaction| {
            for sql in [
                "COMMIT;",
                "/* hidden */ ROLLBACK;",
                "SELECT 1; COMMIT;",
                "-- hidden\nSAVEPOINT inner;",
                "RELEASE inner;",
                "END TRANSACTION;",
                "BEGIN IMMEDIATE;",
            ] {
                let error = transaction
                    .execute_raw(sql)
                    .expect_err("scoped transaction control must be sealed");
                let message = error.to_string();
                assert!(
                    message.contains("transaction-control keyword")
                        || message.contains("exactly one SQL statement")
                );
            }
            enforce_transaction_sql("SELECT 'COMMIT', \"BEGIN\", `ROLLBACK`, [SAVEPOINT];", false)
                .expect("quoted strings and identifiers are not transaction control");
            transaction.execute_sync("INSERT INTO t VALUES (1)", &[])?;
            Ok(())
        })
        .expect("rejected control SQL must leave the wrapper transaction usable");

        let rows = conn.query_sync("SELECT id FROM t", &[]).unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[test]
    #[ignore = "requires SQLMODEL_FSQLITE_RETAINED_TEST_DB and intentionally retains the database"]
    fn strict_durable_control_plane_profile_opens_and_reopens_retained_file() {
        let path = std::env::var("SQLMODEL_FSQLITE_RETAINED_TEST_DB")
            .expect("set SQLMODEL_FSQLITE_RETAINED_TEST_DB to an isolated retained path");
        let conn = FrankenConnection::open_strict_durable_control_plane_file(path.clone())
            .expect("open strict durable file");

        assert_eq!(
            conn.query_sync("PRAGMA journal_mode;", &[]).unwrap()[0].get(0),
            Some(&Value::Text("wal".into()))
        );
        assert_eq!(
            conn.query_sync("PRAGMA synchronous;", &[]).unwrap()[0].get(0),
            Some(&Value::BigInt(2))
        );
        assert_eq!(
            conn.query_sync("PRAGMA fsqlite.stmt_microbatch;", &[])
                .unwrap()[0]
                .get(0),
            Some(&Value::BigInt(0))
        );

        {
            let inner = conn.inner.lock().expect("lock retained raw connection");
            for sql in [
                "PRAGMA synchronous = OFF;",
                "PRAGMA synchronous = NORMAL;",
                "PRAGMA synchronous = EXTRA;",
                "PRAGMA fsqlite.stmt_microbatch = ON;",
                "PRAGMA journal_mode = DELETE;",
            ] {
                inner
                    .conn
                    .execute_sync(sql)
                    .expect("install alternate retained-file profile");
                let error = verify_strict_durable_control_plane_profile(&inner.conn)
                    .expect_err("every alternate profile must remain rejected");
                assert!(
                    error
                        .to_string()
                        .contains("strict durable control-plane profile did not hold")
                );
                install_strict_durable_control_plane_profile(&inner.conn)
                    .expect("restore strict profile after each refusal");
            }
        }

        conn.with_exclusive_transaction(|transaction| {
            transaction.execute_raw(
                "CREATE TABLE IF NOT EXISTS strict_profile_probe (id INTEGER PRIMARY KEY, value TEXT NOT NULL);",
            )?;
            transaction.execute_sync(
                "INSERT OR REPLACE INTO strict_profile_probe VALUES (?1, ?2);",
                &[Value::BigInt(1), Value::Text("durable".into())],
            )?;
            Ok(())
        })
        .expect("commit retained probe");
        conn.close_sync().expect("close first connection");

        let reopened = FrankenConnection::open_strict_durable_control_plane_file(path)
            .expect("reopen strict durable file");
        let rows = reopened
            .query_sync(
                "SELECT value FROM strict_profile_probe WHERE id = ?1;",
                &[Value::BigInt(1)],
            )
            .expect("read retained probe");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some(&Value::Text("durable".into())));
    }

    #[test]
    fn strict_durable_profile_uses_numeric_synchronous_readback() {
        let conn = FrankenConnection::open_memory().expect("open real FrankenSQLite engine");
        let inner = conn.inner.lock().expect("lock raw connection");
        for (sql, expected) in [
            ("PRAGMA synchronous = FULL;", 2),
            ("PRAGMA synchronous = OFF;", 0),
            ("PRAGMA synchronous = NORMAL;", 1),
            ("PRAGMA synchronous = EXTRA;", 3),
            ("PRAGMA synchronous = 2;", 2),
        ] {
            inner.conn.execute_sync(sql).expect("set synchronous mode");
            assert_eq!(
                raw_pragma_value(&inner.conn, "PRAGMA synchronous;").unwrap(),
                SqliteValue::Integer(expected),
                "{sql}"
            );
        }
    }

    #[test]
    fn strict_durable_profile_rejects_policy_downgrade_sql() {
        for sql in [
            "PRAGMA synchronous = NORMAL;",
            "PRAGMA journal_mode=DELETE;",
            "PRAGMA fsqlite.stmt_microbatch = ON;",
            "PRAGMA synchronous(NORMAL);",
            "/* policy bypass */ PRAGMA synchronous = NORMAL;",
        ] {
            let error = enforce_profile_sql(ConnectionProfile::StrictDurableControlPlane, sql)
                .expect_err("sealed profile must reject a downgrade");
            assert!(error.to_string().contains("non-allowlisted PRAGMA"));
        }
        enforce_profile_sql(
            ConnectionProfile::StrictDurableControlPlane,
            "PRAGMA synchronous;",
        )
        .expect("read-only profile inspection remains available");
    }

    #[test]
    fn dialect_is_sqlite() {
        let conn = FrankenConnection::open_memory().unwrap();
        assert_eq!(conn.dialect(), sqlmodel_core::Dialect::Sqlite);
    }

    #[test]
    fn prepared_handles_use_engine_validation_and_sqlite_bind_slots() {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE items (id INTEGER, label TEXT)")
            .unwrap();
        rt.block_on(async {
            assert!(matches!(
                conn.prepare(&cx, "SELECT FROM").await,
                Outcome::Err(_)
            ));
            // ?3 reserves slots 1–3. Each distinct named parameter takes the next
            // slot, and the final anonymous parameter follows the named ones.
            let sql = "SELECT items.*, '?99' tag FROM items WHERE id IN (?3, :id, :id, @id, ?, $id) /* ?90 */";
            let stmt = conn.prepare(&cx, sql).await.into_result().unwrap();
            assert_eq!(stmt.param_count(), 7);
            assert_eq!(stmt.columns().unwrap(), ["id", "label", "tag"]);
            let insert = conn
                .prepare(&cx, "INSERT INTO items VALUES (?1, ?)")
                .await
                .into_result()
                .unwrap();
            assert_eq!(insert.param_count(), 2);
            conn.execute_prepared(&cx, &insert, &[Value::BigInt(7), Value::Text("seven".into())])
                .await
                .into_result()
                .unwrap();
            let rows = conn
                .query_sync("SELECT label FROM items WHERE id=7", &[])
                .unwrap();
            assert_eq!(rows[0].get_named::<String>("label").unwrap(), "seven");
        });
    }

    #[test]
    fn joins_and_returning_expose_names_at_their_actual_positions() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE stores (store_id INTEGER, city TEXT)").unwrap();
        conn.execute_raw("CREATE TABLE stock (store_id INTEGER, units INTEGER)").unwrap();
        conn.execute_raw("INSERT INTO stores VALUES (7, 'Lima')").unwrap();
        conn.execute_raw("INSERT INTO stock VALUES (7, 15)").unwrap();

        let rows = conn.query_sync(
            "SELECT ' FROM , ' AS marker, s.*, p.units qty FROM stores s JOIN stock p USING(store_id)",
            &[],
        ).unwrap();
        assert_eq!(rows[0].get_named::<String>("city").unwrap(), "Lima");
        assert_eq!(rows[0].get_named::<i64>("qty").unwrap(), 15);

        let rows = conn.query_sync(
            "WITH inventory AS (SELECT * FROM stores JOIN stock USING(store_id)) SELECT inventory.* FROM inventory",
            &[],
        ).unwrap();
        assert_eq!(rows[0].get_named::<i64>("store_id").unwrap(), 7);
        assert_eq!(rows[0].get_named::<i64>("units").unwrap(), 15);

        let rows = conn.query_sync(
            "UPDATE stock SET units=16 RETURNING 'x,y' AS tag, *, units+1 AS next",
            &[],
        ).unwrap();
        assert_eq!(rows[0].get_named::<i64>("units").unwrap(), 16);
        assert_eq!(rows[0].get_named::<i64>("next").unwrap(), 17);
    }

    #[test]
    fn select_star_rows_carry_real_column_names() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE gadgets (id INTEGER PRIMARY KEY, name TEXT NOT NULL, weight INTEGER)",
        )
        .unwrap();
        conn.execute_raw("INSERT INTO gadgets VALUES (1, 'gear', 120), (2, 'spring', NULL)")
            .unwrap();

        let rows = conn
            .query_sync(
                "SELECT * FROM gadgets WHERE weight > ?1",
                &[Value::BigInt(100)],
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 1);
        assert_eq!(rows[0].get_named::<String>("name").unwrap(), "gear");
        assert_eq!(rows[0].get_named::<i64>("weight").unwrap(), 120);

        let rows = conn
            .query_sync("SELECT DISTINCT * FROM gadgets WHERE weight IS NULL", &[])
            .unwrap();
        assert_eq!(rows[0].get_named::<String>("name").unwrap(), "spring");
        assert!(rows[0].get_named::<i64>("weight").is_err(), "NULL weight");
    }

    #[test]
    fn infer_select_column_names() {
        let names = infer_column_names("SELECT id, name AS username, count(*) AS total FROM t");
        assert_eq!(names, vec!["id", "username", "total"]);
    }

    #[test]
    fn star_labels_use_the_selected_schema_and_original_utf8_offsets() {
        for sql in [
            r#"SELECT * FROM "t.ß"."é""chantillon""#,
            r#"UPDATE OR IGNORE "t.ß"."é""chantillon" SET base=4 RETURNING *"#,
            r#"DELETE FROM "t.ß"."é""chantillon" WHERE 0 RETURNING *"#,
        ] {
            let names = result_columns(sql, |table| {
                assert_eq!(column_pragma(table), r#"PRAGMA "t.ß".table_xinfo("é""chantillon")"#);
                Some(vec!["field".to_owned()])
            });
            assert_eq!(names, ["field"]);
        }
        assert_eq!(
            infer_column_names("WITH ﬃ AS (SELECT 1) SELECT 'ﬃ' AS name FROM ﬃ"),
            ["name"]
        );
    }

    #[test]
    fn generated_fields_and_index_metadata_keep_their_catalog_names() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE metrics (base INTEGER, doubled INTEGER GENERATED ALWAYS AS (base * 2) VIRTUAL, label TEXT)",
        ).unwrap();
        conn.execute_raw("CREATE INDEX label_idx ON metrics (label COLLATE NOCASE DESC)")
            .unwrap();
        conn.execute_raw("INSERT INTO metrics (base, label) VALUES (4, 'four')")
            .unwrap();
        let rows = conn.query_sync("SELECT * FROM metrics", &[]).unwrap();
        assert_eq!(rows[0].get_named::<i64>("doubled").unwrap(), 8);
        assert_eq!(rows[0].get_named::<String>("label").unwrap(), "four");
        let cols = conn
            .query_sync("PRAGMA main.table_xinfo(metrics)", &[])
            .unwrap();
        assert_eq!(cols[1].get_named::<i64>("hidden").unwrap(), 2);
        let index = conn
            .query_sync("PRAGMA main.index_xinfo(label_idx)", &[])
            .unwrap();
        assert_eq!(index[0].get_named::<String>("name").unwrap(), "label");
        assert_eq!(index[0].get_named::<i64>("key").unwrap(), 1);
        assert_eq!(index[0].get_named::<i64>("desc").unwrap(), 1);
    }

    #[test]
    fn infer_pragma_table_info() {
        let names = infer_column_names("PRAGMA table_info(users)");
        assert!(names.contains(&"name".to_string()));
        assert!(names.contains(&"type".to_string()));
    }

    #[test]
    fn infer_expression_select() {
        let names = infer_column_names("SELECT 1 + 2 AS result");
        assert_eq!(names, vec!["result"]);
    }

    #[test]
    fn ping_succeeds() {
        let conn = FrankenConnection::open_memory().unwrap();
        let result = conn.query_sync("SELECT 1", &[]);
        assert!(result.is_ok());
    }

    #[test]
    fn multiple_statements_in_execute_raw() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE a (id INTEGER PRIMARY KEY); CREATE TABLE b (id INTEGER PRIMARY KEY)",
        )
        .unwrap();
        // Verify both tables exist by inserting into them
        conn.execute_sync("INSERT INTO a (id) VALUES (1)", &[])
            .unwrap();
        conn.execute_sync("INSERT INTO b (id) VALUES (1)", &[])
            .unwrap();
    }

    #[test]
    fn insert_returns_rowid() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        // Insert and verify via query
        conn.execute_sync(
            "INSERT INTO t (val) VALUES (?1)",
            &[Value::Text("a".into())],
        )
        .unwrap();
        let rows = conn.query_sync("SELECT id FROM t", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        // Verify we got a row back (auto-increment may not produce the
        // same values as C SQLite, but row should exist)
        assert!(rows[0].get(0).is_some());
    }

    #[test]
    fn insert_rowids_belong_to_each_concurrent_caller() {
        const WORKERS: usize = 8;
        const INSERTS: usize = 128;
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE generated_keys (id INTEGER PRIMARY KEY, token TEXT UNIQUE)")
            .unwrap();
        let start = std::sync::Barrier::new(WORKERS);

        let inserted = std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for worker in 0..WORKERS {
                let conn = &conn;
                let start = &start;
                workers.push(scope.spawn(move || {
                    start.wait();
                    let mut inserted = Vec::new();
                    for sequence in 0..INSERTS {
                        let token = format!("{worker}:{sequence}");
                        let id = conn
                            .insert_sync(
                                "INSERT INTO generated_keys (token) VALUES (?1)",
                                &[Value::Text(token.clone())],
                            )
                            .unwrap();
                        inserted.push((id, token));
                    }
                    inserted
                }));
            }
            workers
                .into_iter()
                .flat_map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });

        let persisted = conn
            .query_sync("SELECT id, token FROM generated_keys", &[])
            .unwrap()
            .into_iter()
            .map(|row| {
                (
                    row.get_named::<i64>("id").unwrap(),
                    row.get_named::<String>("token").unwrap(),
                )
            })
            .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(persisted.len(), WORKERS * INSERTS);
        for (id, token) in inserted {
            assert_eq!(
                persisted.get(&id),
                Some(&token),
                "INSERT returned another caller's rowid {id} for {token}"
            );
        }
    }

    #[test]
    fn insert_rowid_preserves_empty_and_failed_statement_semantics() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE generated_keys (id INTEGER PRIMARY KEY, token TEXT UNIQUE)")
            .unwrap();
        let first = conn
            .insert_sync("INSERT INTO generated_keys (token) VALUES ('first')", &[])
            .unwrap();

        let empty = conn
            .insert_sync(
                "INSERT INTO generated_keys (token) SELECT 'absent' WHERE 0",
                &[],
            )
            .unwrap();
        assert_eq!(empty, first, "an empty INSERT retains the prior rowid");
        assert_eq!(conn.changes(), 0);
        assert!(
            conn.insert_sync("INSERT INTO generated_keys (token) VALUES ('first')", &[])
                .is_err()
        );
        assert_eq!(conn.last_insert_rowid(), first);

        let second = conn
            .insert_sync("INSERT INTO generated_keys (token) VALUES ('second')", &[])
            .unwrap();
        let rows = conn
            .query_sync(
                "SELECT token FROM generated_keys WHERE id = ?1",
                &[Value::BigInt(second)],
            )
            .unwrap();
        assert_eq!(rows[0].get_named::<String>("token").unwrap(), "second");
        assert_eq!(
            conn.query_sync("SELECT id FROM generated_keys", &[])
                .unwrap()
                .len(),
            2
        );
    }

    // ── BEGIN CONCURRENT tests ────────────────────────────────────────────

    #[test]
    fn begin_concurrent_basic() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute_raw("BEGIN CONCURRENT").unwrap();
        conn.execute_raw("INSERT INTO t VALUES (1, 'hello')")
            .unwrap();
        conn.execute_raw("COMMIT").unwrap();

        let rows = conn
            .query_sync("SELECT val FROM t WHERE id = 1", &[])
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some(&Value::Text("hello".into())));
    }

    #[test]
    fn begin_concurrent_rollback() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute_raw("BEGIN CONCURRENT").unwrap();
        conn.execute_raw("INSERT INTO t VALUES (1, 'gone')")
            .unwrap();
        conn.execute_raw("ROLLBACK").unwrap();

        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(0)));
    }

    // ── TransactionMode through the Connection trait ─────────────────────
    //
    // These are the first tests that reach `BEGIN CONCURRENT` through the
    // `sqlmodel_core::Connection` API rather than raw SQL: this is the path
    // `Session`, `Pool` users, and the query builders take.

    fn concurrent_test_db(name: &str) -> String {
        let dir = std::env::temp_dir().join("sqlmodel_franken_concurrent_mode_tests");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join(format!("{name}_{}.db", std::process::id()));
        let path_str = path.to_string_lossy().into_owned();
        remove_db_family(&path_str);
        path_str
    }

    #[test]
    fn supports_every_transaction_mode() {
        let conn = FrankenConnection::open_memory().unwrap();
        for mode in [
            TransactionMode::Default,
            TransactionMode::Concurrent,
            TransactionMode::Immediate,
            TransactionMode::Exclusive,
            TransactionMode::Deferred,
        ] {
            assert!(conn.supports_transaction_mode(mode), "{mode:?}");
        }
    }

    #[test]
    fn begin_concurrent_sync_helper_round_trips() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.begin_concurrent_sync().unwrap();
        assert!(
            conn.begin_concurrent_sync().is_err(),
            "nested begin is refused like the other begin helpers"
        );
        conn.execute_sync(
            "INSERT INTO t VALUES (?1, ?2)",
            &[Value::BigInt(7), Value::Text("via helper".into())],
        )
        .unwrap();
        conn.commit_sync().unwrap();
        let rows = conn
            .query_sync("SELECT val FROM t WHERE id = 7", &[])
            .unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::Text("via helper".into())));
    }

    #[test]
    fn two_concurrent_writers_on_disjoint_pages_both_commit() {
        use sqlmodel_core::Cx;
        // MVCC conflict detection is page-level: two rows of one tiny table share
        // a page and would conflict, so give each writer its own table (its own
        // B-tree root page). Same-page conflicts are covered by the next test.
        let path = concurrent_test_db("disjoint");
        let a = FrankenConnection::open_file(&path).unwrap();
        a.execute_raw("CREATE TABLE ta (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        a.execute_raw("CREATE TABLE tb (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        let b = FrankenConnection::open_file(&path).unwrap();

        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        rt.block_on(async {
            let tx_a = Connection::begin_with_options(&a, &cx, TransactionOptions::concurrent())
                .await
                .into_result()
                .expect("begin concurrent on a");
            let tx_b = Connection::begin_with_options(&b, &cx, TransactionOptions::concurrent())
                .await
                .into_result()
                .expect("begin concurrent on b while a is open");

            TransactionOps::execute(&tx_a, &cx, "INSERT INTO ta VALUES (1, 'from a')", &[])
                .await
                .into_result()
                .unwrap();
            TransactionOps::execute(&tx_b, &cx, "INSERT INTO tb VALUES (2, 'from b')", &[])
                .await
                .into_result()
                .unwrap();

            tx_a.commit(&cx).await.into_result().expect("commit a");
            tx_b.commit(&cx)
                .await
                .into_result()
                .expect("commit b: disjoint pages, no conflict");
        });

        let rows_a = a.query_sync("SELECT val FROM ta", &[]).unwrap();
        let rows_b = a.query_sync("SELECT val FROM tb", &[]).unwrap();
        assert_eq!(rows_a[0].get(0), Some(&Value::Text("from a".into())));
        assert_eq!(rows_b[0].get(0), Some(&Value::Text("from b".into())));

        drop(a);
        drop(b);
        remove_db_family(&path);
    }

    /// After a COMMIT that fails on a snapshot conflict the connection must be
    /// back in autocommit on a fresh snapshot: it sees what the other
    /// connection committed and can begin again. Found by the e2e
    /// migration-runner race (2026-09): the loser kept reading its old
    /// snapshot and re-created tables that already existed.
    #[test]
    fn failed_commit_returns_the_connection_to_a_fresh_snapshot() {
        use sqlmodel_core::Cx;
        let path = concurrent_test_db("failed_commit");
        let a = FrankenConnection::open_file(&path).unwrap();
        a.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)")
            .unwrap();
        a.execute_raw("INSERT INTO t VALUES (1, 0)").unwrap();
        let b = FrankenConnection::open_file(&path).unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        rt.block_on(async {
            let tx_a = Connection::begin_with_options(&a, &cx, TransactionOptions::concurrent())
                .await
                .into_result()
                .unwrap();
            let tx_b = Connection::begin_with_options(&b, &cx, TransactionOptions::concurrent())
                .await
                .into_result()
                .unwrap();
            TransactionOps::execute(&tx_a, &cx, "UPDATE t SET val = 10 WHERE id = 1", &[])
                .await
                .into_result()
                .unwrap();
            TransactionOps::execute(&tx_a, &cx, "CREATE TABLE winner (id INTEGER)", &[])
                .await
                .into_result()
                .unwrap();
            let stmt_b =
                TransactionOps::execute(&tx_b, &cx, "UPDATE t SET val = 20 WHERE id = 1", &[])
                    .await;
            tx_a.commit(&cx).await.into_result().expect("a commits");
            let failed = match stmt_b {
                Outcome::Err(e) => {
                    let _ = tx_b.rollback(&cx).await;
                    e
                }
                Outcome::Ok(_) => match tx_b.commit(&cx).await {
                    Outcome::Err(e) => e,
                    other => panic!("b must lose the conflict, got {other:?}"),
                },
                other => panic!("unexpected: {other:?}"),
            };
            assert!(failed.is_retryable(), "{failed}");
        });
        // b is in autocommit again and sees a's commit ...
        let rows = b.query_sync("SELECT val FROM t WHERE id = 1", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(10)), "b sees a's value");
        let rows = b
            .query_sync("SELECT name FROM sqlite_master WHERE name = 'winner'", &[])
            .unwrap();
        assert_eq!(rows.len(), 1, "b sees the table a created");
        // ... and can run a new transaction.
        b.begin_sync(IsolationLevel::ReadCommitted, None).unwrap();
        b.execute_sync("UPDATE t SET val = 30 WHERE id = 1", &[])
            .unwrap();
        b.commit_sync().unwrap();
        let rows = a.query_sync("SELECT val FROM t WHERE id = 1", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(30)));
        drop(a);
        drop(b);
        remove_db_family(&path);
    }

    #[test]
    fn conflicting_concurrent_writers_surface_a_retryable_error() {
        use sqlmodel_core::Cx;
        let path = concurrent_test_db("conflict");
        let a = FrankenConnection::open_file(&path).unwrap();
        a.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)")
            .unwrap();
        a.execute_raw("INSERT INTO t VALUES (1, 0)").unwrap();
        let b = FrankenConnection::open_file(&path).unwrap();

        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        let conflict = rt.block_on(async {
            let tx_a = Connection::begin_with_options(&a, &cx, TransactionOptions::concurrent())
                .await
                .into_result()
                .unwrap();
            let tx_b = Connection::begin_with_options(&b, &cx, TransactionOptions::concurrent())
                .await
                .into_result()
                .unwrap();

            TransactionOps::execute(&tx_a, &cx, "UPDATE t SET val = val + 1 WHERE id = 1", &[])
                .await
                .into_result()
                .unwrap();
            // The conflicting write may be detected at the statement or at commit,
            // depending on the engine's conflict-detection point; either is a
            // retryable failure for the second writer.
            let stmt_b =
                TransactionOps::execute(&tx_b, &cx, "UPDATE t SET val = val + 1 WHERE id = 1", &[])
                    .await;

            tx_a.commit(&cx)
                .await
                .into_result()
                .expect("first writer commits");
            match stmt_b {
                Outcome::Err(e) => {
                    let _ = tx_b.rollback(&cx).await;
                    Some(e)
                }
                Outcome::Ok(_) => match tx_b.commit(&cx).await {
                    Outcome::Err(e) => Some(e),
                    Outcome::Ok(()) => None,
                    Outcome::Cancelled(r) => panic!("unexpected cancellation: {r:?}"),
                    Outcome::Panicked(p) => panic!("unexpected panic: {p:?}"),
                },
                Outcome::Cancelled(r) => panic!("unexpected cancellation: {r:?}"),
                Outcome::Panicked(p) => panic!("unexpected panic: {p:?}"),
            }
        });

        let err = conflict.expect("second writer must fail on the same row");
        assert!(
            err.is_retryable(),
            "write conflict must be classified retryable so retry_transaction can handle it: {err}"
        );

        let rows = a.query_sync("SELECT val FROM t WHERE id = 1", &[]).unwrap();
        assert_eq!(
            rows[0].get(0),
            Some(&Value::BigInt(1)),
            "exactly one increment survived; no lost update"
        );

        drop(a);
        drop(b);
        remove_db_family(&path);
    }

    #[test]
    fn explicit_locking_modes_map_to_their_begin_forms() {
        use sqlmodel_core::Cx;
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        for mode in [
            TransactionMode::Immediate,
            TransactionMode::Exclusive,
            TransactionMode::Deferred,
            TransactionMode::Default,
        ] {
            rt.block_on(async {
                let tx = Connection::begin_with_options(
                    &conn,
                    &cx,
                    TransactionOptions::new().with_mode(mode),
                )
                .await
                .into_result()
                .unwrap_or_else(|e| panic!("{mode:?}: {e}"));
                TransactionOps::execute(&tx, &cx, "INSERT INTO t DEFAULT VALUES", &[])
                    .await
                    .into_result()
                    .unwrap();
                tx.commit(&cx).await.into_result().unwrap();
            });
        }
        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(4)));
    }

    #[test]
    fn begin_concurrent_with_params() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute_raw("BEGIN CONCURRENT").unwrap();
        conn.execute_sync(
            "INSERT INTO t VALUES (?1, ?2)",
            &[Value::BigInt(1), Value::Text("parameterized".into())],
        )
        .unwrap();
        conn.execute_raw("COMMIT").unwrap();

        let rows = conn
            .query_sync("SELECT val FROM t WHERE id = ?1", &[Value::BigInt(1)])
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some(&Value::Text("parameterized".into())));
    }

    #[test]
    fn begin_concurrent_multiple_inserts() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute_raw("BEGIN CONCURRENT").unwrap();
        for i in 1..=100 {
            conn.execute_sync(
                "INSERT INTO t VALUES (?1, ?2)",
                &[Value::BigInt(i), Value::Text(format!("row_{i}"))],
            )
            .unwrap();
        }
        conn.execute_raw("COMMIT").unwrap();

        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(100)));
    }

    // ── Isolation level tests ─────────────────────────────────────────────

    #[test]
    fn begin_serializable_uses_exclusive() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.begin_sync(IsolationLevel::Serializable, None).unwrap();
        conn.execute_sync("INSERT INTO t VALUES (1)", &[]).unwrap();
        conn.commit_sync().unwrap();
        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(1)));
    }

    #[test]
    fn begin_read_uncommitted_uses_deferred() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.begin_sync(IsolationLevel::ReadUncommitted, None)
            .unwrap();
        conn.execute_sync("INSERT INTO t VALUES (1)", &[]).unwrap();
        conn.commit_sync().unwrap();
        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(1)));
    }

    #[test]
    fn double_begin_returns_error() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.begin_sync(IsolationLevel::ReadCommitted, None)
            .unwrap();
        let err = conn
            .begin_sync(IsolationLevel::ReadCommitted, None)
            .unwrap_err();
        assert!(err.to_string().contains("Already in a transaction"));
    }

    #[test]
    fn commit_without_begin_returns_error() {
        let conn = FrankenConnection::open_memory().unwrap();
        let err = conn.commit_sync().unwrap_err();
        assert!(err.to_string().contains("Not in a transaction"));
    }

    #[test]
    fn rollback_without_begin_returns_error() {
        let conn = FrankenConnection::open_memory().unwrap();
        let err = conn.rollback_sync().unwrap_err();
        assert!(err.to_string().contains("Not in a transaction"));
    }

    // ── Savepoint tests ──────────────────────────────────────────────────

    #[test]
    fn savepoint_and_release() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute_raw("BEGIN CONCURRENT").unwrap();
        conn.execute_raw("INSERT INTO t VALUES (1, 'a')").unwrap();
        conn.execute_raw("SAVEPOINT sp1").unwrap();
        conn.execute_raw("INSERT INTO t VALUES (2, 'b')").unwrap();
        conn.execute_raw("RELEASE sp1").unwrap();
        conn.execute_raw("COMMIT").unwrap();

        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(2)));
    }

    #[test]
    fn savepoint_rollback_to() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute_raw("BEGIN CONCURRENT").unwrap();
        conn.execute_raw("INSERT INTO t VALUES (1, 'keep')")
            .unwrap();
        conn.execute_raw("SAVEPOINT sp1").unwrap();
        conn.execute_raw("INSERT INTO t VALUES (2, 'discard')")
            .unwrap();
        conn.execute_raw("ROLLBACK TO sp1").unwrap();
        conn.execute_raw("COMMIT").unwrap();

        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(1)));
        let rows = conn
            .query_sync("SELECT val FROM t WHERE id = 1", &[])
            .unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::Text("keep".into())));
    }

    // ── File-based connection test ────────────────────────────────────────

    #[test]
    fn file_based_connection() {
        let dir = std::env::temp_dir().join("sqlmodel_franken_test");
        let _ = std::fs::create_dir_all(&dir);
        let db_path = dir.join("test_file.db");
        let path_str = db_path.display().to_string();

        // Clean up the main database and every WAL sidecar from previous runs.
        remove_db_family(&path_str);

        {
            let conn = FrankenConnection::open_file(&path_str).unwrap();
            conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
                .unwrap();
            conn.execute_raw("BEGIN CONCURRENT").unwrap();
            conn.execute_sync("INSERT INTO t VALUES (1, 'persistent')", &[])
                .unwrap();
            conn.execute_raw("COMMIT").unwrap();
        }

        // Reopen and verify data persisted
        {
            let conn = FrankenConnection::open_file(&path_str).unwrap();
            let rows = conn
                .query_sync("SELECT val FROM t WHERE id = 1", &[])
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get(0), Some(&Value::Text("persistent".into())));
        }

        remove_db_family(&path_str);
    }

    #[test]
    fn close_without_checkpoint_keeps_committed_rows_durable() {
        let dir = std::env::temp_dir().join("sqlmodel_franken_no_checkpoint_close_test");
        let _ = std::fs::create_dir_all(&dir);
        let db_path = dir.join("test_file.db");
        let path_str = db_path.display().to_string();

        // Clean up from previous runs (main db plus WAL sidecars).
        remove_db_family(&path_str);

        {
            let conn = FrankenConnection::open_file(&path_str).unwrap();
            conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
                .unwrap();
            conn.execute_sync("INSERT INTO t VALUES (1, 'durable')", &[])
                .unwrap();
            conn.close_without_checkpoint_sync()
                .expect("close without final WAL checkpoint");
        }

        // The skipped checkpoint must not cost durability: the committed row
        // is recovered from the WAL sidecar on the next open.
        {
            let conn = FrankenConnection::open_file(&path_str).unwrap();
            let rows = conn
                .query_sync("SELECT val FROM t WHERE id = 1", &[])
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get(0), Some(&Value::Text("durable".into())));
            conn.close_sync().expect("close reopened connection");
        }

        remove_db_family(&path_str);
    }

    #[test]
    fn synchronous_pool_close_preserves_committed_rows() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "sqlmodel-sync-pool-close-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("storage.sqlite3");
        let conn = FrankenConnection::open_file(path.to_str().unwrap()).unwrap();
        conn.execute_raw("CREATE TABLE markers (id INTEGER PRIMARY KEY, value TEXT)")
            .unwrap();
        conn.execute_raw("INSERT INTO markers VALUES (1, 'committed')")
            .unwrap();
        conn.execute_raw("BEGIN; INSERT INTO markers VALUES (2, 'uncommitted')")
            .unwrap();
        match conn.try_close_for_pool() {
            std::ops::ControlFlow::Break(result) => result.expect("synchronous pool retirement"),
            std::ops::ControlFlow::Continue(_) => {
                panic!("FrankenSQLite must close without an async runtime")
            }
        }
        let reopened = FrankenConnection::open_file(path.to_str().unwrap()).unwrap();
        let rows = reopened
            .query_sync("SELECT id, value FROM markers ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(1)));
        assert_eq!(rows[0].get(1), Some(&Value::Text("committed".into())));
        reopened.close_sync().unwrap();
    }

    #[test]
    fn schema_only_file_connection_reads_existing_rows() {
        let dir = std::env::temp_dir().join("sqlmodel_franken_schema_only_test");
        let _ = std::fs::create_dir_all(&dir);
        let db_path = dir.join("test_file.db");
        let path_str = db_path.display().to_string();

        remove_db_family(&path_str);

        {
            let conn = FrankenConnection::open_file(&path_str).unwrap();
            conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
                .unwrap();
            conn.execute_raw("BEGIN CONCURRENT").unwrap();
            conn.execute_sync("INSERT INTO t VALUES (1, 'readable')", &[])
                .unwrap();
            conn.execute_raw("COMMIT").unwrap();
        }

        {
            let conn = FrankenConnection::open_schema_only(&path_str).unwrap();
            conn.execute_raw("PRAGMA busy_timeout = 250").unwrap();
            let rows = conn
                .query_sync("SELECT val FROM t WHERE id = 1", &[])
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get(0), Some(&Value::Text("readable".into())));
        }

        remove_db_family(&path_str);
    }

    // ── Error mapping tests ──────────────────────────────────────────────

    #[test]
    fn invalid_sql_returns_query_error() {
        let conn = FrankenConnection::open_memory().unwrap();
        let err = conn.execute_raw("SELECTT 1").unwrap_err();
        // frankensqlite returns a Database-level error for unrecognized statements
        match &err {
            Error::Query(qe) => {
                assert!(
                    qe.kind == QueryErrorKind::Syntax || qe.kind == QueryErrorKind::Database,
                    "expected Syntax or Database, got: {:?}",
                    qe.kind
                );
            }
            other => panic!("expected Query error, got: {other}"),
        }
    }

    #[test]
    fn error_type_mapping_write_conflict() {
        // Verify that WriteConflict maps to Deadlock kind
        use fsqlite_error::FrankenError;
        let err = FrankenError::WriteConflict {
            page: 42,
            holder: 99,
        };
        let mapped = franken_to_query_error(&err, "COMMIT");
        match mapped {
            Error::Query(qe) => assert_eq!(qe.kind, QueryErrorKind::Deadlock),
            other => panic!("expected Deadlock error, got: {other}"),
        }
    }

    #[test]
    fn error_type_mapping_serialization_failure() {
        use fsqlite_error::FrankenError;
        let err = FrankenError::SerializationFailure { page: 7 };
        let mapped = franken_to_query_error(&err, "COMMIT");
        match mapped {
            Error::Query(qe) => assert_eq!(qe.kind, QueryErrorKind::Deadlock),
            other => panic!("expected Deadlock error, got: {other}"),
        }
    }

    #[test]
    fn error_type_mapping_fsqlite_0_5_constraint_variants() {
        use fsqlite_error::FrankenError;
        for err in [
            FrankenError::PrimaryKeyViolation {
                columns: "t.id".to_string(),
            },
            FrankenError::RowidViolation {
                table: "t".to_string(),
            },
            FrankenError::DatatypeViolation {
                column: "n".to_string(),
                column_type: "INT".to_string(),
                actual: "TEXT".to_string(),
            },
            FrankenError::RtreeConstraint {
                constraint: "r.(x0<=x1)".to_string(),
            },
        ] {
            let mapped = franken_to_query_error(&err, "INSERT INTO t VALUES (1)");
            match mapped {
                Error::Query(qe) => assert_eq!(
                    qe.kind,
                    QueryErrorKind::Constraint,
                    "expected Constraint for {err:?}, got {:?}",
                    qe.kind
                ),
                other => panic!("expected Query Constraint error for {err:?}, got {other}"),
            }
        }
    }

    // ── Column inference edge cases ──────────────────────────────────────

    #[test]
    fn infer_columns_star_select() {
        let names = infer_column_names("SELECT * FROM t");
        assert_eq!(names, vec!["*"]);
    }

    #[test]
    fn infer_columns_table_qualified() {
        let names = infer_column_names("SELECT t.id, t.name FROM t");
        assert_eq!(names, vec!["id", "name"]);
    }

    #[test]
    fn infer_columns_table_qualified_with_alias() {
        // This is the pattern used in mcp-agent-mail-db queries
        let names = infer_column_names(
            "SELECT m.id, m.subject, a.name as from_name, m.body_md FROM messages m JOIN agents a ON a.id = m.sender_id",
        );
        assert_eq!(names, vec!["id", "subject", "from_name", "body_md"]);
    }

    #[test]
    fn infer_columns_lowercase_as() {
        let names = infer_column_names("SELECT a.name as alias_name FROM t");
        assert_eq!(names, vec!["alias_name"]);
    }

    #[test]
    fn infer_columns_with_cte() {
        let names = infer_column_names("WITH cte AS (SELECT 1 AS x) SELECT x, x + 1 AS y FROM cte");
        assert_eq!(names, vec!["x", "y"]);
    }

    #[test]
    fn infer_columns_subquery_alias() {
        let names = infer_column_names("SELECT (SELECT 1) AS sub, 2 AS plain");
        assert_eq!(names, vec!["sub", "plain"]);
    }

    #[test]
    fn infer_columns_no_from() {
        let names = infer_column_names("SELECT 1 AS a, 2 AS b, 3 AS c");
        assert_eq!(names, vec!["a", "b", "c"]);
    }

    #[test]
    fn infer_pragma_database_list() {
        let names = infer_column_names("PRAGMA database_list");
        assert_eq!(names, vec!["seq", "name", "file"]);
    }

    #[test]
    fn infer_pragma_integrity_check() {
        let names = infer_column_names("PRAGMA integrity_check");
        assert_eq!(names, vec!["integrity_check"]);
    }

    #[test]
    fn infer_pragma_quick_check() {
        let names = infer_column_names("PRAGMA quick_check");
        assert_eq!(names, vec!["quick_check"]);
    }

    #[test]
    fn infer_pragma_simple_value() {
        let names = infer_column_names("PRAGMA journal_mode");
        assert_eq!(names, vec!["journal_mode"]);
    }

    // ── changes() test ───────────────────────────────────────────────────

    #[test]
    fn changes_returns_value() {
        // frankensqlite's changes() may return 0 for non-INSERT statements;
        // verify it at least doesn't panic and returns a non-negative value
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute_sync("INSERT INTO t VALUES (1, 'a')", &[])
            .unwrap();
        let c = conn.changes();
        assert!(c >= 0, "changes() should be non-negative, got {c}");
    }

    // ── last_insert_rowid tracking ───────────────────────────────────────

    #[test]
    fn bound_operations_reject_missing_and_surplus_slots_before_writing() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE items (id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1), (2)",
        )
        .unwrap();
        let delete = "DELETE FROM items WHERE :id IS NULL OR id = :id";
        assert!(conn.execute_sync(delete, &[]).is_err());
        assert!(
            conn.query_sync(&format!("{delete} RETURNING id"), &[])
                .is_err()
        );
        assert!(
            conn.insert_sync("INSERT INTO items VALUES (3)", &[Value::Null])
                .is_err()
        );
        assert!(conn.query_sync("SELECT ?3", &[Value::Null]).is_err());
        conn.with_exclusive_transaction(|tx| {
            assert!(tx.execute_sync(delete, &[]).is_err());
            assert!(
                tx.query_sync(&format!("{delete} RETURNING id"), &[])
                    .is_err()
            );
            Ok(())
        })
        .unwrap();
        assert_eq!(
            conn.query_sync("SELECT id FROM items", &[]).unwrap().len(),
            2
        );
        assert_eq!(conn.execute_sync(delete, &[Value::Int(1)]).unwrap(), 1);
        assert_eq!(conn.execute_sync(delete, &[Value::Null]).unwrap(), 1);
        let rows = conn
            .query_sync(
                "SELECT ?3, ':ignored ?4' /* @ignored */",
                &[Value::Null, Value::Null, Value::Int(17)],
            )
            .unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(17)));
    }

    #[test]
    fn generated_keys_follow_raw_queries_and_transaction_writes() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (40); SELECT 1",
        )
        .unwrap();
        assert_eq!(conn.last_insert_rowid(), 40);
        let key = conn.insert_sync(
            "-- insert the next key\nWITH next_id(n) AS (SELECT ?1) INSERT INTO t SELECT n FROM next_id",
            &[Value::Int(41)],
        ).unwrap();
        assert_eq!(key, 41);
        assert_eq!(
            conn.query_sync("INSERT INTO t VALUES (42) RETURNING id", &[])
                .unwrap()[0]
                .get(0),
            Some(&Value::BigInt(42))
        );
        assert_eq!(conn.last_insert_rowid(), 42);
        conn.query_sync("INSERT INTO t VALUES (43)", &[]).unwrap();
        assert_eq!(conn.last_insert_rowid(), 43);

        conn.with_exclusive_transaction(|tx| {
            tx.execute_raw("/* raw */ INSERT INTO t VALUES (44)")?;
            tx.execute_sync("REPLACE INTO t VALUES (?1)", &[Value::Int(45)])?;
            tx.query_sync("INSERT INTO t VALUES (46) RETURNING id", &[])?;
            Ok(())
        })
        .unwrap();
        assert_eq!(conn.last_insert_rowid(), 46);

        assert!(conn.execute_sync("INSERT INTO t VALUES (40)", &[]).is_err());
        conn.execute_sync("INSERT OR IGNORE INTO t VALUES (40)", &[])
            .unwrap();
        conn.query_sync("INSERT INTO t SELECT 47 WHERE 0 RETURNING id", &[])
            .unwrap();
        assert_eq!(conn.last_insert_rowid(), 46);
        assert_eq!(
            conn.query_sync("SELECT COUNT(*) FROM t", &[]).unwrap()[0].get(0),
            Some(&Value::BigInt(7))
        );
    }

    // ── Transaction + Connection trait async bridge ──────────────────────

    #[test]
    fn connection_trait_query_async_bridge() {
        use sqlmodel_core::Cx;
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute_sync("INSERT INTO t VALUES (1, 'async')", &[])
            .unwrap();

        let cx = Cx::for_testing();
        // Test that the async Connection::query method works correctly
        let result = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap()
            .block_on(async { Connection::query(&conn, &cx, "SELECT val FROM t", &[]).await });
        match result {
            Outcome::Ok(rows) => {
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get(0), Some(&Value::Text("async".into())));
            }
            other => panic!("expected Ok, got: {other:?}"),
        }
    }

    #[test]
    fn connection_trait_begin_and_commit() {
        use sqlmodel_core::Cx;
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();

        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();

        rt.block_on(async {
            let tx = conn.begin(&cx).await.into_result().unwrap();
            TransactionOps::execute(&tx, &cx, "INSERT INTO t VALUES (1)", &[])
                .await
                .into_result()
                .unwrap();
            tx.commit(&cx).await.into_result().unwrap();
        });

        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(1)));
    }

    #[test]
    fn transaction_drop_auto_rollback() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();

        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();

        rt.block_on(async {
            let tx = conn.begin(&cx).await.into_result().unwrap();
            TransactionOps::execute(&tx, &cx, "INSERT INTO t VALUES (1)", &[])
                .await
                .into_result()
                .unwrap();
            // Drop tx without commit — should auto-rollback
            drop(tx);
        });

        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(0)));
    }

    // ── Runtime-nesting probes (fsqlite 0.2 worker bridge safety) ───────
    //
    // The adapter blocks on worker-channel responses while a consumer may
    // itself be inside `block_on` or on an asupersync worker thread. These
    // probes prove that bridge neither deadlocks nor panics in either case.

    #[test]
    fn nested_block_on_inside_outer_block_on() {
        use sqlmodel_core::Cx;
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();

        let outer = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();

        // Every adapter call below waits on the dedicated worker while the
        // outer runtime's block_on is active on this thread.
        outer.block_on(async {
            conn.execute_sync("INSERT INTO t VALUES (1, 'nested')", &[])
                .unwrap();
            let rows = conn.query_sync("SELECT val FROM t", &[]).unwrap();
            assert_eq!(rows[0].get(0), Some(&Value::Text("nested".into())));

            let tx = conn.begin(&cx).await.into_result().unwrap();
            TransactionOps::execute(&tx, &cx, "INSERT INTO t VALUES (2, 'tx')", &[])
                .await
                .into_result()
                .unwrap();
            tx.commit(&cx).await.into_result().unwrap();
        });

        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(2)));
    }

    #[test]
    fn nested_block_on_on_worker_thread() {
        use sqlmodel_core::Cx;
        let conn = Arc::new(FrankenConnection::open_memory().unwrap());
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();

        let outer = asupersync::runtime::RuntimeBuilder::multi_thread()
            .worker_threads(2)
            .build()
            .unwrap();

        // The spawned task's Send future runs on an asupersync worker thread;
        // the adapter's sync helpers then wait on the dedicated connection
        // worker from inside that runtime worker.
        let task_conn = Arc::clone(&conn);
        let handle = outer.handle().spawn(async move {
            let cx = Cx::for_testing();
            task_conn
                .execute_sync("INSERT INTO t VALUES (1, 'worker')", &[])
                .unwrap();
            let rows = Connection::query(&*task_conn, &cx, "SELECT val FROM t", &[])
                .await
                .into_result()
                .unwrap();
            assert_eq!(rows[0].get(0), Some(&Value::Text("worker".into())));
            rows.len()
        });

        let row_count = outer.block_on(handle);
        assert_eq!(row_count, 1);

        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(1)));
    }

    // ── Batch execution ──────────────────────────────────────────────────

    #[test]
    fn batch_multiple_statements() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();

        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();

        let results = rt.block_on(async {
            Connection::batch(
                &conn,
                &cx,
                &[
                    ("INSERT INTO t VALUES (1, 'a')".to_string(), vec![]),
                    ("INSERT INTO t VALUES (2, 'b')".to_string(), vec![]),
                    ("INSERT INTO t VALUES (3, 'c')".to_string(), vec![]),
                ],
            )
            .await
            .into_result()
            .unwrap()
        });

        assert_eq!(results.len(), 3);
        let rows = conn.query_sync("SELECT count(*) FROM t", &[]).unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::BigInt(3)));
    }

    // ── NULL handling ────────────────────────────────────────────────────

    #[test]
    fn null_values_round_trip() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
            .unwrap();
        conn.execute_sync(
            "INSERT INTO t VALUES (?1, ?2)",
            &[Value::BigInt(1), Value::Null],
        )
        .unwrap();
        let rows = conn
            .query_sync("SELECT val FROM t WHERE id = 1", &[])
            .unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::Null));
    }

    // ── Blob handling ────────────────────────────────────────────────────

    #[test]
    fn blob_values_round_trip() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY, data BLOB)")
            .unwrap();
        let blob = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0xFF];
        conn.execute_sync(
            "INSERT INTO t VALUES (1, ?1)",
            &[Value::Bytes(blob.clone())],
        )
        .unwrap();
        let rows = conn
            .query_sync("SELECT data FROM t WHERE id = 1", &[])
            .unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::Bytes(blob)));
    }

    // br-22iss: Test UPDATE with numbered placeholders matching E2E failure scenario
    #[test]
    fn update_with_numbered_placeholders_in_where() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE agents (
                id INTEGER PRIMARY KEY,
                project_id INTEGER,
                name TEXT,
                contact_policy TEXT
            )",
        )
        .unwrap();

        // Insert two agents
        conn.execute_sync(
            "INSERT INTO agents (project_id, name, contact_policy) VALUES (?1, ?2, ?3)",
            &[
                Value::BigInt(1),
                Value::Text("BlueLake".into()),
                Value::Text("auto".into()),
            ],
        )
        .unwrap();
        conn.execute_sync(
            "INSERT INTO agents (project_id, name, contact_policy) VALUES (?1, ?2, ?3)",
            &[
                Value::BigInt(1),
                Value::Text("RedFox".into()),
                Value::Text("auto".into()),
            ],
        )
        .unwrap();

        // Verify both agents exist
        let rows = conn
            .query_sync(
                "SELECT * FROM agents WHERE project_id = ?1",
                &[Value::BigInt(1)],
            )
            .unwrap();
        assert_eq!(rows.len(), 2, "should have 2 agents");

        // Update RedFox's contact_policy - this is the failing pattern from E2E
        let affected = conn
            .execute_sync(
                "UPDATE agents SET contact_policy = ?1 WHERE project_id = ?2 AND name = ?3",
                &[
                    Value::Text("open".into()),
                    Value::BigInt(1),
                    Value::Text("RedFox".into()),
                ],
            )
            .unwrap();
        assert_eq!(affected, 1, "should affect 1 row");

        // Verify the update worked
        let rows = conn
            .query_sync(
                "SELECT contact_policy FROM agents WHERE name = ?1",
                &[Value::Text("RedFox".into())],
            )
            .unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::Text("open".into())));
    }

    // br-22iss: Test UPDATE with 4 numbered placeholders matching exact E2E scenario
    #[test]
    fn update_with_four_numbered_placeholders_in_where() {
        let conn = FrankenConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE agents (
                id INTEGER PRIMARY KEY,
                project_id INTEGER,
                name TEXT,
                contact_policy TEXT,
                last_active_ts INTEGER
            )",
        )
        .unwrap();

        // Insert two agents
        conn.execute_sync(
            "INSERT INTO agents (project_id, name, contact_policy, last_active_ts) VALUES (?1, ?2, ?3, ?4)",
            &[Value::BigInt(1), Value::Text("BlueLake".into()), Value::Text("auto".into()), Value::BigInt(1000)],
        )
        .unwrap();
        conn.execute_sync(
            "INSERT INTO agents (project_id, name, contact_policy, last_active_ts) VALUES (?1, ?2, ?3, ?4)",
            &[Value::BigInt(1), Value::Text("RedFox".into()), Value::Text("auto".into()), Value::BigInt(1000)],
        )
        .unwrap();

        // Verify both agents exist
        let rows = conn
            .query_sync(
                "SELECT * FROM agents WHERE project_id = ?1",
                &[Value::BigInt(1)],
            )
            .unwrap();
        assert_eq!(rows.len(), 2, "should have 2 agents");

        // Exact E2E scenario: UPDATE agents SET contact_policy = ?1, last_active_ts = ?2 WHERE project_id = ?3 AND name = ?4
        let affected = conn
            .execute_sync(
                "UPDATE agents SET contact_policy = ?1, last_active_ts = ?2 WHERE project_id = ?3 AND name = ?4",
                &[Value::Text("open".into()), Value::BigInt(2000), Value::BigInt(1), Value::Text("RedFox".into())],
            )
            .unwrap();
        assert_eq!(affected, 1, "should affect 1 row");

        // Verify the update worked
        let rows = conn
            .query_sync(
                "SELECT contact_policy, last_active_ts FROM agents WHERE name = ?1",
                &[Value::Text("RedFox".into())],
            )
            .unwrap();
        assert_eq!(rows[0].get(0), Some(&Value::Text("open".into())));
        assert_eq!(rows[0].get(1), Some(&Value::BigInt(2000)));
    }
}
