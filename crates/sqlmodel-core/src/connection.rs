//! Database connection traits.
//!
//! This module defines the core abstractions for database connections:
//!
//! - [`Connection`] - Main trait for executing queries and managing transactions
//! - [`Transaction`] - Trait for transactional operations with savepoint support
//! - [`IsolationLevel`] - SQL transaction isolation levels
//! - [`PreparedStatement`] - Pre-compiled statement for efficient repeated execution
//!
//! All operations integrate with asupersync's structured concurrency via `Cx` context
//! for proper cancellation and timeout handling.

use crate::error::Result;
use crate::row::Row;
use crate::value::Value;
use asupersync::{Cx, Outcome};

/// Owns a connection's migration-lock cleanup until release is acknowledged.
///
/// Drivers reserve one lease per physical session before any advisory-lock SQL.
/// Dropping an armed lease must synchronously make that session unusable and
/// disconnect it, releasing any server lock even when cancellation prevents
/// another query. No asynchronous cleanup may be detached from this owner.
#[must_use = "dropping an unreleased migration lease abandons its connection"]
pub struct MigrationLease {
    finish: Option<Box<dyn FnOnce(bool) + Send>>,
}

impl MigrationLease {
    /// Construct a driver-owned lease. The callback receives `true` only when
    /// [`Self::release`] confirms that the server acknowledged lock release;
    /// otherwise it receives `false` during drop, including unwinding.
    ///
    /// The callback must not panic or wait for an asynchronous lock. It owns
    /// both reservation release and, on abandonment, physical-session cleanup.
    pub fn new(finish: impl FnOnce(bool) + Send + 'static) -> Self {
        Self {
            finish: Some(Box::new(finish)),
        }
    }

    /// Disarm cleanup after validating the server's unlock acknowledgement.
    pub fn release(mut self) {
        if let Some(finish) = self.finish.take() {
            finish(true);
        }
    }
}

impl std::fmt::Debug for MigrationLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MigrationLease")
            .field("armed", &self.finish.is_some())
            .finish()
    }
}

impl Drop for MigrationLease {
    fn drop(&mut self) {
        if let Some(finish) = self.finish.take() {
            finish(false);
        }
    }
}

/// Transaction isolation level.
///
/// Defines the degree to which one transaction must be isolated from
/// resource or data modifications made by other concurrent transactions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationLevel {
    /// Read uncommitted: Transactions can see uncommitted changes from others.
    /// This is the lowest isolation level, providing minimal guarantees.
    /// Use with caution - dirty reads, non-repeatable reads, and phantoms possible.
    ReadUncommitted,

    /// Read committed: Transactions only see committed changes from others.
    /// This is the default for PostgreSQL. Prevents dirty reads but allows
    /// non-repeatable reads and phantoms.
    #[default]
    ReadCommitted,

    /// Repeatable read: Transactions see a consistent snapshot of the database.
    /// Prevents dirty reads and non-repeatable reads, but phantoms are possible
    /// in some databases (though not in PostgreSQL).
    RepeatableRead,

    /// Serializable: Transactions appear to execute sequentially.
    /// The highest isolation level, providing complete isolation but potentially
    /// requiring retries due to serialization failures.
    Serializable,
}

impl IsolationLevel {
    /// Get the SQL syntax for this isolation level.
    #[must_use]
    pub const fn as_sql(&self) -> &'static str {
        match self {
            IsolationLevel::ReadUncommitted => "READ UNCOMMITTED",
            IsolationLevel::ReadCommitted => "READ COMMITTED",
            IsolationLevel::RepeatableRead => "REPEATABLE READ",
            IsolationLevel::Serializable => "SERIALIZABLE",
        }
    }
}

/// How a transaction acquires its locks or snapshot when it starts.
///
/// [`IsolationLevel`] says what a transaction may observe; `TransactionMode`
/// says how the database admits it. The distinction matters most for the
/// SQLite family, where `BEGIN` has several locking forms and FrankenSQLite
/// adds `BEGIN CONCURRENT` (page-level MVCC with Serializable Snapshot
/// Isolation) so several writers can proceed at once.
///
/// | Mode | FrankenSQLite | C SQLite | PostgreSQL / MySQL |
/// |------|---------------|----------|--------------------|
/// | `Default` | isolation-level mapping (`BEGIN IMMEDIATE`/`EXCLUSIVE`/`DEFERRED`) | same | `BEGIN` (+ isolation) |
/// | `Concurrent` | `BEGIN CONCURRENT` | unsupported (error) | native MVCC, same as `Default` |
/// | `Immediate` | `BEGIN IMMEDIATE` | `BEGIN IMMEDIATE` | unsupported (error) |
/// | `Exclusive` | `BEGIN EXCLUSIVE` | `BEGIN EXCLUSIVE` | unsupported (error) |
/// | `Deferred` | `BEGIN DEFERRED` | `BEGIN DEFERRED` | unsupported (error) |
///
/// Drivers advertise what they accept through
/// [`Connection::supports_transaction_mode`]; asking for an unsupported mode
/// returns [`crate::TransactionErrorKind::UnsupportedMode`] instead of silently
/// downgrading. Concurrent transactions can fail at commit with a retryable
/// serialization error (`Error::is_retryable()`); callers are expected to retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TransactionMode {
    /// The driver's default form of `BEGIN` for the requested isolation level.
    #[default]
    Default,
    /// Optimistic concurrent writer (FrankenSQLite `BEGIN CONCURRENT`; the
    /// native MVCC behavior on PostgreSQL and MySQL).
    Concurrent,
    /// SQLite `BEGIN IMMEDIATE`: take the write lock up front.
    Immediate,
    /// SQLite `BEGIN EXCLUSIVE`: take the exclusive lock up front.
    Exclusive,
    /// SQLite `BEGIN DEFERRED`: take no lock until the first statement.
    Deferred,
}

impl TransactionMode {
    /// The `BEGIN ...` statement that starts a transaction in this mode on the
    /// given dialect, or `None` when the dialect has no such form.
    ///
    /// For `Default` this returns the plain `BEGIN`; drivers that map
    /// isolation levels to SQLite locking forms do so before consulting this.
    /// `Concurrent` on [`Dialect::Sqlite`] returns `BEGIN CONCURRENT`, which
    /// only FrankenSQLite executes; check
    /// [`Connection::supports_transaction_mode`] first when the connection is
    /// not known to be FrankenSQLite.
    #[must_use]
    pub const fn begin_statement(self, dialect: Dialect) -> Option<&'static str> {
        match (self, dialect) {
            (TransactionMode::Default, _) => Some("BEGIN"),
            (TransactionMode::Concurrent, Dialect::Sqlite) => Some("BEGIN CONCURRENT"),
            (TransactionMode::Concurrent, Dialect::Postgres | Dialect::Mysql) => Some("BEGIN"),
            (TransactionMode::Immediate, Dialect::Sqlite) => Some("BEGIN IMMEDIATE"),
            (TransactionMode::Exclusive, Dialect::Sqlite) => Some("BEGIN EXCLUSIVE"),
            (TransactionMode::Deferred, Dialect::Sqlite) => Some("BEGIN DEFERRED"),
            (
                TransactionMode::Immediate | TransactionMode::Exclusive | TransactionMode::Deferred,
                Dialect::Postgres | Dialect::Mysql,
            ) => None,
        }
    }

    /// Human-readable name used in error messages.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            TransactionMode::Default => "default",
            TransactionMode::Concurrent => "concurrent",
            TransactionMode::Immediate => "immediate",
            TransactionMode::Exclusive => "exclusive",
            TransactionMode::Deferred => "deferred",
        }
    }
}

/// Everything a caller can specify about how a transaction starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TransactionOptions {
    /// What the transaction may observe.
    pub isolation: IsolationLevel,
    /// How the database admits it (locking form / MVCC mode).
    pub mode: TransactionMode,
}

impl TransactionOptions {
    /// Default isolation, default mode.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            isolation: IsolationLevel::ReadCommitted,
            mode: TransactionMode::Default,
        }
    }

    /// Default isolation with [`TransactionMode::Concurrent`].
    #[must_use]
    pub const fn concurrent() -> Self {
        Self {
            isolation: IsolationLevel::ReadCommitted,
            mode: TransactionMode::Concurrent,
        }
    }

    /// Set the isolation level.
    #[must_use]
    pub const fn with_isolation(mut self, isolation: IsolationLevel) -> Self {
        self.isolation = isolation;
        self
    }

    /// Set the transaction mode.
    #[must_use]
    pub const fn with_mode(mut self, mode: TransactionMode) -> Self {
        self.mode = mode;
        self
    }
}

/// A prepared statement for repeated execution.
///
/// Prepared statements are pre-compiled by the database, allowing efficient
/// repeated execution with different parameter values. They also help prevent
/// SQL injection since parameters are handled separately from the SQL text.
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    id: u64,
    param_count: usize,
    metadata: std::sync::Arc<PreparedStatementMetadata>,
}

#[derive(Debug)]
struct PreparedStatementMetadata {
    sql: String,
    columns: Option<Vec<String>>,
}

impl PreparedStatement {
    /// Create a new prepared statement.
    ///
    /// This is typically called by the driver, not by users directly.
    #[must_use]
    pub fn new(id: u64, sql: String, param_count: usize) -> Self {
        Self {
            id,
            param_count,
            metadata: std::sync::Arc::new(PreparedStatementMetadata { sql, columns: None }),
        }
    }

    /// Create a prepared statement with column information.
    #[must_use]
    pub fn with_columns(id: u64, sql: String, param_count: usize, columns: Vec<String>) -> Self {
        Self {
            id,
            param_count,
            metadata: std::sync::Arc::new(PreparedStatementMetadata {
                sql,
                columns: Some(columns),
            }),
        }
    }

    /// Whether these handles refer to the same preparation. Cloning a handle
    /// preserves its identity. Server statement IDs can repeat across connections
    /// or after a statement has been closed.
    #[must_use]
    pub fn same_preparation(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.metadata, &other.metadata)
    }

    /// Whether this is the last handle for this preparation. A driver retaining
    /// one registry handle may reclaim its VM when all caller handles are gone.
    #[must_use]
    pub fn is_last_handle(&self) -> bool {
        std::sync::Arc::strong_count(&self.metadata) == 1
    }

    /// Get the statement ID.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    /// Get the original SQL text.
    #[must_use]
    pub fn sql(&self) -> &str {
        &self.metadata.sql
    }

    /// Get the expected number of parameters.
    #[must_use]
    pub const fn param_count(&self) -> usize {
        self.param_count
    }

    /// Return the column names reported at preparation, if available.
    /// A server may reprepare after a schema change. The returned rows carry
    /// the column names for their own execution.
    #[must_use]
    pub fn columns(&self) -> Option<&[String]> {
        self.metadata.columns.as_deref()
    }

    /// Check if the provided parameters match the expected count.
    #[must_use]
    pub fn validate_params(&self, params: &[Value]) -> bool {
        params.len() == self.param_count
    }
}

/// A database connection capable of executing queries.
///
/// All operations are async and take a `Cx` context for cancellation/timeout support.
/// Implementations must be `Send + Sync` for use across async boundaries.
///
/// # Transaction Support
///
/// Use [`begin`](Connection::begin) or [`begin_with`](Connection::begin_with) to
/// start transactions. Transactions must be explicitly committed or rolled back.
///
/// # Example
///
/// ```rust,ignore
/// // Execute a simple query
/// let rows = conn.query(&cx, "SELECT * FROM users WHERE id = $1", &[Value::Int(1)]).await?;
///
/// // Use a transaction
/// let mut tx = conn.begin(&cx).await?;
/// tx.execute(&cx, "INSERT INTO logs (msg) VALUES ($1)", &[Value::Text("action".into())]).await?;
/// tx.commit(&cx).await?;
/// ```
/// SQL dialect enumeration for cross-database compatibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Dialect {
    /// PostgreSQL dialect (uses $1, $2 placeholders)
    #[default]
    Postgres,
    /// SQLite dialect (uses ?1, ?2 placeholders)
    Sqlite,
    /// MySQL dialect (uses ? placeholders)
    Mysql,
}

impl Dialect {
    /// Generate a placeholder for the given parameter index (1-based).
    pub fn placeholder(self, index: usize) -> String {
        match self {
            Dialect::Postgres => format!("${index}"),
            Dialect::Sqlite => format!("?{index}"),
            Dialect::Mysql => "?".to_string(),
        }
    }

    /// Get the string concatenation operator for this dialect.
    pub const fn concat_op(self) -> &'static str {
        match self {
            Dialect::Postgres | Dialect::Sqlite => "||",
            Dialect::Mysql => "", // MySQL uses CONCAT() function
        }
    }

    /// Check if this dialect supports ILIKE.
    pub const fn supports_ilike(self) -> bool {
        matches!(self, Dialect::Postgres)
    }

    /// Whether DDL takes part in transactions: on PostgreSQL and SQLite a
    /// `CREATE TABLE` inside a transaction is rolled back with it, on MySQL
    /// every DDL statement commits implicitly.
    pub const fn supports_transactional_ddl(self) -> bool {
        matches!(self, Dialect::Postgres | Dialect::Sqlite)
    }

    /// Quote an identifier for this dialect.
    ///
    /// Properly escapes embedded quote characters by doubling them:
    /// - For Postgres/SQLite: `"` becomes `""`
    /// - For MySQL: `` ` `` becomes ``` `` ```
    pub fn quote_identifier(self, name: &str) -> String {
        match self {
            Dialect::Postgres | Dialect::Sqlite => {
                let escaped = name.replace('"', "\"\"");
                format!("\"{escaped}\"")
            }
            Dialect::Mysql => {
                let escaped = name.replace('`', "``");
                format!("`{escaped}`")
            }
        }
    }

    /// Quote a table reference that may be schema-qualified (`schema.table`):
    /// each dot-separated segment is quoted on its own. A reference that is
    /// already quoted (starts with `"` or `` ` ``) is returned unchanged, so
    /// callers can pass through pre-quoted names.
    pub fn quote_table(self, name: &str) -> String {
        if name.starts_with('"') || name.starts_with('`') {
            return name.to_string();
        }
        name.split('.')
            .map(|segment| self.quote_identifier(segment))
            .collect::<Vec<_>>()
            .join(".")
    }
}

/// Budget and timeout semantics (`bd-x6jl.4`)
/// ============================================
///
/// A `Cx` carries an optional [`crate::Budget`] deadline. Components that wait
/// (pool) or loop over statements (session) must honor the earlier of their
/// own timeout and that deadline, and must surface exhaustion as a
/// `Timeout`-kind error (retryable), never as a partial durable state.
///
/// | Operation | Outcome at exhaustion | Atomicity | Server-side cancel |
/// |---|---|---|---|
/// | `Pool::acquire` | `Err(PoolError{Timeout})` at exactly `min(acquire_timeout, budget)` | n/a (no statement issued) | n/a |
/// | `Session::flush` | `Err(Error::Timeout)` at the next statement boundary | transactional: rollback restores pre-flush state | SQLite: none (in-memory/instant); Postgres/MySQL: statement runs to completion, then gate fires |
/// | `Session::commit` | `Err(Error::Timeout)` before `COMMIT` is issued | transaction stays open; caller rolls back | same note |
/// | `retry_transaction` | deadline past → `Err(RetriesExhausted)`; cancelled → `Cancelled` immediately | best-effort rollback | same note |
/// | Long-running query | driver-dependent; C SQLite lacks `sqlite3_interrupt` (queries run to completion); `pg_cancel_backend`/`KILL QUERY` require a second connection | driver-dependent | yes on Postgres/MySQL with a second connection |
///
/// Enforcement is cooperative: statement-boundary gates call
/// [`Cx::checkpoint`] / read [`Cx::budget`], and a budget deadline that has
/// already passed fails the gate before the next statement executes.
pub trait Connection: Send + Sync {
    /// The transaction type returned by this connection.
    type Tx<'conn>: TransactionOps
    where
        Self: 'conn;

    /// Get the SQL dialect for this connection.
    ///
    /// This is used by query builders to generate dialect-specific SQL.
    /// Defaults to Postgres for backwards compatibility.
    fn dialect(&self) -> Dialect {
        Dialect::Postgres
    }

    /// Reserve this physical session for one migration runner and arm its
    /// advisory-lock cleanup before the first lock-acquisition query.
    ///
    /// Native drivers must reject overlapping migration leases on shared
    /// handles, and return an owner that disconnects and quarantines the session
    /// if dropped before acknowledged unlock. Acquisition itself must not leave
    /// a reservation behind when its future is cancelled or dropped. Wrappers
    /// must forward this hook to the actual driver.
    ///
    /// SQLite uses transaction/file locking and needs no session-level lease.
    /// Other dialects refuse by default rather than silently leaking locks from
    /// a driver that has no synchronous abandonment mechanism.
    fn acquire_migration_lease(
        &self,
        cx: &Cx,
    ) -> impl Future<Output = Outcome<MigrationLease, crate::Error>> + Send {
        async move {
            if let Some(reason) = crate::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            if self.dialect() == Dialect::Sqlite {
                Outcome::Ok(MigrationLease::new(|_| {}))
            } else {
                Outcome::Err(crate::Error::Custom(
                    "native migrations require a driver-owned migration lease".to_string(),
                ))
            }
        }
    }

    /// Execute a query and return all rows.
    fn query(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, crate::Error>> + Send;

    /// Execute a query and return the first row, if any.
    fn query_one(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, crate::Error>> + Send;

    /// Execute a statement (INSERT, UPDATE, DELETE) and return rows affected.
    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, crate::Error>> + Send;

    /// Execute an INSERT and return the last inserted ID.
    ///
    /// For PostgreSQL, this typically uses RETURNING to get the inserted ID.
    /// The exact behavior depends on the driver implementation.
    fn insert(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<i64, crate::Error>> + Send;

    /// Execute multiple statements in a batch.
    ///
    /// Returns the number of rows affected by each statement.
    /// The statements are executed sequentially but may be optimized
    /// by the driver for better performance.
    fn batch(
        &self,
        cx: &Cx,
        statements: &[(String, Vec<Value>)],
    ) -> impl Future<Output = Outcome<Vec<u64>, crate::Error>> + Send;

    /// Begin a transaction with default isolation level (ReadCommitted).
    fn begin(&self, cx: &Cx) -> impl Future<Output = Outcome<Self::Tx<'_>, crate::Error>> + Send;

    /// Begin a transaction for a schema change that may rebuild SQLite tables.
    ///
    /// SQLite drivers must save the connection's `foreign_keys` setting, disable
    /// it outside the transaction, and restore it after commit, rollback, or
    /// drop, including cancellation. The returned transaction must also roll
    /// back on drop. Callers must validate `PRAGMA foreign_key_check` before
    /// committing a rebuild and must not execute transaction-control statements
    /// inside this transaction.
    ///
    /// Other dialects use a normal transaction. The default refuses SQLite so
    /// an adapter cannot accidentally bypass the driver's cleanup guard;
    /// connection wrappers must forward this method to their inner driver.
    /// If restoration fails after a successful commit, the changes can already
    /// be durable even though finalization returns an error. A driver must
    /// prevent reuse of a connection whose cleanup failed.
    fn begin_schema_change(
        &self,
        cx: &Cx,
    ) -> impl Future<Output = Outcome<Self::Tx<'_>, crate::Error>> + Send {
        async move {
            if let Some(reason) = crate::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            if self.dialect() == crate::Dialect::Sqlite {
                return Outcome::Err(crate::Error::Custom(
                    "SQLite schema changes require a driver-owned cleanup guard".to_string(),
                ));
            }
            self.begin(cx).await
        }
    }

    /// Begin a transaction with a specific isolation level.
    fn begin_with(
        &self,
        cx: &Cx,
        isolation: IsolationLevel,
    ) -> impl Future<Output = Outcome<Self::Tx<'_>, crate::Error>> + Send;

    /// Whether this connection can start transactions in `mode`.
    ///
    /// The default accepts only [`TransactionMode::Default`]. Drivers override
    /// this to advertise their locking forms (SQLite family) or that their
    /// native transactions are already MVCC-concurrent (PostgreSQL, MySQL).
    fn supports_transaction_mode(&self, mode: TransactionMode) -> bool {
        matches!(mode, TransactionMode::Default)
    }

    /// Begin a transaction with explicit [`TransactionOptions`].
    ///
    /// The default implementation refuses any mode the connection does not
    /// advertise via [`Connection::supports_transaction_mode`] (returning
    /// [`crate::TransactionErrorKind::UnsupportedMode`]) and otherwise
    /// delegates to [`Connection::begin_with`]. Drivers whose supported modes
    /// change the `BEGIN` statement (FrankenSQLite `BEGIN CONCURRENT`, SQLite
    /// `BEGIN IMMEDIATE`/`EXCLUSIVE`/`DEFERRED`) override it.
    fn begin_with_options(
        &self,
        cx: &Cx,
        options: TransactionOptions,
    ) -> impl Future<Output = Outcome<Self::Tx<'_>, crate::Error>> + Send {
        async move {
            if !self.supports_transaction_mode(options.mode) {
                return Outcome::Err(crate::Error::unsupported_transaction_mode(
                    options.mode,
                    self.dialect(),
                ));
            }
            self.begin_with(cx, options.isolation).await
        }
    }

    /// Commit a transaction managed directly on this connection.
    ///
    /// Higher-level owners such as a Session use this after issuing `BEGIN`
    /// through [`Connection::execute`]. Transactions returned by
    /// [`Connection::begin`] must use [`TransactionOps::commit`] instead.
    ///
    /// Success means the database acknowledged a commit. Drivers whose
    /// protocol can acknowledge a rollback in response to `COMMIT` must
    /// override this method instead of discarding that acknowledgement in a
    /// rows-affected count. [`crate::TransactionErrorKind::AlreadyRolledBack`]
    /// means the database definitively rolled back and has no active
    /// transaction, so the owner can reconcile its local state.
    ///
    /// The default executes `COMMIT`. Connection wrappers must forward this
    /// hook to preserve their inner driver's finalization semantics.
    fn commit_transaction(
        &self,
        cx: &Cx,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send {
        async move { self.execute(cx, "COMMIT", &[]).await.map(|_| ()) }
    }

    /// Roll back a transaction managed directly on this connection.
    ///
    /// Success means the database acknowledged the rollback. The default
    /// executes `ROLLBACK`; connection wrappers must forward this hook to
    /// preserve their inner driver's finalization semantics. Transactions
    /// returned by [`Connection::begin`] use [`TransactionOps::rollback`].
    fn rollback_transaction(
        &self,
        cx: &Cx,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send {
        async move { self.execute(cx, "ROLLBACK", &[]).await.map(|_| ()) }
    }

    /// Prepare a statement for repeated execution.
    ///
    /// Prepared statements are cached by the driver and can be executed
    /// multiple times with different parameters efficiently.
    fn prepare(
        &self,
        cx: &Cx,
        sql: &str,
    ) -> impl Future<Output = Outcome<PreparedStatement, crate::Error>> + Send;

    /// Execute a prepared statement and return all rows.
    fn query_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, crate::Error>> + Send;

    /// Execute a prepared statement (INSERT, UPDATE, DELETE) and return rows affected.
    fn execute_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, crate::Error>> + Send;

    /// Release any backend resources held for an explicitly prepared statement.
    ///
    /// Server-backed handles and their clones can no longer execute after
    /// successful release. Drivers that prepare transiently and retain just the
    /// SQL need no cleanup. Drivers that allocate server statements override
    /// this default. Call this on the connection that prepared the handle.
    fn close_prepared(
        &self,
        cx: &Cx,
        _stmt: &PreparedStatement,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send {
        std::future::ready(match crate::cancel_requested(cx) {
            Some(reason) => Outcome::Cancelled(reason),
            None => Outcome::Ok(()),
        })
    }

    /// Check if the connection is still valid by sending a ping.
    fn ping(&self, cx: &Cx) -> impl Future<Output = Outcome<(), crate::Error>> + Send;

    /// Validate an idle connection before a pool gives it to another borrower.
    ///
    /// This hook runs on every reused connection, including when the pool's
    /// optional health probe is disabled. `check_connection` requests that
    /// probe; disabling it must not bypass a driver's local reuse safeguards.
    /// For example, an unfinished transaction must not expose the previous
    /// borrower's uncommitted work to the next borrower.
    ///
    /// The default performs the requested ping. Drivers may reject unsuitable
    /// state or reset it, provided cancellation and the original acquisition
    /// deadline remain effective throughout. An error retires the connection;
    /// cancellation, panic, or an interrupted validation also prevent reuse.
    /// The hook is never called while the pool's internal mutex is held.
    /// Wrappers must forward it to preserve their underlying driver's checks.
    fn validate_for_pool(
        &self,
        cx: &Cx,
        check_connection: bool,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send {
        async move {
            if let Some(reason) = crate::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            if check_connection {
                self.ping(cx).await
            } else {
                Outcome::Ok(())
            }
        }
    }

    /// Check if the connection is still valid (alias for ping that returns bool).
    fn is_valid(&self, cx: &Cx) -> impl Future<Output = bool> + Send {
        async {
            match self.ping(cx).await {
                Outcome::Ok(()) => true,
                Outcome::Err(_) | Outcome::Cancelled(_) | Outcome::Panicked(_) => false,
            }
        }
    }

    /// Close the connection gracefully.
    fn close(self, cx: &Cx) -> impl Future<Output = Result<()>> + Send;

    /// Close the connection as part of pool retirement.
    ///
    /// The pool uses this method for graceful teardown (shutdown, idle
    /// eviction, max-lifetime expiry, and failed checkout validation) after
    /// removing the connection from admission. It is never awaited while the
    /// pool's internal mutex is held. Returning a healthy connection to the
    /// idle queue does not call this method.
    ///
    /// Cancellation, acquisition deadline expiry, synchronous retirement grace
    /// expiry, or dropping an in-flight checkout may instead drop the connection
    /// or its owning close future. Synchronous pool cleanup uses the configured
    /// acquisition timeout as one grace for the entire retirement batch.
    /// Implementations must release their resources on drop even when this
    /// hook never starts or completes. The pool keeps the connection accounted
    /// as active until that resource drop finishes; it never reuses a connection
    /// whose validation or retirement was interrupted.
    ///
    /// The default simply delegates to [`Connection::close`], so callers that
    /// close a connection they own directly see no behavioral change. Drivers
    /// may override this with a cheaper teardown path — for example skipping a
    /// close-time WAL checkpoint to avoid contention when many pooled
    /// connections retire at once — provided all committed data remains
    /// durable and recoverable by the next open.
    fn close_for_pool(self, cx: &Cx) -> impl Future<Output = Result<()>> + Send
    where
        Self: Sized,
    {
        self.close(cx)
    }

    /// Try to finish pool retirement without an asynchronous runtime.
    ///
    /// Synchronous drivers may return `Break(result)` after consuming the
    /// connection and releasing its resources. Otherwise return
    /// `Continue(self)` without changing the connection; the pool will use
    /// [`Connection::close_for_pool`] with its normal runtime and deadline.
    /// The pool does not poll and discard a potentially pending close future.
    ///
    /// This hook has the same durability and drop obligations as
    /// `close_for_pool`. It must not require a runtime or await network work.
    /// A failed synchronous close is still a completed retirement, reported
    /// as `Break(Err(error))`, never a request to retry closing the resource.
    fn try_close_for_pool(self) -> std::ops::ControlFlow<Result<()>, Self>
    where
        Self: Sized,
    {
        std::ops::ControlFlow::Continue(self)
    }
}

/// Trait for transaction operations.
///
/// This trait defines the interface for database transactions with
/// support for savepoints. Transactions must be explicitly committed
/// or rolled back; dropping without commit triggers automatic rollback.
///
/// # Savepoints
///
/// Savepoints allow partial rollback within a transaction:
///
/// ```rust,ignore
/// let mut tx = conn.begin(&cx).await?;
/// tx.execute(&cx, "INSERT INTO t1 (a) VALUES (1)", &[]).await?;
/// tx.savepoint(&cx, "sp1").await?;
/// tx.execute(&cx, "INSERT INTO t1 (a) VALUES (2)", &[]).await?;
/// tx.rollback_to(&cx, "sp1").await?;  // Rollback only the second insert
/// tx.commit(&cx).await?;  // Only first insert is committed
/// ```
pub trait TransactionOps: Send {
    /// Execute a query within this transaction.
    fn query(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, crate::Error>> + Send;

    /// Execute a query and return the first row, if any.
    fn query_one(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, crate::Error>> + Send;

    /// Execute a statement within this transaction.
    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, crate::Error>> + Send;

    /// Create a savepoint within this transaction.
    ///
    /// Savepoints allow partial rollback without aborting the entire transaction.
    fn savepoint(
        &self,
        cx: &Cx,
        name: &str,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send;

    /// Rollback to a previously created savepoint.
    ///
    /// All changes made after the savepoint are discarded, but the transaction
    /// remains active and changes before the savepoint are preserved.
    fn rollback_to(
        &self,
        cx: &Cx,
        name: &str,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send;

    /// Release a savepoint, making the changes permanent within the transaction.
    ///
    /// This frees resources associated with the savepoint but does not commit
    /// changes to the database (that happens when the transaction commits).
    fn release(
        &self,
        cx: &Cx,
        name: &str,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send;

    /// Commit the transaction, making all changes permanent.
    fn commit(self, cx: &Cx) -> impl Future<Output = Outcome<(), crate::Error>> + Send;

    /// Rollback the transaction, discarding all changes.
    fn rollback(self, cx: &Cx) -> impl Future<Output = Outcome<(), crate::Error>> + Send;
}

/// A database transaction (concrete implementation).
///
/// Transactions provide ACID guarantees and can be committed or rolled back.
/// If dropped without committing, the transaction is automatically rolled back.
///
/// This is a concrete type used by the default transaction implementation.
/// Driver-specific implementations may use their own types that implement
/// [`TransactionOps`].
pub struct Transaction<'conn> {
    /// The underlying connection
    conn: &'conn dyn TransactionInternal,
    /// Whether this transaction has been finalized (committed or rolled back)
    finalized: bool,
}

/// Internal trait for transaction operations (object-safe subset).
///
/// This trait provides a boxed-future version of TransactionOps for
/// use with trait objects.
pub trait TransactionInternal: Send + Sync {
    /// Execute a query.
    fn query_internal(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> std::pin::Pin<Box<dyn Future<Output = Outcome<Vec<Row>, crate::Error>> + Send + '_>>;

    /// Execute a query and return first row.
    fn query_one_internal(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> std::pin::Pin<Box<dyn Future<Output = Outcome<Option<Row>, crate::Error>> + Send + '_>>;

    /// Execute a statement.
    fn execute_internal(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> std::pin::Pin<Box<dyn Future<Output = Outcome<u64, crate::Error>> + Send + '_>>;

    /// Create a savepoint.
    fn savepoint_internal(
        &self,
        cx: &Cx,
        name: &str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Outcome<(), crate::Error>> + Send + '_>>;

    /// Rollback to a savepoint.
    fn rollback_to_internal(
        &self,
        cx: &Cx,
        name: &str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Outcome<(), crate::Error>> + Send + '_>>;

    /// Release a savepoint.
    fn release_internal(
        &self,
        cx: &Cx,
        name: &str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Outcome<(), crate::Error>> + Send + '_>>;

    /// Commit the transaction.
    fn commit_internal(
        &self,
        cx: &Cx,
    ) -> std::pin::Pin<Box<dyn Future<Output = Outcome<(), crate::Error>> + Send + '_>>;

    /// Rollback the transaction.
    fn rollback_internal(
        &self,
        cx: &Cx,
    ) -> std::pin::Pin<Box<dyn Future<Output = Outcome<(), crate::Error>> + Send + '_>>;
}

impl<'conn> Transaction<'conn> {
    /// Create a new transaction wrapper.
    ///
    /// This is typically called by the driver, not by users directly.
    pub fn new(conn: &'conn dyn TransactionInternal) -> Self {
        Self {
            conn,
            finalized: false,
        }
    }

    /// Check if this transaction has been finalized.
    #[must_use]
    pub const fn is_finalized(&self) -> bool {
        self.finalized
    }
}

impl TransactionOps for Transaction<'_> {
    fn query(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, crate::Error>> + Send {
        self.conn.query_internal(cx, sql, params)
    }

    fn query_one(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, crate::Error>> + Send {
        self.conn.query_one_internal(cx, sql, params)
    }

    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, crate::Error>> + Send {
        self.conn.execute_internal(cx, sql, params)
    }

    fn savepoint(
        &self,
        cx: &Cx,
        name: &str,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send {
        self.conn.savepoint_internal(cx, name)
    }

    fn rollback_to(
        &self,
        cx: &Cx,
        name: &str,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send {
        self.conn.rollback_to_internal(cx, name)
    }

    fn release(
        &self,
        cx: &Cx,
        name: &str,
    ) -> impl Future<Output = Outcome<(), crate::Error>> + Send {
        self.conn.release_internal(cx, name)
    }

    async fn commit(mut self, cx: &Cx) -> Outcome<(), crate::Error> {
        self.finalized = true;
        self.conn.commit_internal(cx).await
    }

    async fn rollback(mut self, cx: &Cx) -> Outcome<(), crate::Error> {
        self.finalized = true;
        self.conn.rollback_internal(cx).await
    }
}

use std::future::Future;

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if !self.finalized {
            // Transaction was not committed/rolled back explicitly.
            // The actual rollback happens at the protocol level when the
            // connection detects an unfinalized transaction scope.
            // We can't do async in drop, so we just mark it here.
        }
    }
}

/// Configuration for database connections.
#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    /// Connection string or URL
    pub url: String,
    /// Connection timeout in milliseconds
    pub connect_timeout_ms: u64,
    /// Query timeout in milliseconds
    pub query_timeout_ms: u64,
    /// SSL mode
    pub ssl_mode: SslMode,
    /// Application name for connection identification
    pub application_name: Option<String>,
}

/// SSL connection mode.
#[derive(Debug, Clone, Copy, Default)]
pub enum SslMode {
    /// Never use SSL
    Disable,
    /// Prefer SSL but allow non-SSL
    #[default]
    Prefer,
    /// Require SSL
    Require,
    /// Verify server certificate
    VerifyCa,
    /// Verify server certificate and hostname
    VerifyFull,
}

impl Default for ConnectionConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            connect_timeout_ms: 30_000,
            query_timeout_ms: 30_000,
            ssl_mode: SslMode::default(),
            application_name: None,
        }
    }
}

impl ConnectionConfig {
    /// Create a new connection config with the given URL.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            ..Default::default()
        }
    }

    /// Set the connection timeout.
    pub fn connect_timeout(mut self, ms: u64) -> Self {
        self.connect_timeout_ms = ms;
        self
    }

    /// Set the query timeout.
    pub fn query_timeout(mut self, ms: u64) -> Self {
        self.query_timeout_ms = ms;
        self
    }

    /// Set the SSL mode.
    pub fn ssl_mode(mut self, mode: SslMode) -> Self {
        self.ssl_mode = mode;
        self
    }

    /// Set the application name.
    pub fn application_name(mut self, name: impl Into<String>) -> Self {
        self.application_name = Some(name.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_isolation_level_default() {
        let level = IsolationLevel::default();
        assert_eq!(level, IsolationLevel::ReadCommitted);
    }

    #[test]
    fn test_isolation_level_as_sql() {
        assert_eq!(IsolationLevel::ReadUncommitted.as_sql(), "READ UNCOMMITTED");
        assert_eq!(IsolationLevel::ReadCommitted.as_sql(), "READ COMMITTED");
        assert_eq!(IsolationLevel::RepeatableRead.as_sql(), "REPEATABLE READ");
        assert_eq!(IsolationLevel::Serializable.as_sql(), "SERIALIZABLE");
    }

    #[test]
    fn test_prepared_statement_new() {
        let stmt = PreparedStatement::new(1, "SELECT * FROM users WHERE id = $1".to_string(), 1);
        assert_eq!(stmt.id(), 1);
        assert_eq!(stmt.sql(), "SELECT * FROM users WHERE id = $1");
        assert_eq!(stmt.param_count(), 1);
        assert!(stmt.columns().is_none());
    }

    #[test]
    fn test_prepared_statement_with_columns() {
        let stmt = PreparedStatement::with_columns(
            2,
            "SELECT id, name FROM users".to_string(),
            0,
            vec!["id".to_string(), "name".to_string()],
        );
        assert_eq!(stmt.id(), 2);
        assert_eq!(stmt.param_count(), 0);
        assert_eq!(
            stmt.columns(),
            Some(&["id".to_string(), "name".to_string()][..])
        );
    }

    #[test]
    fn test_prepared_statement_validate_params() {
        let stmt = PreparedStatement::new(1, "SELECT $1, $2".to_string(), 2);

        assert!(!stmt.validate_params(&[]));
        assert!(!stmt.validate_params(&[Value::Int(1)]));
        assert!(stmt.validate_params(&[Value::Int(1), Value::Int(2)]));
        assert!(!stmt.validate_params(&[Value::Int(1), Value::Int(2), Value::Int(3)]));
    }

    #[test]
    fn test_ssl_mode_default() {
        let mode = SslMode::default();
        assert!(matches!(mode, SslMode::Prefer));
    }

    #[test]
    fn transaction_mode_begin_statements_per_dialect() {
        use TransactionMode::*;
        // SQLite family: every mode has a BEGIN form (Concurrent is FrankenSQLite-only,
        // which drivers gate via supports_transaction_mode).
        assert_eq!(Default.begin_statement(Dialect::Sqlite), Some("BEGIN"));
        assert_eq!(
            Concurrent.begin_statement(Dialect::Sqlite),
            Some("BEGIN CONCURRENT")
        );
        assert_eq!(
            Immediate.begin_statement(Dialect::Sqlite),
            Some("BEGIN IMMEDIATE")
        );
        assert_eq!(
            Exclusive.begin_statement(Dialect::Sqlite),
            Some("BEGIN EXCLUSIVE")
        );
        assert_eq!(
            Deferred.begin_statement(Dialect::Sqlite),
            Some("BEGIN DEFERRED")
        );
        // MVCC servers: Concurrent is their default; the SQLite locking forms do not exist.
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            assert_eq!(Default.begin_statement(dialect), Some("BEGIN"));
            assert_eq!(Concurrent.begin_statement(dialect), Some("BEGIN"));
            assert_eq!(Immediate.begin_statement(dialect), None);
            assert_eq!(Exclusive.begin_statement(dialect), None);
            assert_eq!(Deferred.begin_statement(dialect), None);
        }
    }

    #[test]
    fn transaction_options_builders() {
        let opts = TransactionOptions::new();
        assert_eq!(opts.isolation, IsolationLevel::ReadCommitted);
        assert_eq!(opts.mode, TransactionMode::Default);
        assert_eq!(TransactionOptions::default(), opts);

        let concurrent = TransactionOptions::concurrent();
        assert_eq!(concurrent.mode, TransactionMode::Concurrent);

        let custom = TransactionOptions::new()
            .with_isolation(IsolationLevel::Serializable)
            .with_mode(TransactionMode::Immediate);
        assert_eq!(custom.isolation, IsolationLevel::Serializable);
        assert_eq!(custom.mode, TransactionMode::Immediate);
    }

    #[test]
    fn unsupported_transaction_mode_error_names_mode_and_hint() {
        let err = crate::Error::unsupported_transaction_mode(
            TransactionMode::Concurrent,
            Dialect::Sqlite,
        );
        let text = err.to_string();
        assert!(text.contains("concurrent"), "{text}");
        assert!(
            text.contains("frankensqlite"),
            "points at the driver that supports it: {text}"
        );
        match err {
            crate::Error::Transaction(t) => {
                assert_eq!(t.kind, crate::error::TransactionErrorKind::UnsupportedMode);
            }
            other => panic!("expected transaction error, got {other:?}"),
        }
    }

    #[test]
    fn test_connection_config_builder() {
        let config = ConnectionConfig::new("postgres://localhost/test")
            .connect_timeout(5000)
            .query_timeout(10000)
            .ssl_mode(SslMode::Require)
            .application_name("test_app");

        assert_eq!(config.url, "postgres://localhost/test");
        assert_eq!(config.connect_timeout_ms, 5000);
        assert_eq!(config.query_timeout_ms, 10000);
        assert!(matches!(config.ssl_mode, SslMode::Require));
        assert_eq!(config.application_name, Some("test_app".to_string()));
    }

    #[test]
    fn test_connection_config_default() {
        let config = ConnectionConfig::default();
        assert_eq!(config.url, "");
        assert_eq!(config.connect_timeout_ms, 30_000);
        assert_eq!(config.query_timeout_ms, 30_000);
        assert!(matches!(config.ssl_mode, SslMode::Prefer));
        assert!(config.application_name.is_none());
    }
}
