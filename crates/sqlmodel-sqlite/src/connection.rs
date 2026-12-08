//! SQLite connection implementation.
//!
//! This module provides safe wrappers around SQLite's C API and implements
//! the Connection trait from sqlmodel-core.
//!
//! # Console Integration
//!
//! When the `console` feature is enabled, the connection can report status
//! during operations. Use the `ConsoleAware` trait to attach a console.
//!
//! ```rust,ignore
//! use sqlmodel_sqlite::SqliteConnection;
//! use sqlmodel_console::{SqlModelConsole, ConsoleAware};
//! use std::sync::Arc;
//!
//! let console = Arc::new(SqlModelConsole::new());
//! let mut conn = SqliteConnection::open_memory().unwrap();
//! conn.set_console(Some(console));
//! ```

// Allow casts in FFI code where we need to match C types exactly
#![allow(clippy::cast_possible_truncation)]
#![allow(clippy::cast_sign_loss)]
#![allow(clippy::cast_lossless)]
#![allow(clippy::result_large_err)] // Error type is defined in sqlmodel-core
#![allow(clippy::borrow_as_ptr)] // FFI requires raw pointers
#![allow(clippy::if_not_else)] // Clearer for error handling
#![allow(clippy::implicit_clone)] // Minor optimization
#![allow(clippy::map_unwrap_or)] // Clearer for optional formatting
#![allow(clippy::redundant_closure)] // format_value requires context

use crate::ffi;
use crate::types;
use sqlmodel_core::{
    Connection, Cx, Dialect, Error, IsolationLevel, Outcome, PreparedStatement, Row,
    TransactionMode, TransactionOps, TransactionOptions, Value,
    error::{
        ConfigError, ConnectionError, ConnectionErrorKind, QueryError, QueryErrorKind, TypeError,
    },
    row::ColumnInfo,
};
use std::collections::HashMap;
use std::ffi::{CStr, CString, c_int};
use std::future::Future;
use std::num::NonZeroUsize;
use std::ptr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub use sqlmodel_core::error::SqliteErrorCode;

/// Return exact native SQLite result codes retained on a driver error.
///
/// Errors produced before SQLite is called (for example, SQL containing a NUL
/// byte) and SQLModel lifecycle errors have no native result code and return
/// `None`.
#[must_use]
pub fn sqlite_error_code(error: &Error) -> Option<SqliteErrorCode> {
    std::error::Error::source(error)?
        .downcast_ref::<SqliteErrorCode>()
        .copied()
}

#[cfg(feature = "console")]
use sqlmodel_console::{ConsoleAware, SqlModelConsole};

/// Configuration for opening SQLite connections.
#[derive(Debug, Clone)]
pub struct SqliteConfig {
    /// Path to the database file, or ":memory:" for in-memory database.
    pub path: String,
    /// Open flags (read-only, read-write, create, etc.)
    pub flags: OpenFlags,
    /// Busy timeout in milliseconds.
    pub busy_timeout_ms: u32,
}

/// Flags controlling how the database is opened.
#[derive(Debug, Clone, Copy, Default)]
pub struct OpenFlags {
    /// Open for reading only.
    pub read_only: bool,
    /// Open for reading and writing.
    pub read_write: bool,
    /// Create the database if it doesn't exist.
    pub create: bool,
    /// Enable URI filename interpretation.
    pub uri: bool,
    /// Open in multi-thread mode (connections not shared between threads).
    pub no_mutex: bool,
    /// Open in serialized mode (connections can be shared).
    pub full_mutex: bool,
    /// Enable shared cache mode (except for a plain `:memory:` database, which
    /// SQLite always keeps private).
    pub shared_cache: bool,
    /// Explicitly disable shared cache mode. Private cache is also the default
    /// when `shared_cache` is false, so process-global SQLite configuration
    /// cannot silently change a connection's cache mode.
    pub private_cache: bool,
}

impl OpenFlags {
    /// Create flags for read-only access.
    pub fn read_only() -> Self {
        Self {
            read_only: true,
            ..Default::default()
        }
    }

    /// Create flags for read-write access (database must exist).
    pub fn read_write() -> Self {
        Self {
            read_write: true,
            ..Default::default()
        }
    }

    /// Create flags for read-write access with creation if needed.
    pub fn create_read_write() -> Self {
        Self {
            read_write: true,
            create: true,
            ..Default::default()
        }
    }

    fn to_sqlite_flags(self) -> c_int {
        let mut flags = 0;

        if self.read_only {
            flags |= ffi::SQLITE_OPEN_READONLY;
        }
        if self.read_write {
            flags |= ffi::SQLITE_OPEN_READWRITE;
        }
        if self.create {
            flags |= ffi::SQLITE_OPEN_CREATE;
        }
        if self.uri {
            flags |= ffi::SQLITE_OPEN_URI;
        }
        if self.no_mutex {
            flags |= ffi::SQLITE_OPEN_NOMUTEX;
        }
        if self.full_mutex {
            flags |= ffi::SQLITE_OPEN_FULLMUTEX;
        }
        if self.shared_cache {
            flags |= ffi::SQLITE_OPEN_SHAREDCACHE;
        } else {
            // A private cache is the fail-closed default. Besides matching
            // SQLite's normal default, an explicit flag prevents a process-wide
            // sqlite3_enable_shared_cache() call elsewhere from silently
            // changing this connection's backup-safety contract. A URI
            // `cache=` parameter can still override this flag and is inspected
            // from SQLite's parsed filename after open.
            flags |= ffi::SQLITE_OPEN_PRIVATECACHE;
        }

        // Default to read-write if no mode specified
        if flags & (ffi::SQLITE_OPEN_READONLY | ffi::SQLITE_OPEN_READWRITE) == 0 {
            flags |= ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE;
        }

        flags
    }
}

impl Default for SqliteConfig {
    fn default() -> Self {
        Self {
            path: ":memory:".to_string(),
            flags: OpenFlags::create_read_write(),
            busy_timeout_ms: 5000,
        }
    }
}

impl SqliteConfig {
    /// Create a new config for a file-based database.
    pub fn file(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            flags: OpenFlags::create_read_write(),
            busy_timeout_ms: 5000,
        }
    }

    /// Create a new config for an in-memory database.
    pub fn memory() -> Self {
        Self::default()
    }

    /// Set open flags.
    pub fn flags(mut self, flags: OpenFlags) -> Self {
        self.flags = flags;
        self
    }

    /// Set busy timeout.
    pub fn busy_timeout(mut self, ms: u32) -> Self {
        self.busy_timeout_ms = ms;
        self
    }
}

/// The owning connection mutex serializes every use and finalization.
struct NativeStatement(*mut ffi::sqlite3_stmt);

impl Drop for NativeStatement {
    fn drop(&mut self) {
        // SAFETY: this wrapper uniquely owns a successful prepare_v2 result.
        unsafe { ffi::sqlite3_finalize(self.0) };
    }
}

enum ResultRows {
    All,
    First,
}

enum StatementSource<'a> {
    Sql(&'a str),
    Prepared(&'a PreparedStatement),
}

impl<'a> StatementSource<'a> {
    fn sql(&self) -> &'a str {
        match self {
            Self::Sql(sql) => sql,
            Self::Prepared(handle) => handle.sql(),
        }
    }
}

enum StatementUse<'a> {
    Transient(NativeStatement),
    Reusable(&'a NativeStatement),
}

impl StatementUse<'_> {
    fn raw(&self) -> *mut ffi::sqlite3_stmt {
        match self {
            Self::Transient(stmt) => stmt.0,
            Self::Reusable(stmt) => stmt.0,
        }
    }
}

impl Drop for StatementUse<'_> {
    fn drop(&mut self) {
        if let Self::Reusable(stmt) = self {
            // SAFETY: the live registry entry is borrowed under the connection
            // lock. reset reports the preceding step's error, already captured.
            unsafe {
                ffi::sqlite3_reset(stmt.0);
                ffi::sqlite3_clear_bindings(stmt.0);
            }
        }
    }
}

/// Inner state of the SQLite connection, protected by a mutex for thread safety.
struct SqliteInner {
    db: *mut ffi::sqlite3,
    prepared: HashMap<u64, (PreparedStatement, NativeStatement)>,
    cursor: Option<NativeStatement>,
    next_statement_id: u64,
    transaction_owner: Option<Arc<()>>,
    cleanup_failed: bool,
}

impl SqliteInner {
    fn prepared_vm(&self, handle: &PreparedStatement) -> Result<&NativeStatement, Error> {
        self.prepared
            .get(&handle.id())
            .filter(|(registered, _)| registered.same_preparation(handle))
            .map(|(_, vm)| vm)
            .ok_or_else(|| {
                Error::Custom(format!("unknown SQLite prepared statement {}", handle.id()))
            })
    }

    fn bound_statement(
        &self,
        source: &StatementSource<'_>,
        params: &[Value],
    ) -> Result<StatementUse<'_>, Error> {
        let statement = match source {
            StatementSource::Sql(sql) => {
                StatementUse::Transient(NativeStatement(prepare_stmt(self.db, sql)?))
            }
            StatementSource::Prepared(handle) => StatementUse::Reusable(self.prepared_vm(handle)?),
        };
        bind_stmt(self.db, source.sql(), statement.raw(), params)?;
        Ok(statement)
    }

    fn ensure_usable(&self) -> Result<(), Error> {
        if self.cleanup_failed {
            return Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Disconnected,
                message: "SQLite transaction cleanup failed; reopen the connection".to_string(),
                source: None,
            }));
        }
        Ok(())
    }

    fn ensure_owner(&self, owner: Option<&Arc<()>>) -> Result<(), Error> {
        match (&self.transaction_owner, owner) {
            (None, None) => Ok(()),
            (Some(expected), Some(actual)) if Arc::ptr_eq(expected, actual) => Ok(()),
            _ => Err(sqlite_transaction_error(
                "SQLite connection is owned by a typed transaction; use its transaction handle",
            )),
        }
    }

    fn ensure_access(&self, owner: Option<&Arc<()>>) -> Result<(), Error> {
        self.ensure_transaction_access(owner)?;
        if self.cursor.is_some() {
            return Err(Error::Custom(
                "SQLite read cursor is active on this connection".into(),
            ));
        }
        Ok(())
    }

    fn ensure_transaction_access(&self, owner: Option<&Arc<()>>) -> Result<(), Error> {
        self.ensure_usable()?;
        self.ensure_owner(owner)?;
        if owner.is_some() && !self.in_transaction() {
            return Err(sqlite_transaction_error(
                "SQLite transaction has ended; finalize or drop its handle before reuse",
            ));
        }
        Ok(())
    }

    fn in_transaction(&self) -> bool {
        // SAFETY: callers hold the live connection's mutex.
        unsafe { ffi::sqlite3_get_autocommit(self.db) == 0 }
    }
}

// SAFETY: SQLite handles can be safely sent between threads when using
// SQLITE_OPEN_FULLMUTEX (serialized mode) or when properly synchronized.
// We use a Mutex to ensure synchronization.
unsafe impl Send for SqliteInner {}

/// SQLite calls this on the thread that holds the connection mutex. Removing
/// the callback before releasing that mutex also bounds its borrow of the Cx.
struct StatementProgress<'a> {
    inner: &'a SqliteInner,
    _cx: &'a Cx,
}

impl<'a> StatementProgress<'a> {
    fn install(inner: &'a SqliteInner, cx: Option<&'a Cx>) -> Result<Option<Self>, Error> {
        let Some(cx) = cx else { return Ok(None) };
        // Cancellation may have arrived while waiting for the connection lock.
        if cx.is_cancel_requested() {
            return Err(Error::Cancelled);
        }
        unsafe extern "C" fn check(context: *mut std::ffi::c_void) -> c_int {
            // SAFETY: install borrows this Cx until Drop unregisters the handler.
            let cx = unsafe { &*context.cast::<Cx>() };
            c_int::from(cx.published_cancel_requested())
        }
        // SAFETY: the guard keeps the context live during synchronous SQLite
        // execution. No other operation can install or remove this callback.
        unsafe {
            ffi::sqlite3_progress_handler(
                inner.db,
                1000,
                Some(check),
                ptr::from_ref(cx).cast_mut().cast(),
            );
        }
        Ok(Some(Self { inner, _cx: cx }))
    }
}

impl Drop for StatementProgress<'_> {
    fn drop(&mut self) {
        // SAFETY: this guard drops before the live connection's mutex guard.
        unsafe { ffi::sqlite3_progress_handler(self.inner.db, 0, None, ptr::null_mut()) };
    }
}

fn statement_outcome<T>(cx: &Cx, run: impl FnOnce() -> Result<T, Error>) -> Outcome<T, Error> {
    if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
        return Outcome::Cancelled(reason);
    }
    match run() {
        Ok(value) => Outcome::Ok(value),
        Err(error) => {
            let interrupted = matches!(error, Error::Cancelled)
                || sqlite_error_code(&error)
                    .is_some_and(|code| code.primary() == ffi::SQLITE_INTERRUPT);
            if interrupted && let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            Outcome::Err(error)
        }
    }
}

/// A connection to a SQLite database.
///
/// This is a thread-safe wrapper around a SQLite database handle.
/// Typed transactions exclusively own database access until finalization or
/// drop. Other operations on this same connection fail before dispatch instead
/// of silently joining the transaction. Use the transaction handle for its
/// queries, or a separate connection for independent work.
///
/// Explicitly prepared statements retain a native SQLite VM. Use
/// [`Connection::close_prepared`] for deterministic release. The next explicit
/// preparation also reclaims VMs whose callers have dropped every handle.
pub struct SqliteConnection {
    inner: Mutex<SqliteInner>,
    path: String,
    uses_shared_cache: bool,
    /// Optional console for rich output
    #[cfg(feature = "console")]
    console: Option<Arc<SqlModelConsole>>,
}

impl SqliteConnection {
    /// Open a new SQLite connection with the given configuration.
    pub fn open(config: &SqliteConfig) -> Result<Self, Error> {
        if config.flags.shared_cache && config.flags.private_cache {
            return Err(Error::Config(ConfigError {
                message: "SQLite shared_cache and private_cache flags are mutually exclusive"
                    .to_string(),
                source: None,
            }));
        }
        let busy_timeout_ms = c_int::try_from(config.busy_timeout_ms).map_err(|_| {
            Error::Config(ConfigError {
                message: format!(
                    "SQLite busy timeout {}ms exceeds the native {}ms limit",
                    config.busy_timeout_ms,
                    c_int::MAX
                ),
                source: None,
            })
        })?;
        let c_path = CString::new(config.path.as_str()).map_err(|_| {
            Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Connect,
                message: "Invalid path: contains null byte".to_string(),
                source: None,
            })
        })?;

        let mut db: *mut ffi::sqlite3 = ptr::null_mut();
        let flags = config.flags.to_sqlite_flags();

        // SAFETY: We pass valid pointers and check the return value
        let rc = unsafe { ffi::sqlite3_open_v2(c_path.as_ptr(), &mut db, flags, ptr::null()) };

        if rc != ffi::SQLITE_OK {
            let error_code = sqlite_error_code_from_db(db, rc);
            let msg = if !db.is_null() {
                // SAFETY: db is valid, errmsg returns a valid C string
                unsafe {
                    let err_ptr = ffi::sqlite3_errmsg(db);
                    let msg = CStr::from_ptr(err_ptr).to_string_lossy().into_owned();
                    ffi::sqlite3_close(db);
                    msg
                }
            } else {
                ffi::error_string(rc).to_string()
            };

            return Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Connect,
                message: format!("Failed to open database: {}", msg),
                source: Some(Box::new(error_code)),
            }));
        }

        // Set busy timeout
        if busy_timeout_ms > 0 {
            // SAFETY: db is valid
            let busy_rc = unsafe { ffi::sqlite3_busy_timeout(db, busy_timeout_ms) };
            if busy_rc != ffi::SQLITE_OK {
                let error_code = sqlite_error_code_from_db(db, busy_rc);
                // SAFETY: db is valid; sqlite3_errmsg returns a valid NUL-terminated C string.
                let msg = unsafe { CStr::from_ptr(ffi::sqlite3_errmsg(db)) }
                    .to_string_lossy()
                    .into_owned();
                // SAFETY: db was opened successfully above and is not shared yet.
                unsafe { ffi::sqlite3_close(db) };
                return Err(Error::Connection(ConnectionError {
                    kind: ConnectionErrorKind::Connect,
                    message: format!("Failed to configure SQLite busy timeout: {msg}"),
                    source: Some(Box::new(error_code)),
                }));
            }
        }

        Ok(Self {
            inner: Mutex::new(SqliteInner {
                db,
                prepared: HashMap::new(),
                cursor: None,
                next_statement_id: 0,
                transaction_owner: None,
                cleanup_failed: false,
            }),
            path: config.path.clone(),
            uses_shared_cache: connection_uses_shared_cache(config),
            #[cfg(feature = "console")]
            console: None,
        })
    }

    /// Open an in-memory database.
    pub fn open_memory() -> Result<Self, Error> {
        Self::open(&SqliteConfig::memory())
    }

    /// Open a file-based database.
    pub fn open_file(path: impl Into<String>) -> Result<Self, Error> {
        Self::open(&SqliteConfig::file(path))
    }

    /// Get the database path.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Execute an unbound SQL script in order. Inside an explicit transaction,
    /// the caller is responsible for rolling it back if a statement fails.
    pub fn execute_raw(&self, sql: &str) -> Result<(), Error> {
        self.execute_raw_with_owner(sql, None)
    }

    fn execute_raw_with_owner(&self, sql: &str, owner: Option<&Arc<()>>) -> Result<(), Error> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(owner)?;
        execute_raw_locked(inner.db, sql)
    }

    /// Backup the current database to a destination path using the SQLite backup API.
    ///
    /// This opens (or creates) the destination database and performs an online backup
    /// from this connection's `main` database into the destination's `main` database.
    pub fn backup_to_path(&self, dest_path: impl AsRef<str>) -> Result<(), Error> {
        let dest = SqliteConnection::open(
            &SqliteConfig::file(dest_path.as_ref()).flags(OpenFlags::create_read_write()),
        )?;
        self.backup_to_connection(&dest)
    }

    /// Backup the current database to another open SQLite connection.
    ///
    /// The destination must not use SQLite shared-cache mode because this
    /// wrapper cannot coordinate other connections attached to that cache.
    pub fn backup_to_connection(&self, dest: &SqliteConnection) -> Result<(), Error> {
        if std::ptr::eq(self, dest) {
            return Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Connect,
                message: "SQLite backup source and destination must be different connections"
                    .to_string(),
                source: None,
            }));
        }
        // SQLite requires exclusive in-process access to a shared-cache
        // destination for the entire backup operation. This wrapper can lock
        // the two participating connections, but it cannot discover or lock a
        // third connection attached to the same shared cache. Reject that
        // configuration instead of exposing SQLite's documented mutex
        // deadlock/malfunction surface.
        if dest.uses_shared_cache {
            return Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Connect,
                message: "SQLite backup destinations cannot use shared-cache mode".to_string(),
                source: None,
            }));
        }
        let self_first = (std::ptr::from_ref(self) as usize) <= (std::ptr::from_ref(dest) as usize);
        let (source_guard, dest_guard) = if self_first {
            let source_guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let dest_guard = dest.inner.lock().unwrap_or_else(|e| e.into_inner());
            (source_guard, dest_guard)
        } else {
            let dest_guard = dest.inner.lock().unwrap_or_else(|e| e.into_inner());
            let source_guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            (source_guard, dest_guard)
        };

        source_guard.ensure_access(None)?;
        dest_guard.ensure_access(None)?;
        let source_db = source_guard.db;
        let dest_db = dest_guard.db;
        let source_busy_timeout_ms = sqlite_busy_timeout_ms(source_db)?;
        let dest_busy_timeout_ms = sqlite_busy_timeout_ms(dest_db)?;

        let main = CString::new("main").expect("static sqlite db name");

        // SAFETY: We hold locks on both connections; db pointers are valid.
        let backup =
            unsafe { ffi::sqlite3_backup_init(dest_db, main.as_ptr(), source_db, main.as_ptr()) };
        if backup.is_null() {
            // SAFETY: dest_db is valid; errcode and errmsg read its last error state.
            let (result_code, msg) = unsafe {
                let code = ffi::sqlite3_errcode(dest_db);
                let m = CStr::from_ptr(ffi::sqlite3_errmsg(dest_db))
                    .to_string_lossy()
                    .into_owned();
                (code, m)
            };
            let error_code = sqlite_error_code_from_db(dest_db, result_code);
            return Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Connect,
                message: format!("SQLite backup init failed: {msg}"),
                source: Some(Box::new(error_code)),
            }));
        }

        let busy_deadline = Instant::now()
            + Duration::from_millis(
                u64::try_from(source_busy_timeout_ms.max(dest_busy_timeout_ms))
                    .expect("SQLite busy timeout is non-negative"),
            );
        // sqlite3_backup_step() may invoke either connection's configured
        // busy handler before returning SQLITE_BUSY. Temporarily disable those
        // native waits and apply the deadline in this loop instead; otherwise
        // a retry started just before the deadline could block for another
        // complete busy-timeout interval. The guard restores both connection
        // settings before their mutex guards are released.
        let _busy_timeout_guard = BackupBusyTimeoutGuard::disable(
            source_db,
            dest_db,
            source_busy_timeout_ms,
            dest_busy_timeout_ms,
        );
        // SAFETY: backup handle was initialized above and verified non-null.
        let mut rc = unsafe { ffi::sqlite3_backup_step(backup, 100) };
        loop {
            if rc == ffi::SQLITE_DONE {
                break;
            }
            if rc == ffi::SQLITE_OK {
                // SAFETY: backup handle is non-null and valid.
                rc = unsafe { ffi::sqlite3_backup_step(backup, 100) };
                continue;
            }
            if rc == ffi::SQLITE_BUSY || rc == ffi::SQLITE_LOCKED {
                let now = Instant::now();
                if now >= busy_deadline {
                    break;
                }
                std::thread::sleep(
                    Duration::from_millis(50).min(busy_deadline.saturating_duration_since(now)),
                );
                if Instant::now() >= busy_deadline {
                    break;
                }
                // SAFETY: backup handle is non-null and valid.
                rc = unsafe { ffi::sqlite3_backup_step(backup, 100) };
                continue;
            }
            break;
        }

        let backup_error = if rc != ffi::SQLITE_DONE && rc != ffi::SQLITE_OK {
            // sqlite3_backup_step returns the authoritative result directly
            // and does not promise to replace the destination connection's
            // error state. Preserve that direct (possibly extended) code;
            // consulting sqlite3_extended_errcode/sqlite3_errmsg here could
            // substitute an unrelated stale error from the same family.
            Some(backup_step_error(dest_db, rc))
        } else {
            None
        };

        // SAFETY: backup handle is non-null and valid; backup_finish releases its resources.
        let finish_rc = unsafe { ffi::sqlite3_backup_finish(backup) };

        if let Some(error) = backup_error {
            return Err(error);
        }

        if finish_rc != ffi::SQLITE_OK {
            let error_code = sqlite_error_code_from_db(dest_db, finish_rc);
            // SAFETY: dest_db is valid; sqlite3_errmsg returns a valid NUL-terminated C string.
            let msg = unsafe { CStr::from_ptr(ffi::sqlite3_errmsg(dest_db)) }
                .to_string_lossy()
                .into_owned();
            return Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Connect,
                message: format!(
                    "SQLite backup finish failed: {} ({})",
                    msg,
                    ffi::error_string(finish_rc)
                ),
                source: Some(Box::new(error_code)),
            }));
        }

        Ok(())
    }

    fn prepare_statement(
        &self,
        cx: &Cx,
        sql: &str,
        owner: Option<&Arc<()>>,
    ) -> Outcome<PreparedStatement, Error> {
        statement_outcome(cx, || {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.ensure_access(owner)?;
            // Reclaim handles abandoned without close_prepared on long-lived connections.
            inner
                .prepared
                .retain(|_, (handle, _)| !handle.is_last_handle());
            let vm = {
                let _progress = StatementProgress::install(&inner, Some(cx))?;
                NativeStatement(prepare_stmt(inner.db, sql)?)
            };
            // SAFETY: vm owns a successfully prepared statement.
            let count = unsafe { ffi::sqlite3_bind_parameter_count(vm.0) } as usize;
            let id = inner.next_statement_id;
            inner.next_statement_id = id
                .checked_add(1)
                .ok_or_else(|| Error::Custom("SQLite prepared statement IDs exhausted".into()))?;
            let handle =
                PreparedStatement::with_columns(id, sql.to_owned(), count, statement_columns(vm.0));
            inner.prepared.insert(id, (handle.clone(), vm));
            Ok(handle)
        })
    }

    fn close_statement(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        owner: Option<&Arc<()>>,
    ) -> Outcome<(), Error> {
        statement_outcome(cx, || {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.ensure_access(owner)?;
            if cx.is_cancel_requested() {
                return Err(Error::Cancelled);
            }
            inner.prepared_vm(stmt)?;
            inner.prepared.remove(&stmt.id());
            Ok(())
        })
    }

    /// Get the last insert rowid.
    pub fn last_insert_rowid(&self) -> i64 {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: db is valid
        unsafe { ffi::sqlite3_last_insert_rowid(inner.db) }
    }

    /// Get the number of rows changed by the last statement.
    pub fn changes(&self) -> i32 {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: db is valid
        unsafe { ffi::sqlite3_changes(inner.db) }
    }

    /// Prepare and execute a query synchronously, returning all rows.
    ///
    /// This is a blocking operation suitable for simple use cases.
    /// For async usage, use the `Connection` trait methods instead.
    pub fn query_sync(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, Error> {
        self.query_statement(StatementSource::Sql(sql), params, None, None, ResultRows::All)
    }

    /// Bind one SELECT, WITH query, or VALUES statement for incremental reading.
    /// The cursor reserves this connection until exhausted, closed, or dropped.
    /// The first fetch starts the SQLite read snapshot.
    pub async fn query_cursor(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<SqliteReadCursor<'_>, Error> {
        self.open_cursor(cx, sql, params, None)
    }

    fn open_cursor(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
        owner: Option<&Arc<()>>,
    ) -> Outcome<SqliteReadCursor<'_>, Error> {
        statement_outcome(cx, || {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.ensure_access(owner)?;
            // Some PRAGMAs take effect at prepare time. Admit query forms before
            // preparing, then let SQLite distinguish WITH ... SELECT from DML.
            let mut input = sql.as_bytes();
            let first = std::iter::from_fn(|| sqlite_token(&mut input)).find(|t| *t != b";");
            let read_error = || {
                Error::Custom(
                    "SQLite cursor requires a read-only SELECT, WITH query, or VALUES statement"
                        .into(),
                )
            };
            if !first.is_some_and(|t| {
                [b"SELECT".as_slice(), b"WITH", b"VALUES"]
                    .iter()
                    .any(|word| t.eq_ignore_ascii_case(word))
            }) {
                return Err(read_error());
            }
            let vm = {
                let _progress = StatementProgress::install(&inner, Some(cx))?;
                let vm = NativeStatement(prepare_stmt(inner.db, sql)?);
                // SAFETY: vm owns the prepared statement under the connection mutex.
                if unsafe {
                    ffi::sqlite3_stmt_readonly(vm.0) == 0 || ffi::sqlite3_column_count(vm.0) == 0
                } {
                    return Err(read_error());
                }
                bind_stmt(inner.db, sql, vm.0, params)?;
                vm
            };
            inner.cursor = Some(vm);
            Ok(SqliteReadCursor {
                conn: self,
                owner: owner.cloned(),
                sql: sql.to_owned(),
                columns: None,
                closed: false,
            })
        })
    }

    fn query_statement(
        &self,
        source: StatementSource<'_>,
        params: &[Value],
        owner: Option<&Arc<()>>,
        cx: Option<&Cx>,
        result_rows: ResultRows,
    ) -> Result<Vec<Row>, Error> {
        let sql = source.sql();
        #[cfg(feature = "console")]
        let start = std::time::Instant::now();

        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(owner)?;
        let _progress = StatementProgress::install(&inner, cx)?;
        let bound = inner.bound_statement(&source, params)?;
        let stmt = bound.raw();

        // prepare_v2 can recompile SELECT * on the first step after a schema
        // change. Read both names and values from that execution's result shape.
        // SAFETY: bound keeps the VM live under the connection mutex.
        let mut rc = unsafe { ffi::sqlite3_step(stmt) };
        if !matches!(rc, ffi::SQLITE_ROW | ffi::SQLITE_DONE) {
            return Err(step_error(inner.db, sql, rc));
        }
        let columns = Arc::new(ColumnInfo::new(statement_columns(stmt)));
        let mut decoded = Ok(Vec::new());
        while rc == ffi::SQLITE_ROW {
            if let Ok(rows) = &mut decoded
                && (matches!(result_rows, ResultRows::All) || rows.is_empty())
            {
                match read_current_row(stmt, &columns) {
                    Ok(row) => rows.push(row),
                    Err(error) => decoded = Err(error),
                }
            }
            // A row, even one we cannot decode, does not complete a statement.
            // RETURNING can still fail at commit and SELECT can fail on a later row.
            // SAFETY: the VM stays exclusively borrowed for the full iteration.
            rc = unsafe { ffi::sqlite3_step(stmt) };
        }
        if rc != ffi::SQLITE_DONE {
            return Err(step_error(inner.db, sql, rc));
        }
        let rows = decoded?;

        // Emit console output for PRAGMA queries and timing
        #[cfg(feature = "console")]
        {
            let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
            self.emit_query_result(sql, columns.names(), &rows, elapsed_ms);
        }

        Ok(rows)
    }

    /// Prepare and execute a statement synchronously, returning rows affected.
    ///
    /// This is a blocking operation suitable for simple use cases.
    /// For async usage, use the `Connection` trait methods instead.
    pub fn execute_sync(&self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        self.execute_with_rowid_sync(sql, params, None, None)
            .map(|(changes, _)| changes)
    }

    /// Capture both connection-local results before releasing the lock. A
    /// concurrent INSERT must not replace this statement's generated rowid.
    fn execute_with_rowid_sync(
        &self,
        sql: &str,
        params: &[Value],
        owner: Option<&Arc<()>>,
        cx: Option<&Cx>,
    ) -> Result<(u64, i64), Error> {
        self.execute_statement(StatementSource::Sql(sql), params, owner, cx)
    }

    fn execute_statement(
        &self,
        source: StatementSource<'_>,
        params: &[Value],
        owner: Option<&Arc<()>>,
        cx: Option<&Cx>,
    ) -> Result<(u64, i64), Error> {
        let sql = source.sql();
        #[cfg(feature = "console")]
        let start = std::time::Instant::now();

        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(owner)?;
        let _progress = StatementProgress::install(&inner, cx)?;
        let bound = inner.bound_statement(&source, params)?;
        let stmt = bound.raw();

        // Execute through SQLITE_DONE. DML with RETURNING can yield one or
        // more SQLITE_ROW results before a later commit-time failure, so the
        // first row is not proof that the statement completed successfully.
        let execution_error = loop {
            // SAFETY: stmt is valid until it reaches DONE or an error below.
            let rc = unsafe { ffi::sqlite3_step(stmt) };
            match rc {
                ffi::SQLITE_ROW => continue,
                ffi::SQLITE_DONE => break None,
                _ => break Some(step_error(inner.db, sql, rc)),
            }
        };

        if let Some(error) = execution_error {
            return Err(error);
        }

        // SAFETY: db is valid
        let changes = unsafe { ffi::sqlite3_changes(inner.db) };
        // SAFETY: the same connection lock still covers statement completion.
        let rowid = unsafe { ffi::sqlite3_last_insert_rowid(inner.db) };

        #[cfg(feature = "console")]
        {
            let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
            self.emit_execute_timing(sql, changes as u64, elapsed_ms);
        }

        Ok((changes as u64, rowid))
    }

    /// Execute an INSERT and return the last inserted rowid.
    #[cfg(test)]
    fn insert_sync(&self, sql: &str, params: &[Value]) -> Result<i64, Error> {
        self.execute_with_rowid_sync(sql, params, None, None)
            .map(|(_, rowid)| rowid)
    }

    /// Begin a transaction, mapping the isolation level onto SQLite's locking forms.
    fn begin_sync(&self, isolation: IsolationLevel, owner: Option<Arc<()>>) -> Result<(), Error> {
        // SQLite doesn't support isolation levels in the same way as PostgreSQL,
        // but we can approximate with different transaction types
        let begin_sql = match isolation {
            IsolationLevel::Serializable => "BEGIN EXCLUSIVE",
            IsolationLevel::RepeatableRead | IsolationLevel::ReadCommitted => "BEGIN IMMEDIATE",
            IsolationLevel::ReadUncommitted => "BEGIN DEFERRED",
        };
        self.begin_statement_sync(begin_sql, owner)
    }

    /// Begin a transaction with explicit [`TransactionOptions`].
    ///
    /// `Default` uses the isolation-level mapping; `Immediate`/`Exclusive`/
    /// `Deferred` select SQLite's locking forms directly; `Concurrent` is
    /// refused because C SQLite has no concurrent-writer mode (use
    /// `sqlmodel-frankensqlite`).
    fn begin_options_sync(
        &self,
        options: TransactionOptions,
        owner: Option<Arc<()>>,
    ) -> Result<(), Error> {
        match options.mode {
            TransactionMode::Default => self.begin_sync(options.isolation, owner),
            TransactionMode::Immediate => self.begin_statement_sync("BEGIN IMMEDIATE", owner),
            TransactionMode::Exclusive => self.begin_statement_sync("BEGIN EXCLUSIVE", owner),
            TransactionMode::Deferred => self.begin_statement_sync("BEGIN DEFERRED", owner),
            TransactionMode::Concurrent => Err(Error::unsupported_transaction_mode(
                options.mode,
                Dialect::Sqlite,
            )),
        }
    }

    /// Check, start, and assign ownership under one connection lock.
    fn begin_statement_sync(&self, begin_sql: &str, owner: Option<Arc<()>>) -> Result<(), Error> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(None)?;
        if inner.in_transaction() {
            return Err(sqlite_transaction_error("Already in a transaction"));
        }

        execute_raw_locked(inner.db, begin_sql)?;
        inner.transaction_owner = owner;
        drop(inner);
        self.emit_transaction_state("BEGIN");
        Ok(())
    }

    /// Capture and suppress foreign keys before BEGIN while holding one lock.
    fn begin_schema_change_sync(&self, owner: Arc<()>) -> Result<bool, Error> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_access(None)?;
        if inner.in_transaction() {
            return Err(Error::Custom(
                "cannot begin a SQLite schema change inside an active transaction".to_string(),
            ));
        }
        let foreign_keys = sqlite_foreign_keys(inner.db)?;
        let started = set_sqlite_foreign_keys(inner.db, false)
            .and_then(|()| execute_raw_locked(inner.db, "BEGIN IMMEDIATE"));
        if let Err(error) = started {
            return match cleanup_sqlite_schema_change(&mut inner, foreign_keys) {
                Ok(()) => Err(error),
                Err(cleanup) => Err(Error::Custom(format!(
                    "SQLite schema-change begin failed ({error}); cleanup also failed: {cleanup}"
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
        inner.cursor.take();
        let result = if commit {
            execute_raw_locked(inner.db, "COMMIT")
        } else {
            Ok(())
        };
        let cleanup = cleanup_sqlite_schema_change(&mut inner, foreign_keys);
        inner.transaction_owner = None;
        match (result, cleanup) {
            (Ok(()), result) | (result, Ok(())) => result,
            (Err(error), Err(cleanup)) => Err(Error::Custom(format!(
                "SQLite schema-change commit failed ({error}); cleanup also failed: {cleanup}"
            ))),
        }
    }

    /// Finalize, clean up a rejected commit, and release ownership atomically.
    fn finish_transaction_sync(&self, commit: bool, owner: Option<&Arc<()>>) -> Result<(), Error> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ensure_owner(owner)?;
        // A consumed typed transaction may contain a forgotten cursor. Finalize
        // it before ending the transaction and releasing the connection.
        if owner.is_some() {
            inner.cursor.take();
        } else if inner.cursor.is_some() {
            return Err(Error::Custom(
                "SQLite read cursor is active on this connection".into(),
            ));
        }
        let result = if commit {
            if inner.in_transaction() {
                execute_raw_locked(inner.db, "COMMIT")
            } else {
                Err(sqlite_transaction_error("Not in a transaction"))
            }
        } else {
            Ok(())
        };
        let cleanup = cleanup_sqlite_transaction(&mut inner);
        inner.transaction_owner = None;
        drop(inner);
        self.emit_transaction_state(if commit { "COMMIT" } else { "ROLLBACK" });
        match (result, cleanup) {
            (Ok(()), result) | (result, Ok(())) => result,
            (Err(error), Err(cleanup)) => Err(Error::Custom(format!(
                "SQLite commit failed ({error}); rollback also failed: {cleanup}"
            ))),
        }
    }
}

impl Drop for SqliteConnection {
    fn drop(&mut self) {
        let inner = self.inner.get_mut().unwrap_or_else(|e| e.into_inner());
        inner.cursor.take();
        inner.prepared.clear();
        if !inner.db.is_null() {
            // SAFETY: db is valid
            unsafe {
                ffi::sqlite3_close_v2(inner.db);
            }
        }
    }
}

/// A single native result set. Batches share a SQLite read snapshot from
/// the first step. Dropping this handle releases the statement synchronously.
pub struct SqliteReadCursor<'conn> {
    conn: &'conn SqliteConnection,
    owner: Option<Arc<()>>,
    sql: String,
    columns: Option<Arc<ColumnInfo>>,
    closed: bool,
}

impl SqliteReadCursor<'_> {
    /// Read up to `limit` rows. An empty batch indicates exhaustion. A short
    /// final batch, a decoding error, or cancellation releases the connection.
    pub async fn fetch_many(&mut self, cx: &Cx, limit: NonZeroUsize) -> Outcome<Vec<Row>, Error> {
        let result = statement_outcome(cx, || {
            let mut rows = Vec::new();
            if self.closed {
                return Ok((rows, true));
            }
            let inner = self.conn.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.ensure_transaction_access(self.owner.as_ref())?;
            let _progress = StatementProgress::install(&inner, Some(cx))?;
            let stmt = inner.cursor.as_ref().expect("live cursor owns its VM").0;
            while rows.len() < limit.get() {
                if cx.is_cancel_requested() {
                    return Err(Error::Cancelled);
                }
                // SAFETY: the connection is reserved by the cursor and locked.
                match unsafe { ffi::sqlite3_step(stmt) } {
                    ffi::SQLITE_ROW => {
                        let columns = self.columns.get_or_insert_with(|| {
                            Arc::new(ColumnInfo::new(statement_columns(stmt)))
                        });
                        rows.push(read_current_row(stmt, columns)?);
                    }
                    ffi::SQLITE_DONE => return Ok((rows, true)),
                    rc => return Err(step_error(inner.db, &self.sql, rc)),
                }
            }
            Ok((rows, false))
        });
        if !matches!(result, Outcome::Ok((_, false))) {
            self.close();
        }
        result.map(|(rows, _)| rows)
    }

    /// Finish reading immediately and release the connection. Safe to repeat.
    pub fn close(&mut self) {
        if !self.closed {
            self.conn
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .cursor
                .take();
            self.closed = true;
        }
    }
}

impl Drop for SqliteReadCursor<'_> {
    fn drop(&mut self) {
        self.close();
    }
}

/// A SQLite transaction.
///
/// SQL must use this handle while it owns its connection. If SQLite ends the
/// transaction automatically (for example, `OR ROLLBACK`), further operations
/// fail until the handle is finalized or dropped; they cannot accidentally
/// execute in autocommit mode.
pub struct SqliteTransaction<'conn> {
    conn: &'conn SqliteConnection,
    owner: Arc<()>,
    committed: bool,
    schema_foreign_keys: Option<bool>,
}

impl<'conn> SqliteTransaction<'conn> {
    fn new(conn: &'conn SqliteConnection, owner: Arc<()>) -> Self {
        Self {
            conn,
            owner,
            committed: false,
            schema_foreign_keys: None,
        }
    }

    fn schema_change(conn: &'conn SqliteConnection, foreign_keys: bool, owner: Arc<()>) -> Self {
        Self {
            conn,
            owner,
            committed: false,
            schema_foreign_keys: Some(foreign_keys),
        }
    }

    /// Prepare a native statement on this transaction's connection. The handle
    /// belongs to the connection and can also be used after finalization.
    pub async fn prepare(&self, cx: &Cx, sql: &str) -> Outcome<PreparedStatement, Error> {
        self.conn.prepare_statement(cx, sql, Some(&self.owner))
    }

    /// Read in batches under this transaction, including its uncommitted changes.
    pub async fn query_cursor(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<SqliteReadCursor<'_>, Error> {
        self.conn.open_cursor(cx, sql, params, Some(&self.owner))
    }

    /// Query a statement prepared on this connection under the transaction's ownership.
    pub async fn query_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Outcome<Vec<Row>, Error> {
        statement_outcome(cx, || {
            self.conn.query_statement(
                StatementSource::Prepared(stmt),
                params,
                Some(&self.owner),
                Some(cx),
                ResultRows::All,
            )
        })
    }

    /// Execute prepared DML in the current transaction.
    pub async fn execute_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Outcome<u64, Error> {
        statement_outcome(cx, || {
            self.conn
                .execute_statement(
                    StatementSource::Prepared(stmt),
                    params,
                    Some(&self.owner),
                    Some(cx),
                )
                .map(|(changes, _)| changes)
        })
    }

    /// Release a connection-local VM while the transaction owns the connection.
    /// All clones are invalidated, including if the transaction later rolls back.
    pub async fn close_prepared(&self, cx: &Cx, stmt: &PreparedStatement) -> Outcome<(), Error> {
        self.conn.close_statement(cx, stmt, Some(&self.owner))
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

impl Drop for SqliteTransaction<'_> {
    fn drop(&mut self) {
        if !self.committed {
            // Auto-rollback on drop if not committed
            let _ = self.finish(false);
        }
    }
}

// Implement Connection trait for SqliteConnection
impl Connection for SqliteConnection {
    type Tx<'conn>
        = SqliteTransaction<'conn>
    where
        Self: 'conn;

    fn dialect(&self) -> sqlmodel_core::Dialect {
        sqlmodel_core::Dialect::Sqlite
    }

    // Native calls are synchronous. A scoped progress handler lets a context
    // cancelled on another thread interrupt a running SQLite statement.

    async fn query(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<Vec<Row>, Error> {
        statement_outcome(cx, || {
            self.query_statement(StatementSource::Sql(sql), params, None, Some(cx), ResultRows::All)
        })
    }

    async fn query_one(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<Option<Row>, Error> {
        statement_outcome(cx, || {
            self.query_statement(StatementSource::Sql(sql), params, None, Some(cx), ResultRows::First)
                .map(|mut rows| rows.pop())
        })
    }

    async fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<u64, Error> {
        statement_outcome(cx, || {
            self.execute_with_rowid_sync(sql, params, None, Some(cx))
        })
        .map(|(changes, _)| changes)
    }

    async fn insert(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<i64, Error> {
        statement_outcome(cx, || {
            self.execute_with_rowid_sync(sql, params, None, Some(cx))
        })
        .map(|(_, rowid)| rowid)
    }

    async fn batch(
        &self,
        cx: &Cx,
        statements: &[(String, Vec<Value>)],
    ) -> Outcome<Vec<u64>, Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let mut counts = Vec::with_capacity(statements.len());
        for (sql, params) in statements {
            match self.execute(cx, sql, params).await {
                Outcome::Ok(count) => counts.push(count),
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }
        }
        Outcome::Ok(counts)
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
                .map(|foreign_keys| SqliteTransaction::schema_change(self, foreign_keys, owner))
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
                .map(|()| SqliteTransaction::new(self, owner))
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    /// C SQLite offers the three locking forms but no concurrent-writer mode.
    fn supports_transaction_mode(&self, mode: TransactionMode) -> bool {
        !matches!(mode, TransactionMode::Concurrent)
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
                .begin_options_sync(options, Some(Arc::clone(&owner)))
                .map(|()| SqliteTransaction::new(self, owner))
                .map_or_else(Outcome::Err, Outcome::Ok),
        };
        async move { outcome }
    }

    async fn prepare(&self, cx: &Cx, sql: &str) -> Outcome<PreparedStatement, Error> {
        self.prepare_statement(cx, sql, None)
    }

    async fn query_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Outcome<Vec<Row>, Error> {
        statement_outcome(cx, || {
            self.query_statement(StatementSource::Prepared(stmt), params, None, Some(cx), ResultRows::All)
        })
    }

    async fn execute_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Outcome<u64, Error> {
        statement_outcome(cx, || {
            self.execute_statement(StatementSource::Prepared(stmt), params, None, Some(cx))
                .map(|(changes, _)| changes)
        })
    }

    async fn close_prepared(&self, cx: &Cx, stmt: &PreparedStatement) -> Outcome<(), Error> {
        self.close_statement(cx, stmt, None)
    }

    async fn ping(&self, cx: &Cx) -> Outcome<(), Error> {
        self.query(cx, "SELECT 1", &[]).await.map(|_| ())
    }

    async fn validate_for_pool(
        &self,
        cx: &Cx,
        check_connection: bool,
    ) -> Outcome<(), Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let result = inner.ensure_access(None).and_then(|()| {
            // SELECT 1 can succeed inside a previous borrower's transaction.
            if inner.in_transaction() {
                return Err(sqlite_transaction_error(
                    "SQLite connection has an unfinished transaction at pool checkout",
                ));
            }
            if check_connection {
                execute_raw_locked(inner.db, "SELECT 1")
            } else {
                Ok(())
            }
        });
        result.map_or_else(Outcome::Err, Outcome::Ok)
    }

    fn close(self, _cx: &Cx) -> impl Future<Output = sqlmodel_core::Result<()>> + Send {
        // Connection is closed on drop
        std::future::ready(Ok(()))
    }
}

// Implement TransactionOps for SqliteTransaction
impl TransactionOps for SqliteTransaction<'_> {
    async fn query(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<Vec<Row>, Error> {
        statement_outcome(cx, || {
            self.conn.query_statement(
                StatementSource::Sql(sql), params, Some(&self.owner), Some(cx), ResultRows::All,
            )
        })
    }

    async fn query_one(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<Option<Row>, Error> {
        statement_outcome(cx, || {
            self.conn.query_statement(
                StatementSource::Sql(sql), params, Some(&self.owner), Some(cx), ResultRows::First,
            )
            .map(|mut rows| rows.pop())
        })
    }

    async fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<u64, Error> {
        statement_outcome(cx, || {
            self.conn
                .execute_with_rowid_sync(sql, params, Some(&self.owner), Some(cx))
                .map(|(changes, _)| changes)
        })
    }

    async fn savepoint(&self, cx: &Cx, name: &str) -> Outcome<(), Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        self.conn
            .execute_raw_with_owner(&format!("SAVEPOINT {quoted}"), Some(&self.owner))
            .map_or_else(Outcome::Err, Outcome::Ok)
    }

    async fn rollback_to(&self, cx: &Cx, name: &str) -> Outcome<(), Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        self.conn
            .execute_raw_with_owner(&format!("ROLLBACK TO {quoted}"), Some(&self.owner))
            .map_or_else(Outcome::Err, Outcome::Ok)
    }

    async fn release(&self, cx: &Cx, name: &str) -> Outcome<(), Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let quoted = format!("\"{}\"", name.replace('"', "\"\""));
        self.conn
            .execute_raw_with_owner(&format!("RELEASE {quoted}"), Some(&self.owner))
            .map_or_else(Outcome::Err, Outcome::Ok)
    }

    async fn commit(mut self, cx: &Cx) -> Outcome<(), Error> {
        // Keep the transaction in the future until it is polled. Dropping an
        // unpolled commit must take the transaction's ordinary rollback path.
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        self.finish(true).map_or_else(Outcome::Err, Outcome::Ok)
    }

    async fn rollback(mut self, cx: &Cx) -> Outcome<(), Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        self.finish(false).map_or_else(Outcome::Err, Outcome::Ok)
    }
}

// Helper functions

fn sqlite_transaction_error(message: &str) -> Error {
    Error::Query(QueryError {
        kind: QueryErrorKind::Database,
        sql: None,
        sqlstate: None,
        message: message.to_string(),
        detail: None,
        hint: None,
        position: None,
        source: None,
    })
}

/// Execute SQL while the caller holds the connection mutex.
fn execute_raw_locked(db: *mut ffi::sqlite3, sql: &str) -> Result<(), Error> {
    let c_sql = CString::new(sql).map_err(|_| {
        Error::Query(QueryError {
            kind: QueryErrorKind::Syntax,
            sql: Some(sql.to_string()),
            sqlstate: None,
            message: "SQL contains null byte".to_string(),
            detail: None,
            hint: None,
            position: None,
            source: None,
        })
    })?;
    let mut errmsg: *mut std::ffi::c_char = ptr::null_mut();
    // SAFETY: the caller holds the live connection's mutex; all pointers are valid.
    let rc = unsafe { ffi::sqlite3_exec(db, c_sql.as_ptr(), None, ptr::null_mut(), &mut errmsg) };
    if rc != ffi::SQLITE_OK {
        let error_code = sqlite_error_code_from_db(db, rc);
        let message = if errmsg.is_null() {
            ffi::error_string(rc).to_string()
        } else {
            // SAFETY: sqlite3_exec allocated errmsg; copy it before freeing it.
            unsafe {
                let message = CStr::from_ptr(errmsg).to_string_lossy().into_owned();
                ffi::sqlite3_free(errmsg.cast());
                message
            }
        };
        return Err(Error::Query(QueryError {
            kind: error_code_to_kind(rc),
            sql: Some(sql.to_string()),
            sqlstate: None,
            message,
            detail: None,
            hint: None,
            position: None,
            source: Some(Box::new(error_code)),
        }));
    }
    Ok(())
}

fn sqlite_foreign_keys(db: *mut ffi::sqlite3) -> Result<bool, Error> {
    const SQL: &str = "PRAGMA foreign_keys";
    let stmt = prepare_stmt(db, SQL)?;
    // SAFETY: stmt is valid and its connection remains locked.
    let row_rc = unsafe { ffi::sqlite3_step(stmt) };
    if row_rc != ffi::SQLITE_ROW {
        let error = if row_rc == ffi::SQLITE_DONE {
            Error::Custom("SQLite does not expose PRAGMA foreign_keys".to_string())
        } else {
            step_error(db, SQL, row_rc)
        };
        // SAFETY: stmt is valid and must be finalized.
        unsafe { ffi::sqlite3_finalize(stmt) };
        return Err(error);
    }
    // SAFETY: stmt is on the PRAGMA's single integer-valued row.
    let value = unsafe { ffi::sqlite3_column_int(stmt, 0) };
    // SAFETY: stmt is valid and stepping completes the PRAGMA query.
    let done_rc = unsafe { ffi::sqlite3_step(stmt) };
    let result = if done_rc == ffi::SQLITE_DONE {
        match value {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::Custom(format!(
                "unexpected SQLite foreign_keys setting: {value}"
            ))),
        }
    } else {
        Err(step_error(db, SQL, done_rc))
    };
    // SAFETY: stmt is valid and must be finalized.
    unsafe { ffi::sqlite3_finalize(stmt) };
    result
}

fn set_sqlite_foreign_keys(db: *mut ffi::sqlite3, enabled: bool) -> Result<(), Error> {
    let sql = if enabled {
        "PRAGMA foreign_keys = ON"
    } else {
        "PRAGMA foreign_keys = OFF"
    };
    execute_raw_locked(db, sql)?;
    if sqlite_foreign_keys(db)? != enabled {
        return Err(Error::Custom(format!(
            "SQLite did not apply {sql} outside the transaction"
        )));
    }
    Ok(())
}

fn cleanup_sqlite_transaction(inner: &mut SqliteInner) -> Result<(), Error> {
    let rollback = if inner.in_transaction() {
        execute_raw_locked(inner.db, "ROLLBACK")
    } else {
        Ok(())
    };
    if rollback.is_err() || inner.in_transaction() {
        inner.cleanup_failed = true;
    }
    rollback?;
    if inner.in_transaction() {
        return Err(sqlite_transaction_error(
            "SQLite cleanup left an active transaction",
        ));
    }
    Ok(())
}

fn cleanup_sqlite_schema_change(inner: &mut SqliteInner, foreign_keys: bool) -> Result<(), Error> {
    let rollback = cleanup_sqlite_transaction(inner);
    // Attempt restoration even when rollback failed, then quarantine any
    // connection whose transaction or foreign-key state cannot be established.
    let restored = set_sqlite_foreign_keys(inner.db, foreign_keys);
    if restored.is_err() {
        inner.cleanup_failed = true;
    }
    match (rollback, restored) {
        (Err(error), Err(restore)) => Err(Error::Custom(format!(
            "SQLite schema-change rollback failed ({error}); foreign-key restoration failed: {restore}"
        ))),
        (Err(error), _) | (_, Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

fn connection_uses_shared_cache(config: &SqliteConfig) -> bool {
    // A plain :memory: database is always private even if SHAREDCACHE was
    // requested. Named in-memory databases can share only through URI mode and
    // are handled by the URI cache-mode parser below.
    if config.path == ":memory:" || config.path.is_empty() {
        return false;
    }

    let uri_mode = sqlite_uri_cache_mode(&config.path);
    if config.flags.uri {
        // SQLITE_OPEN_URI guarantees that SQLite interpreted this exact
        // file: URI, so its final cache parameter is authoritative.
        uri_mode.unwrap_or(config.flags.shared_cache)
    } else {
        // URI parsing can also be enabled process-wide by third-party code.
        // Without visibility into that global setting, reject a connection as
        // shared if either interpretation could be shared. This may reject a
        // safe backup but can never admit an unsafe one.
        config.flags.shared_cache || uri_mode == Some(true)
    }
}

struct BackupBusyTimeoutGuard {
    source_db: *mut ffi::sqlite3,
    dest_db: *mut ffi::sqlite3,
    source_timeout_ms: c_int,
    dest_timeout_ms: c_int,
}

impl BackupBusyTimeoutGuard {
    fn disable(
        source_db: *mut ffi::sqlite3,
        dest_db: *mut ffi::sqlite3,
        source_timeout_ms: c_int,
        dest_timeout_ms: c_int,
    ) -> Self {
        // SAFETY: backup_to_connection holds both connection mutexes and both
        // database handles remain valid for this guard's lifetime.
        let source_rc = unsafe { ffi::sqlite3_busy_timeout(source_db, 0) };
        let dest_rc = unsafe { ffi::sqlite3_busy_timeout(dest_db, 0) };
        debug_assert_eq!(source_rc, ffi::SQLITE_OK);
        debug_assert_eq!(dest_rc, ffi::SQLITE_OK);

        Self {
            source_db,
            dest_db,
            source_timeout_ms,
            dest_timeout_ms,
        }
    }
}

fn sqlite_busy_timeout_ms(db: *mut ffi::sqlite3) -> Result<c_int, Error> {
    const SQL: &str = "PRAGMA busy_timeout";
    let stmt = prepare_stmt(db, SQL)?;

    // SAFETY: stmt is valid and PRAGMA busy_timeout returns exactly one row.
    let row_rc = unsafe { ffi::sqlite3_step(stmt) };
    if row_rc != ffi::SQLITE_ROW {
        let error = step_error(db, SQL, row_rc);
        // SAFETY: stmt is valid and must be finalized to release resources.
        unsafe { ffi::sqlite3_finalize(stmt) };
        return Err(error);
    }
    // SAFETY: stmt is on a valid row and column 0 contains an integer.
    let timeout_ms = unsafe { ffi::sqlite3_column_int(stmt, 0) };

    // SAFETY: stmt is valid and stepping completes the PRAGMA query.
    let done_rc = unsafe { ffi::sqlite3_step(stmt) };
    if done_rc != ffi::SQLITE_DONE {
        let error = step_error(db, SQL, done_rc);
        // SAFETY: stmt is valid and must be finalized to release resources.
        unsafe { ffi::sqlite3_finalize(stmt) };
        return Err(error);
    }
    // SAFETY: stmt is valid and must be finalized to release resources.
    unsafe { ffi::sqlite3_finalize(stmt) };

    Ok(timeout_ms.max(0))
}

impl Drop for BackupBusyTimeoutGuard {
    fn drop(&mut self) {
        // SAFETY: sqlite3_busy_timeout returns SQLITE_OK for valid handles. Both
        // handles are still protected by their connection mutexes here.
        let source_rc =
            unsafe { ffi::sqlite3_busy_timeout(self.source_db, self.source_timeout_ms) };
        // SAFETY: dest_db handle remains valid and locked by its connection mutex.
        let dest_rc = unsafe { ffi::sqlite3_busy_timeout(self.dest_db, self.dest_timeout_ms) };
        debug_assert_eq!(source_rc, ffi::SQLITE_OK);
        debug_assert_eq!(dest_rc, ffi::SQLITE_OK);
    }
}

fn sqlite_uri_cache_mode(path: &str) -> Option<bool> {
    let query = path.strip_prefix("file:")?.split_once('?')?.1;
    let query = query.split_once('#').map_or(query, |(query, _)| query);
    let mut cache_mode = None;

    for parameter in query.split('&') {
        let (name, value) = parameter.split_once('=').unwrap_or((parameter, ""));
        let name = percent_decode_uri_component(name);
        if name != b"cache" {
            continue;
        }

        match percent_decode_uri_component(value).as_slice() {
            b"shared" => cache_mode = Some(true),
            b"private" => cache_mode = Some(false),
            _ => {
                // With URI parsing enabled SQLite rejects unknown cache modes,
                // so this branch cannot describe a successfully opened URI.
                // If URI parsing was disabled, the text is only a filename and
                // the explicit open flag remains authoritative.
            }
        }
    }

    cache_mode
}

fn percent_decode_uri_component(component: &str) -> Vec<u8> {
    let bytes = component.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && let (Some(high), Some(low)) = (bytes.get(index + 1), bytes.get(index + 2))
            && let (Some(high), Some(low)) = (hex_nibble(*high), hex_nibble(*low))
        {
            let byte = (high << 4) | low;
            if byte == 0 {
                // SQLite truncates the current URI component at an
                // encoded NUL and resumes at its next raw separator.
                break;
            }
            decoded.push(byte);
            index += 3;
            continue;
        }

        decoded.push(bytes[index]);
        index += 1;
    }
    decoded
}

const fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn sqlite_error_code_from_db(db: *mut ffi::sqlite3, result: c_int) -> SqliteErrorCode {
    let primary = result & 0xff;
    let observed_extended = if db.is_null() {
        result
    } else {
        // SAFETY: every non-null pointer passed here is an open SQLite handle
        // held by the caller for the duration of this observation.
        unsafe { ffi::sqlite3_extended_errcode(db) }
    };
    // Some APIs return an error directly without replacing the connection's
    // previous error state. Never expose a contradictory primary/extended pair;
    // the direct result remains the authoritative fallback in that case.
    let extended = if observed_extended & 0xff == primary {
        observed_extended
    } else {
        result
    };
    SqliteErrorCode::from_extended(extended)
}

fn direct_sqlite_error_code(result: c_int) -> SqliteErrorCode {
    SqliteErrorCode::from_extended(result)
}

fn backup_step_error(db: *mut ffi::sqlite3, result: c_int) -> Error {
    let detail = if db.is_null() {
        ffi::error_string(result).to_string()
    } else {
        // SQLite documents backup routine failures on the destination
        // connection. Capture its detailed message while retaining `result`
        // itself as the authoritative exact code.
        // SAFETY: db is a valid SQLite handle and sqlite3_errmsg returns a valid NUL-terminated C string.
        unsafe { CStr::from_ptr(ffi::sqlite3_errmsg(db)) }
            .to_string_lossy()
            .into_owned()
    };
    Error::Connection(ConnectionError {
        kind: ConnectionErrorKind::Connect,
        message: format!(
            "SQLite backup failed: {detail} ({})",
            ffi::error_string(result)
        ),
        source: Some(Box::new(direct_sqlite_error_code(result))),
    })
}

// Skip SQLite trivia and consume one token. Only PRAGMA preflight needs to
// walk quoted arguments. SQLite itself finds the boundary of ordinary SQL,
// including trigger programs and extended parameter names.
fn sqlite_token<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let mut bytes = *input;
    loop {
        match bytes {
            [b' ' | b'\t' | b'\n' | b'\r' | 0x0c, rest @ ..] => bytes = rest,
            [0xef, 0xbb, 0xbf, rest @ ..] => bytes = rest,
            [b'-', b'-', rest @ ..] => {
                bytes = rest.iter().position(|b| *b == b'\n')
                    .map_or(&[][..], |i| &rest[i + 1..]);
            }
            [b'/', b'*', rest @ ..] if !rest.is_empty() => {
                bytes = rest.windows(2).position(|pair| pair == b"*/")
                    .map_or(&[][..], |i| &rest[i + 2..]);
            }
            _ => break,
        }
    }
    let &first = bytes.first()?;
    let len = match first {
        b'\'' | b'"' | b'`' | b'[' => {
            let close = if first == b'[' { b']' } else { first };
            let mut i = 1;
            while i < bytes.len() {
                i += 1;
                if bytes[i - 1] == close {
                    if first == b'[' || bytes.get(i) != Some(&close) {
                        break;
                    }
                    i += 1;
                }
            }
            i
        }
        b'a'..=b'z' | b'A'..=b'Z' => bytes.iter().take_while(|b| b.is_ascii_alphabetic()).count(),
        _ => 1,
    };
    let (token, tail) = bytes.split_at(len);
    *input = tail;
    Some(token)
}

fn pragma_has_statement_tail(sql: &[u8]) -> bool {
    if !sql.contains(&b';') {
        return false;
    }
    let mut bytes = sql;
    let mut tokens = std::iter::from_fn(|| sqlite_token(&mut bytes));
    let mut keyword = tokens.find(|token| *token != b";").unwrap_or_default();
    if keyword.eq_ignore_ascii_case(b"EXPLAIN") {
        keyword = tokens.next().unwrap_or_default();
        if keyword.eq_ignore_ascii_case(b"QUERY") {
            if !tokens.next().unwrap_or_default().eq_ignore_ascii_case(b"PLAN") {
                return false;
            }
            keyword = tokens.next().unwrap_or_default();
        }
    }
    keyword.eq_ignore_ascii_case(b"PRAGMA")
        && tokens.any(|token| token == b";")
        && tokens.any(|token| token != b";")
}

fn multiple_statement_error(sql: &str) -> Error {
    Error::Query(QueryError {
        kind: QueryErrorKind::Syntax,
        sql: Some(sql.to_string()),
        sqlstate: None,
        message: "Expected one SQLite statement; use execute_raw for an unbound SQL script".into(),
        detail: None,
        hint: None,
        position: None,
        source: None,
    })
}

fn prepare_stmt(db: *mut ffi::sqlite3, sql: &str) -> Result<*mut ffi::sqlite3_stmt, Error> {
    let sql_len = c_int::try_from(sql.len()).map_err(|_| {
        Error::Query(QueryError {
            kind: QueryErrorKind::DataTruncation,
            sql: None,
            sqlstate: None,
            message: "SQL exceeds the SQLite prepare API's maximum byte length".into(),
            detail: None,
            hint: None,
            position: None,
            source: None,
        })
    })?;
    let c_sql = CString::new(sql).map_err(|_| {
        Error::Query(QueryError {
            kind: QueryErrorKind::Syntax,
            sql: Some(sql.to_string()),
            sqlstate: None,
            message: "SQL contains null byte".to_string(),
            detail: None,
            hint: None,
            position: None,
            source: None,
        })
    })?;

    // Some PRAGMAs change connection settings during prepare, even under
    // EXPLAIN. Reject a script before SQLite sees that directive.
    if pragma_has_statement_tail(c_sql.as_bytes()) {
        return Err(multiple_statement_error(sql));
    }
    let mut stmt: *mut ffi::sqlite3_stmt = ptr::null_mut();
    let mut tail = ptr::null();

    // SAFETY: All pointers are valid
    let rc = unsafe {
        ffi::sqlite3_prepare_v2(
            db,
            c_sql.as_ptr(),
            sql_len,
            &mut stmt,
            &mut tail,
        )
    };

    if rc != ffi::SQLITE_OK {
        return Err(prepare_error(db, sql, rc));
    }

    if stmt.is_null() {
        return Err(Error::Query(QueryError {
            kind: QueryErrorKind::Syntax,
            sql: Some(sql.to_string()),
            sqlstate: None,
            message: "SQL contains no executable statement".to_string(),
            detail: None,
            hint: None,
            position: None,
            source: None,
        }));
    }

    // SAFETY: prepare_v2 points tail into c_sql, which remains NUL terminated
    // and alive here. The first statement has been prepared but never stepped.
    let mut rest = unsafe { CStr::from_ptr(tail) }.to_bytes();
    if std::iter::from_fn(|| sqlite_token(&mut rest)).any(|token| token != b";") {
        // SAFETY: this function exclusively owns the successfully prepared statement.
        unsafe { ffi::sqlite3_finalize(stmt) };
        return Err(multiple_statement_error(sql));
    }
    Ok(stmt)
}

fn statement_columns(stmt: *mut ffi::sqlite3_stmt) -> Vec<String> {
    // SAFETY: callers borrow a live VM under the connection lock.
    let count = unsafe { ffi::sqlite3_column_count(stmt) };
    (0..count)
        .map(|index| {
            // SAFETY: index is within the current column count.
            unsafe { types::column_name(stmt, index) }.unwrap_or_else(|| format!("col{index}"))
        })
        .collect()
}

fn read_current_row(stmt: *mut ffi::sqlite3_stmt, columns: &Arc<ColumnInfo>) -> Result<Row, Error> {
    let mut values = Vec::with_capacity(columns.names().len());
    for (index, name) in columns.names().iter().enumerate() {
        // SAFETY: callers hold the mutex on a current row with this column count.
        let value = unsafe { types::try_read_column(stmt, index as c_int) }.map_err(|error| {
            Error::Type(TypeError {
                expected: "valid UTF-8 text",
                actual: format!("SQLite TEXT: {}", error.utf8_error()),
                column: Some(name.clone()),
                rust_type: Some("String"),
            })
        })?;
        values.push(value);
    }
    Ok(Row::with_columns(Arc::clone(columns), values))
}

fn bind_stmt(
    db: *mut ffi::sqlite3,
    sql: &str,
    stmt: *mut ffi::sqlite3_stmt,
    params: &[Value],
) -> Result<(), Error> {
    // SQLite treats unbound slots as NULL. Check its parsed parameter count
    // before stepping: a missing filter can otherwise broaden a DELETE.
    // Numbered parameters use their largest slot, and repeated names share one.
    // SAFETY: prepare_stmt returned a live statement on the locked connection.
    let expected = unsafe { ffi::sqlite3_bind_parameter_count(stmt) } as usize;
    if params.len() < expected {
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
    for (i, param) in params.iter().enumerate() {
        // SAFETY: stmt is live. SQLite rejects excess slots with SQLITE_RANGE.
        let rc = unsafe { types::bind_value(stmt, (i + 1) as c_int, param) };
        if rc != ffi::SQLITE_OK {
            let error = bind_error(db, sql, i + 1, rc);
            return Err(error);
        }
    }
    Ok(())
}

fn prepare_error(db: *mut ffi::sqlite3, sql: &str, code: c_int) -> Error {
    // SAFETY: db is valid
    let msg = unsafe {
        let ptr = ffi::sqlite3_errmsg(db);
        CStr::from_ptr(ptr).to_string_lossy().into_owned()
    };
    let error_code = sqlite_error_code_from_db(db, code);

    Error::Query(QueryError {
        kind: error_code_to_kind(code),
        sql: Some(sql.to_string()),
        sqlstate: None,
        message: msg,
        detail: None,
        hint: None,
        position: None,
        source: Some(Box::new(error_code)),
    })
}

fn bind_error(db: *mut ffi::sqlite3, sql: &str, param_index: usize, code: c_int) -> Error {
    // SAFETY: db is valid
    let msg = unsafe {
        let ptr = ffi::sqlite3_errmsg(db);
        CStr::from_ptr(ptr).to_string_lossy().into_owned()
    };
    let error_code = sqlite_error_code_from_db(db, code);

    Error::Query(QueryError {
        kind: error_code_to_kind(code),
        sql: Some(sql.to_string()),
        sqlstate: None,
        message: format!("Failed to bind parameter {}: {}", param_index, msg),
        detail: None,
        hint: None,
        position: None,
        source: Some(Box::new(error_code)),
    })
}

fn step_error(db: *mut ffi::sqlite3, sql: &str, code: c_int) -> Error {
    // SAFETY: db is valid
    let msg = unsafe {
        let ptr = ffi::sqlite3_errmsg(db);
        CStr::from_ptr(ptr).to_string_lossy().into_owned()
    };
    let error_code = sqlite_error_code_from_db(db, code);

    Error::Query(QueryError {
        kind: error_code_to_kind(code),
        sql: Some(sql.to_string()),
        sqlstate: None,
        message: msg,
        detail: None,
        hint: None,
        position: None,
        source: Some(Box::new(error_code)),
    })
}

fn error_code_to_kind(code: c_int) -> QueryErrorKind {
    match code & 0xff {
        ffi::SQLITE_CONSTRAINT => QueryErrorKind::Constraint,
        ffi::SQLITE_BUSY | ffi::SQLITE_LOCKED => QueryErrorKind::Deadlock,
        ffi::SQLITE_PERM | ffi::SQLITE_READONLY | ffi::SQLITE_AUTH => QueryErrorKind::Permission,
        ffi::SQLITE_NOTFOUND => QueryErrorKind::NotFound,
        ffi::SQLITE_TOOBIG => QueryErrorKind::DataTruncation,
        ffi::SQLITE_INTERRUPT => QueryErrorKind::Cancelled,
        _ => QueryErrorKind::Database,
    }
}

/// Format a Value for display in console output.
#[allow(dead_code)]
fn format_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        Value::TinyInt(n) => n.to_string(),
        Value::SmallInt(n) => n.to_string(),
        Value::Int(n) => n.to_string(),
        Value::BigInt(n) => n.to_string(),
        Value::Float(n) => format!("{:.6}", n),
        Value::Double(n) => format!("{:.6}", n),
        Value::Text(s) => s.clone(),
        Value::Bytes(b) => format!("[BLOB: {} bytes]", b.len()),
        Value::Date(d) => d.to_string(),
        Value::Time(t) => t.to_string(),
        Value::Timestamp(ts) => ts.to_string(),
        Value::TimestampTz(ts) => ts.to_string(),
        Value::Json(j) => j.to_string(),
        Value::Uuid(u) => {
            // Format UUID as hex string: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
            format!(
                "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                u[0],
                u[1],
                u[2],
                u[3],
                u[4],
                u[5],
                u[6],
                u[7],
                u[8],
                u[9],
                u[10],
                u[11],
                u[12],
                u[13],
                u[14],
                u[15]
            )
        }
        Value::Decimal(d) => d.to_string(),
        Value::Array(arr) => format!("[{} items]", arr.len()),
        Value::Default => "DEFAULT".to_string(),
    }
}

// ==================== Console Support ====================

#[cfg(feature = "console")]
impl ConsoleAware for SqliteConnection {
    fn set_console(&mut self, console: Option<Arc<SqlModelConsole>>) {
        self.console = console;
        // Emit database status when console is attached
        self.emit_open_status();
    }

    fn console(&self) -> Option<&Arc<SqlModelConsole>> {
        self.console.as_ref()
    }

    fn has_console(&self) -> bool {
        self.console.is_some()
    }
}

impl SqliteConnection {
    /// Emit database open status to console if available.
    #[cfg(feature = "console")]
    fn emit_open_status(&self) {
        if let Some(console) = &self.console {
            // Get database info
            let mode = if self.path == ":memory:" {
                "in-memory"
            } else {
                "file"
            };

            // Query journal mode if we can
            let journal_mode = self
                .query_sync("PRAGMA journal_mode", &[])
                .ok()
                .and_then(|rows| rows.first().and_then(|r| r.get_as::<String>(0).ok()));

            let page_size = self
                .query_sync("PRAGMA page_size", &[])
                .ok()
                .and_then(|rows| rows.first().and_then(|r| r.get_as::<i64>(0).ok()));

            if console.mode().is_plain() {
                // Plain text output for agents
                let journal = journal_mode.as_deref().unwrap_or("unknown");
                console.status(&format!(
                    "Opened SQLite database: {} ({} mode, journal: {})",
                    self.path, mode, journal
                ));
            } else {
                // Rich output
                console.status(&format!("SQLite database: {}", self.path));
                console.status(&format!("  Mode: {}", mode));
                if let Some(journal) = journal_mode {
                    console.status(&format!("  Journal: {}", journal.to_uppercase()));
                }
                if let Some(size) = page_size {
                    console.status(&format!("  Page size: {} bytes", size));
                }
            }
        }
    }

    /// Emit transaction state to console if available.
    #[cfg(feature = "console")]
    fn emit_transaction_state(&self, state: &str) {
        if let Some(console) = &self.console {
            if console.mode().is_plain() {
                console.status(&format!("Transaction: {}", state));
            } else {
                console.status(&format!("[{}] Transaction {}", state, state.to_lowercase()));
            }
        }
    }

    /// Emit query timing to console if available.
    #[cfg(feature = "console")]
    fn emit_query_timing(&self, elapsed_ms: f64, rows: usize) {
        if let Some(console) = &self.console {
            console.status(&format!("Query: {:.1}ms, {} rows", elapsed_ms, rows));
        }
    }

    /// Emit query results with PRAGMA-aware formatting.
    #[cfg(feature = "console")]
    fn emit_query_result(&self, sql: &str, col_names: &[String], rows: &[Row], elapsed_ms: f64) {
        if let Some(console) = &self.console {
            // Check if this is a PRAGMA query for special formatting
            let sql_upper = sql.trim().to_uppercase();
            let is_pragma = sql_upper.starts_with("PRAGMA");

            if is_pragma && !rows.is_empty() {
                // Format PRAGMA results as a table
                if console.mode().is_plain() {
                    // Plain text format for agents
                    console.status(&format!("{}:", sql.trim()));
                    // Header
                    console.status(&format!("  {}", col_names.join("|")));
                    // Rows
                    for row in rows.iter().take(20) {
                        let values: Vec<String> = (0..col_names.len())
                            .map(|i| {
                                row.get(i)
                                    .map(|v| format_value(v))
                                    .unwrap_or_else(|| "NULL".to_string())
                            })
                            .collect();
                        console.status(&format!("  {}", values.join("|")));
                    }
                    if rows.len() > 20 {
                        console.status(&format!("  ... and {} more rows", rows.len() - 20));
                    }
                    console.status(&format!("  ({:.1}ms)", elapsed_ms));
                } else {
                    // Rich format with table rendering
                    let mut table_output = String::new();
                    table_output.push_str(&format!("PRAGMA Query Results ({:.1}ms)\n", elapsed_ms));

                    // Calculate column widths
                    let mut widths: Vec<usize> = col_names.iter().map(|c| c.len()).collect();
                    for row in rows.iter().take(20) {
                        for (i, w) in widths.iter_mut().enumerate() {
                            let val_len = row.get(i).map(|v| format_value(v).len()).unwrap_or(4); // "NULL".len()
                            if val_len > *w {
                                *w = val_len;
                            }
                        }
                    }

                    // Build header separator
                    let sep: String = widths
                        .iter()
                        .map(|w| "-".repeat(*w + 2))
                        .collect::<Vec<_>>()
                        .join("+");
                    table_output.push_str(&format!("+{}+\n", sep));

                    // Header row
                    let header: String = col_names
                        .iter()
                        .enumerate()
                        .map(|(i, name)| format!(" {:width$} ", name, width = widths[i]))
                        .collect::<Vec<_>>()
                        .join("|");
                    table_output.push_str(&format!("|{}|\n", header));
                    table_output.push_str(&format!("+{}+\n", sep));

                    // Data rows
                    for row in rows.iter().take(20) {
                        let data: String = (0..col_names.len())
                            .map(|i| {
                                let val = row
                                    .get(i)
                                    .map(|v| format_value(v))
                                    .unwrap_or_else(|| "NULL".to_string());
                                format!(" {:width$} ", val, width = widths[i])
                            })
                            .collect::<Vec<_>>()
                            .join("|");
                        table_output.push_str(&format!("|{}|\n", data));
                    }
                    table_output.push_str(&format!("+{}+", sep));

                    if rows.len() > 20 {
                        table_output.push_str(&format!("\n... and {} more rows", rows.len() - 20));
                    }

                    console.status(&table_output);
                }
            } else {
                // Regular query timing
                self.emit_query_timing(elapsed_ms, rows.len());
            }
        }
    }

    /// Emit execute operation timing to console.
    #[cfg(feature = "console")]
    fn emit_execute_timing(&self, sql: &str, rows_affected: u64, elapsed_ms: f64) {
        if let Some(console) = &self.console {
            let sql_upper = sql.trim().to_uppercase();

            // Provide contextual message based on operation type
            let op_type = if sql_upper.starts_with("INSERT") {
                "Insert"
            } else if sql_upper.starts_with("UPDATE") {
                "Update"
            } else if sql_upper.starts_with("DELETE") {
                "Delete"
            } else if sql_upper.starts_with("CREATE") {
                "Create"
            } else if sql_upper.starts_with("DROP") {
                "Drop"
            } else if sql_upper.starts_with("ALTER") {
                "Alter"
            } else {
                "Execute"
            };

            if console.mode().is_plain() {
                console.status(&format!(
                    "{}: {} rows affected ({:.1}ms)",
                    op_type, rows_affected, elapsed_ms
                ));
            } else {
                console.status(&format!(
                    "[{}] {} rows affected ({:.1}ms)",
                    op_type.to_uppercase(),
                    rows_affected,
                    elapsed_ms
                ));
            }
        }
    }

    /// Emit busy waiting status to console.
    #[cfg(feature = "console")]
    pub fn emit_busy_waiting(&self, elapsed_secs: f64) {
        if let Some(console) = &self.console {
            if console.mode().is_plain() {
                console.status(&format!(
                    "Waiting for database lock... ({:.1}s)",
                    elapsed_secs
                ));
            } else {
                console.status(&format!(
                    "[..] Waiting for database lock... ({:.1}s)",
                    elapsed_secs
                ));
            }
        }
    }

    /// Emit WAL checkpoint progress to console.
    #[cfg(feature = "console")]
    pub fn emit_checkpoint_progress(&self, pages_done: u32, pages_total: u32) {
        if let Some(console) = &self.console {
            let pct = if pages_total > 0 {
                (pages_done as f64 / pages_total as f64) * 100.0
            } else {
                100.0
            };

            if console.mode().is_plain() {
                console.status(&format!(
                    "WAL checkpoint: {:.0}% ({}/{} pages)",
                    pct, pages_done, pages_total
                ));
            } else {
                // ASCII progress bar for rich mode
                let bar_width: usize = 20;
                let filled = ((pct / 100.0) * bar_width as f64).round() as usize;
                let empty = bar_width.saturating_sub(filled);
                let bar = format!("[{}{}]", "=".repeat(filled), " ".repeat(empty));
                console.status(&format!(
                    "WAL checkpoint: {} {:.0}% ({}/{} pages)",
                    bar, pct, pages_done, pages_total
                ));
            }
        }
    }

    /// No-op when console feature is disabled.
    #[cfg(not(feature = "console"))]
    #[allow(dead_code)]
    fn emit_open_status(&self) {}

    /// No-op when console feature is disabled.
    #[cfg(not(feature = "console"))]
    fn emit_transaction_state(&self, _state: &str) {}

    /// No-op when console feature is disabled.
    #[cfg(not(feature = "console"))]
    #[allow(dead_code)]
    fn emit_query_timing(&self, _elapsed_ms: f64, _rows: usize) {}

    /// No-op when console feature is disabled.
    #[cfg(not(feature = "console"))]
    #[allow(dead_code)]
    fn emit_query_result(
        &self,
        _sql: &str,
        _col_names: &[String],
        _rows: &[Row],
        _elapsed_ms: f64,
    ) {
    }

    /// No-op when console feature is disabled.
    #[cfg(not(feature = "console"))]
    #[allow(dead_code)]
    fn emit_execute_timing(&self, _sql: &str, _rows_affected: u64, _elapsed_ms: f64) {}

    /// No-op when console feature is disabled.
    #[cfg(not(feature = "console"))]
    pub fn emit_busy_waiting(&self, _elapsed_secs: f64) {}

    /// No-op when console feature is disabled.
    #[cfg(not(feature = "console"))]
    pub fn emit_checkpoint_progress(&self, _pages_done: u32, _pages_total: u32) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    static NEXT_TEMP_DB: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    fn unique_temp_db_path(label: &str) -> std::path::PathBuf {
        let nonce = NEXT_TEMP_DB.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "sqlmodel_{label}_{}_{}.db",
            std::process::id(),
            nonce
        ))
    }

    fn assert_transaction_owned<T>(outcome: Outcome<T, Error>) {
        match outcome {
            Outcome::Err(error) => assert!(
                error.to_string().contains("owned by a typed transaction"),
                "expected an ownership error, got {error}"
            ),
            _ => panic!("unrelated connection access must fail before SQL dispatch"),
        }
    }

    #[test]
    fn cursor_reads_a_single_wal_snapshot_in_bounded_batches() {
        let path = unique_temp_db_path("cursor_snapshot");
        let config = SqliteConfig::file(path.to_string_lossy().into_owned());
        let reader = SqliteConnection::open(&config).unwrap();
        let writer = SqliteConnection::open(&config).unwrap();
        reader.execute_raw("PRAGMA journal_mode=WAL; CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1),(2),(3)").unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        rt.block_on(async {
            let mut rows = reader
                .query_cursor(
                    &cx,
                    "SELECT id FROM t WHERE id >= ? ORDER BY id",
                    &[Value::BigInt(1)],
                )
                .await
                .expect("open cursor");
            let one = NonZeroUsize::MIN;
            assert_eq!(
                rows.fetch_many(&cx, one).await.expect("first")[0]
                    .get_as::<i64>(0)
                    .unwrap(),
                1
            );
            assert!(reader.execute_sync("DELETE FROM t", &[]).is_err());
            assert!(matches!(reader.begin(&cx).await, Outcome::Err(_)));
            writer
                .execute_raw("DELETE FROM t WHERE id = 2; INSERT INTO t VALUES (4)")
                .unwrap();
            let rest = rows
                .fetch_many(&cx, NonZeroUsize::new(20).unwrap())
                .await
                .expect("remaining snapshot");
            assert_eq!(
                rest.iter()
                    .map(|row| row.get_as::<i64>(0).unwrap())
                    .collect::<Vec<_>>(),
                [2, 3]
            );
            let mut next = reader
                .query_cursor(&cx, "VALUES (10),(20)", &[])
                .await
                .expect("connection released at EOF");
            assert!(
                rows.fetch_many(&cx, one)
                    .await
                    .expect("exhausted")
                    .is_empty()
            );
            drop(rows);
            assert_eq!(
                next.fetch_many(&cx, one).await.expect("new cursor")[0]
                    .get_as::<i64>(0)
                    .unwrap(),
                10
            );
            next.close();
            assert_eq!(
                reader.query_sync("SELECT max(id) FROM t", &[]).unwrap()[0]
                    .get_as::<i64>(0)
                    .unwrap(),
                4
            );
        });
        drop(writer);
        drop(reader);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cursor_releases_transaction_on_error_cancel_and_early_drop() {
        let db = SqliteConnection::open_memory().unwrap();
        db.execute_raw("CREATE TABLE t(id INTEGER)").unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        rt.block_on(async {
            for sql in ["; /*x*/ PRAGMA user_version=77", "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x RETURNING id", "SELECT 1; DELETE FROM t"] {
                assert!(matches!(db.query_cursor(&cx, sql, &[]).await, Outcome::Err(_)));
            }
            assert_eq!(db.query_sync("PRAGMA user_version", &[]).unwrap()[0].get_as::<i64>(0).unwrap(), 0);
            let tx = db.begin(&cx).await.expect("begin");
            tx.execute(&cx, "INSERT INTO t VALUES (5)", &[]).await.expect("insert");
            let one = NonZeroUsize::MIN;
            let mut c = tx.query_cursor(&cx, "SELECT id FROM t UNION ALL SELECT CAST(x'ff' AS TEXT)", &[]).await.expect("open");
            assert_eq!(c.fetch_many(&cx, one).await.expect("uncommitted row")[0].get_as::<i64>(0).unwrap(), 5);
            assert!(matches!(c.fetch_many(&cx, one).await, Outcome::Err(Error::Type(_))));
            drop(c);
            let mut c = tx.query_cursor(&cx, "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n) SELECT i FROM n", &[]).await.expect("open unbounded input");
            assert_eq!(c.fetch_many(&cx, NonZeroUsize::new(7).unwrap()).await.expect("bounded")[6].get_as::<i64>(0).unwrap(), 7);
            let cancelled = Cx::for_testing();
            cancelled.set_cancel_requested(true);
            assert!(matches!(c.fetch_many(&cancelled, one).await, Outcome::Cancelled(_)));
            let partial = tx.query_cursor(&cx, "SELECT id FROM t", &[]).await.expect("released after cancellation");
            drop(partial);
            drop(c);
            tx.rollback(&cx).await.expect("connection available");
            assert!(db.query_sync("SELECT * FROM t", &[]).unwrap().is_empty());
        });
    }

    #[test]
    fn running_statements_observe_cancellation_and_release_the_progress_handler() {
        use libsqlite3_sys as native;
        unsafe extern "C" fn cancel(
            context: *mut native::sqlite3_context,
            _argc: c_int,
            _argv: *mut *mut native::sqlite3_value,
        ) {
            // SAFETY: the registered context is the test Cx, which lives
            // longer than the connection and every invocation.
            unsafe {
                let cx = &*native::sqlite3_user_data(context).cast::<Cx>();
                cx.set_cancel_requested(true);
                native::sqlite3_result_int(context, 1);
            }
        }

        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE numbers(n INTEGER)").unwrap();
        {
            let inner = conn.inner.lock().unwrap();
            // SAFETY: registration is under the connection lock, and SQLite
            // drops the function on close, before cx goes out of scope.
            let rc = unsafe {
                native::sqlite3_create_function_v2(
                    inner.db.cast(),
                    c"cancel_now".as_ptr(),
                    0,
                    native::SQLITE_UTF8,
                    ptr::from_ref(&cx).cast_mut().cast(),
                    Some(cancel),
                    None,
                    None,
                    None,
                )
            };
            assert_eq!(rc, ffi::SQLITE_OK);
        }
        // Signal only after SQLite has entered the recursive query.
        let series = "WITH RECURSIVE s(n) AS (
            SELECT cancel_now() UNION ALL SELECT n + 1 FROM s WHERE n < 10000
        )";
        rt.block_on(async {
            assert!(matches!(
                conn.query_one(&cx, &format!("{series} SELECT sum(n) FROM s"), &[])
                    .await,
                Outcome::Cancelled(_)
            ));
            cx.set_cancel_requested(false);
            let tx = conn.begin(&cx).await.into_result().unwrap();
            assert!(matches!(
                tx.execute(
                    &cx,
                    &format!("{series} INSERT INTO numbers SELECT n FROM s"),
                    &[]
                )
                .await,
                Outcome::Cancelled(_)
            ));
            drop(tx);
        });
        assert_eq!(
            conn.query_sync("SELECT count(*) FROM numbers", &[])
                .unwrap()[0]
                .get_as::<i64>(0)
                .unwrap(),
            0
        );
        // A long synchronous query on the same connection must no longer see
        // the cancelled context's progress handler.
        let sql = "WITH RECURSIVE s(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM s WHERE n < 10000)
                   SELECT max(n) FROM s";
        assert_eq!(
            conn.query_sync(sql, &[]).unwrap()[0]
                .get_as::<i64>(0)
                .unwrap(),
            10000
        );
    }

    #[test]
    fn typed_transaction_excludes_shared_connection_operations() {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        let conn = SqliteConnection::open_memory().unwrap();
        let other = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE owned (id INTEGER PRIMARY KEY)")
            .unwrap();
        rt.block_on(async {
            let prepared = conn
                .prepare(&cx, "INSERT INTO owned VALUES (?1)")
                .await.into_result().unwrap();
            let tx = conn.begin(&cx).await.into_result().unwrap();
            tx.execute(&cx, "INSERT INTO owned VALUES (1), (3)", &[])
                .await
                .into_result()
                .unwrap();

            // Another shared reference must never join this transaction.
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        for sql in ["INSERT INTO owned VALUES (2)", "COMMIT", "ROLLBACK"] {
                            assert!(conn.execute_raw(sql).is_err(), "{sql}");
                        }
                        assert!(conn.query_sync("SELECT * FROM owned", &[]).is_err());
                        assert!(conn.execute_sync("DELETE FROM owned", &[]).is_err());
                        assert!(conn.backup_to_connection(&other).is_err());
                        assert!(other.backup_to_connection(&conn).is_err());
                    })
                    .join()
                    .unwrap();
            });
            assert_transaction_owned(conn.query(&cx, "SELECT * FROM owned", &[]).await);
            assert_transaction_owned(conn.query_one(&cx, "SELECT * FROM owned", &[]).await);
            assert_transaction_owned(conn.execute(&cx, "DELETE FROM owned", &[]).await);
            assert_transaction_owned(conn.insert(&cx, "INSERT INTO owned VALUES (2)", &[]).await);
            assert_transaction_owned(
                conn.batch(&cx, &[("DELETE FROM owned".to_string(), vec![])])
                    .await,
            );
            assert_transaction_owned(conn.prepare(&cx, "SELECT * FROM owned").await);
            assert_transaction_owned(
                conn.execute_prepared(&cx, &prepared, &[Value::Int(2)])
                    .await,
            );
            assert_transaction_owned(conn.query_prepared(&cx, &prepared, &[Value::Int(2)]).await);
            assert_transaction_owned(conn.ping(&cx).await);
            assert_transaction_owned(conn.begin(&cx).await);
            assert_transaction_owned(conn.begin_schema_change(&cx).await);
            assert_transaction_owned(conn.commit_transaction(&cx).await);
            assert_transaction_owned(conn.rollback_transaction(&cx).await);

            let savepoint = "owned\"savepoint";
            tx.savepoint(&cx, savepoint).await.into_result().unwrap();
            tx.execute(&cx, "INSERT INTO owned VALUES (4)", &[])
                .await
                .into_result()
                .unwrap();
            tx.rollback_to(&cx, savepoint).await.into_result().unwrap();
            tx.release(&cx, savepoint).await.into_result().unwrap();
            let first = tx
                .query_one(&cx, "SELECT id FROM owned ORDER BY id", &[])
                .await
                .into_result()
                .unwrap()
                .unwrap();
            assert_eq!(first.get_as::<i64>(0).unwrap(), 1);
            tx.commit(&cx).await.into_result().unwrap();

            let first = conn
                .query_one(&cx, "SELECT id FROM owned ORDER BY id", &[])
                .await
                .into_result()
                .unwrap()
                .unwrap();
            assert_eq!(first.get_as::<i64>(0).unwrap(), 1);
            let rows = conn
                .query_sync("SELECT id FROM owned ORDER BY id", &[])
                .unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[1].get_as::<i64>(0).unwrap(), 3);
            conn.execute_prepared(&cx, &prepared, &[Value::Int(2)])
                .await
                .into_result()
                .unwrap();
            conn.ping(&cx).await.into_result().unwrap();
        });
    }

    #[test]
    fn scoped_statements_reject_scripts_before_writes_or_pragma_changes() {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY); CREATE TABLE events (id INTEGER)")
            .unwrap();
        let trigger = "CREATE TRIGGER record_insert AFTER INSERT ON t BEGIN
            INSERT INTO events VALUES (new.id);
            INSERT INTO events VALUES (CASE WHEN new.id > 0 THEN -new.id ELSE 0 END);
            END; /* only trivia remains */ ; -- ;";
        conn.execute_sync(trigger, &[]).unwrap();
        rt.block_on(async {
            let script = "INSERT INTO t VALUES (?1); INSERT INTO t VALUES (2)";
            assert!(matches!(conn.prepare(&cx, script).await, Outcome::Err(_)));
            assert!(conn.execute_sync(script, &[Value::Int(1)]).is_err());
            assert!(conn.query_sync("INSERT INTO t VALUES (3) RETURNING id; invalid", &[]).is_err());
            conn.execute_raw("PRAGMA foreign_keys=ON").unwrap();
            for directive in ["PRAGMA", "EXPLAIN PRAGMA", "EXPLAIN QUERY PLAN PRAGMA"] {
                let sql = format!("; /* leading */ {directive} foreign_keys=OFF; SELECT 1");
                assert!(conn.execute_sync(&sql, &[]).is_err());
                let rows = conn.query_sync("PRAGMA foreign_keys", &[]).unwrap();
                assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
            }
            let tx = conn.begin(&cx).await.into_result().unwrap();
            assert!(matches!(tx.execute(&cx, "COMMIT; INSERT INTO t VALUES (4)", &[]).await, Outcome::Err(_)));
            assert!(matches!(tx.query(&cx, script, &[Value::Int(5)]).await, Outcome::Err(_)));
            tx.execute(&cx, "INSERT INTO t VALUES (6); ; /* ; */ -- trailing", &[])
                .await
                .into_result()
                .unwrap();
            tx.rollback(&cx).await.into_result().unwrap();
            assert!(conn.query_sync("SELECT * FROM t", &[]).unwrap().is_empty());
            assert!(conn.query_sync("SELECT * FROM events", &[]).unwrap().is_empty());
            conn.execute_sync("INSERT INTO t VALUES (7)", &[]).unwrap();
            assert_eq!(conn.query_sync("SELECT * FROM events", &[]).unwrap().len(), 2);
            assert!(conn.query_sync("SELECT 'a;''b'; ; -- ;\n /* ; */", &[]).is_ok());
        });
    }

    #[test]
    fn typed_transaction_automatic_rollback_never_becomes_autocommit() {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        for completion in ["commit", "rollback", "drop"] {
            let conn = SqliteConnection::open_memory().unwrap();
            conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)")
                .unwrap();
            rt.block_on(async {
                let tx = conn.begin(&cx).await.into_result().unwrap();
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
                assert!(matches!(
                    tx.query(&cx, "INSERT INTO t VALUES (4) RETURNING id", &[])
                        .await,
                    Outcome::Err(_)
                ));
                assert!(matches!(tx.savepoint(&cx, "new_tx").await, Outcome::Err(_)));
                // Even after native rollback, the old owner must exclude a
                // new transaction until its handle is discarded.
                assert_transaction_owned(conn.begin(&cx).await);
                match completion {
                    "commit" => assert!(matches!(tx.commit(&cx).await, Outcome::Err(_))),
                    "rollback" => tx.rollback(&cx).await.into_result().unwrap(),
                    _ => drop(tx),
                }
                let rows = conn.query_sync("SELECT id FROM t", &[]).unwrap();
                assert_eq!(rows.len(), 1, "{completion}");
                assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
                let next = conn.begin(&cx).await.into_result().unwrap();
                next.execute(&cx, "INSERT INTO t VALUES (5)", &[])
                    .await
                    .into_result()
                    .unwrap();
                next.commit(&cx).await.into_result().unwrap();
            });
            assert_eq!(conn.query_sync("SELECT * FROM t", &[]).unwrap().len(), 2);
        }
    }

    #[test]
    fn typed_transaction_drop_and_cancel_release_ownership_after_rollback() {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        for completion in ["rollback", "drop", "cancel_commit", "cancel_rollback"] {
            let conn = SqliteConnection::open_memory().unwrap();
            conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
                .unwrap();
            let cx = Cx::for_testing();
            rt.block_on(async {
                let tx = conn.begin(&cx).await.into_result().unwrap();
                tx.execute(&cx, "INSERT INTO t VALUES (1)", &[])
                    .await
                    .into_result()
                    .unwrap();
                if completion.starts_with("cancel_") {
                    cx.set_cancel_requested(true);
                }
                match completion {
                    "rollback" => tx.rollback(&cx).await.into_result().unwrap(),
                    "cancel_commit" => {
                        let mut finalizer = std::pin::pin!(tx.commit(&cx));
                        assert!(matches!(finalizer.as_mut().await, Outcome::Cancelled(_)));
                        assert!(conn.query_sync("SELECT * FROM t", &[]).unwrap().is_empty());
                    }
                    "cancel_rollback" => {
                        let mut finalizer = std::pin::pin!(tx.rollback(&cx));
                        assert!(matches!(finalizer.as_mut().await, Outcome::Cancelled(_)));
                        assert!(conn.query_sync("SELECT * FROM t", &[]).unwrap().is_empty());
                    }
                    _ => drop(tx),
                }
            });
            assert!(conn.query_sync("SELECT * FROM t", &[]).unwrap().is_empty());
            conn.execute_raw("INSERT INTO t VALUES (2)").unwrap();
        }
    }

    #[test]
    fn typed_transaction_unpolled_begin_and_raw_transaction_boundaries() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE t (id INTEGER PRIMARY KEY)")
            .unwrap();
        let cx = Cx::for_testing();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let pending = conn.begin(&cx);
        assert!(conn.execute_raw("INSERT INTO t VALUES (1)").is_err());
        drop(pending);
        assert!(conn.query_sync("SELECT * FROM t", &[]).unwrap().is_empty());
        conn.execute_raw("BEGIN; INSERT INTO t VALUES (2)").unwrap();
        assert!(matches!(rt.block_on(conn.begin(&cx)), Outcome::Err(_)));
        assert_eq!(conn.query_sync("SELECT * FROM t", &[]).unwrap().len(), 1);
        rt.block_on(conn.rollback_transaction(&cx))
            .into_result()
            .unwrap();
        assert!(conn.query_sync("SELECT * FROM t", &[]).unwrap().is_empty());
        cx.set_cancel_requested(true);
        assert!(matches!(
            rt.block_on(conn.begin(&cx)),
            Outcome::Cancelled(_)
        ));
        conn.execute_raw("INSERT INTO t VALUES (3)").unwrap();
        assert_eq!(conn.query_sync("SELECT * FROM t", &[]).unwrap().len(), 1);
    }

    fn foreign_key_setting(conn: &SqliteConnection) -> i64 {
        conn.query_sync("PRAGMA foreign_keys", &[]).unwrap()[0]
            .get_as(0)
            .unwrap()
    }

    #[test]
    fn schema_change_commit_restores_original_foreign_keys() {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        for enabled in [false, true] {
            let conn = SqliteConnection::open_memory().unwrap();
            conn.execute_raw(if enabled {
                "PRAGMA foreign_keys = ON"
            } else {
                "PRAGMA foreign_keys = OFF"
            })
            .unwrap();
            conn.execute_raw(
                "CREATE TABLE parent (id INTEGER PRIMARY KEY); \
                 CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parent(id)); \
                 INSERT INTO parent VALUES (1)",
            )
            .unwrap();
            rt.block_on(async {
                let tx = conn.begin_schema_change(&cx).await.into_result().unwrap();
                assert_eq!(
                    tx.query(&cx, "PRAGMA foreign_keys", &[])
                        .await
                        .into_result()
                        .unwrap()[0]
                        .get_as::<i64>(0)
                        .unwrap(),
                    0
                );
                tx.execute(&cx, "INSERT INTO child VALUES (1, 1)", &[])
                    .await
                    .into_result()
                    .unwrap();
                tx.commit(&cx).await.into_result().unwrap();
            });
            assert_eq!(foreign_key_setting(&conn), i64::from(enabled));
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
                let conn = SqliteConnection::open_memory().unwrap();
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
                    foreign_key_setting(&conn),
                    i64::from(enabled),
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
                conn.finish_transaction_sync(false, None).unwrap();
            }
        }
    }

    #[test]
    fn schema_change_unpolled_begin_and_cancelled_begin_do_not_leak_state() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys = ON").unwrap();
        let cx = Cx::for_testing();
        let pending = conn.begin_schema_change(&cx);
        assert!(conn.query_sync("PRAGMA foreign_keys", &[]).is_err());
        drop(pending);
        assert_eq!(foreign_key_setting(&conn), 1);
        cx.set_cancel_requested(true);
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        assert!(matches!(
            rt.block_on(conn.begin_schema_change(&cx)),
            Outcome::Cancelled(_)
        ));
        assert_eq!(foreign_key_setting(&conn), 1);
        conn.begin_sync(IsolationLevel::ReadCommitted, None)
            .unwrap();
        conn.finish_transaction_sync(false, None).unwrap();
    }

    #[test]
    fn schema_change_rejects_raw_and_guarded_transactions_without_ending_them() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys = ON; CREATE TABLE t (id INTEGER)")
            .unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        conn.execute_raw("BEGIN; INSERT INTO t VALUES (1)").unwrap();
        assert!(matches!(
            rt.block_on(conn.begin_schema_change(&cx)),
            Outcome::Err(_)
        ));
        assert_eq!(conn.query_sync("SELECT * FROM t", &[]).unwrap().len(), 1);
        assert_eq!(foreign_key_setting(&conn), 1);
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
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 2);
    }

    #[test]
    fn schema_change_failed_begin_restores_foreign_keys() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("PRAGMA foreign_keys = ON; PRAGMA query_only = ON")
            .unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        let cx = Cx::for_testing();
        assert!(matches!(
            rt.block_on(conn.begin_schema_change(&cx)),
            Outcome::Err(_)
        ));
        assert_eq!(foreign_key_setting(&conn), 1);
        conn.execute_raw("PRAGMA query_only = OFF").unwrap();
        conn.begin_sync(IsolationLevel::ReadCommitted, None)
            .unwrap();
        conn.finish_transaction_sync(false, None).unwrap();
    }

    #[test]
    fn schema_change_commit_after_automatic_rollback_restores_foreign_keys() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "PRAGMA foreign_keys = ON; CREATE TABLE t (id INTEGER PRIMARY KEY); INSERT INTO t VALUES (1)",
        ).unwrap();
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
            assert!(matches!(tx.commit(&cx).await, Outcome::Err(_)));
        });
        assert_eq!(foreign_key_setting(&conn), 1);
        assert_eq!(conn.query_sync("SELECT * FROM t", &[]).unwrap().len(), 1);
        conn.begin_sync(IsolationLevel::ReadCommitted, None)
            .unwrap();
        conn.finish_transaction_sync(false, None).unwrap();
    }

    #[test]
    fn test_open_memory() {
        let conn = SqliteConnection::open_memory().unwrap();
        assert_eq!(conn.path(), ":memory:");
    }

    #[test]
    fn test_execute_raw() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        conn.execute_raw("INSERT INTO test (name) VALUES ('Alice')")
            .unwrap();
        assert_eq!(conn.changes(), 1);
        assert_eq!(conn.last_insert_rowid(), 1);

        let pre_sqlite_error = conn
            .execute_raw("SELECT \0")
            .expect_err("NUL-bearing SQL must fail before SQLite");
        assert_eq!(
            sqlite_error_code(&pre_sqlite_error),
            None,
            "errors produced before the native call must not invent a SQLite result code"
        );
    }

    #[test]
    fn test_query_sync() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        conn.execute_raw("INSERT INTO test (name) VALUES ('Alice'), ('Bob')")
            .unwrap();

        let rows = conn
            .query_sync("SELECT * FROM test ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 2);

        assert_eq!(rows[0].get_named::<i32>("id").unwrap(), 1);
        assert_eq!(rows[0].get_named::<String>("name").unwrap(), "Alice");
        assert_eq!(rows[1].get_named::<i32>("id").unwrap(), 2);
        assert_eq!(rows[1].get_named::<String>("name").unwrap(), "Bob");
    }

    #[test]
    fn test_parameterized_query() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT, age INTEGER)")
            .unwrap();

        conn.execute_sync(
            "INSERT INTO test (name, age) VALUES (?, ?)",
            &[Value::Text("Alice".to_string()), Value::Int(30)],
        )
        .unwrap();

        let rows = conn
            .query_sync(
                "SELECT * FROM test WHERE name = ?",
                &[Value::Text("Alice".to_string())],
            )
            .unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<String>("name").unwrap(), "Alice");
        assert_eq!(rows[0].get_named::<i32>("age").unwrap(), 30);
    }

    #[test]
    fn missing_sqlite_bindings_cannot_broaden_a_delete() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE items (id INTEGER); INSERT INTO items VALUES (1), (2)")
            .unwrap();
        let sql = "DELETE FROM items WHERE :id IS NULL OR id = :id";
        let error = conn.execute_sync(sql, &[]).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("expected 1 SQLite parameter slots")
        );
        assert_eq!(sqlite_error_code(&error), None);
        assert!(
            conn.query_sync(&format!("{sql} RETURNING id"), &[])
                .is_err()
        );
        assert_eq!(
            conn.query_sync("SELECT id FROM items", &[]).unwrap().len(),
            2
        );
        assert_eq!(conn.execute_sync(sql, &[Value::Int(1)]).unwrap(), 1);
        assert_eq!(conn.execute_sync(sql, &[Value::Null]).unwrap(), 1);

        // Ignore placeholder-like text in comments and literals. ?3 is the
        // third slot even when the first two are absent from the SQL.
        let sparse = "SELECT ?3 AS v, '?9' AS literal /* :unused */";
        assert!(conn.query_sync(sparse, &[Value::Int(3)]).is_err());
        let rows = conn
            .query_sync(sparse, &[Value::Null, Value::Null, Value::Int(42)])
            .unwrap();
        assert_eq!(rows[0].get_named::<i32>("v").unwrap(), 42);
    }

    #[test]
    fn prepared_writes_participate_in_the_owning_transaction() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_sync("CREATE TABLE items(id INTEGER PRIMARY KEY)", &[])
            .unwrap();
        let cx = Cx::for_testing();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let insert = conn
                .prepare(&cx, "INSERT INTO items VALUES(?1)")
                .await
                .into_result()
                .unwrap();
            let tx = conn.begin(&cx).await.into_result().unwrap();
            let select = tx
                .prepare(&cx, "SELECT id FROM items")
                .await
                .into_result()
                .unwrap();
            assert_transaction_owned(conn.close_prepared(&cx, &select).await);
            tx.execute_prepared(&cx, &insert, &[Value::Int(11)])
                .await
                .into_result()
                .unwrap();
            let rows = tx
                .query_prepared(&cx, &select, &[])
                .await
                .into_result()
                .unwrap();
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 11);
            tx.rollback(&cx).await.into_result().unwrap();
            assert!(
                conn.query_prepared(&cx, &select, &[])
                    .await
                    .into_result()
                    .unwrap()
                    .is_empty()
            );

            let tx = conn.begin(&cx).await.into_result().unwrap();
            tx.execute_prepared(&cx, &insert, &[Value::Int(22)])
                .await
                .into_result()
                .unwrap();
            tx.close_prepared(&cx, &insert).await.into_result().unwrap();
            tx.commit(&cx).await.into_result().unwrap();
            let rows = conn
                .query_prepared(&cx, &select, &[])
                .await
                .into_result()
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 22);
            assert!(matches!(
                conn.execute_prepared(&cx, &insert, &[Value::Int(33)]).await,
                Outcome::Err(_)
            ));
        });
    }

    #[test]
    fn explicit_preparation_reuses_one_native_vm_and_reclaims_abandoned_handles() {
        let connection = SqliteConnection::open_memory().unwrap();
        let cx = Cx::for_testing();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .unwrap();
        rt.block_on(async {
            let handle = connection
                .prepare(&cx, "SELECT ?1")
                .await
                .into_result()
                .unwrap();
            for number in [11, 22] {
                let rows = connection
                    .query_prepared(&cx, &handle, &[Value::Int(number)])
                    .await
                    .into_result()
                    .unwrap();
                assert_eq!(rows[0].get_as::<i32>(0).unwrap(), number);
            }
            {
                let inner = connection.inner.lock().unwrap();
                let vm = inner.prepared_vm(&handle).unwrap();
                const SQLITE_STMTSTATUS_RUN: c_int = 6;
                // SAFETY: vm is live and exclusively locked, and this counter
                // increments once per execution of that particular VM.
                assert_eq!(
                    unsafe { ffi::sqlite3_stmt_status(vm.0, SQLITE_STMTSTATUS_RUN, 0) },
                    2
                );
            }
            drop(handle);
            let next = connection
                .prepare(&cx, "SELECT 1")
                .await
                .into_result()
                .unwrap();
            assert_eq!(connection.inner.lock().unwrap().prepared.len(), 1);
            connection
                .close_prepared(&cx, &next)
                .await
                .into_result()
                .unwrap();
            let inner = connection.inner.lock().unwrap();
            // SAFETY: null asks SQLite for its first remaining compiled statement.
            assert!(unsafe { ffi::sqlite3_next_stmt(inner.db, ptr::null_mut()) }.is_null());
        });
    }

    #[test]
    fn test_prepared_errors_retain_exact_native_codes() {
        let conn = SqliteConnection::open_memory().unwrap();

        let prepare_error = conn
            .query_sync("SELEC 1", &[])
            .expect_err("invalid SQL must fail during prepare");
        let prepare_code = sqlite_error_code(&prepare_error)
            .expect("prepare failures must retain their native SQLite result code");
        assert_eq!(prepare_code.primary(), ffi::SQLITE_ERROR);
        assert_eq!(prepare_code.extended(), ffi::SQLITE_ERROR);

        let query_bind_error = conn
            .query_sync("SELECT ?1", &[Value::Int(1), Value::Int(2)])
            .expect_err("binding beyond the statement parameter count must fail");
        let execute_bind_error = conn
            .execute_sync("SELECT ?1", &[Value::Int(1), Value::Int(2)])
            .expect_err("execute_sync must retain the same bind failure");
        for error in [&query_bind_error, &execute_bind_error] {
            let code = sqlite_error_code(error)
                .expect("bind failures must survive statement finalization");
            assert_eq!(code.primary(), ffi::SQLITE_RANGE);
            assert_eq!(code.extended(), ffi::SQLITE_RANGE);
        }

        conn.execute_raw("CREATE TABLE exact_codes (value INTEGER UNIQUE)")
            .unwrap();
        conn.execute_sync("INSERT INTO exact_codes VALUES (1)", &[])
            .unwrap();
        let execute_step_error = conn
            .execute_sync("INSERT INTO exact_codes VALUES (1)", &[])
            .expect_err("duplicate prepared insert must fail during step");
        let query_step_error = conn
            .query_sync("INSERT INTO exact_codes VALUES (1) RETURNING value", &[])
            .expect_err("query_sync must retain a step failure before finalization");
        for error in [&execute_step_error, &query_step_error] {
            let code = sqlite_error_code(error)
                .expect("step failures must retain their extended SQLite result code");
            assert_eq!(code.primary(), ffi::SQLITE_CONSTRAINT);
            assert_eq!(code.extended(), ffi::SQLITE_CONSTRAINT_UNIQUE);
            assert!(
                matches!(error, Error::Query(query) if query.kind == QueryErrorKind::Constraint),
                "unique violations should map to the constraint error family: {error}"
            );
        }
    }

    #[test]
    fn constraint_predicates_distinguish_real_sqlite_extended_codes() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "PRAGMA foreign_keys=ON;
             CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL);
             CREATE TABLE c(pid INTEGER REFERENCES p(id));
             INSERT INTO p VALUES (1, 'existing')",
        )
        .unwrap();
        for (sql, unique, foreign_key) in [
            ("INSERT INTO p VALUES(1, 'other')", true, false),
            ("INSERT INTO p VALUES(2, 'existing')", true, false),
            ("INSERT INTO c VALUES(99)", false, true),
            ("INSERT INTO p VALUES(2, NULL)", false, false),
        ] {
            let Error::Query(error) = conn.execute_sync(sql, &[]).unwrap_err() else {
                panic!()
            };
            assert_eq!(error.is_unique_violation(), unique, "{error:?}");
            assert_eq!(error.is_foreign_key_violation(), foreign_key, "{error:?}");
            assert!(error.sqlstate.is_none());
        }
    }

    #[test]
    fn test_empty_prepared_sql_is_rejected_before_statement_ffi() {
        let conn = SqliteConnection::open_memory().unwrap();

        for sql in ["", " \n\t", "-- comment only\n", "/* comment only */"] {
            for error in [
                conn.query_sync(sql, &[])
                    .expect_err("empty query SQL must not produce a null statement"),
                conn.execute_sync(sql, &[])
                    .expect_err("empty execute SQL must not produce a null statement"),
            ] {
                assert!(
                    matches!(error, Error::Query(ref query) if query.kind == QueryErrorKind::Syntax),
                    "empty prepared SQL should be a typed syntax error: {error}"
                );
                assert!(error.to_string().contains("no executable statement"));
                assert_eq!(sqlite_error_code(&error), None);
            }
        }
    }

    #[test]
    fn invalid_text_keys_never_alias_a_valid_replacement_character_key() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE records (id TEXT PRIMARY KEY);
             INSERT INTO records VALUES ('�'), (CAST(X'FF' AS TEXT));",
        )
        .unwrap();

        // The second stored key used to hydrate as the first, even when both
        // occurred in the same result. A subsequent edit would target '�'.
        let error = conn
            .query_sync("SELECT id FROM records ORDER BY rowid", &[])
            .unwrap_err();
        assert!(matches!(error, Error::Type(ref e) if e.column.as_deref() == Some("id")));
        let keys = conn
            .query_sync("SELECT CAST(id AS BLOB) FROM records ORDER BY rowid", &[])
            .unwrap();
        assert_eq!(keys[0].get_as::<Vec<u8>>(0).unwrap(), "�".as_bytes());
        assert_eq!(keys[1].get_as::<Vec<u8>>(0).unwrap(), [0xff]);

        let rows = conn
            .query_sync("SELECT '�' || char(0) || '雪', ''", &[])
            .unwrap();
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "�\0雪");
        assert_eq!(rows[0].get_as::<String>(1).unwrap(), "");
        conn.execute_raw("DROP TABLE records").unwrap();
    }

    #[test]
    fn query_one_decodes_only_the_first_row_and_finishes_the_statement() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE items (id INTEGER PRIMARY KEY)").unwrap();
        let rt = asupersync::runtime::RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        rt.block_on(async {
            let mixed = "SELECT 'first' AS label UNION ALL SELECT CAST(X'FF' AS TEXT)";
            let first = conn.query_one(&cx, mixed, &[]).await.into_result().unwrap().unwrap();
            assert_eq!(first.get_named::<String>("label").unwrap(), "first");
            assert!(matches!(conn.query(&cx, mixed, &[]).await, Outcome::Err(Error::Type(_))));
            assert!(matches!(conn.query_one(&cx, "SELECT 1 WHERE 0", &[]).await, Outcome::Ok(None)));
            assert!(matches!(
                conn.query_one(&cx, "SELECT CAST(X'FF' AS TEXT) AS label", &[]).await,
                Outcome::Err(Error::Type(error)) if error.column.as_deref() == Some("label")
            ));

            // A later native error must win even if the first row was valid
            // or its text could not be represented by the Rust value type.
            for first in ["1", "CAST(X'FF' AS TEXT)"] {
                let sql = format!("SELECT {first} UNION ALL SELECT abs(-9223372036854775808)");
                let Outcome::Err(error) = conn.query_one(&cx, &sql, &[]).await else {
                    panic!("expected the native integer overflow");
                };
                assert_eq!(sqlite_error_code(&error).unwrap().primary(), ffi::SQLITE_ERROR);
            }

            let tx = conn.begin(&cx).await.into_result().unwrap();
            let sql = "INSERT INTO items VALUES (1), (2) RETURNING
                       CASE id WHEN 1 THEN 'first' ELSE CAST(X'FF' AS TEXT) END AS label";
            let row = tx.query_one(&cx, sql, &[]).await.into_result().unwrap().unwrap();
            assert_eq!(row.get_named::<String>("label").unwrap(), "first");
            let count = tx.query_one(&cx, "SELECT count(*) FROM items", &[]).await
                .into_result().unwrap().unwrap();
            assert_eq!(count.get_as::<i64>(0).unwrap(), 2);
            tx.rollback(&cx).await.into_result().unwrap();
            assert!(conn.query_sync("SELECT id FROM items", &[]).unwrap().is_empty());
        });
    }

    #[test]
    fn test_execute_returning_steps_until_done_and_retains_late_busy() {
        let path = unique_temp_db_path("returning_busy");
        let _ = std::fs::remove_file(&path);
        let config = SqliteConfig::file(path.to_string_lossy().into_owned()).busy_timeout(0);
        let writer = SqliteConnection::open(&config).unwrap();
        writer.execute_raw("PRAGMA journal_mode=DELETE").unwrap();
        writer
            .execute_raw("CREATE TABLE returning_rows (value INTEGER)")
            .unwrap();
        let reader = SqliteConnection::open(&config).unwrap();
        reader.execute_raw("BEGIN DEFERRED").unwrap();
        reader
            .query_sync("SELECT COUNT(*) FROM returning_rows", &[])
            .unwrap();

        let error = writer
            .execute_sync("INSERT INTO returning_rows VALUES (7) RETURNING value", &[])
            .expect_err("the read lock must surface after RETURNING rows but before DONE");
        let code = sqlite_error_code(&error)
            .expect("late RETURNING completion failure must retain its native code");
        assert_eq!(code.primary(), ffi::SQLITE_BUSY);
        assert!(
            matches!(error, Error::Query(ref query) if query.kind == QueryErrorKind::Deadlock),
            "late SQLITE_BUSY should map to the deadlock family: {error}"
        );

        let error = writer
            .insert_sync("INSERT INTO returning_rows VALUES (8) RETURNING rowid", &[])
            .expect_err("generated-key retrieval must wait for the same final completion");
        assert_eq!(
            sqlite_error_code(&error).unwrap().primary(),
            ffi::SQLITE_BUSY
        );

        // The first result row contains malformed TEXT. Its conversion error
        // must not mask the writer's later failed commit, for either VM lifetime.
        let sql = "INSERT INTO returning_rows VALUES (9) RETURNING CAST(X'FF' AS TEXT)";
        let error = writer.query_sync(sql, &[]).unwrap_err();
        assert_eq!(sqlite_error_code(&error).unwrap().primary(), ffi::SQLITE_BUSY);
        let rt = asupersync::runtime::RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        rt.block_on(async {
            let handle = writer.prepare(&cx, sql).await.into_result().unwrap();
            let Outcome::Err(error) = writer.query_prepared(&cx, &handle, &[]).await else {
                panic!("expected a late SQLITE_BUSY from the prepared write");
            };
            assert_eq!(sqlite_error_code(&error).unwrap().primary(), ffi::SQLITE_BUSY);
            writer.close_prepared(&cx, &handle).await.into_result().unwrap();
        });

        reader.execute_raw("ROLLBACK").unwrap();
        let rows = writer
            .query_sync("SELECT COUNT(*) AS row_count FROM returning_rows", &[])
            .unwrap();
        assert_eq!(rows[0].get_named::<i64>("row_count").unwrap(), 0);
        drop(reader);
        drop(writer);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn test_non_native_connection_preflights_have_no_sqlite_code() {
        let invalid_timeout = SqliteConfig::memory().busy_timeout(c_int::MAX as u32 + 1);
        let Err(timeout_error) = SqliteConnection::open(&invalid_timeout) else {
            panic!("out-of-range native busy timeout must fail closed");
        };
        assert!(matches!(timeout_error, Error::Config(_)));
        assert_eq!(sqlite_error_code(&timeout_error), None);

        let conn = SqliteConnection::open_memory().unwrap();
        let backup_error = conn
            .backup_to_connection(&conn)
            .expect_err("backing a connection up onto itself must fail before locking");
        assert!(
            backup_error
                .to_string()
                .contains("source and destination must be different")
        );
        assert_eq!(sqlite_error_code(&backup_error), None);

        let contradictory_cache_flags = SqliteConfig::memory().flags(OpenFlags {
            shared_cache: true,
            private_cache: true,
            ..OpenFlags::create_read_write()
        });
        let Err(cache_error) = SqliteConnection::open(&contradictory_cache_flags) else {
            panic!("contradictory SQLite cache flags must fail before native open");
        };
        assert!(matches!(cache_error, Error::Config(_)));
        assert_eq!(sqlite_error_code(&cache_error), None);
        assert_ne!(
            OpenFlags::create_read_write().to_sqlite_flags() & ffi::SQLITE_OPEN_PRIVATECACHE,
            0,
            "ordinary opens must override process-global shared-cache mode"
        );
    }

    #[test]
    fn test_backup_copies_data_and_opposite_directions_do_not_deadlock() {
        let left = Arc::new(SqliteConnection::open_memory().unwrap());
        let right = Arc::new(SqliteConnection::open_memory().unwrap());
        left.execute_raw("CREATE TABLE backup_rows (value INTEGER)")
            .unwrap();
        left.execute_raw("INSERT INTO backup_rows VALUES (7)")
            .unwrap();

        left.backup_to_connection(&right)
            .expect("ordinary backup should copy the source database");
        let copied = right
            .query_sync("SELECT value FROM backup_rows", &[])
            .expect("copied table should be readable");
        assert_eq!(copied[0].get_named::<i64>("value").unwrap(), 7);

        let barrier = Arc::new(std::sync::Barrier::new(3));
        let (completed_tx, completed_rx) = std::sync::mpsc::channel();
        let mut workers = Vec::new();
        for (source, destination) in [
            (Arc::clone(&left), Arc::clone(&right)),
            (Arc::clone(&right), Arc::clone(&left)),
        ] {
            let worker_barrier = Arc::clone(&barrier);
            let worker_tx = completed_tx.clone();
            workers.push(std::thread::spawn(move || {
                worker_barrier.wait();
                let result = source.backup_to_connection(&destination);
                worker_tx.send(result).expect("test receiver remains live");
            }));
        }
        drop(completed_tx);
        barrier.wait();
        for _ in 0..2 {
            completed_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("opposing backups must not deadlock")
                .expect("serialized opposing backup should succeed");
        }
        for worker in workers {
            worker.join().expect("backup worker should not panic");
        }
    }

    #[test]
    fn test_backup_lock_retries_respect_deadline_and_restore_busy_timeouts() {
        let source = SqliteConnection::open(&SqliteConfig::memory().busy_timeout(500)).unwrap();
        source
            .execute_raw("CREATE TABLE backup_rows (value INTEGER)")
            .unwrap();
        source
            .execute_raw("INSERT INTO backup_rows VALUES (7)")
            .unwrap();

        let path = unique_temp_db_path("backup_deadline");
        let _ = std::fs::remove_file(&path);
        let destination_config =
            SqliteConfig::file(path.to_string_lossy().into_owned()).busy_timeout(450);
        let destination = SqliteConnection::open(&destination_config).unwrap();
        destination
            .execute_raw("CREATE TABLE old_rows (value INTEGER)")
            .unwrap();
        source.execute_raw("PRAGMA busy_timeout=520").unwrap();
        destination.execute_raw("PRAGMA busy_timeout=470").unwrap();
        let blocker = SqliteConnection::open(&destination_config).unwrap();
        blocker.execute_raw("BEGIN EXCLUSIVE").unwrap();

        let started = Instant::now();
        let error = source
            .backup_to_connection(&destination)
            .expect_err("an exclusive destination lock must block the backup");
        let elapsed = started.elapsed();
        let code = sqlite_error_code(&error)
            .expect("a lock-blocked backup must retain its native SQLite result code");
        assert!(
            matches!(code.primary(), ffi::SQLITE_BUSY | ffi::SQLITE_LOCKED),
            "unexpected lock failure code: {code}"
        );
        assert!(
            elapsed < Duration::from_millis(800),
            "backup retry deadline overran by a native busy-timeout interval: {elapsed:?}"
        );

        blocker.execute_raw("ROLLBACK").unwrap();
        for (connection, expected_timeout) in [(&source, 520), (&destination, 470)] {
            let rows = connection.query_sync("PRAGMA busy_timeout", &[]).unwrap();
            assert_eq!(
                rows[0].get_named::<i32>("timeout").unwrap(),
                expected_timeout
            );
        }

        drop(blocker);
        drop(destination);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn test_backup_rejects_shared_cache_destination_before_locking() {
        let source = SqliteConnection::open_memory().unwrap();
        let shared_uri = format!(
            "file:sqlmodel_backup_shared_{}?mode=memory&cache=shared",
            std::process::id()
        );
        let destination =
            SqliteConnection::open(&SqliteConfig::file(shared_uri).flags(OpenFlags {
                uri: true,
                ..OpenFlags::create_read_write()
            }))
            .expect("shared-cache connection should open for the preflight test");
        assert!(destination.uses_shared_cache);

        let error = source
            .backup_to_connection(&destination)
            .expect_err("shared-cache backup destination must fail closed");
        assert!(error.to_string().contains("shared-cache mode"));
        assert_eq!(sqlite_error_code(&error), None);

        let plain_memory = SqliteConnection::open(&SqliteConfig::memory().flags(OpenFlags {
            shared_cache: true,
            ..OpenFlags::create_read_write()
        }))
        .expect("plain :memory: remains private even with SHAREDCACHE requested");
        assert!(!plain_memory.uses_shared_cache);
        source
            .backup_to_connection(&plain_memory)
            .expect("a truly private in-memory destination is backup-safe");

        let private_uri = format!(
            "file:sqlmodel_backup_private_{}?mode=memory&cache=private",
            std::process::id()
        );
        let uri_overrides_flag =
            SqliteConnection::open(&SqliteConfig::file(private_uri).flags(OpenFlags {
                uri: true,
                shared_cache: true,
                ..OpenFlags::create_read_write()
            }))
            .expect("URI cache=private should override the shared-cache open flag");
        assert!(!uri_overrides_flag.uses_shared_cache);
        source
            .backup_to_connection(&uri_overrides_flag)
            .expect("an effectively private URI destination is backup-safe");
    }

    #[test]
    fn test_sqlite_uri_cache_mode_matches_sqlite_uri_rules() {
        assert_eq!(
            sqlite_uri_cache_mode("file:memory?mode=memory&cache=shared"),
            Some(true)
        );
        assert_eq!(
            sqlite_uri_cache_mode("file:memory?cache=private&cache=shared"),
            Some(true),
            "SQLite applies duplicate cache parameters in order, so the last one wins"
        );
        assert_eq!(
            sqlite_uri_cache_mode("file:memory?%63ache=%70rivate"),
            Some(false),
            "SQLite percent-decodes URI parameter names and values"
        );
        assert_eq!(
            sqlite_uri_cache_mode("file:memory?cache%00ignored=shared%00ignored"),
            Some(true),
            "SQLite truncates URI components at encoded NUL bytes"
        );
        assert_eq!(
            sqlite_uri_cache_mode("file:memory?CACHE=shared"),
            None,
            "SQLite URI parameter names are case-sensitive"
        );
        assert_eq!(
            sqlite_uri_cache_mode("file:memory?cache=shared#cache=private"),
            Some(true),
            "SQLite ignores URI fragments"
        );
    }

    #[test]
    fn test_backup_failure_retains_native_destination_error() {
        let source = SqliteConnection::open_memory().unwrap();
        source
            .execute_raw("CREATE TABLE backup_source (value INTEGER)")
            .unwrap();

        let path = unique_temp_db_path("readonly_backup");
        let writable = SqliteConnection::open_file(path.to_string_lossy().into_owned()).unwrap();
        writable
            .execute_raw("CREATE TABLE backup_destination (value INTEGER)")
            .unwrap();
        drop(writable);
        let destination = SqliteConnection::open(
            &SqliteConfig::file(path.to_string_lossy().into_owned()).flags(OpenFlags::read_only()),
        )
        .unwrap();

        let error = source
            .backup_to_connection(&destination)
            .expect_err("read-only destination must reject backup writes");
        let code = sqlite_error_code(&error)
            .expect("native backup failure must retain its SQLite result code");
        assert_eq!(code.primary(), ffi::SQLITE_READONLY);
        assert!(error.to_string().to_ascii_lowercase().contains("readonly"));

        drop(destination);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn test_backup_step_error_preserves_direct_extended_result() {
        let direct_extended = ffi::SQLITE_IOERR | (42 << 8);
        let error = backup_step_error(std::ptr::null_mut(), direct_extended);
        let code = sqlite_error_code(&error)
            .expect("a backup-step failure must retain its direct native result");
        assert_eq!(code.primary(), ffi::SQLITE_IOERR);
        assert_eq!(code.extended(), direct_extended);
    }

    #[test]
    fn variable_length_bindings_preserve_storage_class_and_interior_nuls() {
        let conn = SqliteConnection::open_memory().unwrap();
        for (text, blob) in [("", &[][..]), ("café\0雪", &[0, 255, 0][..])] {
            let rows = conn
                .query_sync(
                    "SELECT typeof(?1) AS t, typeof(?2) AS b, ?1 AS txt, ?2 AS bytes",
                    &[Value::Text(text.to_owned()), Value::Bytes(blob.to_vec())],
                )
                .unwrap();
            assert_eq!(rows[0].get_named::<String>("t").unwrap(), "text");
            assert_eq!(rows[0].get_named::<String>("b").unwrap(), "blob");
            assert_eq!(rows[0].get_named::<String>("txt").unwrap(), text);
            assert_eq!(rows[0].get_named::<Vec<u8>>("bytes").unwrap(), blob);
        }
    }

    #[test]
    fn test_null_handling() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();

        conn.execute_sync("INSERT INTO test (name) VALUES (?)", &[Value::Null])
            .unwrap();

        let rows = conn.query_sync("SELECT * FROM test", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<Option<String>>("name").unwrap(), None);
    }

    #[test]
    fn test_transaction() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();

        // Start transaction, insert, rollback
        conn.begin_sync(IsolationLevel::default(), None).unwrap();
        conn.execute_sync(
            "INSERT INTO test (name) VALUES (?)",
            &[Value::Text("Alice".to_string())],
        )
        .unwrap();
        conn.finish_transaction_sync(false, None).unwrap();

        // Verify rollback worked
        let rows = conn.query_sync("SELECT * FROM test", &[]).unwrap();
        assert_eq!(rows.len(), 0);

        // Start transaction, insert, commit
        conn.begin_sync(IsolationLevel::default(), None).unwrap();
        conn.execute_sync(
            "INSERT INTO test (name) VALUES (?)",
            &[Value::Text("Bob".to_string())],
        )
        .unwrap();
        conn.finish_transaction_sync(true, None).unwrap();

        // Verify commit worked
        let rows = conn.query_sync("SELECT * FROM test", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<String>("name").unwrap(), "Bob");
    }

    #[test]
    fn test_insert_rowid() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();

        let rowid = conn
            .insert_sync(
                "INSERT INTO test (name) VALUES (?)",
                &[Value::Text("Alice".to_string())],
            )
            .unwrap();
        assert_eq!(rowid, 1);

        let rowid = conn
            .insert_sync(
                "INSERT INTO test (name) VALUES (?)",
                &[Value::Text("Bob".to_string())],
            )
            .unwrap();
        assert_eq!(rowid, 2);
    }

    #[test]
    fn test_insert_rowids_belong_to_each_concurrent_caller() {
        const WORKERS: usize = 8;
        const INSERTS: usize = 128;
        let conn = SqliteConnection::open_memory().unwrap();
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
    fn test_insert_rowid_preserves_empty_and_failed_statement_semantics() {
        let conn = SqliteConnection::open_memory().unwrap();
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
        assert_eq!(empty, first, "an empty INSERT retains SQLite's prior rowid");
        assert_eq!(conn.changes(), 0);
        assert!(
            conn.insert_sync("INSERT INTO generated_keys (token) VALUES ('first')", &[])
                .is_err()
        );
        assert_eq!(conn.last_insert_rowid(), first);
        let ignored = conn
            .insert_sync(
                "INSERT OR IGNORE INTO generated_keys (token) VALUES ('first')",
                &[],
            )
            .unwrap();
        assert_eq!(ignored, first);
        assert_eq!(conn.changes(), 0);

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

    #[test]
    #[allow(clippy::approx_constant)]
    fn test_type_conversions() {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE types (
                b BOOLEAN,
                i INTEGER,
                f REAL,
                t TEXT,
                bl BLOB
            )",
        )
        .unwrap();

        conn.execute_sync(
            "INSERT INTO types VALUES (?, ?, ?, ?, ?)",
            &[
                Value::Bool(true),
                Value::BigInt(42),
                Value::Double(3.14),
                Value::Text("hello".to_string()),
                Value::Bytes(vec![1, 2, 3]),
            ],
        )
        .unwrap();

        let rows = conn.query_sync("SELECT * FROM types", &[]).unwrap();
        assert_eq!(rows.len(), 1);

        // SQLite stores booleans as integers
        let b: i32 = rows[0].get_named("b").unwrap();
        assert_eq!(b, 1);

        let i: i32 = rows[0].get_named("i").unwrap();
        assert_eq!(i, 42);

        let f: f64 = rows[0].get_named("f").unwrap();
        assert!((f - 3.14).abs() < 0.001);

        let t: String = rows[0].get_named("t").unwrap();
        assert_eq!(t, "hello");

        let bl: Vec<u8> = rows[0].get_named("bl").unwrap();
        assert_eq!(bl, vec![1, 2, 3]);
    }

    #[test]
    fn test_open_flags() {
        // Test creating a database with create flag
        let tmp = unique_temp_db_path("open_flags");
        let _ = std::fs::remove_file(&tmp); // Ensure it doesn't exist

        let config = SqliteConfig::file(tmp.to_string_lossy().to_string())
            .flags(OpenFlags::create_read_write());
        let conn = SqliteConnection::open(&config).unwrap();
        conn.execute_raw("CREATE TABLE test (id INTEGER)").unwrap();
        drop(conn);

        // Open as read-only
        let config =
            SqliteConfig::file(tmp.to_string_lossy().to_string()).flags(OpenFlags::read_only());
        let conn = SqliteConnection::open(&config).unwrap();

        // Reading should work
        let rows = conn.query_sync("SELECT * FROM test", &[]).unwrap();
        assert_eq!(rows.len(), 0);

        // Writing should fail
        let error = conn
            .execute_raw("INSERT INTO test VALUES (1)")
            .expect_err("read-only connection must reject writes");
        let error_code = sqlite_error_code(&error)
            .expect("native write rejection must retain its exact SQLite result code");
        assert_eq!(error_code.primary(), ffi::SQLITE_READONLY);
        assert_eq!(error_code.extended() & 0xff, ffi::SQLITE_READONLY);
        assert!(
            matches!(error, Error::Query(ref query) if query.kind == QueryErrorKind::Permission),
            "SQLITE_READONLY should map to the permission error family: {error}"
        );

        let prepared_error = conn
            .execute_sync("INSERT INTO test VALUES (1)", &[])
            .expect_err("prepared writes must also retain SQLITE_READONLY");
        let prepared_code = sqlite_error_code(&prepared_error)
            .expect("prepared write rejection must retain its native result code");
        assert_eq!(prepared_code.primary(), ffi::SQLITE_READONLY);
        assert!(
            matches!(prepared_error, Error::Query(ref query) if query.kind == QueryErrorKind::Permission),
            "prepared SQLITE_READONLY should map to permission: {prepared_error}"
        );

        drop(conn);
        let _ = std::fs::remove_file(&tmp);
    }

    // ==================== Console Integration Tests ====================

    #[cfg(feature = "console")]
    mod console_tests {
        use super::*;

        /// Test that ConsoleAware trait is properly implemented.
        #[test]
        fn test_console_aware_trait_impl() {
            let mut conn = SqliteConnection::open_memory().unwrap();

            // Initially no console
            assert!(!conn.has_console());
            assert!(conn.console().is_none());

            // Attach console
            let console = Arc::new(SqlModelConsole::with_mode(
                sqlmodel_console::OutputMode::Plain,
            ));
            conn.set_console(Some(console.clone()));

            // Verify console is attached
            assert!(conn.has_console());
            assert!(conn.console().is_some());

            // Detach console
            conn.set_console(None);
            assert!(!conn.has_console());
        }

        /// Test database open feedback is emitted when console is attached.
        #[test]
        fn test_database_open_feedback() {
            let mut conn = SqliteConnection::open_memory().unwrap();

            // Attaching console should emit open status
            // (output goes to stderr, we just verify no panic)
            let console = Arc::new(SqlModelConsole::with_mode(
                sqlmodel_console::OutputMode::Plain,
            ));
            conn.set_console(Some(console));

            // No panic means success
        }

        /// Test PRAGMA query formatting.
        #[test]
        fn test_pragma_formatting() {
            let mut conn = SqliteConnection::open_memory().unwrap();

            // Create a table to have something in pragma_table_info
            conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
                .unwrap();

            // Attach console for formatted output
            let console = Arc::new(SqlModelConsole::with_mode(
                sqlmodel_console::OutputMode::Plain,
            ));
            conn.set_console(Some(console));

            // Execute PRAGMA query - should format as table
            let rows = conn.query_sync("PRAGMA table_info(test)", &[]).unwrap();

            // Verify we got the expected columns
            assert!(!rows.is_empty());
        }

        /// Test transaction state display.
        #[test]
        fn test_transaction_state() {
            let mut conn = SqliteConnection::open_memory().unwrap();
            conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY)")
                .unwrap();

            // Attach console
            let console = Arc::new(SqlModelConsole::with_mode(
                sqlmodel_console::OutputMode::Plain,
            ));
            conn.set_console(Some(console));

            // Transaction operations should emit state
            conn.begin_sync(IsolationLevel::default(), None).unwrap();
            conn.execute_sync("INSERT INTO test (id) VALUES (?)", &[Value::Int(1)])
                .unwrap();
            conn.finish_transaction_sync(true, None).unwrap();

            // Verify the transaction worked
            let rows = conn.query_sync("SELECT * FROM test", &[]).unwrap();
            assert_eq!(rows.len(), 1);
        }

        /// Test WAL checkpoint progress output.
        #[test]
        fn test_wal_checkpoint_progress() {
            let conn = SqliteConnection::open_memory().unwrap();

            // emit_checkpoint_progress should not panic
            conn.emit_checkpoint_progress(50, 100);
            conn.emit_checkpoint_progress(100, 100);
            conn.emit_checkpoint_progress(0, 0);
        }

        /// Test busy timeout feedback output.
        #[test]
        fn test_busy_timeout_feedback() {
            let conn = SqliteConnection::open_memory().unwrap();

            // emit_busy_waiting should not panic
            conn.emit_busy_waiting(0.5);
            conn.emit_busy_waiting(2.1);
        }

        /// Test that console disabled produces no output (no panic).
        #[test]
        fn test_console_disabled_no_output() {
            let conn = SqliteConnection::open_memory().unwrap();

            // Without console, all emit methods should be no-ops
            conn.emit_busy_waiting(1.0);
            conn.emit_checkpoint_progress(10, 100);

            // Query should work without console
            conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY)")
                .unwrap();
            let rows = conn.query_sync("SELECT * FROM test", &[]).unwrap();
            assert_eq!(rows.len(), 0);
        }

        /// Test plain mode output format (parseable by agents).
        #[test]
        fn test_plain_mode_output() {
            let mut conn = SqliteConnection::open_memory().unwrap();

            // Attach plain mode console
            let console = Arc::new(SqlModelConsole::with_mode(
                sqlmodel_console::OutputMode::Plain,
            ));
            conn.set_console(Some(console.clone()));

            // Verify plain mode is active
            assert!(conn.console().unwrap().is_plain());

            // Execute operations (output should be plain text)
            conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY, name TEXT)")
                .unwrap();
            conn.execute_sync(
                "INSERT INTO test (name) VALUES (?)",
                &[Value::Text("Alice".to_string())],
            )
            .unwrap();

            let rows = conn.query_sync("PRAGMA table_info(test)", &[]).unwrap();
            assert!(!rows.is_empty());
        }

        /// Test rich mode output format.
        #[test]
        fn test_rich_mode_output() {
            let mut conn = SqliteConnection::open_memory().unwrap();

            // Attach rich mode console
            let console = Arc::new(SqlModelConsole::with_mode(
                sqlmodel_console::OutputMode::Rich,
            ));
            conn.set_console(Some(console.clone()));

            // Verify rich mode is active
            assert!(conn.console().unwrap().is_rich());

            // Execute operations (output should have formatting)
            conn.execute_raw("CREATE TABLE test (id INTEGER PRIMARY KEY)")
                .unwrap();
            conn.emit_checkpoint_progress(50, 100);
        }
    }
}
