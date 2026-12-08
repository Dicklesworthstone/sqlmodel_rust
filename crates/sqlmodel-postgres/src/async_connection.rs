//! Async PostgreSQL connection implementation.
//!
//! This module implements an async PostgreSQL connection using asupersync's TCP
//! primitives. It provides a shared wrapper that implements `sqlmodel-core`'s
//! [`Connection`] trait.
//!
//! The implementation currently focuses on:
//! - Async connect + authentication (cleartext, MD5, SCRAM-SHA-256)
//! - Extended query protocol for parameterized queries
//! - Row decoding via the postgres type registry (OID + text/binary format)
//! - Basic transaction support (BEGIN/COMMIT/ROLLBACK + savepoints)

// Allow `impl Future` return types in trait methods - intentional for async trait compat
#![allow(clippy::manual_async_fn)]
// The Error type is intentionally large to carry full context
#![allow(clippy::result_large_err)]

use std::collections::{HashMap, VecDeque};
use std::future::{Future, poll_fn};
#[cfg(feature = "tls")]
use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::task::Poll;

use asupersync::io::{AsyncRead, AsyncWrite, ReadBuf};
use asupersync::net::TcpStream;
use asupersync::sync::{LockError, Mutex, OnceCell, OwnedMutexGuard};
use asupersync::{CancelReason, Cx, Outcome};

use sqlmodel_core::connection::{Connection, IsolationLevel, PreparedStatement, TransactionOps};
use sqlmodel_core::error::{
    ConnectionError, ConnectionErrorKind, ProtocolError, QueryError, QueryErrorKind,
    TransactionError, TransactionErrorKind,
};
use sqlmodel_core::row::ColumnInfo;
use sqlmodel_core::{Error, MigrationLease, Row, Value};

use crate::auth::ScramClient;
use crate::config::{PgConfig, SslMode};
use crate::connection::{ConnectionState, TransactionStatusState};
use crate::protocol::{
    BackendMessage, DescribeKind, ErrorFields, FrontendMessage, MessageReader, MessageWriter,
    PROTOCOL_VERSION,
};
use crate::types::{Format, decode_value, encode_value};

#[cfg(feature = "tls")]
use crate::tls;

// A TLS stream is ~1KB vs ~72B for plain TCP; boxing it would add a
// pointer chase on every read/write of the hot I/O path, so keep it inline.
#[allow(clippy::large_enum_variant)]
enum PgAsyncStream {
    Plain(TcpStream),
    #[cfg(feature = "tls")]
    Tls(AsyncTlsStream),
    Closed,
}

const MIGRATION_IDLE: u8 = 0;
const MIGRATION_HELD: u8 = 1;
const MIGRATION_ABANDONED: u8 = 2;

fn clone_shutdown_socket(stream: &TcpStream) -> std::io::Result<std::net::TcpStream> {
    #[cfg(unix)]
    {
        use std::os::fd::AsFd;
        stream
            .as_fd()
            .try_clone_to_owned()
            .map(std::net::TcpStream::from)
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsSocket;
        stream
            .as_socket()
            .try_clone_to_owned()
            .map(std::net::TcpStream::from)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = stream;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "migration cleanup requires a duplicable native socket",
        ))
    }
}

impl PgAsyncStream {
    fn shutdown_socket(&self) -> std::io::Result<std::net::TcpStream> {
        match self {
            Self::Plain(stream) => clone_shutdown_socket(stream),
            #[cfg(feature = "tls")]
            Self::Tls(stream) => clone_shutdown_socket(&stream.tcp),
            Self::Closed => Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "connection closed",
            )),
        }
    }

    #[cfg(feature = "tls")]
    async fn read_exact(&mut self, buf: &mut [u8]) -> std::io::Result<()> {
        match self {
            PgAsyncStream::Plain(s) => read_exact_plain_async(s, buf).await,
            #[cfg(feature = "tls")]
            PgAsyncStream::Tls(s) => s.read_exact(buf).await,
            PgAsyncStream::Closed => Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "connection closed",
            )),
        }
    }

    async fn read_some(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            PgAsyncStream::Plain(s) => read_some_plain_async(s, buf).await,
            #[cfg(feature = "tls")]
            PgAsyncStream::Tls(s) => s.read_plain(buf).await,
            PgAsyncStream::Closed => Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "connection closed",
            )),
        }
    }

    async fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        match self {
            PgAsyncStream::Plain(s) => write_all_plain_async(s, buf).await,
            #[cfg(feature = "tls")]
            PgAsyncStream::Tls(s) => s.write_all(buf).await,
            PgAsyncStream::Closed => Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "connection closed",
            )),
        }
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        match self {
            PgAsyncStream::Plain(s) => flush_plain_async(s).await,
            #[cfg(feature = "tls")]
            PgAsyncStream::Tls(s) => s.flush().await,
            PgAsyncStream::Closed => Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "connection closed",
            )),
        }
    }
}

#[cfg(feature = "tls")]
struct AsyncTlsStream {
    tcp: TcpStream,
    tls: rustls::ClientConnection,
}

#[cfg(feature = "tls")]
impl AsyncTlsStream {
    async fn handshake(
        mut tcp: TcpStream,
        ssl_mode: SslMode,
        host: &str,
        root_cert_path: Option<&std::path::Path>,
    ) -> Result<Self, Error> {
        let config = tls::build_client_config(ssl_mode, root_cert_path)?;
        let server_name = tls::server_name(host)?;
        let mut tls = rustls::ClientConnection::new(std::sync::Arc::new(config), server_name)
            .map_err(|e| connection_error(format!("Failed to create TLS connection: {e}")))?;

        while tls.is_handshaking() {
            while tls.wants_write() {
                let mut out = Vec::new();
                tls.write_tls(&mut out)
                    .map_err(|e| connection_error(format!("TLS handshake write_tls error: {e}")))?;
                if !out.is_empty() {
                    write_all_plain_async(&mut tcp, &out).await.map_err(|e| {
                        Error::Connection(ConnectionError {
                            kind: ConnectionErrorKind::Disconnected,
                            message: format!("TLS handshake write error: {e}"),
                            source: Some(Box::new(e)),
                        })
                    })?;
                }
            }

            if tls.wants_read() {
                let mut buf = [0u8; 8192];
                let n = read_some_plain_async(&mut tcp, &mut buf)
                    .await
                    .map_err(|e| {
                        Error::Connection(ConnectionError {
                            kind: ConnectionErrorKind::Disconnected,
                            message: format!("TLS handshake read error: {e}"),
                            source: Some(Box::new(e)),
                        })
                    })?;
                if n == 0 {
                    return Err(connection_error("Connection closed during TLS handshake"));
                }

                let mut cursor = std::io::Cursor::new(&buf[..n]);
                tls.read_tls(&mut cursor)
                    .map_err(|e| connection_error(format!("TLS handshake read_tls error: {e}")))?;
                tls.process_new_packets()
                    .map_err(|e| connection_error(format!("TLS handshake error: {e}")))?;
            }
        }

        Ok(Self { tcp, tls })
    }

    async fn read_exact(&mut self, buf: &mut [u8]) -> std::io::Result<()> {
        let mut read = 0;
        while read < buf.len() {
            let n = self.read_plain(&mut buf[read..]).await?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "connection closed",
                ));
            }
            read += n;
        }
        Ok(())
    }

    async fn read_plain(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        loop {
            match self.tls.reader().read(out) {
                Ok(n) if n > 0 => return Ok(n),
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e),
            }

            if !self.tls.wants_read() {
                return Ok(0);
            }

            let mut enc = [0u8; 8192];
            let n = read_some_plain_async(&mut self.tcp, &mut enc).await?;
            if n == 0 {
                return Ok(0);
            }

            let mut cursor = std::io::Cursor::new(&enc[..n]);
            self.tls.read_tls(&mut cursor)?;
            self.tls
                .process_new_packets()
                .map_err(|e| std::io::Error::other(format!("TLS error: {e}")))?;
        }
    }

    async fn write_all(&mut self, buf: &[u8]) -> std::io::Result<()> {
        let mut written = 0;
        while written < buf.len() {
            let n = self.tls.writer().write(&buf[written..])?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "TLS write zero",
                ));
            }
            written += n;
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        self.tls.writer().flush()?;
        while self.tls.wants_write() {
            let mut out = Vec::new();
            self.tls.write_tls(&mut out)?;
            if !out.is_empty() {
                write_all_plain_async(&mut self.tcp, &out).await?;
            }
        }
        flush_plain_async(&mut self.tcp).await
    }
}

#[cfg(feature = "tls")]
async fn read_exact_plain_async(stream: &mut TcpStream, buf: &mut [u8]) -> std::io::Result<()> {
    let mut read = 0;
    while read < buf.len() {
        let n = read_some_plain_async(stream, &mut buf[read..]).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed",
            ));
        }
        read += n;
    }
    Ok(())
}

async fn read_some_plain_async(stream: &mut TcpStream, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut read_buf = ReadBuf::new(buf);
    std::future::poll_fn(|cx| std::pin::Pin::new(&mut *stream).poll_read(cx, &mut read_buf))
        .await?;
    Ok(read_buf.filled().len())
}

async fn write_all_plain_async(stream: &mut TcpStream, buf: &[u8]) -> std::io::Result<()> {
    let mut written = 0;
    while written < buf.len() {
        let n = std::future::poll_fn(|cx| {
            std::pin::Pin::new(&mut *stream).poll_write(cx, &buf[written..])
        })
        .await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "connection closed",
            ));
        }
        written += n;
    }
    Ok(())
}

async fn flush_plain_async(stream: &mut TcpStream) -> std::io::Result<()> {
    std::future::poll_fn(|cx| std::pin::Pin::new(&mut *stream).poll_flush(cx)).await
}

/// Maximum number of named prepared statements cached per connection.
///
/// When the cache exceeds this capacity, the least recently used statements
/// are evicted and closed on the PostgreSQL server.
pub const STATEMENT_CACHE_CAPACITY: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct StatementCacheKey {
    sql: String,
    param_oids: Vec<u32>,
}

/// Async PostgreSQL connection.
///
/// This connection uses asupersync's TCP stream for non-blocking I/O and
/// supports the extended query protocol for parameter binding.
pub struct PgAsyncConnection {
    stream: PgAsyncStream,
    physically_closed: Arc<AtomicBool>,
    migration_state: Arc<AtomicU8>,
    state: ConnectionState,
    process_id: i32,
    secret_key: i32,
    parameters: HashMap<String, String>,
    next_prepared_id: u64,
    prepared: HashMap<u64, PgPreparedMeta>,
    statement_cache: HashMap<StatementCacheKey, String>,
    statement_order: VecDeque<StatementCacheKey>,
    pending_statement_closes: VecDeque<String>,
    next_cached_statement_id: u64,
    config: PgConfig,
    reader: MessageReader,
    writer: MessageWriter,
    read_buf: Vec<u8>,
}

#[derive(Debug, Clone)]
struct PgPreparedMeta {
    handle: PreparedStatement,
    name: String,
    param_type_oids: Vec<u32>,
}

impl std::fmt::Debug for PgAsyncConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgAsyncConnection")
            .field("state", &self.state)
            .field("process_id", &self.process_id)
            .field("host", &self.config.host)
            .field("port", &self.config.port)
            .field("database", &self.config.database)
            .finish_non_exhaustive()
    }
}

/// Owns a serialized protocol exchange until its ReadyForQuery is consumed.
/// The first write marks the connection InQuery. A completed server error is
/// safe to reuse once drained; dropping an incomplete exchange is not.
struct PgExchangeGuard<'a> {
    connection: &'a mut PgAsyncConnection,
}

impl<'a> PgExchangeGuard<'a> {
    fn new(connection: &'a mut PgAsyncConnection) -> Result<Self, Error> {
        if connection.migration_state.load(Ordering::Acquire) == MIGRATION_ABANDONED {
            connection.close_stream();
            return Err(disconnected_error(
                "PostgreSQL migration session was abandoned",
            ));
        }
        if !matches!(connection.state, ConnectionState::Ready(_)) {
            return Err(disconnected_error(
                "PostgreSQL connection is closed or has an unfinished protocol exchange",
            ));
        }
        Ok(Self { connection })
    }
}

impl Drop for PgExchangeGuard<'_> {
    fn drop(&mut self) {
        if self.connection.migration_state.load(Ordering::Acquire) == MIGRATION_ABANDONED
            || !matches!(self.connection.state, ConnectionState::Ready(_))
        {
            // Do not attempt async resynchronization in Drop. Closing the
            // socket also protects other SharedPgConnection clones from
            // consuming this exchange's buffered response as their own.
            self.connection.close_stream();
        }
    }
}

/// Register a cancellation waker while wire I/O is pending. Checking the Cx
/// only between messages cannot interrupt a socket read that never wakes.
/// The losing operation is dropped before its exchange guard releases the
/// connection lock, so cancellation and hard future drops have the same
/// protocol ownership boundary.
async fn await_cancellable<T>(
    cx: &Cx,
    future: impl Future<Output = Outcome<T, Error>>,
) -> Outcome<T, Error> {
    let cancellation = OnceCell::<()>::new();
    let mut cancelled = std::pin::pin!(cancellation.wait(cx));
    let deadline = cx.budget().deadline;
    let mut elapsed = std::pin::pin!(async {
        if let Some(deadline) = deadline {
            asupersync::time::sleep_until(deadline).await;
        } else {
            std::future::pending::<()>().await;
        }
    });
    let mut operation = std::pin::pin!(future);
    poll_fn(|task_cx| {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Poll::Ready(Outcome::Cancelled(reason));
        }
        if deadline.is_some_and(|deadline| cx.now() >= deadline) {
            return Poll::Ready(Outcome::Cancelled(CancelReason::deadline()));
        }
        // An independently constructed request Cx has no scheduler task to
        // wake it at its budget deadline. Keep one timer for the whole
        // exchange, rather than restarting the budget for each message.
        if elapsed.as_mut().poll(task_cx).is_ready() {
            let reason = cx
                .cancel_reason()
                .or_else(|| Cx::current().and_then(|ambient| ambient.cancel_reason()))
                .unwrap_or_else(|| {
                    if deadline.is_some_and(|deadline| cx.now() >= deadline) {
                        CancelReason::deadline()
                    } else {
                        // Sleep can complete early on ambient cancellation;
                        // that is not evidence the request deadline expired.
                        CancelReason::user("PostgreSQL operation interrupted")
                    }
                });
            return Poll::Ready(Outcome::Cancelled(reason));
        }
        if let Poll::Ready(outcome) = operation.as_mut().poll(task_cx) {
            return Poll::Ready(outcome);
        }
        if cancelled.as_mut().poll(task_cx).is_ready() {
            return Poll::Ready(Outcome::Cancelled(cx.cancel_reason().unwrap_or_else(
                || {
                    if deadline.is_some_and(|deadline| cx.now() >= deadline) {
                        CancelReason::deadline()
                    } else {
                        CancelReason::user("PostgreSQL operation cancelled")
                    }
                },
            )));
        }
        Poll::Pending
    })
    .await
}

/// Both shared handles and transaction-local operations can wait for a lock.
/// A production request Cx needs an independent timer for that wait too.
async fn lock_owned<T>(mutex: Arc<Mutex<T>>, cx: &Cx) -> Outcome<OwnedMutexGuard<T>, Error> {
    await_cancellable(cx, async {
        match OwnedMutexGuard::lock(mutex, cx).await {
            Ok(guard) => Outcome::Ok(guard),
            Err(LockError::Cancelled) => Outcome::Cancelled(
                cx.cancel_reason()
                    .unwrap_or_else(|| CancelReason::user("PostgreSQL connection lock cancelled")),
            ),
            Err(LockError::TimedOut(_)) => Outcome::Cancelled(CancelReason::deadline()),
            Err(error) => Outcome::Err(disconnected_error(format!(
                "Failed to acquire PostgreSQL connection lock: {error}"
            ))),
        }
    })
    .await
}

/// Bound the entire connection establishment, including DNS, TLS, and
/// authentication, with one timeout. Dropping the owned future closes any
/// socket it has opened before the caller observes cancellation or timeout.
async fn await_connect<T>(
    cx: &Cx,
    timeout: std::time::Duration,
    future: impl Future<Output = Outcome<T, Error>>,
) -> Outcome<T, Error> {
    await_cancellable(cx, async {
        if timeout.is_zero() {
            return Outcome::Err(Error::Timeout);
        }
        match asupersync::time::timeout(cx.now(), timeout, future).await {
            Ok(outcome) => outcome,
            Err(_) => Outcome::Err(Error::Timeout),
        }
    })
    .await
}

impl PgAsyncConnection {
    /// Establish a new async connection to the PostgreSQL server.
    ///
    /// The caller's cancellation and budget cover every startup phase. The
    /// configured connection timeout also covers DNS, TLS, and authentication,
    /// rather than restarting after the TCP connection is established.
    pub async fn connect(cx: &Cx, config: PgConfig) -> Outcome<Self, Error> {
        await_connect(cx, config.connect_timeout, Self::connect_inner(config)).await
    }

    async fn connect_inner(config: PgConfig) -> Outcome<Self, Error> {
        let addr = config.socket_addr();
        // Let the runtime resolve hostnames without blocking its executor and
        // try every returned address. Keeping host and port separate also
        // accepts IPv6 literals without constructing an ambiguous address.
        let stream = match TcpStream::connect((config.host.clone(), config.port)).await {
            Ok(s) => s,
            Err(e) => {
                let kind = if e.kind() == std::io::ErrorKind::ConnectionRefused {
                    ConnectionErrorKind::Refused
                } else {
                    ConnectionErrorKind::Connect
                };
                return Outcome::Err(Error::Connection(ConnectionError {
                    kind,
                    message: format!("Failed to connect to {}: {}", addr, e),
                    source: Some(Box::new(e)),
                }));
            }
        };

        stream.set_nodelay(true).ok();

        let mut conn = Self {
            stream: PgAsyncStream::Plain(stream),
            physically_closed: Arc::new(AtomicBool::new(false)),
            migration_state: Arc::new(AtomicU8::new(MIGRATION_IDLE)),
            state: ConnectionState::Connecting,
            process_id: 0,
            secret_key: 0,
            parameters: HashMap::new(),
            next_prepared_id: 1,
            prepared: HashMap::new(),
            statement_cache: HashMap::new(),
            statement_order: VecDeque::new(),
            pending_statement_closes: VecDeque::new(),
            next_cached_statement_id: 1,
            config,
            reader: MessageReader::new(),
            writer: MessageWriter::new(),
            read_buf: vec![0u8; 8192],
        };

        // SSL negotiation (feature-gated TLS)
        if conn.config.ssl_mode.should_try_ssl() {
            #[cfg(feature = "tls")]
            match conn.negotiate_ssl().await {
                Outcome::Ok(()) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }

            #[cfg(not(feature = "tls"))]
            if conn.config.ssl_mode != SslMode::Prefer {
                return Outcome::Err(connection_error(
                    "TLS requested but 'sqlmodel-postgres' was built without feature 'tls'",
                ));
            }
        }

        // Startup + authentication
        if let Outcome::Err(e) = conn.send_startup().await {
            return Outcome::Err(e);
        }
        conn.state = ConnectionState::Authenticating;

        match conn.handle_auth().await {
            Outcome::Ok(()) => {}
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }

        match conn.read_startup_messages().await {
            Outcome::Ok(()) => Outcome::Ok(conn),
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    /// Run a parameterized query and return all rows.
    pub async fn query_async(
        &mut self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<Vec<Row>, Error> {
        match self
            .run_extended(cx, sql, params, ResultRows::Collect)
            .await
        {
            Outcome::Ok(result) => Outcome::Ok(result.rows),
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    /// Return the first row, completing the exchange and observing any later server error.
    pub async fn query_one_async(
        &mut self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<Option<Row>, Error> {
        self.run_extended(cx, sql, params, ResultRows::First)
            .await
            .map(|mut result| result.rows.pop())
    }

    /// Execute a statement and return rows affected.
    pub async fn execute_async(
        &mut self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<u64, Error> {
        match self
            .run_extended(cx, sql, params, ResultRows::Discard)
            .await
        {
            Outcome::Ok(result) => {
                Outcome::Ok(parse_rows_affected(result.command_tag.as_deref()).unwrap_or(0))
            }
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    /// Preserve the terminal command tag for owners that need to distinguish
    /// a committed transaction from PostgreSQL rolling back an aborted one.
    async fn finish_transaction(&mut self, cx: &Cx, sql: &str) -> Outcome<(), Error> {
        let result = match self.run_extended(cx, sql, &[], ResultRows::Discard).await {
            Outcome::Ok(result) => result,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        if !matches!(
            self.state,
            ConnectionState::Ready(TransactionStatusState::Idle)
        ) {
            let error = protocol_error(format!(
                "PostgreSQL did not end the transaction after {sql}: {:?}",
                self.state
            ));
            self.close_stream();
            return Outcome::Err(error);
        }
        match result.command_tag.as_deref() {
            Some(tag) if tag == sql => Outcome::Ok(()),
            Some("ROLLBACK") if sql == "COMMIT" => {
                Outcome::Err(Error::Transaction(TransactionError {
                    kind: TransactionErrorKind::AlreadyRolledBack,
                    message: "PostgreSQL rolled back the failed transaction instead of committing"
                        .to_string(),
                }))
            }
            _ => {
                self.close_stream();
                Outcome::Err(protocol_error(format!(
                    "Unexpected acknowledgement for {sql}: {:?}",
                    result.command_tag
                )))
            }
        }
    }

    /// Execute an INSERT and return the inserted id.
    ///
    /// PostgreSQL requires `RETURNING` to retrieve generated IDs. This method
    /// expects the SQL to return a single-row, single-column result set
    /// containing an integer id.
    pub async fn insert_async(
        &mut self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<i64, Error> {
        let result = match self
            .run_extended(cx, sql, params, ResultRows::Collect)
            .await
        {
            Outcome::Ok(r) => r,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        let Some(row) = result.rows.first() else {
            return Outcome::Err(query_error_msg(
                "INSERT did not return an id; add `RETURNING id`",
                QueryErrorKind::Database,
            ));
        };
        let Some(id_value) = row.get(0) else {
            return Outcome::Err(query_error_msg(
                "INSERT result row missing id column",
                QueryErrorKind::Database,
            ));
        };
        // A non-integer key (uuid, text) has no "inserted id"; report 0 like the
        // MySQL/SQLite drivers do for tables without an integer key.
        Outcome::Ok(id_value.as_i64().unwrap_or(0))
    }

    /// Ping the server.
    pub async fn ping_async(&mut self, cx: &Cx) -> Outcome<(), Error> {
        self.execute_async(cx, "SELECT 1", &[]).await.map(|_| ())
    }

    /// Return the number of statements currently held in the prepared statement cache.
    pub fn statement_cache_len(&self) -> usize {
        self.statement_cache.len()
    }

    /// Clear the local cache and schedule its server-side statements for release.
    /// The next query or preparation sends the pending closes before executing SQL.
    pub fn clear_statement_cache(&mut self) {
        self.pending_statement_closes
            .extend(self.statement_cache.drain().map(|(_, name)| name));
        self.statement_order.clear();
    }

    fn forget_cached_statement(&mut self, name: &str) {
        self.statement_cache.retain(|_, cached| cached != name);
        self.statement_order
            .retain(|key| self.statement_cache.contains_key(key));
    }

    /// Release forgotten statements before the next query or preparation. Keeping
    /// each name until CloseComplete preserves ownership if cleanup is interrupted.
    async fn close_pending_statements(&mut self, cx: &Cx) -> Outcome<(), Error> {
        let names: Vec<_> = self.pending_statement_closes.iter().cloned().collect();
        if names.is_empty() {
            return Outcome::Ok(());
        }
        self.close_statements_exchange(cx, &names).await
    }

    /// Release an explicitly prepared handle and its server-side statement.
    pub async fn close_prepared_async(
        &mut self,
        cx: &Cx,
        stmt: &PreparedStatement,
    ) -> Outcome<(), Error> {
        let name = match self.prepared.get(&stmt.id()) {
            Some(meta) if meta.handle.same_preparation(stmt) => meta.name.clone(),
            _ => {
                return Outcome::Err(query_error_msg(
                    format!("Unknown prepared statement id {}", stmt.id()),
                    QueryErrorKind::Database,
                ));
            }
        };
        self.close_statement_async(cx, &name).await
    }

    /// Close a named prepared statement on the server.
    pub async fn close_statement_async(&mut self, cx: &Cx, name: &str) -> Outcome<(), Error> {
        let guard = match PgExchangeGuard::new(self) {
            Ok(guard) => guard,
            Err(error) => return Outcome::Err(error),
        };
        let names = [name.to_owned()];
        await_cancellable(
            cx,
            Box::pin(guard.connection.close_statements_exchange(cx, &names)),
        )
        .await
    }

    async fn close_statements_exchange(&mut self, cx: &Cx, names: &[String]) -> Outcome<(), Error> {
        // Pipeline all closes under one Sync so clearing a full cache needs one
        // network round trip. The queue still owns the names while writes await.
        for name in names {
            match self
                .send_message(
                    cx,
                    &FrontendMessage::Close {
                        kind: DescribeKind::Statement,
                        name: name.clone(),
                    },
                )
                .await
            {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }
        }
        match self.send_message(cx, &FrontendMessage::Sync).await {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        let mut acknowledged = 0;
        let mut failure = None;
        loop {
            let msg = match self.receive_message(cx).await {
                Outcome::Ok(m) => m,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };
            match msg {
                BackendMessage::CloseComplete => {
                    let Some(name) = names.get(acknowledged) else {
                        return Outcome::Err(protocol_error("Unexpected PostgreSQL CloseComplete"));
                    };
                    acknowledged += 1;
                    self.prepared.retain(|_, meta| meta.name != *name);
                    self.forget_cached_statement(name);
                    self.pending_statement_closes
                        .retain(|pending| pending != name);
                }
                BackendMessage::ReadyForQuery(status) => {
                    if failure.is_none() && acknowledged != names.len() {
                        return Outcome::Err(protocol_error("Missing PostgreSQL CloseComplete"));
                    }
                    self.state = ConnectionState::Ready(TransactionStatusState::from(status));
                    if let Some(error) = failure {
                        return Outcome::Err(error);
                    }
                    return Outcome::Ok(());
                }
                BackendMessage::ErrorResponse(fields) => {
                    failure.get_or_insert_with(|| error_from_fields(&fields));
                }
                BackendMessage::NoticeResponse(_) => {}
                // Auxiliary server messages may arrive before ReadyForQuery.
                _ => {}
            }
        }
    }

    /// Close the connection.
    pub async fn close_async(&mut self, cx: &Cx) -> Outcome<(), Error> {
        if !matches!(self.state, ConnectionState::Ready(_)) {
            self.close_stream();
            return Outcome::Ok(());
        }
        // Best-effort terminate. The guard also closes the socket if the
        // future is dropped during the write or cancellation interrupts it.
        //
        // Note: server-side prepared statements are released when the connection terminates;
        // explicit Close/DEALLOCATE is not required for correctness here.
        let guard = PgExchangeGuard { connection: self };
        let _ = await_cancellable(
            cx,
            guard
                .connection
                .send_message(cx, &FrontendMessage::Terminate),
        )
        .await;
        guard.connection.close_stream();
        Outcome::Ok(())
    }

    fn close_stream(&mut self) {
        self.stream = PgAsyncStream::Closed;
        self.state = ConnectionState::Closed;
        self.reader = MessageReader::new();
        self.prepared.clear();
        self.clear_statement_cache();
        self.pending_statement_closes.clear();
        // Publish only after the socket and buffered state are gone. Shared
        // close must remain idempotent if a later guard drop poisons its mutex.
        self.physically_closed.store(true, Ordering::Release);
    }

    // ==================== Prepared statements ====================

    /// Prepare a server-side statement and return a reusable handle.
    pub async fn prepare_async(&mut self, cx: &Cx, sql: &str) -> Outcome<PreparedStatement, Error> {
        let guard = match PgExchangeGuard::new(self) {
            Ok(guard) => guard,
            Err(error) => return Outcome::Err(error),
        };
        await_cancellable(cx, Box::pin(guard.connection.prepare_exchange(cx, sql))).await
    }

    async fn prepare_exchange(&mut self, cx: &Cx, sql: &str) -> Outcome<PreparedStatement, Error> {
        match self.close_pending_statements(cx).await {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
        let stmt_id = self.next_prepared_id;
        self.next_prepared_id = self.next_prepared_id.saturating_add(1);
        let stmt_name = format!("sqlmodel_stmt_{stmt_id}");

        match self
            .send_message(
                cx,
                &FrontendMessage::Parse {
                    name: stmt_name.clone(),
                    query: sql.to_string(),
                    // Let PostgreSQL infer types where possible; ambiguous queries will error
                    // and should add explicit casts.
                    param_types: Vec::new(),
                },
            )
            .await
        {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        match self
            .send_message(
                cx,
                &FrontendMessage::Describe {
                    kind: DescribeKind::Statement,
                    name: stmt_name.clone(),
                },
            )
            .await
        {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        match self.send_message(cx, &FrontendMessage::Sync).await {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        let mut param_type_oids: Option<Vec<u32>> = None;
        let mut columns: Option<Vec<String>> = None;
        let mut parsed = false;
        // After an ErrorResponse the server discards everything up to our Sync and
        // then sends ReadyForQuery. Keep reading until then, or the next request
        // would consume this stale ReadyForQuery and return an empty result.
        let mut failure: Option<Error> = None;

        loop {
            let msg = match self.receive_message(cx).await {
                Outcome::Ok(m) => m,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            match msg {
                BackendMessage::ParseComplete => parsed = true,
                BackendMessage::BindComplete
                | BackendMessage::CloseComplete
                | BackendMessage::NoData
                | BackendMessage::EmptyQueryResponse => {}
                BackendMessage::ParameterDescription(oids) => {
                    param_type_oids = Some(oids);
                }
                BackendMessage::RowDescription(desc) => {
                    columns = Some(desc.iter().map(|f| f.name.clone()).collect());
                }
                BackendMessage::ReadyForQuery(status) => {
                    self.state = ConnectionState::Ready(TransactionStatusState::from(status));
                    break;
                }
                BackendMessage::ErrorResponse(e) => {
                    failure.get_or_insert_with(|| error_from_fields(&e));
                }
                BackendMessage::NoticeResponse(_notice) => {}
                // Anything else that arrives after ErrorResponse is discarded until
                // ReadyForQuery, as the protocol specifies.
                _ if failure.is_some() => {}
                other => {
                    return Outcome::Err(protocol_error(format!(
                        "Unexpected message during prepare: {other:?}"
                    )));
                }
            }
        }

        if let Some(e) = failure {
            if parsed {
                self.pending_statement_closes.push_back(stmt_name);
            }
            return Outcome::Err(e);
        }

        let param_type_oids = param_type_oids.unwrap_or_default();
        let handle = match columns {
            Some(cols) => PreparedStatement::with_columns(
                stmt_id,
                sql.to_string(),
                param_type_oids.len(),
                cols,
            ),
            None => PreparedStatement::new(stmt_id, sql.to_string(), param_type_oids.len()),
        };
        self.prepared.insert(
            stmt_id,
            PgPreparedMeta {
                handle: handle.clone(),
                name: stmt_name,
                param_type_oids,
            },
        );
        Outcome::Ok(handle)
    }

    pub async fn query_prepared_async(
        &mut self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Outcome<Vec<Row>, Error> {
        let meta = match self
            .prepared
            .get(&stmt.id())
            .filter(|m| m.handle.same_preparation(stmt))
        {
            Some(m) => m.clone(),
            None => {
                return Outcome::Err(query_error_msg(
                    format!("Unknown prepared statement id {}", stmt.id()),
                    QueryErrorKind::Database,
                ));
            }
        };

        if meta.param_type_oids.len() != params.len() {
            return Outcome::Err(query_error_msg(
                format!(
                    "Prepared statement expects {} params, got {}",
                    meta.param_type_oids.len(),
                    params.len()
                ),
                QueryErrorKind::Database,
            ));
        }

        match self
            .run_prepared(cx, &meta, params, ResultRows::Collect)
            .await
        {
            Outcome::Ok(result) => Outcome::Ok(result.rows),
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    pub async fn execute_prepared_async(
        &mut self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> Outcome<u64, Error> {
        let meta = match self
            .prepared
            .get(&stmt.id())
            .filter(|m| m.handle.same_preparation(stmt))
        {
            Some(m) => m.clone(),
            None => {
                return Outcome::Err(query_error_msg(
                    format!("Unknown prepared statement id {}", stmt.id()),
                    QueryErrorKind::Database,
                ));
            }
        };

        if meta.param_type_oids.len() != params.len() {
            return Outcome::Err(query_error_msg(
                format!(
                    "Prepared statement expects {} params, got {}",
                    meta.param_type_oids.len(),
                    params.len()
                ),
                QueryErrorKind::Database,
            ));
        }

        match self
            .run_prepared(cx, &meta, params, ResultRows::Discard)
            .await
        {
            Outcome::Ok(result) => {
                Outcome::Ok(parse_rows_affected(result.command_tag.as_deref()).unwrap_or(0))
            }
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    // ==================== Protocol: extended query ====================

    async fn read_extended_result(
        &mut self,
        cx: &Cx,
        statement: CacheUse<'_>,
        result_rows: ResultRows,
    ) -> Outcome<PgQueryResult, Error> {
        // Read responses until ReadyForQuery
        let mut parsed = false;
        let mut bound = false;
        let mut field_descs: Option<Vec<crate::protocol::FieldDescription>> = None;
        let mut columns: Option<Arc<ColumnInfo>> = None;
        let mut rows: Vec<Row> = Vec::new();
        let mut command_tag: Option<String> = None;
        let mut deallocated_all_statements = false;
        // An ErrorResponse is always followed (after the server discards messages up
        // to our Sync) by ReadyForQuery. Returning early left that ReadyForQuery in
        // the stream, and the *next* statement consumed it as its own terminator and
        // came back empty -- the migration runner then re-applied every migration.
        let mut failure: Option<Error> = None;
        let mut conversion_error = None;

        loop {
            let msg = match self.receive_message(cx).await {
                Outcome::Ok(m) => m,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            match msg {
                BackendMessage::ParseComplete => parsed = true,
                BackendMessage::BindComplete => bound = true,
                BackendMessage::CloseComplete
                | BackendMessage::ParameterDescription(_)
                | BackendMessage::NoData
                | BackendMessage::PortalSuspended
                | BackendMessage::EmptyQueryResponse => {}
                BackendMessage::ErrorResponse(e) => {
                    if failure.is_none()
                        && !bound
                        && let CacheUse::Hit(name) = statement
                        && matches!(e.code.as_str(), "26000" | "0A000")
                    {
                        // Bind can fail after DEALLOCATE or when a replan changes
                        // the result type. Retire just this name. Protocol Close
                        // is idempotent even if the named statement is already gone.
                        self.forget_cached_statement(name);
                        self.pending_statement_closes.push_back(name.to_owned());
                    }
                    failure.get_or_insert_with(|| error_from_fields(&e));
                }
                BackendMessage::ReadyForQuery(status) => {
                    self.state = ConnectionState::Ready(TransactionStatusState::from(status));
                    break;
                }
                _ if failure.is_some() => {}
                BackendMessage::RowDescription(desc) => {
                    if !matches!(result_rows, ResultRows::Discard) {
                        let names: Vec<String> = desc.iter().map(|f| f.name.clone()).collect();
                        columns = Some(Arc::new(ColumnInfo::new(names)));
                    }
                    field_descs = Some(desc);
                }
                BackendMessage::DataRow(raw_values) => {
                    let Some(ref desc) = field_descs else {
                        return Outcome::Err(protocol_error(
                            "DataRow received before RowDescription",
                        ));
                    };
                    if raw_values.len() != desc.len() {
                        return Outcome::Err(protocol_error("DataRow field count mismatch"));
                    }
                    if matches!(result_rows, ResultRows::Discard)
                        || conversion_error.is_some()
                        || (matches!(result_rows, ResultRows::First) && !rows.is_empty())
                    {
                        continue;
                    }
                    let Some(ref cols) = columns else {
                        return Outcome::Err(protocol_error("Row column metadata missing"));
                    };

                    let values = desc
                        .iter()
                        .zip(raw_values)
                        .map(|(field, bytes)| {
                            decode_value(
                                field.type_oid,
                                bytes.as_deref(),
                                Format::from_code(field.format),
                            )
                        })
                        .collect::<Result<Vec<_>, _>>();
                    match values {
                        Ok(values) => rows.push(Row::with_columns(Arc::clone(cols), values)),
                        Err(error) => {
                            // A local conversion failure does not end the server's
                            // transaction. Drain the response through ReadyForQuery.
                            rows.clear();
                            conversion_error = Some(error);
                        }
                    }
                }
                BackendMessage::CommandComplete(tag) => {
                    // CommandComplete acknowledges the server-side effect even
                    // if a later response reports an independent error.
                    if matches!(tag.as_str(), "DEALLOCATE ALL" | "DISCARD ALL") {
                        self.prepared.clear();
                        self.clear_statement_cache();
                        self.pending_statement_closes.clear();
                        deallocated_all_statements = true;
                    }
                    command_tag = Some(tag);
                }
                BackendMessage::NoticeResponse(_notice) => {}
                _ => {}
            }
        }

        if let Some(e) = failure.or(conversion_error) {
            if parsed
                && !deallocated_all_statements
                && let CacheUse::Miss(name) = statement
            {
                // Parse succeeded even when Bind or Execute failed. The server
                // retains that named statement until it is explicitly closed.
                self.pending_statement_closes.push_back(name.to_owned());
            }
            return Outcome::Err(e);
        }
        Outcome::Ok(PgQueryResult {
            rows,
            command_tag,
            deallocated_all_statements,
        })
    }

    async fn run_extended(
        &mut self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
        result_rows: ResultRows,
    ) -> Outcome<PgQueryResult, Error> {
        if params.len() > usize::from(u16::MAX) {
            return Outcome::Err(query_error_msg(
                format!(
                    "PostgreSQL supports at most 65535 bind parameters, got {}",
                    params.len()
                ),
                QueryErrorKind::Database,
            ));
        }
        let guard = match PgExchangeGuard::new(self) {
            Ok(guard) => guard,
            Err(error) => return Outcome::Err(error),
        };
        await_cancellable(
            cx,
            Box::pin(
                guard
                    .connection
                    .run_extended_exchange(cx, sql, params, result_rows),
            ),
        )
        .await
    }

    async fn run_extended_exchange(
        &mut self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
        result_rows: ResultRows,
    ) -> Outcome<PgQueryResult, Error> {
        match self.close_pending_statements(cx).await {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
        // When parameters are empty, run through the unnamed statement without caching.
        if params.is_empty() {
            match self
                .send_message(
                    cx,
                    &FrontendMessage::Parse {
                        name: String::new(),
                        query: sql.to_string(),
                        param_types: Vec::new(),
                    },
                )
                .await
            {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }

            match self
                .send_message(
                    cx,
                    &FrontendMessage::Bind {
                        portal: String::new(),
                        statement: String::new(),
                        param_formats: Vec::new(),
                        params: Vec::new(),
                        result_formats: Vec::new(),
                    },
                )
                .await
            {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }

            match self
                .send_message(
                    cx,
                    &FrontendMessage::Describe {
                        kind: DescribeKind::Portal,
                        name: String::new(),
                    },
                )
                .await
            {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }

            match self
                .send_message(
                    cx,
                    &FrontendMessage::Execute {
                        portal: String::new(),
                        max_rows: 0,
                    },
                )
                .await
            {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }

            match self.send_message(cx, &FrontendMessage::Sync).await {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }
            return self
                .read_extended_result(cx, CacheUse::None, result_rows)
                .await;
        }

        // Encode parameters
        let mut param_types = Vec::with_capacity(params.len());
        let mut param_values = Vec::with_capacity(params.len());

        for v in params {
            if matches!(v, Value::Null) {
                param_types.push(0);
                param_values.push(None);
                continue;
            }
            match encode_value(v, Format::Text) {
                Ok((bytes, oid)) => {
                    param_types.push(oid);
                    param_values.push(Some(bytes));
                }
                Err(e) => return Outcome::Err(e),
            }
        }

        let cache_key = StatementCacheKey {
            sql: sql.to_string(),
            param_oids: param_types.clone(),
        };

        let param_formats = vec![Format::Text.code()];

        if let Some(stmt_name) = self.statement_cache.get(&cache_key).cloned() {
            // Cache hit: move key to most-recently used position in LRU order
            if let Some(pos) = self.statement_order.iter().position(|k| k == &cache_key) {
                self.statement_order.remove(pos);
            }
            self.statement_order.push_back(cache_key);

            // Bind against cached named statement
            match self
                .send_message(
                    cx,
                    &FrontendMessage::Bind {
                        portal: String::new(),
                        statement: stmt_name.clone(),
                        param_formats,
                        params: param_values,
                        result_formats: Vec::new(),
                    },
                )
                .await
            {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }

            match self
                .send_message(
                    cx,
                    &FrontendMessage::Describe {
                        kind: DescribeKind::Portal,
                        name: String::new(),
                    },
                )
                .await
            {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }

            match self
                .send_message(
                    cx,
                    &FrontendMessage::Execute {
                        portal: String::new(),
                        max_rows: 0,
                    },
                )
                .await
            {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }

            match self.send_message(cx, &FrontendMessage::Sync).await {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }
            return self
                .read_extended_result(cx, CacheUse::Hit(&stmt_name), result_rows)
                .await;
        }

        // Cache miss: evict oldest entry if at or above capacity
        while self.statement_cache.len() >= STATEMENT_CACHE_CAPACITY {
            let Some(oldest_key) = self.statement_order.pop_front() else {
                break;
            };
            if let Some(evicted_name) = self.statement_cache.remove(&oldest_key) {
                self.pending_statement_closes
                    .push_back(evicted_name.clone());
                match self.close_statement_async(cx, &evicted_name).await {
                    Outcome::Ok(()) => {}
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                }
            }
        }

        let stmt_id = self.next_cached_statement_id;
        self.next_cached_statement_id = self.next_cached_statement_id.saturating_add(1);
        let stmt_name = format!("sqlmodel_s{stmt_id}");

        // Parse with generated name
        match self
            .send_message(
                cx,
                &FrontendMessage::Parse {
                    name: stmt_name.clone(),
                    query: sql.to_string(),
                    param_types,
                },
            )
            .await
        {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        // Bind + Describe + Execute + Sync
        match self
            .send_message(
                cx,
                &FrontendMessage::Bind {
                    portal: String::new(),
                    statement: stmt_name.clone(),
                    param_formats,
                    params: param_values,
                    result_formats: Vec::new(),
                },
            )
            .await
        {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        match self
            .send_message(
                cx,
                &FrontendMessage::Describe {
                    kind: DescribeKind::Portal,
                    name: String::new(),
                },
            )
            .await
        {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        match self
            .send_message(
                cx,
                &FrontendMessage::Execute {
                    portal: String::new(),
                    max_rows: 0,
                },
            )
            .await
        {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        match self.send_message(cx, &FrontendMessage::Sync).await {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        let outcome = self
            .read_extended_result(cx, CacheUse::Miss(&stmt_name), result_rows)
            .await;
        // A command can discard the named statement that was just parsed for it.
        if matches!(&outcome, Outcome::Ok(result) if !result.deallocated_all_statements) {
            self.statement_cache.insert(cache_key.clone(), stmt_name);
            self.statement_order.push_back(cache_key);
        }
        outcome
    }

    async fn run_prepared(
        &mut self,
        cx: &Cx,
        meta: &PgPreparedMeta,
        params: &[Value],
        result_rows: ResultRows,
    ) -> Outcome<PgQueryResult, Error> {
        let guard = match PgExchangeGuard::new(self) {
            Ok(guard) => guard,
            Err(error) => return Outcome::Err(error),
        };
        await_cancellable(
            cx,
            Box::pin(
                guard
                    .connection
                    .run_prepared_exchange(cx, meta, params, result_rows),
            ),
        )
        .await
    }

    async fn run_prepared_exchange(
        &mut self,
        cx: &Cx,
        meta: &PgPreparedMeta,
        params: &[Value],
        result_rows: ResultRows,
    ) -> Outcome<PgQueryResult, Error> {
        match self.close_pending_statements(cx).await {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
        let mut param_values = Vec::with_capacity(params.len());

        for v in params {
            if matches!(v, Value::Null) {
                param_values.push(None);
                continue;
            }
            // Bind uses text format, and Parse has already established the
            // destination types. The Value's default Parse OID need not match:
            // text can bind to VARCHAR and integer widths can differ. Let the
            // server's type input functions enforce syntax, range and domain
            // constraints instead of rejecting otherwise valid values here.
            match encode_value(v, Format::Text) {
                Ok((bytes, _)) => {
                    param_values.push(Some(bytes));
                }
                Err(e) => return Outcome::Err(e),
            }
        }

        let param_formats = if params.is_empty() {
            Vec::new()
        } else {
            vec![Format::Text.code()]
        };

        match self
            .send_message(
                cx,
                &FrontendMessage::Bind {
                    portal: String::new(),
                    statement: meta.name.clone(),
                    param_formats,
                    params: param_values,
                    result_formats: Vec::new(),
                },
            )
            .await
        {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        match self
            .send_message(
                cx,
                &FrontendMessage::Describe {
                    kind: DescribeKind::Portal,
                    name: String::new(),
                },
            )
            .await
        {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        match self
            .send_message(
                cx,
                &FrontendMessage::Execute {
                    portal: String::new(),
                    max_rows: 0,
                },
            )
            .await
        {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        match self.send_message(cx, &FrontendMessage::Sync).await {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }

        self.read_extended_result(cx, CacheUse::None, result_rows)
            .await
    }

    // ==================== Startup + auth ====================

    #[cfg(feature = "tls")]
    async fn negotiate_ssl(&mut self) -> Outcome<(), Error> {
        // Send SSL request
        if let Outcome::Err(e) = self.send_message_no_cx(&FrontendMessage::SSLRequest).await {
            return Outcome::Err(e);
        }

        // Read single-byte response
        let mut buf = [0u8; 1];
        if let Err(e) = self.stream.read_exact(&mut buf).await {
            return Outcome::Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Ssl,
                message: format!("Failed to read SSL response: {}", e),
                source: Some(Box::new(e)),
            }));
        }

        match buf[0] {
            b'S' => {
                #[cfg(feature = "tls")]
                {
                    let plain = match std::mem::replace(&mut self.stream, PgAsyncStream::Closed) {
                        PgAsyncStream::Plain(s) => s,
                        other => {
                            self.stream = other;
                            return Outcome::Err(connection_error(
                                "TLS upgrade requires a plain TCP stream",
                            ));
                        }
                    };

                    let tls_stream = match AsyncTlsStream::handshake(
                        plain,
                        self.config.ssl_mode,
                        &self.config.host,
                        self.config.root_cert_path.as_deref(),
                    )
                    .await
                    {
                        Ok(s) => s,
                        Err(e) => return Outcome::Err(e),
                    };

                    self.stream = PgAsyncStream::Tls(tls_stream);
                    Outcome::Ok(())
                }

                #[cfg(not(feature = "tls"))]
                {
                    Outcome::Err(connection_error(
                        "TLS requested but 'sqlmodel-postgres' was built without feature 'tls'",
                    ))
                }
            }
            b'N' => {
                if self.config.ssl_mode.is_required() {
                    Outcome::Err(Error::Connection(ConnectionError {
                        kind: ConnectionErrorKind::Ssl,
                        message: "Server does not support SSL".to_string(),
                        source: None,
                    }))
                } else {
                    Outcome::Ok(())
                }
            }
            other => Outcome::Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Ssl,
                message: format!("Unexpected SSL response: 0x{other:02x}"),
                source: None,
            })),
        }
    }

    async fn send_startup(&mut self) -> Outcome<(), Error> {
        let params = self.config.startup_params();
        self.send_message_no_cx(&FrontendMessage::Startup {
            version: PROTOCOL_VERSION,
            params,
        })
        .await
    }

    fn require_auth_value(&self, message: &'static str) -> Outcome<&str, Error> {
        // NOTE: Auth values are sourced from runtime config, not hardcoded.
        match self.config.password.as_deref() {
            Some(password) => Outcome::Ok(password),
            None => Outcome::Err(auth_error(message)),
        }
    }

    async fn handle_auth(&mut self) -> Outcome<(), Error> {
        loop {
            let msg = match self.receive_message_no_cx().await {
                Outcome::Ok(m) => m,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            match msg {
                BackendMessage::AuthenticationOk => return Outcome::Ok(()),
                BackendMessage::AuthenticationCleartextPassword => {
                    let auth_value = match self
                        .require_auth_value("Authentication value required but not provided")
                    {
                        Outcome::Ok(password) => password,
                        Outcome::Err(e) => return Outcome::Err(e),
                        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                        Outcome::Panicked(p) => return Outcome::Panicked(p),
                    };
                    if let Outcome::Err(e) = self
                        .send_message_no_cx(&FrontendMessage::PasswordMessage(
                            auth_value.to_string(),
                        ))
                        .await
                    {
                        return Outcome::Err(e);
                    }
                }
                BackendMessage::AuthenticationMD5Password(salt) => {
                    let auth_value = match self
                        .require_auth_value("Authentication value required but not provided")
                    {
                        Outcome::Ok(password) => password,
                        Outcome::Err(e) => return Outcome::Err(e),
                        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                        Outcome::Panicked(p) => return Outcome::Panicked(p),
                    };
                    let hash = md5_password(&self.config.user, auth_value, salt);
                    if let Outcome::Err(e) = self
                        .send_message_no_cx(&FrontendMessage::PasswordMessage(hash))
                        .await
                    {
                        return Outcome::Err(e);
                    }
                }
                BackendMessage::AuthenticationSASL(mechanisms) => {
                    if !mechanisms.contains(&"SCRAM-SHA-256".to_string()) {
                        return Outcome::Err(auth_error(format!(
                            "Unsupported SASL mechanisms: {:?}",
                            mechanisms
                        )));
                    }
                    // `scram_auth` consumes the server's AuthenticationOk itself, so the
                    // exchange is complete here. Looping again would read the
                    // ParameterStatus that follows and reject it as an auth message
                    // (this made every SCRAM-SHA-256 login fail against Postgres 14+).
                    return self.scram_auth().await;
                }
                BackendMessage::ErrorResponse(e) => {
                    self.state = ConnectionState::Error;
                    return Outcome::Err(error_from_fields(&e));
                }
                other => {
                    return Outcome::Err(protocol_error(format!(
                        "Unexpected message during auth: {other:?}"
                    )));
                }
            }
        }
    }

    async fn scram_auth(&mut self) -> Outcome<(), Error> {
        let auth_value =
            match self.require_auth_value("Authentication value required for SCRAM-SHA-256") {
                Outcome::Ok(password) => password,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

        let mut client = ScramClient::new(&self.config.user, auth_value);

        // Client-first
        let client_first = client.client_first();
        if let Outcome::Err(e) = self
            .send_message_no_cx(&FrontendMessage::SASLInitialResponse {
                mechanism: "SCRAM-SHA-256".to_string(),
                data: client_first,
            })
            .await
        {
            return Outcome::Err(e);
        }

        // Server-first
        let msg = match self.receive_message_no_cx().await {
            Outcome::Ok(m) => m,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let server_first_data = match msg {
            BackendMessage::AuthenticationSASLContinue(data) => data,
            BackendMessage::ErrorResponse(e) => {
                self.state = ConnectionState::Error;
                return Outcome::Err(error_from_fields(&e));
            }
            other => {
                return Outcome::Err(protocol_error(format!(
                    "Expected SASL continue, got: {other:?}"
                )));
            }
        };

        // Client-final
        let client_final = match client.process_server_first(&server_first_data) {
            Ok(v) => v,
            Err(e) => return Outcome::Err(e),
        };
        if let Outcome::Err(e) = self
            .send_message_no_cx(&FrontendMessage::SASLResponse(client_final))
            .await
        {
            return Outcome::Err(e);
        }

        // Server-final
        let msg = match self.receive_message_no_cx().await {
            Outcome::Ok(m) => m,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let server_final_data = match msg {
            BackendMessage::AuthenticationSASLFinal(data) => data,
            BackendMessage::ErrorResponse(e) => {
                self.state = ConnectionState::Error;
                return Outcome::Err(error_from_fields(&e));
            }
            other => {
                return Outcome::Err(protocol_error(format!(
                    "Expected SASL final, got: {other:?}"
                )));
            }
        };

        if let Err(e) = client.verify_server_final(&server_final_data) {
            return Outcome::Err(e);
        }

        // Wait for AuthenticationOk
        let msg = match self.receive_message_no_cx().await {
            Outcome::Ok(m) => m,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        match msg {
            BackendMessage::AuthenticationOk => Outcome::Ok(()),
            BackendMessage::ErrorResponse(e) => {
                self.state = ConnectionState::Error;
                Outcome::Err(error_from_fields(&e))
            }
            other => Outcome::Err(protocol_error(format!(
                "Expected AuthenticationOk, got: {other:?}"
            ))),
        }
    }

    async fn read_startup_messages(&mut self) -> Outcome<(), Error> {
        loop {
            let msg = match self.receive_message_no_cx().await {
                Outcome::Ok(m) => m,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            match msg {
                BackendMessage::BackendKeyData {
                    process_id,
                    secret_key,
                } => {
                    self.process_id = process_id;
                    self.secret_key = secret_key;
                }
                BackendMessage::ParameterStatus { name, value } => {
                    self.parameters.insert(name, value);
                }
                BackendMessage::ReadyForQuery(status) => {
                    self.state = ConnectionState::Ready(TransactionStatusState::from(status));
                    return Outcome::Ok(());
                }
                BackendMessage::ErrorResponse(e) => {
                    self.state = ConnectionState::Error;
                    return Outcome::Err(error_from_fields(&e));
                }
                BackendMessage::NoticeResponse(_notice) => {}
                other => {
                    return Outcome::Err(protocol_error(format!(
                        "Unexpected startup message: {other:?}"
                    )));
                }
            }
        }
    }

    // ==================== I/O ====================

    async fn send_message(&mut self, cx: &Cx, msg: &FrontendMessage) -> Outcome<(), Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if !matches!(
            self.state,
            ConnectionState::Ready(_) | ConnectionState::InQuery
        ) {
            return Outcome::Err(disconnected_error("PostgreSQL connection is not usable"));
        }
        // Arm the exchange before the first write can yield or partially
        // transfer a message. Only its ReadyForQuery restores readiness.
        self.state = ConnectionState::InQuery;
        self.send_message_no_cx(msg).await
    }

    async fn receive_message(&mut self, cx: &Cx) -> Outcome<BackendMessage, Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        self.receive_message_no_cx().await
    }

    async fn send_message_no_cx(&mut self, msg: &FrontendMessage) -> Outcome<(), Error> {
        let data = self.writer.write(msg).to_vec();

        if let Err(e) = self.stream.write_all(&data).await {
            self.state = ConnectionState::Error;
            return Outcome::Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Disconnected,
                message: format!("Failed to write to server: {}", e),
                source: Some(Box::new(e)),
            }));
        }

        if let Err(e) = self.stream.flush().await {
            self.state = ConnectionState::Error;
            return Outcome::Err(Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Disconnected,
                message: format!("Failed to flush stream: {}", e),
                source: Some(Box::new(e)),
            }));
        }

        Outcome::Ok(())
    }

    async fn receive_message_no_cx(&mut self) -> Outcome<BackendMessage, Error> {
        loop {
            match self.reader.next_message() {
                Ok(Some(msg)) => return Outcome::Ok(msg),
                Ok(None) => {}
                Err(e) => {
                    self.state = ConnectionState::Error;
                    return Outcome::Err(protocol_error(format!("Protocol error: {}", e)));
                }
            }

            let n = match self.stream.read_some(&mut self.read_buf).await {
                Ok(n) => n,
                Err(e) => {
                    self.state = ConnectionState::Error;
                    return Outcome::Err(match e.kind() {
                        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => {
                            Error::Timeout
                        }
                        _ => Error::Connection(ConnectionError {
                            kind: ConnectionErrorKind::Disconnected,
                            message: format!("Failed to read from server: {}", e),
                            source: Some(Box::new(e)),
                        }),
                    });
                }
            };

            if n == 0 {
                self.state = ConnectionState::Disconnected;
                return Outcome::Err(Error::Connection(ConnectionError {
                    kind: ConnectionErrorKind::Disconnected,
                    message: "Connection closed by server".to_string(),
                    source: None,
                }));
            }

            // Only append raw bytes; let next_message() at the top of the
            // loop handle parsing.  The old code called feed() here, which
            // parsed *and consumed* all complete messages from the buffer and
            // returned them in a Vec — but the caller only checked for Err,
            // silently discarding the Ok(messages).  On the next iteration
            // next_message() would see an empty buffer and block forever on
            // the socket read.  (See issue #9.)
            self.reader.push(&self.read_buf[..n]);
        }
    }
}

/// Shared, cloneable PostgreSQL connection with interior mutability.
pub struct SharedPgConnection {
    inner: Arc<Mutex<PgAsyncConnection>>,
    physically_closed: Arc<AtomicBool>,
}

impl SharedPgConnection {
    pub fn new(conn: PgAsyncConnection) -> Self {
        Self {
            physically_closed: Arc::clone(&conn.physically_closed),
            inner: Arc::new(Mutex::new(conn)),
        }
    }

    pub async fn connect(cx: &Cx, config: PgConfig) -> Outcome<Self, Error> {
        match PgAsyncConnection::connect(cx, config).await {
            Outcome::Ok(conn) => Outcome::Ok(Self::new(conn)),
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    pub fn inner(&self) -> &Arc<Mutex<PgAsyncConnection>> {
        &self.inner
    }

    async fn finish_transaction_impl(&self, cx: &Cx, sql: &str) -> Outcome<(), Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let mut guard = match lock_owned(Arc::clone(&self.inner), cx).await {
            Outcome::Ok(guard) => guard,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        guard.finish_transaction(cx, sql).await
    }

    async fn begin_transaction_impl(
        &self,
        cx: &Cx,
        isolation: Option<IsolationLevel>,
    ) -> Outcome<SharedPgTransaction<'_>, Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let guard = match lock_owned(Arc::clone(&self.inner), cx).await {
            Outcome::Ok(guard) => guard,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        match guard.state {
            ConnectionState::Ready(TransactionStatusState::Idle) => {}
            ConnectionState::Ready(_) => {
                return Outcome::Err(Error::Transaction(TransactionError {
                    kind: TransactionErrorKind::NestedNotSupported,
                    message: "PostgreSQL connection already has an open transaction".to_string(),
                }));
            }
            _ => return Outcome::Err(disconnected_error("PostgreSQL connection is not ready")),
        }

        // The owner is installed before BEGIN so dropping this future cannot
        // strand a transaction after the server has accepted it.
        let mut state = PgTransactionState {
            connection: Some(guard),
        };
        let sql = isolation.map_or_else(
            || "BEGIN".to_string(),
            |level| format!("BEGIN ISOLATION LEVEL {}", level.as_sql()),
        );
        match state.connection_mut().execute_async(cx, &sql, &[]).await {
            Outcome::Ok(_) => {}
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }
        if !matches!(
            state.connection_mut().state,
            ConnectionState::Ready(TransactionStatusState::InTransaction)
        ) {
            return Outcome::Err(protocol_error("BEGIN did not establish a transaction"));
        }
        Outcome::Ok(SharedPgTransaction {
            state: Arc::new(Mutex::new(state)),
            _marker: std::marker::PhantomData,
        })
    }

    /// Return the number of statements currently held in the prepared statement cache.
    pub async fn statement_cache_len(&self, cx: &Cx) -> usize {
        let Outcome::Ok(guard) = lock_owned(Arc::clone(&self.inner), cx).await else {
            return 0;
        };
        guard.statement_cache_len()
    }

    /// Clear the local cache. Server statements are released before the next query
    /// or preparation, while explicitly prepared handles retain their ownership.
    pub async fn clear_statement_cache(&self, cx: &Cx) {
        if let Outcome::Ok(mut guard) = lock_owned(Arc::clone(&self.inner), cx).await {
            guard.clear_statement_cache();
        }
    }
}

impl Clone for SharedPgConnection {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            physically_closed: Arc::clone(&self.physically_closed),
        }
    }
}

impl std::fmt::Debug for SharedPgConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedPgConnection")
            .field("inner", &"Arc<Mutex<PgAsyncConnection>>")
            .finish()
    }
}

/// An exclusive owner of a PostgreSQL transaction and its connection.
///
/// Other connection handles wait until finalization. Dropping an unfinished
/// transaction closes the socket synchronously, allowing PostgreSQL to roll
/// back without asynchronous work in Drop.
/// Once the backend reports that the transaction ended, this handle rejects
/// further statements and COMMIT. Explicit ROLLBACK can still release it.
/// SQL that changes transaction boundaries retains its native semantics.
pub struct SharedPgTransaction<'conn> {
    state: Arc<Mutex<PgTransactionState>>,
    _marker: std::marker::PhantomData<&'conn ()>,
}

/// This payload owns cleanup even if the transaction-local mutex poisons.
/// Its connection guard is released only after unfinished work is closed.
struct PgTransactionState {
    connection: Option<OwnedMutexGuard<PgAsyncConnection>>,
}

impl PgTransactionState {
    fn connection_mut(&mut self) -> &mut PgAsyncConnection {
        self.connection
            .as_mut()
            .expect("transaction connection is owned until finalization")
    }

    fn active_connection_mut(&mut self) -> Result<&mut PgAsyncConnection, Error> {
        let connection = self.connection_mut();
        match connection.state {
            ConnectionState::Ready(
                TransactionStatusState::InTransaction | TransactionStatusState::InFailed,
            ) => Ok(connection),
            ConnectionState::Ready(TransactionStatusState::Idle) => Err(Error::Custom(
                "PostgreSQL typed transaction is no longer active; finalize this handle before starting another transaction"
                    .to_string(),
            )),
            _ => Err(disconnected_error(
                "PostgreSQL transaction connection is not ready",
            )),
        }
    }

    fn release_connection(&mut self) {
        if let Some(mut connection) = self.connection.take() {
            if std::thread::panicking()
                || !matches!(
                    connection.state,
                    ConnectionState::Ready(TransactionStatusState::Idle)
                )
            {
                // Even an idle connection must close during unwind: dropping
                // its owned guard will poison the original shared mutex.
                connection.close_stream();
            }
            drop(connection);
        }
    }
}

impl Drop for PgTransactionState {
    fn drop(&mut self) {
        self.release_connection();
    }
}

impl SharedPgTransaction<'_> {
    async fn finish(self, cx: &Cx, sql: &str) -> Outcome<(), Error> {
        let outcome = match lock_owned(Arc::clone(&self.state), cx).await {
            Outcome::Ok(mut state) => {
                let outcome = if sql == "COMMIT" {
                    match state.active_connection_mut() {
                        Ok(connection) => connection.finish_transaction(cx, sql).await,
                        Err(error) => Outcome::Err(error),
                    }
                } else {
                    state.connection_mut().finish_transaction(cx, sql).await
                };
                // Ready(Idle) is safe after COMMIT/ROLLBACK, including a server
                // error that ends the transaction. Any unfinished state closes.
                state.release_connection();
                outcome
            }
            Outcome::Err(error) => Outcome::Err(error),
            Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
            Outcome::Panicked(info) => Outcome::Panicked(info),
        };
        // In particular, preflight cancellation must destroy its owner before
        // returning, even if the completed finalization future is retained.
        drop(self);
        outcome
    }
}

impl Connection for SharedPgConnection {
    type Tx<'conn>
        = SharedPgTransaction<'conn>
    where
        Self: 'conn;

    fn dialect(&self) -> sqlmodel_core::Dialect {
        sqlmodel_core::Dialect::Postgres
    }

    async fn acquire_migration_lease(&self, cx: &Cx) -> Outcome<MigrationLease, Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let inner = Arc::clone(&self.inner);
        let mut connection = match lock_owned(Arc::clone(&inner), cx).await {
            Outcome::Ok(connection) => connection,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if connection.migration_state.load(Ordering::Acquire) == MIGRATION_ABANDONED {
            connection.close_stream();
            return Outcome::Err(disconnected_error(
                "PostgreSQL migration session was abandoned",
            ));
        }
        if !matches!(
            connection.state,
            ConnectionState::Ready(TransactionStatusState::Idle)
        ) {
            return Outcome::Err(connection_error(
                "PostgreSQL migrations require an idle connection",
            ));
        }
        let socket = match connection.stream.shutdown_socket() {
            Ok(socket) => socket,
            Err(error) => {
                return Outcome::Err(connection_error(format!(
                    "cannot arm PostgreSQL migration cleanup: {error}"
                )));
            }
        };
        let state = Arc::clone(&connection.migration_state);
        if state
            .compare_exchange(
                MIGRATION_IDLE,
                MIGRATION_HELD,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return Outcome::Err(connection_error(
                "PostgreSQL connection already has a migration lease",
            ));
        }
        // There is no await between reserving the session and returning its
        // armed owner. Before reservation, cancellation only drops local data.
        Outcome::Ok(MigrationLease::new(move |released| {
            if released {
                state.store(MIGRATION_IDLE, Ordering::Release);
            } else {
                state.store(MIGRATION_ABANDONED, Ordering::Release);
                // The duplicate owns its descriptor: shutdown cannot target a
                // reused fd, and works even while another shared handle is in I/O.
                let _ = socket.shutdown(std::net::Shutdown::Both);
                if let Ok(mut connection) = inner.try_lock() {
                    connection.close_stream();
                }
            }
        }))
    }

    fn query(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, Error>> + Send {
        let inner = Arc::clone(&self.inner);
        let sql = sql.to_string();
        let params = params.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            guard.query_async(cx, &sql, &params).await
        }
    }

    fn query_one(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, Error>> + Send {
        let inner = Arc::clone(&self.inner);
        let sql = sql.to_string();
        let params = params.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            guard.query_one_async(cx, &sql, &params).await
        }
    }

    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, Error>> + Send {
        let inner = Arc::clone(&self.inner);
        let sql = sql.to_string();
        let params = params.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            guard.execute_async(cx, &sql, &params).await
        }
    }

    fn insert(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<i64, Error>> + Send {
        let inner = Arc::clone(&self.inner);
        let sql = sql.to_string();
        let params = params.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            guard.insert_async(cx, &sql, &params).await
        }
    }

    fn batch(
        &self,
        cx: &Cx,
        statements: &[(String, Vec<Value>)],
    ) -> impl Future<Output = Outcome<Vec<u64>, Error>> + Send {
        let inner = Arc::clone(&self.inner);
        let statements = statements.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let mut results = Vec::with_capacity(statements.len());
            for (sql, params) in &statements {
                match guard.execute_async(cx, sql, params).await {
                    Outcome::Ok(n) => results.push(n),
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                }
            }
            Outcome::Ok(results)
        }
    }

    fn begin(&self, cx: &Cx) -> impl Future<Output = Outcome<Self::Tx<'_>, Error>> + Send {
        self.begin_with(cx, IsolationLevel::default())
    }

    fn begin_with(
        &self,
        cx: &Cx,
        isolation: IsolationLevel,
    ) -> impl Future<Output = Outcome<Self::Tx<'_>, Error>> + Send {
        self.begin_transaction_impl(cx, Some(isolation))
    }

    fn commit_transaction(&self, cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
        self.finish_transaction_impl(cx, "COMMIT")
    }

    fn rollback_transaction(&self, cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
        self.finish_transaction_impl(cx, "ROLLBACK")
    }

    /// PostgreSQL transactions are MVCC-concurrent by nature, so
    /// [`TransactionMode::Concurrent`](sqlmodel_core::TransactionMode::Concurrent) is the same as the default; the SQLite
    /// locking forms have no equivalent.
    fn supports_transaction_mode(&self, mode: sqlmodel_core::TransactionMode) -> bool {
        use sqlmodel_core::TransactionMode;
        matches!(mode, TransactionMode::Default | TransactionMode::Concurrent)
    }

    fn prepare(
        &self,
        cx: &Cx,
        sql: &str,
    ) -> impl Future<Output = Outcome<PreparedStatement, Error>> + Send {
        let inner = Arc::clone(&self.inner);
        let sql = sql.to_string();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            guard.prepare_async(cx, &sql).await
        }
    }

    fn close_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
    ) -> impl Future<Output = Outcome<(), Error>> + Send {
        let inner = Arc::clone(&self.inner);
        let stmt = stmt.clone();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            guard.close_prepared_async(cx, &stmt).await
        }
    }

    fn query_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, Error>> + Send {
        let inner = Arc::clone(&self.inner);
        let stmt = stmt.clone();
        let params = params.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            guard.query_prepared_async(cx, &stmt, &params).await
        }
    }

    fn execute_prepared(
        &self,
        cx: &Cx,
        stmt: &PreparedStatement,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, Error>> + Send {
        let inner = Arc::clone(&self.inner);
        let stmt = stmt.clone();
        let params = params.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            guard.execute_prepared_async(cx, &stmt, &params).await
        }
    }

    fn ping(&self, cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
        let inner = Arc::clone(&self.inner);
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            guard.ping_async(cx).await
        }
    }

    fn validate_for_pool(
        &self,
        cx: &Cx,
        check_connection: bool,
    ) -> impl Future<Output = Outcome<(), Error>> + Send {
        let inner = Arc::clone(&self.inner);
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(inner, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            if !matches!(
                guard.state,
                ConnectionState::Ready(TransactionStatusState::Idle)
            ) || guard.migration_state.load(Ordering::Acquire) != MIGRATION_IDLE
            {
                // Session and raw SQL can leave a transaction open without a
                // SharedPgTransaction owner. Retire it before reporting failure,
                // even when an escaped shared handle keeps the allocation alive.
                guard.close_stream();
                return Outcome::Err(disconnected_error(
                    "PostgreSQL connection is not idle and cannot be reused by the pool",
                ));
            }
            if check_connection {
                guard.ping_async(cx).await
            } else {
                Outcome::Ok(())
            }
        }
    }

    async fn close(self, cx: &Cx) -> sqlmodel_core::Result<()> {
        if self.physically_closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let outcome = match lock_owned(Arc::clone(&self.inner), cx).await {
            Outcome::Ok(mut guard) => guard.close_async(cx).await,
            other => {
                // A transaction may have closed and poisoned the mutex while
                // this handle waited. Physical closure already fulfills close.
                if self.physically_closed.load(Ordering::Acquire) {
                    return Ok(());
                }
                match other {
                    Outcome::Ok(_) => unreachable!("successful lock handled above"),
                    Outcome::Err(error) => Outcome::Err(error),
                    Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => Outcome::Panicked(info),
                }
            }
        };
        match outcome {
            Outcome::Ok(()) => Ok(()),
            Outcome::Err(e) => Err(e),
            Outcome::Cancelled(r) => Err(Error::Query(QueryError {
                kind: QueryErrorKind::Cancelled,
                message: format!("Cancelled: {r:?}"),
                sqlstate: None,
                sql: None,
                detail: None,
                hint: None,
                position: None,
                source: None,
            })),
            Outcome::Panicked(p) => Err(Error::Protocol(ProtocolError {
                message: format!("Panicked: {p:?}"),
                raw_data: None,
                source: None,
            })),
        }
    }
}

impl<'conn> TransactionOps for SharedPgTransaction<'conn> {
    fn query(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, Error>> + Send {
        let state = Arc::clone(&self.state);
        let sql = sql.to_string();
        let params = params.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(state, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let connection = match guard.active_connection_mut() {
                Ok(connection) => connection,
                Err(error) => return Outcome::Err(error),
            };
            connection.query_async(cx, &sql, &params).await
        }
    }

    fn query_one(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, Error>> + Send {
        let state = Arc::clone(&self.state);
        let sql = sql.to_string();
        let params = params.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(state, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let connection = match guard.active_connection_mut() {
                Ok(connection) => connection,
                Err(error) => return Outcome::Err(error),
            };
            connection.query_one_async(cx, &sql, &params).await
        }
    }

    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, Error>> + Send {
        let state = Arc::clone(&self.state);
        let sql = sql.to_string();
        let params = params.to_vec();
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(state, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let connection = match guard.active_connection_mut() {
                Ok(connection) => connection,
                Err(error) => return Outcome::Err(error),
            };
            connection.execute_async(cx, &sql, &params).await
        }
    }

    fn savepoint(&self, cx: &Cx, name: &str) -> impl Future<Output = Outcome<(), Error>> + Send {
        let state = Arc::clone(&self.state);
        let name = name.to_string();
        async move {
            if let Err(e) = validate_savepoint_name(&name) {
                return Outcome::Err(e);
            }
            let sql = format!("SAVEPOINT {}", name);
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(state, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let connection = match guard.active_connection_mut() {
                Ok(connection) => connection,
                Err(error) => return Outcome::Err(error),
            };
            connection.execute_async(cx, &sql, &[]).await.map(|_| ())
        }
    }

    fn rollback_to(&self, cx: &Cx, name: &str) -> impl Future<Output = Outcome<(), Error>> + Send {
        let state = Arc::clone(&self.state);
        let name = name.to_string();
        async move {
            if let Err(e) = validate_savepoint_name(&name) {
                return Outcome::Err(e);
            }
            let sql = format!("ROLLBACK TO SAVEPOINT {}", name);
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(state, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let connection = match guard.active_connection_mut() {
                Ok(connection) => connection,
                Err(error) => return Outcome::Err(error),
            };
            connection.execute_async(cx, &sql, &[]).await.map(|_| ())
        }
    }

    fn release(&self, cx: &Cx, name: &str) -> impl Future<Output = Outcome<(), Error>> + Send {
        let state = Arc::clone(&self.state);
        let name = name.to_string();
        async move {
            if let Err(e) = validate_savepoint_name(&name) {
                return Outcome::Err(e);
            }
            let sql = format!("RELEASE SAVEPOINT {}", name);
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let mut guard = match lock_owned(state, cx).await {
                Outcome::Ok(guard) => guard,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let connection = match guard.active_connection_mut() {
                Ok(connection) => connection,
                Err(error) => return Outcome::Err(error),
            };
            connection.execute_async(cx, &sql, &[]).await.map(|_| ())
        }
    }

    fn commit(self, cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
        self.finish(cx, "COMMIT")
    }

    fn rollback(self, cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
        self.finish(cx, "ROLLBACK")
    }
}

// ==================== Helpers ====================

#[derive(Clone, Copy)]
enum CacheUse<'a> {
    None,
    Hit(&'a str),
    Miss(&'a str),
}

#[derive(Clone, Copy)]
enum ResultRows {
    Collect,
    First,
    Discard,
}

struct PgQueryResult {
    rows: Vec<Row>,
    command_tag: Option<String>,
    deallocated_all_statements: bool,
}

fn connection_error(msg: impl Into<String>) -> Error {
    Error::Connection(ConnectionError {
        kind: ConnectionErrorKind::Connect,
        message: msg.into(),
        source: None,
    })
}

fn disconnected_error(msg: impl Into<String>) -> Error {
    Error::Connection(ConnectionError {
        kind: ConnectionErrorKind::Disconnected,
        message: msg.into(),
        source: None,
    })
}

fn auth_error(msg: impl Into<String>) -> Error {
    Error::Connection(ConnectionError {
        kind: ConnectionErrorKind::Authentication,
        message: msg.into(),
        source: None,
    })
}

fn protocol_error(msg: impl Into<String>) -> Error {
    Error::Protocol(ProtocolError {
        message: msg.into(),
        raw_data: None,
        source: None,
    })
}

fn query_error_msg(msg: impl Into<String>, kind: QueryErrorKind) -> Error {
    Error::Query(QueryError {
        kind,
        message: msg.into(),
        sqlstate: None,
        sql: None,
        detail: None,
        hint: None,
        position: None,
        source: None,
    })
}

fn error_from_fields(fields: &ErrorFields) -> Error {
    let kind = match fields.code.get(..2) {
        Some("08") => {
            return Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Connect,
                message: fields.message.clone(),
                source: None,
            });
        }
        Some("28") => {
            return Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Authentication,
                message: fields.message.clone(),
                source: None,
            });
        }
        Some("42") => QueryErrorKind::Syntax,
        Some("23") => QueryErrorKind::Constraint,
        Some("40") => {
            if fields.code == "40001" {
                QueryErrorKind::Serialization
            } else {
                QueryErrorKind::Deadlock
            }
        }
        Some("57") => {
            if fields.code == "57014" {
                QueryErrorKind::Cancelled
            } else {
                QueryErrorKind::Timeout
            }
        }
        _ => QueryErrorKind::Database,
    };

    Error::Query(QueryError {
        kind,
        sql: None,
        sqlstate: Some(fields.code.clone()),
        message: fields.message.clone(),
        detail: fields.detail.clone(),
        hint: fields.hint.clone(),
        position: fields.position.map(|p| p as usize),
        source: None,
    })
}

fn parse_rows_affected(tag: Option<&str>) -> Option<u64> {
    let tag = tag?;
    let mut parts = tag.split_whitespace().collect::<Vec<_>>();
    parts.pop().and_then(|last| last.parse::<u64>().ok())
}

/// Validate a savepoint name to reduce SQL injection risk.
fn validate_savepoint_name(name: &str) -> sqlmodel_core::Result<()> {
    if name.is_empty() {
        return Err(query_error_msg(
            "Savepoint name cannot be empty",
            QueryErrorKind::Syntax,
        ));
    }
    if name.len() > 63 {
        return Err(query_error_msg(
            "Savepoint name exceeds maximum length of 63 characters",
            QueryErrorKind::Syntax,
        ));
    }
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(query_error_msg(
            "Savepoint name cannot be empty",
            QueryErrorKind::Syntax,
        ));
    };
    if !first.is_ascii_alphabetic() && first != '_' {
        return Err(query_error_msg(
            "Savepoint name must start with a letter or underscore",
            QueryErrorKind::Syntax,
        ));
    }
    for c in chars {
        if !c.is_ascii_alphanumeric() && c != '_' {
            return Err(query_error_msg(
                format!("Savepoint name contains invalid character: '{c}'"),
                QueryErrorKind::Syntax,
            ));
        }
    }
    Ok(())
}

fn md5_password(user: &str, password: &str, salt: [u8; 4]) -> String {
    use std::fmt::Write;

    let inner = format!("{password}{user}");
    let inner_hash = md5::compute(inner.as_bytes());

    let mut outer_input = format!("{inner_hash:x}").into_bytes();
    outer_input.extend_from_slice(&salt);
    let outer_hash = md5::compute(&outer_input);

    let mut result = String::with_capacity(35);
    result.push_str("md5");
    write!(&mut result, "{outer_hash:x}").unwrap();
    result
}

// Note: read/write helpers are implemented above on PgAsyncStream.

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream as ServerStream};
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use asupersync::runtime::RuntimeBuilder;
    use asupersync::{Budget, CancelKind, LabConfig, LabRuntime, Time};

    use super::*;

    struct Dropped(Arc<AtomicBool>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    fn run_connect_lab<F, Fut>(budget: Budget, test: F)
    where
        F: FnOnce(Cx) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut runtime = LabRuntime::new(LabConfig::new(0x5067).max_steps(100_000));
        let region = runtime.state.create_root_region(Budget::INFINITE);
        let completed = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&completed);
        let (task, _) = runtime
            .state
            .create_task(region, budget, async move {
                test(Cx::current().expect("lab task has a context")).await;
                observed.store(true, Ordering::Release);
            })
            .expect("spawn connection deadline regression");
        runtime.scheduler.lock().schedule(task, 0);
        runtime.run_with_auto_advance();
        assert!(
            completed.load(Ordering::Acquire),
            "connection deadline regression must reach every assertion"
        );
    }

    #[test]
    fn lab_connect_timeout_is_shared_across_startup_phases() {
        run_connect_lab(Budget::INFINITE, |cx| async move {
            let dropped = Arc::new(AtomicBool::new(false));
            let resource = Dropped(Arc::clone(&dropped));
            let phases = AtomicUsize::new(0);
            let startup = async {
                let _resource = resource;
                for _ in 0..3 {
                    asupersync::time::sleep(cx.now(), Duration::from_millis(40)).await;
                    phases.fetch_add(1, Ordering::Relaxed);
                }
                Outcome::<(), Error>::Ok(())
            };
            let mut connect = Box::pin(await_connect(&cx, Duration::from_millis(100), startup));
            assert!(matches!(
                connect.as_mut().await,
                Outcome::Err(Error::Timeout)
            ));
            assert_eq!(cx.now(), Time::from_millis(100));
            assert_eq!(phases.load(Ordering::Relaxed), 2);
            assert!(
                dropped.load(Ordering::Acquire),
                "startup resources must drop even while the completed future is retained"
            );
        });
    }

    #[test]
    fn lab_connect_request_deadline_precedes_configured_timeout() {
        run_connect_lab(
            Budget::new().with_deadline(Time::from_millis(60)),
            |cx| async move {
                let dropped = Arc::new(AtomicBool::new(false));
                let resource = Dropped(Arc::clone(&dropped));
                let startup = async {
                    let _resource = resource;
                    std::future::pending::<Outcome<(), Error>>().await
                };
                let mut connect = Box::pin(await_connect(&cx, Duration::from_millis(100), startup));
                assert!(matches!(
                    connect.as_mut().await,
                    Outcome::Cancelled(reason) if reason.kind == CancelKind::Deadline
                ));
                assert_eq!(cx.now(), Time::from_millis(60));
                assert!(dropped.load(Ordering::Acquire));
            },
        );
    }

    #[test]
    fn lab_connect_zero_timeout_drops_unpolled_startup() {
        run_connect_lab(Budget::INFINITE, |cx| async move {
            let dropped = Arc::new(AtomicBool::new(false));
            let resource = Dropped(Arc::clone(&dropped));
            let polled = AtomicBool::new(false);
            let startup = async {
                let _resource = resource;
                polled.store(true, Ordering::Release);
                Outcome::<(), Error>::Ok(())
            };
            let mut connect = Box::pin(await_connect(&cx, Duration::ZERO, startup));
            assert!(matches!(
                connect.as_mut().await,
                Outcome::Err(Error::Timeout)
            ));
            assert!(!polled.load(Ordering::Acquire));
            assert!(dropped.load(Ordering::Acquire));
            assert_eq!(cx.now(), Time::ZERO);
        });
    }

    #[derive(Clone, Copy, Debug)]
    enum StartupPause {
        Authentication,
        Password,
        Ready,
        #[cfg(feature = "tls")]
        SslResponse,
        #[cfg(feature = "tls")]
        TlsHandshake,
    }

    fn read_server_frame(stream: &mut ServerStream, tagged: bool) -> (Option<u8>, Vec<u8>) {
        let tag = if tagged {
            let mut tag = [0];
            stream.read_exact(&mut tag).expect("frontend message tag");
            Some(tag[0])
        } else {
            None
        };
        let mut length = [0; 4];
        stream
            .read_exact(&mut length)
            .expect("frontend message length");
        let length = usize::try_from(u32::from_be_bytes(length)).expect("message size");
        assert!((4..=65_536).contains(&length));
        let mut payload = vec![0; length - 4];
        stream
            .read_exact(&mut payload)
            .expect("frontend message payload");
        (tag, payload)
    }

    fn assert_peer_closed(stream: &mut ServerStream) {
        let mut byte = [0];
        match stream.read(&mut byte) {
            Ok(0) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                ) => {}
            other => panic!("cancelled startup must close its socket: {other:?}"),
        }
    }

    fn stalled_startup(
        pause: StartupPause,
        cancel: Option<Cx>,
    ) -> (PgConfig, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .expect("bind scripted PostgreSQL server");
        let config = PgConfig::new("127.0.0.1", "test", "test")
            .port(listener.local_addr().expect("listener address").port())
            .password("test-password");
        #[cfg(feature = "tls")]
        let config = if matches!(
            pause,
            StartupPause::SslResponse | StartupPause::TlsHandshake
        ) {
            config.ssl_mode(SslMode::Require)
        } else {
            config
        };
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept startup connection");
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .expect("server watchdog");
            stream
                .set_write_timeout(Some(Duration::from_secs(3)))
                .expect("server write watchdog");
            let (_, startup) = read_server_frame(&mut stream, false);
            match pause {
                #[cfg(feature = "tls")]
                StartupPause::SslResponse | StartupPause::TlsHandshake => {
                    assert_eq!(startup, 80_877_103_u32.to_be_bytes());
                    if matches!(pause, StartupPause::TlsHandshake) {
                        stream.write_all(b"S").expect("accept TLS negotiation");
                        let mut record = [0; 5];
                        stream.read_exact(&mut record).expect("TLS record header");
                        assert_eq!(record[0], 22, "client sent a handshake record");
                        let length = usize::from(u16::from_be_bytes([record[3], record[4]]));
                        assert!(length > 0);
                        let mut hello = vec![0; length];
                        stream.read_exact(&mut hello).expect("TLS ClientHello");
                        assert_eq!(hello[0], 1, "client sent ClientHello");
                    }
                }
                StartupPause::Authentication => {
                    assert!(startup.starts_with(&PROTOCOL_VERSION.to_be_bytes()));
                }
                StartupPause::Password => {
                    assert!(startup.starts_with(&PROTOCOL_VERSION.to_be_bytes()));
                    // AuthenticationCleartextPassword, then stall after
                    // the client's password to cover the second auth read.
                    stream
                        .write_all(b"R\0\0\0\x08\0\0\0\x03")
                        .expect("request authentication");
                    let (tag, password) = read_server_frame(&mut stream, true);
                    assert_eq!(tag, Some(b'p'));
                    assert_eq!(password, b"test-password\0");
                }
                StartupPause::Ready => {
                    assert!(startup.starts_with(&PROTOCOL_VERSION.to_be_bytes()));
                    stream
                        .write_all(b"R\0\0\0\x08\0\0\0\0")
                        .expect("complete authentication");
                }
            }
            if let Some(cx) = cancel {
                cx.cancel_with(CancelKind::User, Some("cancel PostgreSQL startup"));
            }
            assert_peer_closed(&mut stream);
        });
        (config, server)
    }

    fn startup_pauses() -> Vec<StartupPause> {
        vec![
            StartupPause::Authentication,
            StartupPause::Password,
            StartupPause::Ready,
            #[cfg(feature = "tls")]
            StartupPause::SslResponse,
            #[cfg(feature = "tls")]
            StartupPause::TlsHandshake,
        ]
    }

    #[test]
    fn connect_cancelled_context_never_opens_a_socket() {
        let runtime = RuntimeBuilder::current_thread().build().expect("runtime");
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).expect("listener");
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let cx = runtime.request_cx_with_budget(Budget::INFINITE);
        cx.cancel_with(CancelKind::User, Some("cancel before connect"));
        let config = PgConfig::new("127.0.0.1", "test", "test")
            .port(listener.local_addr().expect("listener address").port());
        let result = runtime.block_on(asupersync::time::timeout(
            asupersync::time::wall_now(),
            Duration::from_secs(2),
            SharedPgConnection::connect(&cx, config),
        ));
        assert!(matches!(
            result.expect("pre-cancelled connect must complete promptly"),
            Outcome::Cancelled(reason) if Some(&reason) == cx.cancel_reason().as_ref()
        ));
        assert!(
            matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
        );
    }

    #[test]
    fn connect_cancellation_closes_sockets_in_every_startup_phase() {
        let runtime = RuntimeBuilder::current_thread().build().expect("runtime");
        for pause in startup_pauses() {
            let cx = runtime.request_cx_with_budget(Budget::INFINITE);
            let (config, server) = stalled_startup(pause, Some(cx.clone()));
            runtime.block_on(async {
                let mut connect = Box::pin(SharedPgConnection::connect(&cx, config));
                let result = asupersync::time::timeout(
                    asupersync::time::wall_now(),
                    Duration::from_secs(2),
                    connect.as_mut(),
                )
                .await
                .expect("startup cancellation must wake pending wire I/O");
                assert!(
                    matches!(result, Outcome::Cancelled(reason) if Some(&reason) == cx.cancel_reason().as_ref()),
                    "phase {pause:?} must preserve the request cancellation"
                );
                // The completed connection future remains alive while the
                // server proves that its socket has already been released.
                server.join().expect("server observed startup cleanup");
            });
        }
    }

    #[test]
    fn connect_timeout_closes_sockets_in_every_startup_phase() {
        let runtime = RuntimeBuilder::current_thread().build().expect("runtime");
        for pause in startup_pauses() {
            let cx = runtime.request_cx_with_budget(Budget::INFINITE);
            let (config, server) = stalled_startup(pause, None);
            let config = config.connect_timeout(Duration::from_millis(250));
            runtime.block_on(async {
                let mut connect = Box::pin(SharedPgConnection::connect(&cx, config));
                let result = asupersync::time::timeout(
                    asupersync::time::wall_now(),
                    Duration::from_secs(2),
                    connect.as_mut(),
                )
                .await
                .expect("connection timeout must include authentication and startup");
                assert!(
                    matches!(result, Outcome::Err(Error::Timeout)),
                    "phase {pause:?} must expire the configured timeout"
                );
                server.join().expect("server observed timeout cleanup");
            });
        }
    }

    #[test]
    fn connect_preserves_success_and_authentication_errors() {
        let runtime = RuntimeBuilder::current_thread().build().expect("runtime");
        for accepted in [false, true] {
            let listener =
                TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).expect("scripted server");
            // Resolving localhost can return IPv6 first. The driver must also
            // try the IPv4 address on which this server is actually listening.
            let config = PgConfig::new("localhost", "test", "test")
                .port(listener.local_addr().expect("listener address").port())
                .connect_timeout(Duration::from_secs(2));
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().expect("accept startup connection");
                stream
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .expect("server watchdog");
                let (_, startup) = read_server_frame(&mut stream, false);
                assert!(startup.starts_with(&PROTOCOL_VERSION.to_be_bytes()));
                if accepted {
                    stream
                        .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                        .expect("AuthenticationOk and ReadyForQuery");
                    let (tag, payload) = read_server_frame(&mut stream, true);
                    assert_eq!(tag, Some(b'X'), "the client sends Terminate on close");
                    assert!(payload.is_empty());
                } else {
                    let fields = b"SFATAL\0C28P01\0Mscripted authentication failure\0\0";
                    let mut error = vec![b'E'];
                    error.extend_from_slice(
                        &u32::try_from(fields.len() + 4)
                            .expect("error message length")
                            .to_be_bytes(),
                    );
                    error.extend_from_slice(fields);
                    stream.write_all(&error).expect("authentication rejection");
                }
                assert_peer_closed(&mut stream);
            });
            let cx = runtime.request_cx_with_budget(Budget::INFINITE);
            runtime.block_on(async {
                match SharedPgConnection::connect(&cx, config).await {
                    Outcome::Ok(connection) if accepted => {
                        connection
                            .close(&cx)
                            .await
                            .expect("close accepted connection");
                    }
                    Outcome::Err(Error::Connection(error)) if !accepted => {
                        assert_eq!(error.kind, ConnectionErrorKind::Authentication);
                        assert_eq!(error.message, "scripted authentication failure");
                    }
                    other => panic!("accepted={accepted}: unexpected connect outcome: {other:?}"),
                }
                server.join().expect("server observed connection cleanup");
            });
        }
    }

    #[test]
    fn migration_lease_cleans_idle_shared_sessions_and_cancelled_acquisition() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        for hold_mutex_on_drop in [false, true] {
            let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
            let config = PgConfig::new("127.0.0.1", "test", "test")
                .port(listener.local_addr().unwrap().port())
                .ssl_mode(SslMode::Disable);
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                read_server_frame(&mut stream, false);
                stream
                    .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                    .unwrap();
                // No exchange is outstanding: only the migration owner can
                // close this otherwise healthy session, even with a held mutex.
                assert_peer_closed(&mut stream);
            });
            let cx = runtime.request_cx_with_budget(Budget::INFINITE);
            runtime.block_on(async {
                let Outcome::Ok(conn) = SharedPgConnection::connect(&cx, config).await else {
                    panic!("connect migration lease peer");
                };
                let shared = conn.clone();

                let Outcome::Ok(blocker) = lock_owned(Arc::clone(&conn.inner), &cx).await else {
                    panic!("hold connection for acquisition cancellation");
                };
                let pending_cx = runtime.request_cx_with_budget(Budget::INFINITE);
                let mut acquiring = Box::pin(shared.acquire_migration_lease(&pending_cx));
                poll_fn(|task_cx| {
                    assert!(acquiring.as_mut().poll(task_cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                drop(acquiring);
                let mut acquiring = Box::pin(shared.acquire_migration_lease(&pending_cx));
                poll_fn(|task_cx| {
                    assert!(acquiring.as_mut().poll(task_cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                pending_cx.set_cancel_requested(true);
                assert!(matches!(acquiring.await, Outcome::Cancelled(_)));
                assert_eq!(
                    blocker.migration_state.load(Ordering::Acquire),
                    MIGRATION_IDLE
                );
                drop(blocker);

                let Outcome::Ok(lease) = conn.acquire_migration_lease(&cx).await else {
                    panic!("cancelled acquisition must leave the reservation available");
                };
                assert!(matches!(
                    shared.acquire_migration_lease(&cx).await,
                    Outcome::Err(_)
                ));
                lease.release();
                assert!(shared.validate_for_pool(&cx, false).await.is_ok());
                let Outcome::Ok(lease) = shared.acquire_migration_lease(&cx).await else {
                    panic!("acknowledged release must allow another lease");
                };
                let blocker = if hold_mutex_on_drop {
                    let Outcome::Ok(blocker) = lock_owned(Arc::clone(&conn.inner), &cx).await
                    else {
                        panic!("hold connection during abandoned migration cleanup");
                    };
                    Some(blocker)
                } else {
                    None
                };
                cx.set_cancel_requested(true);
                drop(lease);
                // The duplicated socket must close the peer before the mutex
                // becomes available; a deferred try_lock-only cleanup fails here.
                server
                    .join()
                    .expect("peer observed synchronous migration disconnect");
                drop(blocker);
                let fresh = runtime.request_cx_with_budget(Budget::INFINITE);
                assert!(matches!(
                    conn.query(&fresh, "SELECT forbidden", &[]).await,
                    Outcome::Err(_)
                ));
                assert!(matches!(
                    shared.validate_for_pool(&fresh, false).await,
                    Outcome::Err(_)
                ));
                assert!(matches!(
                    shared.acquire_migration_lease(&fresh).await,
                    Outcome::Err(_)
                ));
                assert!(conn.physically_closed.load(Ordering::Acquire));
            });
        }
    }

    #[test]
    fn local_conversion_errors_preserve_transaction_and_execute_discards_returning_rows() {
        // Infinity is a real PostgreSQL DATE the finite Unix-day Value cannot represent.
        const SQL: &str = "UPDATE deadlines SET due = 'infinity' RETURNING due";
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let config = PgConfig::new("127.0.0.1", "test", "test")
            .port(listener.local_addr().unwrap().port())
            .ssl_mode(SslMode::Disable);
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            read_server_frame(&mut stream, false);
            send_frame(&mut stream, b'R', &[0; 4]);
            send_frame(&mut stream, b'Z', b"I");

            let mut desc = b"\0\x01due\0".to_vec();
            desc.extend_from_slice(&[0; 6]); // anonymous column
            desc.extend_from_slice(&crate::types::oid::DATE.to_be_bytes());
            desc.extend_from_slice(&4_i16.to_be_bytes());
            desc.extend_from_slice(&(-1_i32).to_be_bytes());
            desc.extend_from_slice(&[0; 2]); // text format

            for (frames, command, status) in [
                ("PBDES", "BEGIN", b'T'),
                ("PBDES", "UPDATE 2", b'T'), // ordinary query
                ("PBDES", "UPDATE 2", b'T'), // ordinary execute
                ("PDS", "", b'T'),           // explicit prepare
                ("BDES", "UPDATE 2", b'T'),  // prepared query
                ("BDES", "UPDATE 2", b'T'),  // prepared execute
                ("PBDES", "SELECT 2", b'T'), // first row followed by infinity
                ("PBDES", "SELECT 0", b'T'),
                ("PBDES", "COMMIT", b'I'),
                ("PBDES", "late error", b'I'),
            ] {
                for request in frames.bytes() {
                    assert_eq!(read_server_frame(&mut stream, true).0, Some(request));
                }
                if frames.starts_with('P') {
                    send_frame(&mut stream, b'1', &[]);
                }
                if command.is_empty() {
                    send_frame(&mut stream, b't', &[0; 2]);
                    send_frame(&mut stream, b'T', &desc);
                } else {
                    send_frame(&mut stream, b'2', &[]);
                    if command == "UPDATE 2" {
                        send_frame(&mut stream, b'T', &desc);
                        send_frame(&mut stream, b'D', b"\0\x01\0\0\0\x08infinity");
                        send_frame(&mut stream, b'D', b"\0\x01\0\0\0\x0a2026-01-01");
                    } else if command == "SELECT 2" || command == "late error" {
                        send_frame(&mut stream, b'T', &desc);
                        send_frame(&mut stream, b'D', b"\0\x01\0\0\0\x0a2026-01-01");
                        if command == "late error" {
                            send_frame(&mut stream, b'E', b"SERROR\0C22012\0Mdivision by zero\0\0");
                            send_frame(&mut stream, b'Z', &[status]);
                            continue;
                        }
                        send_frame(&mut stream, b'D', b"\0\x01\0\0\0\x08infinity");
                    } else if command == "SELECT 0" {
                        send_frame(&mut stream, b'T', &desc);
                    } else {
                        send_frame(&mut stream, b'n', &[]);
                    }
                    let mut tag = command.as_bytes().to_vec();
                    tag.push(0);
                    send_frame(&mut stream, b'C', &tag);
                }
                send_frame(&mut stream, b'Z', &[status]);
            }
            assert_eq!(read_server_frame(&mut stream, true).0, Some(b'X'));
        });
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = runtime.request_cx_with_budget(Budget::INFINITE);
        runtime.block_on(async {
            let Outcome::Ok(mut conn) = PgAsyncConnection::connect(&cx, config).await else {
                panic!("connect scripted transaction");
            };
            assert!(conn.execute_async(&cx, "BEGIN", &[]).await.is_ok());
            assert!(matches!(
                conn.query_async(&cx, SQL, &[]).await,
                Outcome::Err(Error::Type(_))
            ));
            assert!(matches!(
                conn.execute_async(&cx, SQL, &[]).await,
                Outcome::Ok(2)
            ));
            let Outcome::Ok(handle) = conn.prepare_async(&cx, SQL).await else {
                panic!("prepare returning statement");
            };
            assert!(matches!(
                conn.query_prepared_async(&cx, &handle, &[]).await,
                Outcome::Err(Error::Type(_))
            ));
            assert!(matches!(
                conn.execute_prepared_async(&cx, &handle, &[]).await,
                Outcome::Ok(2)
            ));
            assert!(matches!(
                conn.query_one_async(&cx, "SELECT due FROM deadlines ORDER BY due", &[]).await,
                Outcome::Ok(Some(row)) if matches!(row.get(0), Some(Value::Date(_)))
            ));
            assert!(matches!(
                conn.query_one_async(&cx, "SELECT due FROM deadlines WHERE false", &[]).await,
                Outcome::Ok(None)
            ));
            assert!(conn.finish_transaction(&cx, "COMMIT").await.is_ok());
            assert!(matches!(
                conn.query_one_async(&cx, "SELECT due FROM deadlines", &[]).await,
                Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("22012")
            ));
            assert!(conn.close_async(&cx).await.is_ok());
        });
        server.join().unwrap();
    }

    #[test]
    fn prepared_text_bindings_follow_server_types_and_preserve_server_errors() {
        const SQL: &str =
            "INSERT INTO bound_values (label, number) VALUES ($1, $2) RETURNING number";

        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let config = PgConfig::new("127.0.0.1", "test", "test")
            .port(listener.local_addr().unwrap().port())
            .ssl_mode(SslMode::Disable);
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let (_, startup) = read_server_frame(&mut stream, false);
            assert!(startup.starts_with(&PROTOCOL_VERSION.to_be_bytes()));
            stream
                .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .unwrap();

            let (tag, parse) = read_server_frame(&mut stream, true);
            assert_eq!(tag, Some(b'P'));
            let name_end = parse.iter().position(|byte| *byte == 0).unwrap();
            let statement_name = &parse[..name_end];
            assert_eq!(
                &parse[name_end + 1..name_end + 1 + SQL.len()],
                SQL.as_bytes()
            );
            assert_eq!(&parse[name_end + 1 + SQL.len()..], &[0, 0, 0]);
            let (tag, describe) = read_server_frame(&mut stream, true);
            assert_eq!(tag, Some(b'D'));
            let mut expected_describe = vec![b'S'];
            expected_describe.extend_from_slice(statement_name);
            expected_describe.push(0);
            assert_eq!(describe, expected_describe);
            assert_eq!(read_server_frame(&mut stream, true), (Some(b'S'), vec![]));

            let mut row_description = vec![0, 1];
            row_description.extend_from_slice(b"number\0");
            row_description.extend_from_slice(&0_u32.to_be_bytes());
            row_description.extend_from_slice(&0_u16.to_be_bytes());
            row_description.extend_from_slice(&crate::types::oid::INT4.to_be_bytes());
            row_description.extend_from_slice(&4_i16.to_be_bytes());
            row_description.extend_from_slice(&(-1_i32).to_be_bytes());
            row_description.extend_from_slice(&0_u16.to_be_bytes());
            let mut parameter_description = vec![0, 2];
            parameter_description.extend_from_slice(&crate::types::oid::VARCHAR.to_be_bytes());
            parameter_description.extend_from_slice(&crate::types::oid::INT4.to_be_bytes());
            send_frame(&mut stream, b'1', &[]);
            send_frame(&mut stream, b't', &parameter_description);
            send_frame(&mut stream, b'T', &row_description);
            send_frame(&mut stream, b'Z', b"I");

            for (case, (label, number)) in [
                (Some("first"), "7"),
                (Some("invalid"), "not-an-integer"),
                (None, "42"),
            ]
            .into_iter()
            .enumerate()
            {
                let (tag, bind) = read_server_frame(&mut stream, true);
                assert_eq!(tag, Some(b'B'), "case {case} must reach the server");
                let mut expected = vec![0]; // unnamed portal
                expected.extend_from_slice(statement_name);
                expected.push(0);
                expected.extend_from_slice(&1_u16.to_be_bytes());
                expected.extend_from_slice(&0_u16.to_be_bytes()); // one text format for all params
                expected.extend_from_slice(&2_u16.to_be_bytes());
                for value in [label, Some(number)] {
                    if let Some(value) = value {
                        expected
                            .extend_from_slice(&i32::try_from(value.len()).unwrap().to_be_bytes());
                        expected.extend_from_slice(value.as_bytes());
                    } else {
                        expected.extend_from_slice(&(-1_i32).to_be_bytes());
                    }
                }
                expected.extend_from_slice(&0_u16.to_be_bytes()); // text results
                assert_eq!(bind, expected, "case {case}: exact text Bind payload");
                assert_eq!(
                    read_server_frame(&mut stream, true),
                    (Some(b'D'), b"P\0".to_vec())
                );
                assert_eq!(
                    read_server_frame(&mut stream, true),
                    (Some(b'E'), vec![0; 5])
                );
                assert_eq!(read_server_frame(&mut stream, true), (Some(b'S'), vec![]));
                if case == 1 {
                    send_frame(
                        &mut stream,
                        b'E',
                        b"SERROR\0C22P02\0Minvalid input syntax for type integer\0Dscripted type detail\0\0",
                    );
                } else {
                    send_frame(&mut stream, b'2', &[]);
                    send_frame(&mut stream, b'T', &row_description);
                    let mut row = vec![0, 1];
                    row.extend_from_slice(&i32::try_from(number.len()).unwrap().to_be_bytes());
                    row.extend_from_slice(number.as_bytes());
                    send_frame(&mut stream, b'D', &row);
                    send_frame(&mut stream, b'C', b"INSERT 0 1\0");
                }
                send_frame(&mut stream, b'Z', b"I");
            }
            for reject in [true, false] {
                let mut expected = vec![b'S'];
                expected.extend_from_slice(statement_name);
                expected.push(0);
                assert_eq!(read_server_frame(&mut stream, true), (Some(b'C'), expected));
                assert_eq!(read_server_frame(&mut stream, true), (Some(b'S'), vec![]));
                if reject {
                    send_frame(&mut stream, b'E', b"SERROR\0C55000\0Mcannot close now\0\0");
                } else {
                    send_frame(&mut stream, b'3', &[]);
                }
                send_frame(&mut stream, b'Z', b"I");
            }
            assert_eq!(read_server_frame(&mut stream, true), (Some(b'X'), vec![]));
            assert_peer_closed(&mut stream);
        });

        let runtime = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = runtime.request_cx_with_budget(Budget::INFINITE);
        runtime.block_on(async {
            let connection = match SharedPgConnection::connect(&cx, config).await {
                Outcome::Ok(connection) => connection,
                other => panic!("connect: {other:?}"),
            };
            // The scripted server expects Parse for the explicit prepare as
            // its first frame. Reject an oversized ordinary Bind locally.
            let oversized = vec![Value::Null; usize::from(u16::MAX) + 1];
            assert!(matches!(
                connection.query(&cx, SQL, &oversized).await,
                Outcome::Err(Error::Query(error)) if error.message.contains("65535 bind parameters")
            ));
            let statement = match connection.prepare(&cx, SQL).await {
                Outcome::Ok(statement) => statement,
                other => panic!("prepare: {other:?}"),
            };
            assert_eq!(statement.param_count(), 2);
            let unrelated = PreparedStatement::new(statement.id(), SQL.to_string(), 2);
            let two = [Value::Null, Value::Null];
            assert!(matches!(
                connection.query_prepared(&cx, &unrelated, &two).await,
                Outcome::Err(Error::Query(error)) if error.message.contains("Unknown prepared")
            ));
            assert!(matches!(
                connection.execute_prepared(&cx, &unrelated, &two).await,
                Outcome::Err(Error::Query(error)) if error.message.contains("Unknown prepared")
            ));
            let statement = statement.clone();
            assert!(matches!(
                connection.query_prepared(&cx, &statement, &[Value::Null]).await,
                Outcome::Err(Error::Query(error)) if error.message.contains("expects 2 params")
            ));
            assert!(matches!(
                connection.execute_prepared(&cx, &statement, &[]).await,
                Outcome::Err(Error::Query(error)) if error.message.contains("expects 2 params")
            ));

            let rows = match connection
                .query_prepared(
                    &cx,
                    &statement,
                    &[Value::Text("first".into()), Value::BigInt(7)],
                )
                .await
            {
                Outcome::Ok(rows) => rows,
                other => panic!("text and integer-width compatible Bind: {other:?}"),
            };
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_named::<i64>("number").unwrap(), 7);

            let rejected = connection
                .query_prepared(
                    &cx,
                    &statement,
                    &[
                        Value::Text("invalid".into()),
                        Value::Text("not-an-integer".into()),
                    ],
                )
                .await;
            let Outcome::Err(Error::Query(error)) = rejected else {
                panic!("invalid typed input must retain the server error: {rejected:?}");
            };
            assert_eq!(error.sqlstate.as_deref(), Some("22P02"));
            assert_eq!(error.message, "invalid input syntax for type integer");
            assert_eq!(error.detail.as_deref(), Some("scripted type detail"));

            assert!(
                matches!(
                    connection
                        .execute_prepared(&cx, &statement, &[Value::Null, Value::SmallInt(42)])
                        .await,
                    Outcome::Ok(1)
                ),
                "a drained server type error must preserve prepared statement reuse"
            );
            assert!(matches!(
                connection.close_prepared(&cx, &unrelated).await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                connection.close_prepared(&cx, &statement).await,
                Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("55000")
            ));
            assert!(matches!(
                connection.close_prepared(&cx, &statement).await,
                Outcome::Ok(())
            ));
            assert!(matches!(
                connection.query_prepared(&cx, &statement, &two).await,
                Outcome::Err(_)
            ));
            connection.close(&cx).await.unwrap();
        });
        server.join().expect("scripted typed Bind exchange");
    }

    fn send_frame(stream: &mut ServerStream, tag: u8, payload: &[u8]) {
        let mut frame = vec![tag];
        frame.extend_from_slice(&u32::try_from(payload.len() + 4).unwrap().to_be_bytes());
        frame.extend_from_slice(payload);
        stream
            .write_all(&frame)
            .expect("write scripted backend frame");
    }

    fn transaction_status_peer(
        steps: Vec<(&'static str, Option<&'static str>, u8)>,
    ) -> (PgConfig, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let config = PgConfig::new("127.0.0.1", "test", "test")
            .port(listener.local_addr().unwrap().port())
            .ssl_mode(SslMode::Disable);
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            read_server_frame(&mut stream, false);
            stream
                .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .unwrap();
            for (sql, command, status) in steps {
                for request in b"PBDES" {
                    let (tag, payload) = read_server_frame(&mut stream, true);
                    assert_eq!(tag, Some(*request));
                    if *request == b'P' {
                        let mut fields = payload.split(|byte| *byte == 0);
                        assert_eq!(fields.next(), Some(&[][..]));
                        assert_eq!(fields.next(), Some(sql.as_bytes()));
                    }
                }
                send_frame(&mut stream, b'1', &[]);
                send_frame(&mut stream, b'2', &[]);
                send_frame(&mut stream, b'n', &[]);
                if let Some(command) = command {
                    let mut tag = command.as_bytes().to_vec();
                    tag.push(0);
                    send_frame(&mut stream, b'C', &tag);
                } else {
                    send_frame(&mut stream, b'E', b"SERROR\0C22012\0Mdivision by zero\0\0");
                }
                send_frame(&mut stream, b'Z', &[status]);
            }
            // Any stale-handle command would arrive here or displace a step.
            assert_eq!(read_server_frame(&mut stream, true).0, Some(b'X'));
        });
        (config, server)
    }

    #[test]
    fn typed_transaction_rejects_idle_backend_before_dispatch_or_commit() {
        for boundary in ["COMMIT", "ROLLBACK"] {
            let (config, server) = transaction_status_peer(vec![
                ("BEGIN ISOLATION LEVEL READ COMMITTED", Some("BEGIN"), b'T'),
                (boundary, Some(boundary), b'I'),
                ("UPDATE outside", Some("UPDATE 1"), b'I'),
            ]);
            let runtime = RuntimeBuilder::current_thread().build().unwrap();
            let cx = runtime.request_cx_with_budget(Budget::INFINITE);
            runtime.block_on(async {
                let Outcome::Ok(conn) = SharedPgConnection::connect(&cx, config).await else {
                    panic!("connect scripted transaction");
                };
                let Outcome::Ok(tx) = conn.begin(&cx).await else {
                    panic!("begin scripted transaction");
                };
                assert!(tx.execute(&cx, boundary, &[]).await.is_ok());
                assert!(matches!(
                    tx.query(&cx, "INSERT forbidden", &[]).await,
                    Outcome::Err(Error::Custom(_))
                ));
                assert!(matches!(
                    tx.query_one(&cx, "INSERT forbidden", &[]).await,
                    Outcome::Err(Error::Custom(_))
                ));
                assert!(matches!(
                    tx.execute(&cx, "INSERT forbidden", &[]).await,
                    Outcome::Err(Error::Custom(_))
                ));
                assert!(matches!(
                    tx.savepoint(&cx, "forbidden").await,
                    Outcome::Err(Error::Custom(_))
                ));
                assert!(matches!(
                    tx.rollback_to(&cx, "forbidden").await,
                    Outcome::Err(Error::Custom(_))
                ));
                assert!(matches!(
                    tx.release(&cx, "forbidden").await,
                    Outcome::Err(Error::Custom(_))
                ));
                assert!(matches!(
                    tx.commit(&cx).await,
                    Outcome::Err(Error::Custom(_))
                ));
                let Outcome::Ok(affected) = conn.execute(&cx, "UPDATE outside", &[]).await else {
                    panic!("released idle connection must be reusable");
                };
                assert_eq!(affected, 1);
                conn.close(&cx).await.unwrap();
            });
            server.join().unwrap();
        }
    }

    #[test]
    fn failed_postgres_transaction_can_recover_through_its_savepoint() {
        let (config, server) = transaction_status_peer(vec![
            ("BEGIN ISOLATION LEVEL READ COMMITTED", Some("BEGIN"), b'T'),
            ("SAVEPOINT recovery", Some("SAVEPOINT"), b'T'),
            ("SELECT 1 / 0", None, b'E'),
            ("ROLLBACK TO SAVEPOINT recovery", Some("ROLLBACK"), b'T'),
            ("UPDATE recovered", Some("UPDATE 1"), b'T'),
            ("COMMIT", Some("COMMIT"), b'I'),
        ]);
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = runtime.request_cx_with_budget(Budget::INFINITE);
        runtime.block_on(async {
            let Outcome::Ok(conn) = SharedPgConnection::connect(&cx, config).await else {
                panic!("connect scripted transaction");
            };
            let Outcome::Ok(tx) = conn.begin(&cx).await else {
                panic!("begin scripted transaction");
            };
            assert!(tx.savepoint(&cx, "recovery").await.is_ok());
            assert!(matches!(
                tx.query(&cx, "SELECT 1 / 0", &[]).await,
                Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("22012")
            ));
            assert!(tx.rollback_to(&cx, "recovery").await.is_ok());
            let Outcome::Ok(affected) = tx.execute(&cx, "UPDATE recovered", &[]).await else {
                panic!("savepoint recovery must preserve the transaction");
            };
            assert_eq!(affected, 1);
            assert!(tx.commit(&cx).await.is_ok());
            conn.close(&cx).await.unwrap();
        });
        server.join().unwrap();
    }

    #[test]
    fn cached_statement_cleanup_retains_names_until_acknowledged() {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let config = PgConfig::new("127.0.0.1", "test", "test")
            .port(listener.local_addr().unwrap().port())
            .ssl_mode(SslMode::Disable);
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            read_server_frame(&mut stream, false);
            stream
                .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .unwrap();
            for (requests, response, status) in [
                ("PDS", "prepare", b'I'),
                ("PBDES", "SELECT 1", b'I'),
                ("PBDES", "SELECT 1", b'I'),
                ("CCS", "partial close", b'I'),
                ("CS", "close", b'I'),
                ("BDES", "SELECT 1", b'I'),
                ("PBDES", "BEGIN", b'T'),
                ("PBDES", "division", b'E'),
                ("CS", "close", b'E'),
                ("PBDES", "ROLLBACK", b'I'),
                ("PBDES", "parse error", b'I'),
                ("PDS", "describe error", b'I'),
                ("CS", "close", b'I'),
                ("PDS", "prepare", b'I'),
            ] {
                for request in requests.bytes() {
                    let (tag, payload) = read_server_frame(&mut stream, true);
                    assert_eq!(tag, Some(request));
                    if request == b'C' {
                        assert_eq!(payload.first(), Some(&b'S'));
                        assert_eq!(payload.last(), Some(&0));
                    }
                }
                match response {
                    "close" => send_frame(&mut stream, b'3', &[]),
                    "partial close" => {
                        send_frame(&mut stream, b'3', &[]);
                        send_frame(&mut stream, b'E', b"SERROR\0CXX000\0Mclose failed\0\0");
                    }
                    "prepare" => {
                        send_frame(&mut stream, b'1', &[]);
                        send_frame(&mut stream, b't', b"\0\0");
                        send_frame(&mut stream, b'n', &[]);
                    }
                    "parse error" => {
                        send_frame(&mut stream, b'E', b"SERROR\0C42601\0Msyntax error\0\0");
                    }
                    "describe error" => {
                        send_frame(&mut stream, b'1', &[]);
                        send_frame(&mut stream, b'E', b"SERROR\0C0A000\0Mdescribe failed\0\0");
                    }
                    "division" => {
                        send_frame(&mut stream, b'1', &[]);
                        send_frame(&mut stream, b'2', &[]);
                        send_frame(&mut stream, b'E', b"SERROR\0C22012\0Mdivision by zero\0\0");
                    }
                    tag => {
                        if requests.starts_with('P') {
                            send_frame(&mut stream, b'1', &[]);
                        }
                        send_frame(&mut stream, b'2', &[]);
                        send_frame(&mut stream, b'n', &[]);
                        let mut body = tag.as_bytes().to_vec();
                        body.push(0);
                        send_frame(&mut stream, b'C', &body);
                    }
                }
                send_frame(&mut stream, b'Z', &[status]);
            }
            assert_eq!(read_server_frame(&mut stream, true).0, Some(b'X'));
        });

        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = runtime.request_cx_with_budget(Budget::INFINITE);
        runtime.block_on(async {
            let mut conn = PgAsyncConnection::connect(&cx, config)
                .await
                .into_result()
                .unwrap();
            let handle = conn
                .prepare_async(&cx, "SELECT 7")
                .await
                .into_result()
                .unwrap();
            for sql in ["SELECT $1::int", "SELECT $1::int + 1"] {
                assert!(conn.execute_async(&cx, sql, &[Value::Int(1)]).await.is_ok());
            }
            conn.clear_statement_cache();
            assert_eq!(conn.statement_cache_len(), 0);
            assert_eq!(conn.pending_statement_closes.len(), 2);
            assert!(matches!(
                conn.execute_prepared_async(&cx, &handle, &[]).await,
                Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("XX000")
            ));
            assert_eq!(conn.pending_statement_closes.len(), 1);
            assert!(conn.execute_prepared_async(&cx, &handle, &[]).await.is_ok());
            assert!(conn.pending_statement_closes.is_empty());
            assert_eq!(conn.prepared.len(), 1);

            assert!(conn.execute_async(&cx, "BEGIN", &[]).await.is_ok());
            assert!(matches!(
                conn.execute_async(&cx, "SELECT 1 / $1", &[Value::Int(0)]).await,
                Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("22012")
            ));
            assert_eq!(conn.pending_statement_closes.len(), 1);
            assert!(conn.execute_async(&cx, "ROLLBACK", &[]).await.is_ok());
            assert!(conn.pending_statement_closes.is_empty());

            assert!(matches!(
                conn.execute_async(&cx, "SELECT FROM $1", &[Value::Int(1)]).await,
                Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("42601")
            ));
            assert!(conn.pending_statement_closes.is_empty());
            assert!(matches!(
                conn.prepare_async(&cx, "SELECT unstable_result()").await,
                Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("0A000")
            ));
            assert_eq!(conn.pending_statement_closes.len(), 1);
            assert!(conn.prepare_async(&cx, "SELECT 2").await.is_ok());
            assert!(conn.pending_statement_closes.is_empty());
            assert_eq!(conn.prepared.len(), 2);
            assert!(conn.close_async(&cx).await.is_ok());
        });
        server.join().unwrap();
    }

    #[test]
    fn statement_lifetime_follows_acknowledged_server_commands() {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let config = PgConfig::new("127.0.0.1", "test", "test")
            .port(listener.local_addr().unwrap().port())
            .ssl_mode(SslMode::Disable);
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            read_server_frame(&mut stream, false);
            stream
                .write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
                .unwrap();
            // Verify a cache hit omits Parse, and the first lookup after a
            // server-wide deallocation sends a fresh Parse.
            for (requests, tag) in [
                ("PDS", ""),
                ("PBDES", "SELECT 1"),
                ("PBDES", "RESET"),
                ("PBDES", "DISCARD PLANS"),
                ("PBDES", "error"),
                ("PBDES", "DEALLOCATE"),
                ("BDES", "SELECT 1"),
                ("BDES", "SELECT 1"),
                ("PDS", ""),
                ("BDES", "DEALLOCATE ALL"),
                ("PBDES", "SELECT 1"),
                ("PDS", ""),
                ("PBDES", "DISCARD ALL"),
                ("PBDES", "SELECT 1"),
            ] {
                for request in requests.bytes() {
                    assert_eq!(read_server_frame(&mut stream, true).0, Some(request));
                }
                // Return ParseComplete and parameter metadata for prepare.
                if tag.is_empty() {
                    stream
                        .write_all(b"1\0\0\0\x04t\0\0\0\x06\0\0n\0\0\0\x04")
                        .unwrap();
                } else if tag == "error" {
                    send_frame(&mut stream, b'E', b"SERROR\0C25001\0Min transaction\0\0");
                } else {
                    if requests.starts_with('P') {
                        send_frame(&mut stream, b'1', &[]);
                    }
                    send_frame(&mut stream, b'2', &[]);
                    send_frame(&mut stream, b'n', &[]);
                    let mut payload = tag.as_bytes().to_vec();
                    payload.push(0);
                    send_frame(&mut stream, b'C', &payload);
                }
                send_frame(&mut stream, b'Z', b"I");
            }
            assert_eq!(read_server_frame(&mut stream, true).0, Some(b'X'));
        });

        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = runtime.request_cx_with_budget(Budget::INFINITE);
        runtime.block_on(async {
            let mut conn = match PgAsyncConnection::connect(&cx, config).await {
                Outcome::Ok(conn) => conn,
                other => panic!("connect: {other:?}"),
            };
            let Outcome::Ok(handle) = conn.prepare_async(&cx, "SELECT 1").await else {
                panic!("prepare explicit handle");
            };
            let cached = "SELECT $1::int";
            let params = [Value::Int(1)];
            assert!(conn.execute_async(&cx, cached, &params).await.is_ok());
            for sql in ["RESET ALL", "DISCARD PLANS"] {
                assert!(conn.execute_async(&cx, sql, &[]).await.is_ok());
                assert_eq!(conn.statement_cache_len(), 1);
            }
            assert!(matches!(
                conn.execute_async(&cx, "DISCARD ALL", &[]).await,
                Outcome::Err(_)
            ));
            assert!(
                conn.execute_async(&cx, "DEALLOCATE unrelated", &[])
                    .await
                    .is_ok()
            );
            assert!(conn.execute_async(&cx, cached, &params).await.is_ok());
            assert!(conn.execute_prepared_async(&cx, &handle, &[]).await.is_ok());

            let Outcome::Ok(clear) = conn.prepare_async(&cx, "/* pool */ DEALLOCATE ALL;").await
            else {
                panic!("prepare deallocator");
            };
            assert!(conn.execute_prepared_async(&cx, &clear, &[]).await.is_ok());
            assert!(conn.prepared.is_empty() && conn.statement_order.is_empty());
            assert_eq!(conn.statement_cache_len(), 0);
            assert!(matches!(conn.close_prepared_async(&cx, &handle).await,
                Outcome::Err(Error::Query(e)) if e.message.contains("Unknown prepared")));
            assert!(conn.execute_async(&cx, cached, &params).await.is_ok());
            let Outcome::Ok(fresh) = conn.prepare_async(&cx, "SELECT 2").await else {
                panic!("prepare after deallocation");
            };
            // The Parse supplies one declared parameter even though the SQL
            // doesn't reference it. The cache miss must not republish its name.
            assert!(
                conn.execute_async(&cx, " /* pool */ DISCARD ALL;", &params)
                    .await
                    .is_ok()
            );
            assert!(conn.statement_order.is_empty() && conn.prepared.is_empty());
            assert_eq!(conn.statement_cache_len(), 0);
            assert!(
                matches!(conn.execute_prepared_async(&cx, &fresh, &[]).await,
                Outcome::Err(Error::Query(e)) if e.message.contains("Unknown prepared"))
            );
            assert!(conn.execute_async(&cx, cached, &params).await.is_ok());
            assert!(conn.close_async(&cx).await.is_ok());
        });
        server.join().unwrap();
    }

    #[test]
    fn test_statement_cache_key_equality() {
        let k1 = StatementCacheKey {
            sql: "SELECT $1".to_string(),
            param_oids: vec![23], // INT4
        };
        let k2 = StatementCacheKey {
            sql: "SELECT $1".to_string(),
            param_oids: vec![23],
        };
        let k3 = StatementCacheKey {
            sql: "SELECT $1".to_string(),
            param_oids: vec![20], // INT8
        };
        let k4 = StatementCacheKey {
            sql: "SELECT $1, $2".to_string(),
            param_oids: vec![23],
        };

        assert_eq!(k1, k2);
        assert_ne!(
            k1, k3,
            "Different param types must produce different cache keys"
        );
        assert_ne!(k1, k4, "Different SQL must produce different cache keys");
    }

    #[test]
    fn test_statement_cache_capacity_constant() {
        assert_eq!(STATEMENT_CACHE_CAPACITY, 64);
    }
}
