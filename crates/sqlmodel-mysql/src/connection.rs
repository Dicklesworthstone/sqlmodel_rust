//! MySQL connection implementation.
//!
//! This module implements the MySQL wire protocol connection,
//! including connection establishment, authentication, and state management.
//!
//! # Current Status
//!
//! This crate provides both:
//! - A **synchronous** wire-protocol implementation (`MySqlConnection`) for low-level use.
//! - An **asupersync-based async** implementation (`MySqlAsyncConnection` + `SharedMySqlConnection`)
//!   that implements `sqlmodel_core::Connection` for integration with sqlmodel-query/session/pool.
//!
//! # Synchronous API
//!
//! ```rust,ignore
//! let mut conn = MySqlConnection::connect(config)?;
//! let rows = conn.query_sync("SELECT * FROM users WHERE id = ?", &[Value::Int(1)])?;
//! conn.close()?;
//! ```

// MySQL protocol uses well-defined packet sizes that fit in u32 (max 16MB)
#![allow(clippy::cast_possible_truncation)]

use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
#[cfg(feature = "console")]
use std::sync::Arc;

use sqlmodel_core::Error;
use sqlmodel_core::error::{
    ConnectionError, ConnectionErrorKind, ProtocolError, QueryError, QueryErrorKind,
};
use sqlmodel_core::{Row, Value};

#[cfg(feature = "console")]
use sqlmodel_console::{ConsoleAware, SqlModelConsole};

use crate::auth;
use crate::config::MySqlConfig;
use crate::protocol::{
    Command, MAX_PACKET_SIZE, PacketHeader, PacketReader, PacketType, PacketWriter, RowPacket,
    capabilities, charset, parse_result_terminator, query_error,
};
use crate::types::{ColumnDef, FieldType, ResultRows, interpolate_params};

/// Connection state in the MySQL protocol state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    /// Not connected
    Disconnected,
    /// TCP connection established, awaiting handshake
    Connecting,
    /// Performing authentication handshake
    Authenticating,
    /// Ready for queries
    Ready,
    /// Currently executing a query
    InQuery,
    /// In a transaction
    InTransaction,
    /// Connection is in an error state
    Error,
    /// Connection has been closed
    Closed,
}

/// Server capabilities received during handshake.
#[derive(Debug, Clone)]
pub struct ServerCapabilities {
    /// Server capability flags
    pub capabilities: u32,
    /// Protocol version
    pub protocol_version: u8,
    /// Server version string
    pub server_version: String,
    /// Connection ID
    pub connection_id: u32,
    /// Authentication plugin name
    pub auth_plugin: String,
    /// Authentication data (scramble)
    pub auth_data: Vec<u8>,
    /// Default charset
    pub charset: u8,
    /// Server status flags
    pub status_flags: u16,
}

/// MySQL connection.
///
/// Manages a TCP connection to a MySQL server, handling the wire protocol,
/// authentication, and state tracking.
pub struct MySqlConnection {
    /// TCP stream to the server
    stream: TcpStream,
    /// Current connection state
    state: ConnectionState,
    /// Server capabilities from handshake
    server_caps: Option<ServerCapabilities>,
    /// Connection ID
    connection_id: u32,
    /// Server status flags
    status_flags: u16,
    /// Affected rows from last statement
    affected_rows: u64,
    /// Last insert ID
    last_insert_id: u64,
    /// Number of warnings
    warnings: u16,
    /// Connection configuration
    config: MySqlConfig,
    /// Current sequence ID for packet framing
    sequence_id: u8,
    /// Optional console for rich output
    #[cfg(feature = "console")]
    console: Option<Arc<SqlModelConsole>>,
}

/// Keep a connection reusable only after a complete command response.
/// A failed write/read, malformed packet, or unsupported continuation may leave
/// unread packets behind. Closing on drop also protects synchronous unwinding.
struct SyncExchangeGuard<'a> {
    connection: &'a mut MySqlConnection,
    completed: bool,
}

impl<'a> SyncExchangeGuard<'a> {
    #[allow(clippy::result_large_err)]
    fn new(connection: &'a mut MySqlConnection) -> Result<Self, Error> {
        if !matches!(
            connection.state,
            ConnectionState::Ready | ConnectionState::InTransaction
        ) {
            return Err(connection_error("Connection not ready for queries"));
        }
        Ok(Self {
            connection,
            completed: false,
        })
    }

    #[allow(clippy::result_large_err)]
    fn finish<T>(&mut self, result: Result<T, Error>) -> Result<T, Error> {
        let terminal = matches!(
            self.connection.state,
            ConnectionState::Ready | ConnectionState::InTransaction
        ) && self.connection.status_flags
            & crate::protocol::server_status::SERVER_MORE_RESULTS_EXISTS
            == 0;
        match result {
            Ok(value) if terminal => {
                self.completed = true;
                Ok(value)
            }
            Ok(_) => Err(protocol_error(
                "MySQL operation did not consume a terminal response",
            )),
            Err(error) => {
                // A fully parsed server ERR terminates the command. Local
                // errors (including refusal of LOCAL INFILE) do not.
                self.completed =
                    terminal && matches!(&error, Error::Query(error) if error.sqlstate.is_some());
                Err(error)
            }
        }
    }
}

impl Drop for SyncExchangeGuard<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.connection.state = ConnectionState::Closed;
            let _ = self.connection.stream.shutdown(Shutdown::Both);
        }
    }
}

impl std::fmt::Debug for MySqlConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySqlConnection")
            .field("state", &self.state)
            .field("connection_id", &self.connection_id)
            .field("host", &self.config.host)
            .field("port", &self.config.port)
            .field("database", &self.config.database)
            .finish_non_exhaustive()
    }
}

impl MySqlConnection {
    /// Establish a new connection to the MySQL server.
    ///
    /// This performs the complete connection handshake:
    /// 1. TCP connection
    /// 2. Receive server handshake
    /// 3. Send handshake response with authentication
    /// 4. Handle auth result (possibly auth switch)
    #[allow(clippy::result_large_err)]
    pub fn connect(config: MySqlConfig) -> Result<Self, Error> {
        // 1. TCP connection with timeout
        let stream = TcpStream::connect_timeout(
            &config.socket_addr().parse().map_err(|e| {
                Error::Connection(ConnectionError {
                    kind: ConnectionErrorKind::Connect,
                    message: format!("Invalid socket address: {}", e),
                    source: None,
                })
            })?,
            config.connect_timeout,
        )
        .map_err(|e| {
            let kind = if e.kind() == std::io::ErrorKind::ConnectionRefused {
                ConnectionErrorKind::Refused
            } else {
                ConnectionErrorKind::Connect
            };
            Error::Connection(ConnectionError {
                kind,
                message: format!("Failed to connect to {}: {}", config.socket_addr(), e),
                source: Some(Box::new(e)),
            })
        })?;

        // Set TCP options
        stream.set_nodelay(true).ok();
        stream.set_read_timeout(Some(config.connect_timeout)).ok();
        stream.set_write_timeout(Some(config.connect_timeout)).ok();

        let mut conn = Self {
            stream,
            state: ConnectionState::Connecting,
            server_caps: None,
            connection_id: 0,
            status_flags: 0,
            affected_rows: 0,
            last_insert_id: 0,
            warnings: 0,
            config,
            sequence_id: 0,
            #[cfg(feature = "console")]
            console: None,
        };

        // 2. Receive server handshake
        let server_caps = conn.read_handshake()?;
        conn.connection_id = server_caps.connection_id;
        conn.server_caps = Some(server_caps);
        conn.state = ConnectionState::Authenticating;

        // 3. Send handshake response
        conn.send_handshake_response()?;

        // 4. Handle authentication result
        conn.handle_auth_result()?;

        conn.state = ConnectionState::Ready;
        Ok(conn)
    }

    /// Get the current connection state.
    pub fn state(&self) -> ConnectionState {
        self.state
    }

    /// Check if the connection is ready for queries.
    pub fn is_ready(&self) -> bool {
        matches!(self.state, ConnectionState::Ready)
    }

    /// Get the connection ID.
    pub fn connection_id(&self) -> u32 {
        self.connection_id
    }

    /// Get the server version.
    pub fn server_version(&self) -> Option<&str> {
        self.server_caps
            .as_ref()
            .map(|caps| caps.server_version.as_str())
    }

    /// Get the number of affected rows from the last statement.
    pub fn affected_rows(&self) -> u64 {
        self.affected_rows
    }

    /// Get the last insert ID.
    pub fn last_insert_id(&self) -> u64 {
        self.last_insert_id
    }

    /// Get the number of warnings from the last statement.
    pub fn warnings(&self) -> u16 {
        self.warnings
    }

    /// Read the server handshake packet.
    #[allow(clippy::result_large_err)]
    fn read_handshake(&mut self) -> Result<ServerCapabilities, Error> {
        let (payload, _) = self.read_packet()?;
        let mut reader = PacketReader::new(&payload);

        // Protocol version
        let protocol_version = reader
            .read_u8()
            .ok_or_else(|| protocol_error("Missing protocol version"))?;

        if protocol_version != 10 {
            return Err(protocol_error(format!(
                "Unsupported protocol version: {}",
                protocol_version
            )));
        }

        // Server version (null-terminated string)
        let server_version = reader
            .read_null_string()
            .ok_or_else(|| protocol_error("Missing server version"))?;

        // Connection ID
        let connection_id = reader
            .read_u32_le()
            .ok_or_else(|| protocol_error("Missing connection ID"))?;

        // Auth plugin data part 1 (8 bytes)
        let auth_data_1 = reader
            .read_bytes(8)
            .ok_or_else(|| protocol_error("Missing auth data"))?;

        // Filler (1 byte)
        reader.skip(1);

        // Capability flags (lower 2 bytes)
        let caps_lower = reader
            .read_u16_le()
            .ok_or_else(|| protocol_error("Missing capability flags"))?;

        // Character set
        let charset = reader.read_u8().unwrap_or(charset::UTF8MB4_0900_AI_CI);

        // Status flags
        let status_flags = reader.read_u16_le().unwrap_or(0);

        // Capability flags (upper 2 bytes)
        let caps_upper = reader.read_u16_le().unwrap_or(0);
        let capabilities = u32::from(caps_lower) | (u32::from(caps_upper) << 16);

        // Length of auth-plugin-data (if CLIENT_PLUGIN_AUTH)
        let auth_data_len = if capabilities & capabilities::CLIENT_PLUGIN_AUTH != 0 {
            reader.read_u8().unwrap_or(0) as usize
        } else {
            0
        };

        // Reserved (10 bytes)
        reader.skip(10);

        // Auth plugin data part 2 (if CLIENT_SECURE_CONNECTION)
        let mut auth_data = auth_data_1.to_vec();
        if capabilities & capabilities::CLIENT_SECURE_CONNECTION != 0 {
            let len2 = if auth_data_len > 8 {
                auth_data_len - 8
            } else {
                13 // Default length
            };
            if let Some(data2) = reader.read_bytes(len2) {
                // Remove trailing NUL if present
                let data2_clean = if data2.last() == Some(&0) {
                    &data2[..data2.len() - 1]
                } else {
                    data2
                };
                auth_data.extend_from_slice(data2_clean);
            }
        }

        // Auth plugin name (if CLIENT_PLUGIN_AUTH)
        let auth_plugin = if capabilities & capabilities::CLIENT_PLUGIN_AUTH != 0 {
            reader.read_null_string().unwrap_or_default()
        } else {
            auth::plugins::MYSQL_NATIVE_PASSWORD.to_string()
        };

        Ok(ServerCapabilities {
            capabilities,
            protocol_version,
            server_version,
            connection_id,
            auth_plugin,
            auth_data,
            charset,
            status_flags,
        })
    }

    /// Send the handshake response packet.
    #[allow(clippy::result_large_err)]
    fn send_handshake_response(&mut self) -> Result<(), Error> {
        let server_caps = self
            .server_caps
            .as_ref()
            .ok_or_else(|| protocol_error("No server handshake received"))?;

        // Determine client capabilities
        let client_caps = self.config.capability_flags() & server_caps.capabilities;

        // Build authentication response
        let auth_response =
            self.compute_auth_response(&server_caps.auth_plugin, &server_caps.auth_data);

        let mut writer = PacketWriter::new();

        // Client capability flags (4 bytes)
        writer.write_u32_le(client_caps);

        // Max packet size (4 bytes)
        writer.write_u32_le(self.config.max_packet_size);

        // Character set (1 byte)
        writer.write_u8(self.config.charset);

        // Reserved (23 bytes of zeros)
        writer.write_zeros(23);

        // Username (null-terminated)
        writer.write_null_string(&self.config.user);

        // Auth response
        if client_caps & capabilities::CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA != 0 {
            writer.write_lenenc_bytes(&auth_response);
        } else if client_caps & capabilities::CLIENT_SECURE_CONNECTION != 0 {
            // Auth responses are always < 256 bytes (SHA1=20, SHA256=32)
            #[allow(clippy::cast_possible_truncation)]
            writer.write_u8(auth_response.len() as u8);
            writer.write_bytes(&auth_response);
        } else {
            writer.write_bytes(&auth_response);
            writer.write_u8(0); // Null terminator
        }

        // Database (if CLIENT_CONNECT_WITH_DB)
        if client_caps & capabilities::CLIENT_CONNECT_WITH_DB != 0 {
            if let Some(ref db) = self.config.database {
                writer.write_null_string(db);
            } else {
                writer.write_u8(0); // Empty string
            }
        }

        // Auth plugin name (if CLIENT_PLUGIN_AUTH)
        if client_caps & capabilities::CLIENT_PLUGIN_AUTH != 0 {
            writer.write_null_string(&server_caps.auth_plugin);
        }

        // Connection attributes (if CLIENT_CONNECT_ATTRS)
        if client_caps & capabilities::CLIENT_CONNECT_ATTRS != 0
            && !self.config.attributes.is_empty()
        {
            let mut attrs_writer = PacketWriter::new();
            for (key, value) in &self.config.attributes {
                attrs_writer.write_lenenc_string(key);
                attrs_writer.write_lenenc_string(value);
            }
            let attrs_data = attrs_writer.into_bytes();
            writer.write_lenenc_bytes(&attrs_data);
        }

        self.write_packet(writer.as_bytes())?;

        Ok(())
    }

    /// Compute authentication response based on the plugin.
    fn compute_auth_response(&self, plugin: &str, auth_data: &[u8]) -> Vec<u8> {
        let password = self.config.password.as_deref().unwrap_or("");

        match plugin {
            auth::plugins::MYSQL_NATIVE_PASSWORD => {
                auth::mysql_native_password(password, auth_data)
            }
            auth::plugins::CACHING_SHA2_PASSWORD => {
                auth::caching_sha2_password(password, auth_data)
            }
            auth::plugins::MYSQL_CLEAR_PASSWORD => {
                // Password + NUL terminator
                let mut result = password.as_bytes().to_vec();
                result.push(0);
                result
            }
            _ => {
                // Unknown plugin - try mysql_native_password
                auth::mysql_native_password(password, auth_data)
            }
        }
    }

    /// Handle authentication result and possible auth switch.
    #[allow(clippy::result_large_err)]
    fn handle_auth_result(&mut self) -> Result<(), Error> {
        let (payload, _) = self.read_packet()?;

        if payload.is_empty() {
            return Err(protocol_error("Empty authentication response"));
        }

        // AuthSwitchRequest uses 0xFE regardless of packet length. The
        // result-set EOF classifier is not valid during authentication.
        match payload[0] {
            0x00 => {
                let mut reader = PacketReader::new(&payload);
                let ok = reader
                    .parse_ok_packet()
                    .ok_or_else(|| protocol_error("Invalid MySQL OK response"))?;
                self.status_flags = ok.status_flags;
                self.affected_rows = ok.affected_rows;
                self.last_insert_id = ok.last_insert_id;
                self.warnings = ok.warnings;
                Ok(())
            }
            0xff => {
                let mut reader = PacketReader::new(&payload);
                let err = reader
                    .parse_err_packet()
                    .ok_or_else(|| protocol_error("Invalid error packet"))?;
                Err(auth_error(format!(
                    "Authentication failed: {} ({})",
                    err.error_message, err.error_code
                )))
            }
            0xfe => {
                // Auth switch request - need to re-authenticate with different plugin
                self.handle_auth_switch(&payload[1..])
            }
            _ => {
                // Might be additional auth data (e.g., caching_sha2_password fast auth)
                self.handle_additional_auth(&payload)
            }
        }
    }

    /// Handle auth switch request.
    #[allow(clippy::result_large_err)]
    fn handle_auth_switch(&mut self, data: &[u8]) -> Result<(), Error> {
        let mut reader = PacketReader::new(data);

        // Plugin name
        let plugin = reader
            .read_null_string()
            .ok_or_else(|| protocol_error("Missing plugin name in auth switch"))?;

        // Auth data
        let auth_data = reader.read_rest();
        // A binary nonce can itself end in zero; only remove an optional
        // terminator beyond the complete 20-byte nonce.
        let auth_data = if auth_data.len() == 21 && auth_data.last() == Some(&0) {
            &auth_data[..20]
        } else {
            auth_data
        };

        // Compute new auth response
        let response = self.compute_auth_response(&plugin, auth_data);
        if let Some(server_caps) = self.server_caps.as_mut() {
            server_caps.auth_plugin = plugin;
            server_caps.auth_data = auth_data.to_vec();
        }

        // Send auth response
        self.write_packet(&response)?;

        // Read result
        self.handle_auth_result()
    }

    /// Handle additional auth data (e.g., caching_sha2_password responses).
    ///
    /// `data` is the whole packet payload; the server frames the status as an
    /// AuthMoreData packet (`[0x01, 0x03]` / `[0x01, 0x04]`), so the marker is
    /// stripped before the status byte is interpreted.
    #[allow(clippy::result_large_err)]
    fn handle_additional_auth(&mut self, data: &[u8]) -> Result<(), Error> {
        let data = auth::strip_auth_more_data_marker(data);
        if data.is_empty() {
            return Err(protocol_error("Empty additional auth data"));
        }

        match data[0] {
            auth::caching_sha2::FAST_AUTH_SUCCESS => {
                // Fast auth is not the final acknowledgement. Validate the
                // following packet and preserve a server authentication error.
                self.handle_auth_result()
            }
            auth::caching_sha2::PERFORM_FULL_AUTH => {
                // Full auth needed - in the sync driver we don't support TLS, so we must use RSA.
                let Some(server_caps) = self.server_caps.as_ref() else {
                    return Err(protocol_error("Missing server capabilities during auth"));
                };

                let password = self.config.password.clone().unwrap_or_default();
                let seed = server_caps.auth_data.clone();
                let server_version = server_caps.server_version.clone();

                // Request server public key
                self.write_packet(&[auth::caching_sha2::REQUEST_PUBLIC_KEY])?;
                let (payload, _) = self.read_packet()?;
                if payload.is_empty() {
                    return Err(protocol_error("Empty public key response"));
                }

                // The PEM arrives wrapped in an AuthMoreData packet (0x01 prefix).
                let public_key = auth::strip_auth_more_data_marker(&payload);

                let use_oaep = mysql_server_uses_oaep(&server_version);
                let encrypted = auth::sha256_password_rsa(&password, &seed, public_key, use_oaep)
                    .map_err(auth_error)?;

                self.write_packet(&encrypted)?;
                self.handle_auth_result()
            }
            _ => Err(protocol_error(format!(
                "Unknown auth response: {:02X}",
                data[0]
            ))),
        }
    }

    /// Execute a text protocol query with parameters (synchronous).
    ///
    /// Returns a vector of rows for SELECT queries, or empty for other statements.
    /// Parameters are interpolated into the SQL string with proper escaping.
    #[allow(clippy::result_large_err)]
    pub fn query_sync(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Row>, Error> {
        self.query_rows_sync(sql, params, ResultRows::All)
    }

    fn query_rows_sync(
        &mut self,
        sql: &str,
        params: &[Value],
        result_rows: ResultRows,
    ) -> Result<Vec<Row>, Error> {
        let mut exchange = SyncExchangeGuard::new(self)?;
        let result = exchange.connection.query_exchange(sql, params, result_rows);
        exchange.finish(result)
    }

    #[allow(clippy::result_large_err)]
    fn query_exchange(
        &mut self,
        sql: &str,
        params: &[Value],
        result_rows: ResultRows,
    ) -> Result<Vec<Row>, Error> {
        #[cfg(feature = "console")]
        let start = std::time::Instant::now();

        let sql = interpolate_params(sql, params);
        self.state = ConnectionState::InQuery;
        self.sequence_id = 0;

        // Send COM_QUERY
        let mut writer = PacketWriter::new();
        writer.write_u8(Command::Query as u8);
        writer.write_bytes(sql.as_bytes());
        self.write_packet(writer.as_bytes())?;

        // Read response
        let (payload, _) = self.read_packet()?;

        if payload.is_empty() {
            self.state = ConnectionState::Ready;
            return Err(protocol_error("Empty query response"));
        }

        match PacketType::from_first_byte(payload[0], payload.len() as u32) {
            PacketType::Ok => {
                // Non-result statement (INSERT, UPDATE, DELETE, etc.)
                self.apply_ok_packet(&payload)?;

                #[cfg(feature = "console")]
                {
                    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
                    self.emit_execute_timing(&sql, elapsed_ms, self.affected_rows);
                    self.emit_warnings(self.warnings);
                }

                Ok(vec![])
            }
            PacketType::Error => {
                self.state = ConnectionState::Ready;
                let mut reader = PacketReader::new(&payload);
                let err = reader
                    .parse_err_packet()
                    .ok_or_else(|| protocol_error("Invalid error packet"))?;
                Err(query_error(&err))
            }
            PacketType::LocalInfile => {
                self.state = ConnectionState::Ready;
                Err(query_error_msg("LOCAL INFILE not supported"))
            }
            _ => {
                // Result set - first byte is column count
                #[cfg(feature = "console")]
                {
                    self.read_result_set_with_timing(&sql, &payload, start, result_rows)
                }
                #[cfg(not(feature = "console"))]
                {
                    self.read_result_set(&payload, result_rows)
                }
            }
        }
    }

    #[allow(clippy::result_large_err)]
    fn apply_ok_packet(&mut self, payload: &[u8]) -> Result<(), Error> {
        let mut reader = PacketReader::new(payload);
        let ok = reader
            .parse_ok_packet()
            .ok_or_else(|| protocol_error("Invalid MySQL OK response"))?;
        self.affected_rows = ok.affected_rows;
        self.last_insert_id = ok.last_insert_id;
        self.status_flags = ok.status_flags;
        self.warnings = ok.warnings;
        self.state =
            if self.status_flags & crate::protocol::server_status::SERVER_STATUS_IN_TRANS != 0 {
                ConnectionState::InTransaction
            } else {
                ConnectionState::Ready
            };
        Ok(())
    }

    /// Read a result set (column definitions and rows).
    #[allow(dead_code)] // Used when console feature is disabled
    #[allow(clippy::result_large_err)]
    fn read_result_set(
        &mut self,
        first_packet: &[u8],
        result_rows: ResultRows,
    ) -> Result<Vec<Row>, Error> {
        let mut reader = PacketReader::new(first_packet);
        let column_count = reader
            .read_lenenc_int()
            .ok_or_else(|| protocol_error("Invalid column count"))?
            as usize;

        // Read column definitions
        let mut columns = Vec::with_capacity(column_count);
        for _ in 0..column_count {
            let (payload, _) = self.read_packet()?;
            columns.push(self.parse_column_def(&payload)?);
        }

        // Check for EOF packet (if not CLIENT_DEPRECATE_EOF)
        let server_caps = self.server_caps.as_ref().map_or(0, |c| c.capabilities);
        if server_caps & capabilities::CLIENT_DEPRECATE_EOF == 0 {
            let (payload, _) = self.read_packet()?;
            if payload.len() != 5 || parse_result_terminator(&payload).is_none() {
                return Err(protocol_error("Invalid MySQL column-definition EOF"));
            }
        }

        // Read rows until EOF or OK
        let mut rows = Vec::new();
        loop {
            let (payload, _) = self.read_packet()?;

            if payload.is_empty() {
                return Err(protocol_error("Empty MySQL result-set response"));
            }

            match RowPacket::classify(&payload) {
                RowPacket::Terminator => {
                    let (status_flags, warnings) = parse_result_terminator(&payload)
                        .ok_or_else(|| protocol_error("Invalid MySQL result-set terminator"))?;
                    self.status_flags = status_flags;
                    self.warnings = warnings;
                    break;
                }
                RowPacket::Error => {
                    let mut reader = PacketReader::new(&payload);
                    let err = reader
                        .parse_err_packet()
                        .ok_or_else(|| protocol_error("Invalid error packet"))?;
                    self.state = ConnectionState::Ready;
                    return Err(query_error(&err));
                }
                RowPacket::Row => {
                    result_rows.read_text(&mut rows, &payload, &columns).map_err(protocol_error)?;
                }
            }
        }

        self.state =
            if self.status_flags & crate::protocol::server_status::SERVER_STATUS_IN_TRANS != 0 {
                ConnectionState::InTransaction
            } else {
                ConnectionState::Ready
            };

        Ok(rows)
    }

    /// Read a result set with timing and console output (console feature only).
    #[cfg(feature = "console")]
    #[allow(clippy::result_large_err)]
    fn read_result_set_with_timing(
        &mut self,
        sql: &str,
        first_packet: &[u8],
        start: std::time::Instant,
        result_rows: ResultRows,
    ) -> Result<Vec<Row>, Error> {
        let mut reader = PacketReader::new(first_packet);
        let column_count = reader
            .read_lenenc_int()
            .ok_or_else(|| protocol_error("Invalid column count"))?
            as usize;

        // Read column definitions
        let mut columns = Vec::with_capacity(column_count);
        let mut col_names = Vec::with_capacity(column_count);
        for _ in 0..column_count {
            let (payload, _) = self.read_packet()?;
            let col = self.parse_column_def(&payload)?;
            col_names.push(col.name.clone());
            columns.push(col);
        }

        // Check for EOF packet (if not CLIENT_DEPRECATE_EOF)
        let server_caps = self.server_caps.as_ref().map_or(0, |c| c.capabilities);
        if server_caps & capabilities::CLIENT_DEPRECATE_EOF == 0 {
            let (payload, _) = self.read_packet()?;
            if payload.len() != 5 || parse_result_terminator(&payload).is_none() {
                return Err(protocol_error("Invalid MySQL column-definition EOF"));
            }
        }

        // Read rows until EOF or OK
        let mut rows = Vec::new();
        loop {
            let (payload, _) = self.read_packet()?;

            if payload.is_empty() {
                return Err(protocol_error("Empty MySQL result-set response"));
            }

            match RowPacket::classify(&payload) {
                RowPacket::Terminator => {
                    let (status_flags, warnings) = parse_result_terminator(&payload)
                        .ok_or_else(|| protocol_error("Invalid MySQL result-set terminator"))?;
                    self.status_flags = status_flags;
                    self.warnings = warnings;
                    break;
                }
                RowPacket::Error => {
                    let mut reader = PacketReader::new(&payload);
                    let err = reader
                        .parse_err_packet()
                        .ok_or_else(|| protocol_error("Invalid error packet"))?;
                    self.state = ConnectionState::Ready;
                    return Err(query_error(&err));
                }
                RowPacket::Row => {
                    result_rows.read_text(&mut rows, &payload, &columns).map_err(protocol_error)?;
                }
            }
        }

        self.state =
            if self.status_flags & crate::protocol::server_status::SERVER_STATUS_IN_TRANS != 0 {
                ConnectionState::InTransaction
            } else {
                ConnectionState::Ready
            };

        // Emit console output
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        let sql_upper = sql.trim().to_uppercase();
        if sql_upper.starts_with("SHOW") {
            self.emit_show_results(sql, &col_names, &rows, elapsed_ms);
        } else {
            self.emit_query_timing(sql, elapsed_ms, rows.len());
        }
        self.emit_warnings(self.warnings);

        Ok(rows)
    }

    /// Parse a column definition packet.
    #[allow(clippy::result_large_err)]
    fn parse_column_def(&self, data: &[u8]) -> Result<ColumnDef, Error> {
        let mut reader = PacketReader::new(data);

        let catalog = reader
            .read_lenenc_string()
            .ok_or_else(|| protocol_error("Missing catalog"))?;
        let schema = reader
            .read_lenenc_string()
            .ok_or_else(|| protocol_error("Missing schema"))?;
        let table = reader
            .read_lenenc_string()
            .ok_or_else(|| protocol_error("Missing table"))?;
        let org_table = reader
            .read_lenenc_string()
            .ok_or_else(|| protocol_error("Missing org_table"))?;
        let name = reader
            .read_lenenc_string()
            .ok_or_else(|| protocol_error("Missing name"))?;
        let org_name = reader
            .read_lenenc_string()
            .ok_or_else(|| protocol_error("Missing org_name"))?;

        // Length of fixed fields
        let _fixed_len = reader.read_lenenc_int();

        let charset = reader
            .read_u16_le()
            .ok_or_else(|| protocol_error("Missing charset"))?;
        let column_length = reader
            .read_u32_le()
            .ok_or_else(|| protocol_error("Missing column_length"))?;
        let column_type = FieldType::from_u8(
            reader
                .read_u8()
                .ok_or_else(|| protocol_error("Missing column_type"))?,
        );
        let flags = reader
            .read_u16_le()
            .ok_or_else(|| protocol_error("Missing flags"))?;
        let decimals = reader
            .read_u8()
            .ok_or_else(|| protocol_error("Missing decimals"))?;

        Ok(ColumnDef {
            catalog,
            schema,
            table,
            org_table,
            name,
            org_name,
            charset,
            column_length,
            column_type,
            flags,
            decimals,
        })
    }

    /// Execute a query and return the first row, if any (synchronous).
    #[allow(clippy::result_large_err)]
    pub fn query_one_sync(&mut self, sql: &str, params: &[Value]) -> Result<Option<Row>, Error> {
        self.query_rows_sync(sql, params, ResultRows::First)
            .map(|mut rows| rows.pop())
    }

    /// Execute a statement that doesn't return rows (synchronous).
    #[allow(clippy::result_large_err)]
    pub fn execute_sync(&mut self, sql: &str, params: &[Value]) -> Result<u64, Error> {
        self.query_sync(sql, params)?;
        Ok(self.affected_rows)
    }

    /// Execute an INSERT and return the last inserted ID (synchronous).
    #[allow(clippy::result_large_err)]
    pub fn insert_sync(&mut self, sql: &str, params: &[Value]) -> Result<i64, Error> {
        self.query_sync(sql, params)?;
        Ok(self.last_insert_id as i64)
    }

    /// Ping the server to check connection.
    #[allow(clippy::result_large_err)]
    pub fn ping(&mut self) -> Result<(), Error> {
        let mut exchange = SyncExchangeGuard::new(self)?;
        let result = exchange.connection.ping_exchange();
        exchange.finish(result)
    }

    #[allow(clippy::result_large_err)]
    fn ping_exchange(&mut self) -> Result<(), Error> {
        self.state = ConnectionState::InQuery;
        self.sequence_id = 0;

        let mut writer = PacketWriter::new();
        writer.write_u8(Command::Ping as u8);
        self.write_packet(writer.as_bytes())?;

        let (payload, _) = self.read_packet()?;

        match payload.first() {
            Some(0x00) => self.apply_ok_packet(&payload),
            Some(0xff) => {
                let mut reader = PacketReader::new(&payload);
                let err = reader
                    .parse_err_packet()
                    .ok_or_else(|| protocol_error("Invalid error packet"))?;
                self.state = ConnectionState::Ready;
                Err(query_error(&err))
            }
            _ => Err(protocol_error("Invalid MySQL PING response")),
        }
    }

    /// Close the connection gracefully.
    #[allow(clippy::result_large_err)]
    pub fn close(mut self) -> Result<(), Error> {
        if self.state == ConnectionState::Closed {
            return Ok(());
        }

        self.sequence_id = 0;

        let mut writer = PacketWriter::new();
        writer.write_u8(Command::Quit as u8);

        // Best effort - ignore errors on close
        let _ = self.write_packet(writer.as_bytes());

        self.state = ConnectionState::Closed;
        Ok(())
    }

    /// Read a complete packet from the stream.
    #[allow(clippy::result_large_err)]
    fn read_packet(&mut self) -> Result<(Vec<u8>, u8), Error> {
        // Read header (4 bytes)
        let mut header_buf = [0u8; 4];
        self.stream.read_exact(&mut header_buf).map_err(|e| {
            Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Disconnected,
                message: format!("Failed to read packet header: {}", e),
                source: Some(Box::new(e)),
            })
        })?;

        let header = PacketHeader::from_bytes(&header_buf);
        let payload_len = header.payload_length as usize;
        self.sequence_id = header.sequence_id.wrapping_add(1);

        // Read payload
        let mut payload = vec![0u8; payload_len];
        if payload_len > 0 {
            self.stream.read_exact(&mut payload).map_err(|e| {
                Error::Connection(ConnectionError {
                    kind: ConnectionErrorKind::Disconnected,
                    message: format!("Failed to read packet payload: {}", e),
                    source: Some(Box::new(e)),
                })
            })?;
        }

        // Handle multi-packet payloads
        if payload_len == MAX_PACKET_SIZE {
            loop {
                let mut header_buf = [0u8; 4];
                self.stream.read_exact(&mut header_buf).map_err(|e| {
                    Error::Connection(ConnectionError {
                        kind: ConnectionErrorKind::Disconnected,
                        message: format!("Failed to read continuation header: {}", e),
                        source: Some(Box::new(e)),
                    })
                })?;

                let cont_header = PacketHeader::from_bytes(&header_buf);
                let cont_len = cont_header.payload_length as usize;
                self.sequence_id = cont_header.sequence_id.wrapping_add(1);

                if cont_len > 0 {
                    let mut cont_payload = vec![0u8; cont_len];
                    self.stream.read_exact(&mut cont_payload).map_err(|e| {
                        Error::Connection(ConnectionError {
                            kind: ConnectionErrorKind::Disconnected,
                            message: format!("Failed to read continuation payload: {}", e),
                            source: Some(Box::new(e)),
                        })
                    })?;
                    payload.extend_from_slice(&cont_payload);
                }

                if cont_len < MAX_PACKET_SIZE {
                    break;
                }
            }
        }

        Ok((payload, header.sequence_id))
    }

    /// Write a packet to the stream.
    #[allow(clippy::result_large_err)]
    fn write_packet(&mut self, payload: &[u8]) -> Result<(), Error> {
        let writer = PacketWriter::new();
        let packet = writer.build_packet_from_payload(payload, self.sequence_id);
        self.sequence_id = self.sequence_id.wrapping_add(1);

        self.stream.write_all(&packet).map_err(|e| {
            Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Disconnected,
                message: format!("Failed to write packet: {}", e),
                source: Some(Box::new(e)),
            })
        })?;

        self.stream.flush().map_err(|e| {
            Error::Connection(ConnectionError {
                kind: ConnectionErrorKind::Disconnected,
                message: format!("Failed to flush stream: {}", e),
                source: Some(Box::new(e)),
            })
        })?;

        Ok(())
    }
}

// Console integration (feature-gated)
#[cfg(feature = "console")]
impl ConsoleAware for MySqlConnection {
    fn set_console(&mut self, console: Option<Arc<SqlModelConsole>>) {
        self.console = console;
    }

    fn console(&self) -> Option<&Arc<SqlModelConsole>> {
        self.console.as_ref()
    }
}

#[cfg(feature = "console")]
impl MySqlConnection {
    /// Emit connection progress to console.
    /// Note: Currently unused because console is attached after connection.
    /// Retained for future use when connection progress needs to be emitted.
    #[allow(dead_code)]
    fn emit_connection_progress(&self, stage: &str, status: &str, is_final: bool) {
        if let Some(console) = &self.console {
            let mode = console.mode();
            match mode {
                sqlmodel_console::OutputMode::Plain => {
                    if is_final {
                        console.status(&format!("[MySQL] {}: {}", stage, status));
                    }
                }
                sqlmodel_console::OutputMode::Rich => {
                    let status_icon = if status.starts_with("OK") || status.starts_with("Connected")
                    {
                        "✓"
                    } else if status.starts_with("Error") || status.starts_with("Failed") {
                        "✗"
                    } else {
                        "…"
                    };
                    console.status(&format!("  {} {}: {}", status_icon, stage, status));
                }
                sqlmodel_console::OutputMode::Json => {
                    // JSON mode - no progress output
                }
            }
        }
    }

    /// Emit query timing to console.
    fn emit_query_timing(&self, sql: &str, elapsed_ms: f64, row_count: usize) {
        if let Some(console) = &self.console {
            let mode = console.mode();
            let sql_preview: String = sql.chars().take(60).collect();
            let sql_display = if sql.len() > 60 {
                format!("{}...", sql_preview)
            } else {
                sql_preview
            };

            match mode {
                sqlmodel_console::OutputMode::Plain => {
                    console.status(&format!(
                        "[MySQL] Query: {:.2}ms, {} rows | {}",
                        elapsed_ms, row_count, sql_display
                    ));
                }
                sqlmodel_console::OutputMode::Rich => {
                    let time_color = if elapsed_ms < 10.0 {
                        "\x1b[32m" // green
                    } else if elapsed_ms < 100.0 {
                        "\x1b[33m" // yellow
                    } else {
                        "\x1b[31m" // red
                    };
                    console.status(&format!(
                        "  ⏱ {}{:.2}ms\x1b[0m ({} rows) {}",
                        time_color, elapsed_ms, row_count, sql_display
                    ));
                }
                sqlmodel_console::OutputMode::Json => {
                    // JSON mode - no timing output
                }
            }
        }
    }

    /// Emit execute timing to console (for non-SELECT queries).
    fn emit_execute_timing(&self, sql: &str, elapsed_ms: f64, affected_rows: u64) {
        if let Some(console) = &self.console {
            let mode = console.mode();
            let sql_preview: String = sql.chars().take(60).collect();
            let sql_display = if sql.len() > 60 {
                format!("{}...", sql_preview)
            } else {
                sql_preview
            };

            match mode {
                sqlmodel_console::OutputMode::Plain => {
                    console.status(&format!(
                        "[MySQL] Execute: {:.2}ms, {} affected | {}",
                        elapsed_ms, affected_rows, sql_display
                    ));
                }
                sqlmodel_console::OutputMode::Rich => {
                    let time_color = if elapsed_ms < 10.0 {
                        "\x1b[32m"
                    } else if elapsed_ms < 100.0 {
                        "\x1b[33m"
                    } else {
                        "\x1b[31m"
                    };
                    console.status(&format!(
                        "  ⏱ {}{:.2}ms\x1b[0m ({} affected) {}",
                        time_color, elapsed_ms, affected_rows, sql_display
                    ));
                }
                sqlmodel_console::OutputMode::Json => {}
            }
        }
    }

    /// Emit query warnings to console.
    fn emit_warnings(&self, warning_count: u16) {
        if warning_count == 0 {
            return;
        }
        if let Some(console) = &self.console {
            let mode = console.mode();
            match mode {
                sqlmodel_console::OutputMode::Plain => {
                    console.warning(&format!("[MySQL] {} warning(s)", warning_count));
                }
                sqlmodel_console::OutputMode::Rich => {
                    console.warning(&format!("{} warning(s)", warning_count));
                }
                sqlmodel_console::OutputMode::Json => {}
            }
        }
    }

    /// Format SHOW command results as a table.
    fn emit_show_results(&self, sql: &str, col_names: &[String], rows: &[Row], elapsed_ms: f64) {
        if let Some(console) = &self.console {
            let mode = console.mode();
            let sql_upper = sql.trim().to_uppercase();

            // Only format SHOW commands specially
            if !sql_upper.starts_with("SHOW") {
                self.emit_query_timing(sql, elapsed_ms, rows.len());
                return;
            }

            match mode {
                sqlmodel_console::OutputMode::Plain | sqlmodel_console::OutputMode::Rich => {
                    // Calculate column widths
                    let mut widths: Vec<usize> = col_names.iter().map(|n| n.len()).collect();
                    for row in rows {
                        for (i, val) in row.values().enumerate() {
                            if i < widths.len() {
                                let val_str = format_value(val);
                                widths[i] = widths[i].max(val_str.len());
                            }
                        }
                    }

                    // Build header
                    let header: String = col_names
                        .iter()
                        .zip(&widths)
                        .map(|(name, width)| format!("{:width$}", name, width = width))
                        .collect::<Vec<_>>()
                        .join(" | ");

                    let separator: String = widths
                        .iter()
                        .map(|w| "-".repeat(*w))
                        .collect::<Vec<_>>()
                        .join("-+-");

                    console.status(&header);
                    console.status(&separator);

                    for row in rows {
                        let row_str: String = row
                            .values()
                            .zip(&widths)
                            .map(|(val, width)| {
                                format!("{:width$}", format_value(val), width = width)
                            })
                            .collect::<Vec<_>>()
                            .join(" | ");
                        console.status(&row_str);
                    }

                    console.status(&format!("({} rows, {:.2}ms)\n", rows.len(), elapsed_ms));
                }
                sqlmodel_console::OutputMode::Json => {}
            }
        }
    }
}

/// Format a Value for display.
#[cfg(feature = "console")]
fn format_value(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        Value::TinyInt(i) => i.to_string(),
        Value::SmallInt(i) => i.to_string(),
        Value::Int(i) => i.to_string(),
        Value::BigInt(i) => i.to_string(),
        Value::Float(f) => format!("{:.6}", f),
        Value::Double(f) => format!("{:.6}", f),
        Value::Decimal(d) => d.clone(),
        Value::Text(s) => s.clone(),
        Value::Bytes(b) => format!("<{} bytes>", b.len()),
        Value::Date(d) => format!("date:{}", d),
        Value::Time(t) => format!("time:{}", t),
        Value::Timestamp(ts) => format!("ts:{}", ts),
        Value::TimestampTz(ts) => format!("tstz:{}", ts),
        Value::Uuid(u) => {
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
        Value::Json(j) => j.to_string(),
        Value::Array(arr) => format!("[{} items]", arr.len()),
        Value::Default => "DEFAULT".to_string(),
    }
}

// Helper functions for creating errors

fn protocol_error(msg: impl Into<String>) -> Error {
    Error::Protocol(ProtocolError {
        message: msg.into(),
        raw_data: None,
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

fn connection_error(msg: impl Into<String>) -> Error {
    Error::Connection(ConnectionError {
        kind: ConnectionErrorKind::Connect,
        message: msg.into(),
        source: None,
    })
}

fn mysql_server_uses_oaep(server_version: &str) -> bool {
    // MySQL 8.0.5+ uses OAEP for caching_sha2_password RSA encryption.
    // Parse leading "major.minor.patch" prefix; if parsing fails, default to OAEP
    // (modern servers).
    let prefix: String = server_version
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    let mut it = prefix.split('.').filter(|s| !s.is_empty());
    let major: u64 = match it.next().and_then(|s| s.parse().ok()) {
        Some(v) => v,
        None => return true,
    };
    let minor: u64 = it.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    let patch: u64 = it.next().and_then(|s| s.parse().ok()).unwrap_or(0);

    (major, minor, patch) >= (8, 0, 5)
}

fn query_error_msg(msg: impl Into<String>) -> Error {
    Error::Query(QueryError {
        kind: QueryErrorKind::Syntax,
        message: msg.into(),
        sqlstate: None,
        sql: None,
        detail: None,
        hint: None,
        position: None,
        source: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread::{self, JoinHandle};
    use std::time::Duration;

    const IDLE_STATUS: u16 = crate::protocol::server_status::SERVER_STATUS_AUTOCOMMIT;

    enum ScriptReply {
        Packets(Vec<Vec<u8>>),
        /// Deliver an incomplete frame, then close only the server's write half.
        Truncated(Vec<u8>),
    }

    struct ScriptServer {
        worker: JoinHandle<()>,
    }

    impl ScriptServer {
        fn start(steps: Vec<(&'static str, ScriptReply)>) -> (Self, MySqlConnection) {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind sync MySQL peer");
            let address = listener.local_addr().expect("peer address");
            let worker = thread::spawn(move || {
                let (mut stream, _) = listener.accept().expect("accept sync MySQL client");
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .expect("set peer read timeout");
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .expect("set peer write timeout");
                for (expected, reply) in steps {
                    let mut header = [0; 4];
                    stream.read_exact(&mut header).expect("read command header");
                    assert_eq!(header[3], 0, "each command starts a new sequence");
                    let length = usize::from(header[0])
                        | (usize::from(header[1]) << 8)
                        | (usize::from(header[2]) << 16);
                    assert!(length < 1024, "bounded test command");
                    let mut payload = vec![0; length];
                    stream.read_exact(&mut payload).expect("read command body");
                    let command = match payload.first().copied() {
                        Some(opcode) if opcode == Command::Query as u8 => {
                            String::from_utf8(payload[1..].to_vec()).expect("query SQL")
                        }
                        Some(opcode) if opcode == Command::Ping as u8 => "PING".into(),
                        other => panic!("unexpected command {other:?}"),
                    };
                    assert_eq!(command, expected);
                    match reply {
                        ScriptReply::Packets(packets) => {
                            // Queue the complete response together, including
                            // any unread terminator following an invalid row.
                            let mut response = Vec::new();
                            for (index, payload) in packets.iter().enumerate() {
                                let length = u8::try_from(payload.len()).expect("small reply");
                                let sequence = u8::try_from(index + 1).expect("short response");
                                response.extend_from_slice(&[length, 0, 0, sequence]);
                                response.extend_from_slice(payload);
                            }
                            stream.write_all(&response).expect("write response");
                        }
                        ScriptReply::Truncated(prefix) => {
                            stream.write_all(&prefix).expect("write partial response");
                            stream
                                .shutdown(Shutdown::Write)
                                .expect("finish partial response");
                        }
                    }
                }
                let mut extra = [0; 1];
                match stream.read(&mut extra) {
                    Ok(0) => {}
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::UnexpectedEof
                        ) => {}
                    other => panic!("expected socket closure without another command: {other:?}"),
                }
            });
            let stream = TcpStream::connect(address).expect("connect sync MySQL peer");
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("set client read timeout");
            stream
                .set_write_timeout(Some(Duration::from_secs(5)))
                .expect("set client write timeout");
            let connection = MySqlConnection {
                stream,
                state: ConnectionState::Ready,
                server_caps: None,
                connection_id: 1,
                status_flags: IDLE_STATUS,
                affected_rows: 0,
                last_insert_id: 0,
                warnings: 0,
                config: MySqlConfig::default(),
                sequence_id: 0,
                #[cfg(feature = "console")]
                console: None,
            };
            (Self { worker }, connection)
        }

        fn finish(self) {
            self.worker.join().expect("sync MySQL peer assertions");
        }
    }

    fn ok_payload(status: u16) -> Vec<u8> {
        let [low, high] = status.to_le_bytes();
        vec![0, 1, 0, low, high, 0, 0]
    }

    fn eof_payload(status: u16) -> Vec<u8> {
        let [low, high] = status.to_le_bytes();
        vec![0xfe, 0, 0, low, high]
    }

    fn error_payload() -> Vec<u8> {
        let mut payload = vec![0xff, 0x28, 0x04, b'#'];
        payload.extend_from_slice(b"42000scripted statement error");
        payload
    }

    fn column_payload() -> Vec<u8> {
        vec![
            3, b'd', b'e', b'f', 0, 0, 0, 1, b'v', 1, b'v', 12, 63, 0, 4, 0, 0, 0, 3, 0, 0, 0, 0, 0,
        ]
    }

    fn assert_quarantined(connection: &mut MySqlConnection) {
        assert_eq!(connection.state(), ConnectionState::Closed);
        assert!(matches!(
            connection.query_sync("AFTER CLOSE", &[]),
            Err(Error::Connection(_))
        ));
        assert!(matches!(connection.ping(), Err(Error::Connection(_))));
    }

    #[test]
    fn sync_first_row_reads_through_late_server_errors_and_invalid_frames() {
        let packets = |tail: Vec<Vec<u8>>| {
            let mut packets = vec![vec![1], column_payload(), eof_payload(IDLE_STATUS), vec![1, b'1']];
            packets.extend(tail);
            ScriptReply::Packets(packets)
        };
        let (server, mut conn) = ScriptServer::start(vec![
            ("SELECT values", packets(vec![vec![1, b'2'], eof_payload(IDLE_STATUS)])),
            ("SELECT failed", packets(vec![error_payload()])),
            ("SELECT broken", packets(vec![vec![2, b'3']])),
        ]);
        let row = conn.query_one_sync("SELECT values", &[]).unwrap().unwrap();
        assert_eq!(row.get_as::<i32>(0).unwrap(), 1);
        assert!(matches!(conn.query_one_sync("SELECT failed", &[]), Err(Error::Query(_))));
        assert!(matches!(conn.query_one_sync("SELECT broken", &[]), Err(Error::Protocol(_))));
        assert_quarantined(&mut conn);
        server.finish();
    }

    #[test]
    fn malformed_sync_text_rows_close_the_socket_before_reuse() {
        for row in [
            vec![3, b'7'],
            vec![0xfc, 1],
            vec![1, b'7', 0],
            vec![],
            vec![0xff, 0x28, 0x04],
            vec![0xff, 0x28, 0x04, b'#', b'4', b'2', b'0', b'0'],
        ] {
            let (server, mut connection) = ScriptServer::start(vec![(
                "SELECT broken",
                ScriptReply::Packets(vec![
                    vec![1],
                    column_payload(),
                    eof_payload(IDLE_STATUS),
                    row,
                    eof_payload(IDLE_STATUS),
                ]),
            )]);
            assert!(matches!(
                connection.query_sync("SELECT broken", &[]),
                Err(Error::Protocol(_))
            ));
            assert_quarantined(&mut connection);
            // Keep the connection alive: the exchange, not TcpStream::drop,
            // must have closed the peer and refused both subsequent commands.
            server.finish();
        }
    }

    #[test]
    fn malformed_or_nonterminal_sync_replies_are_never_acknowledged() {
        for ping in [false, true] {
            for payload in [
                vec![],
                vec![0],
                vec![0xff],
                vec![0xff, 0x28, 0x04],
                vec![0xff, 0x28, 0x04, b'x', b'4', b'2', b'0', b'0', b'0'],
                vec![0xfb, b'f'],
                ok_payload(
                    IDLE_STATUS | crate::protocol::server_status::SERVER_MORE_RESULTS_EXISTS,
                ),
            ] {
                let command = if ping { "PING" } else { "UPDATE broken" };
                let (server, mut connection) = ScriptServer::start(vec![(
                    command,
                    ScriptReply::Packets(vec![payload, ok_payload(IDLE_STATUS)]),
                )]);
                let result = if ping {
                    connection.ping()
                } else {
                    connection.execute_sync(command, &[]).map(|_| ())
                };
                assert!(
                    result.is_err(),
                    "malformed response acknowledged: {result:?}"
                );
                assert_quarantined(&mut connection);
                server.finish();
            }
        }
    }

    #[test]
    fn malformed_sync_metadata_and_row_terminators_close_the_socket() {
        let eof = eof_payload(IDLE_STATUS);
        for (metadata_end, rows_end) in [
            (vec![0xfe], eof.clone()),
            (vec![1, b'7'], eof.clone()),
            (eof.clone(), vec![0xfe]),
            (eof.clone(), vec![]),
            (
                eof,
                eof_payload(
                    IDLE_STATUS | crate::protocol::server_status::SERVER_MORE_RESULTS_EXISTS,
                ),
            ),
        ] {
            let (server, mut connection) = ScriptServer::start(vec![(
                "SELECT broken",
                ScriptReply::Packets(vec![vec![1], column_payload(), metadata_end, rows_end]),
            )]);
            assert!(matches!(
                connection.query_sync("SELECT broken", &[]),
                Err(Error::Protocol(_))
            ));
            assert_quarantined(&mut connection);
            server.finish();
        }
    }

    #[test]
    fn truncated_sync_response_frames_close_the_socket() {
        for ping in [false, true] {
            for prefix in [vec![7, 0], vec![7, 0, 0, 1, 0, 1]] {
                let command = if ping { "PING" } else { "SELECT broken" };
                let (server, mut connection) =
                    ScriptServer::start(vec![(command, ScriptReply::Truncated(prefix))]);
                let result = if ping {
                    connection.ping()
                } else {
                    connection.query_sync(command, &[]).map(|_| ())
                };
                assert!(matches!(result, Err(Error::Connection(_))));
                assert_quarantined(&mut connection);
                server.finish();
            }
        }
    }

    #[test]
    fn complete_sync_server_errors_leave_the_connection_reusable() {
        for rows_started in [false, true] {
            let replies = if rows_started {
                vec![
                    vec![1],
                    column_payload(),
                    eof_payload(IDLE_STATUS),
                    vec![1, b'7'],
                    error_payload(),
                ]
            } else {
                vec![error_payload()]
            };
            let (server, mut connection) = ScriptServer::start(vec![
                ("SELECT fails", ScriptReply::Packets(replies)),
                ("PING", ScriptReply::Packets(vec![ok_payload(IDLE_STATUS)])),
                (
                    "UPDATE works",
                    ScriptReply::Packets(vec![ok_payload(IDLE_STATUS)]),
                ),
            ]);
            let error = connection
                .query_sync("SELECT fails", &[])
                .expect_err("server error");
            let Error::Query(error) = error else {
                panic!("expected server query error")
            };
            assert_eq!(error.sqlstate.as_deref(), Some("42000"));
            assert!(connection.is_ready());
            connection
                .ping()
                .expect("reuse after complete server error");
            assert_eq!(connection.execute_sync("UPDATE works", &[]).unwrap(), 1);
            drop(connection);
            server.finish();
        }
    }

    #[test]
    fn complete_sync_null_and_empty_rows_preserve_values_and_reuse() {
        let mut text_column = column_payload();
        text_column[8] = b'w';
        text_column[10] = b'w';
        text_column[12] = 255;
        text_column[18] = FieldType::VarString as u8;
        let (server, mut connection) = ScriptServer::start(vec![
            (
                "SELECT complete",
                ScriptReply::Packets(vec![
                    vec![2],
                    column_payload(),
                    text_column,
                    eof_payload(IDLE_STATUS),
                    vec![0xfb, 0],
                    eof_payload(IDLE_STATUS),
                ]),
            ),
            ("PING", ScriptReply::Packets(vec![ok_payload(IDLE_STATUS)])),
        ]);
        let rows = connection
            .query_sync("SELECT complete", &[])
            .expect("valid row");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_by_name("v"), Some(&Value::Null));
        assert_eq!(rows[0].get_by_name("w"), Some(&Value::Text(String::new())));
        connection.ping().expect("reuse after complete result");
        drop(connection);
        server.finish();
    }

    #[test]
    fn test_connection_state_default() {
        assert_eq!(ConnectionState::Disconnected, ConnectionState::Disconnected);
    }

    #[test]
    fn test_error_helpers() {
        let err = protocol_error("test error");
        assert!(matches!(err, Error::Protocol(_)));

        let err = auth_error("auth failed");
        assert!(matches!(err, Error::Connection(_)));

        let err = connection_error("connection failed");
        assert!(matches!(err, Error::Connection(_)));
    }

    #[test]
    fn test_query_error_duplicate_key() {
        let err_packet = crate::protocol::ErrPacket {
            error_code: 1062,
            sql_state: "23000".to_string(),
            error_message: "Duplicate entry".to_string(),
        };

        let err = query_error(&err_packet);
        assert!(matches!(err, Error::Query(_)), "Expected query error");
        let Error::Query(q) = err else { return };
        assert_eq!(q.kind, QueryErrorKind::Constraint);
    }

    /// Console integration tests (only run when console feature is enabled).
    #[cfg(feature = "console")]
    mod console_tests {
        use super::*;
        use sqlmodel_console::{ConsoleAware, OutputMode, SqlModelConsole};

        fn assert_console_aware<T: ConsoleAware>() {}

        #[test]
        fn test_console_aware_trait_impl() {
            // Create a mock connection config (won't actually connect)
            // Just verify the trait implementation compiles and works
            let config = MySqlConfig::new()
                .host("localhost")
                .port(13306)
                .user("test")
                .password("test");

            // We can't easily create a MySqlConnection without a server,
            // but we can verify the trait is implemented correctly by
            // checking that the implementation compiles.
            assert_console_aware::<MySqlConnection>();

            // Verify config can be built
            assert_eq!(config.host, "localhost");
            assert_eq!(config.port, 13306);
        }

        #[test]
        fn test_format_value_all_types() {
            // Test each Value variant is handled correctly
            assert_eq!(format_value(&Value::Null), "NULL");
            assert_eq!(format_value(&Value::Bool(true)), "true");
            assert_eq!(format_value(&Value::Bool(false)), "false");
            assert_eq!(format_value(&Value::TinyInt(42)), "42");
            assert_eq!(format_value(&Value::SmallInt(1000)), "1000");
            assert_eq!(format_value(&Value::Int(123_456)), "123456");
            assert_eq!(format_value(&Value::BigInt(9_999_999_999)), "9999999999");
            assert!(format_value(&Value::Float(1.5)).starts_with("1.5"));
            assert!(format_value(&Value::Double(1.234_567_890)).starts_with("1.23456"));
            assert_eq!(
                format_value(&Value::Decimal("123.45".to_string())),
                "123.45"
            );
            assert_eq!(format_value(&Value::Text("hello".to_string())), "hello");
            assert_eq!(format_value(&Value::Bytes(vec![1, 2, 3])), "<3 bytes>");
            assert!(format_value(&Value::Date(19000)).contains("date:"));
            assert!(format_value(&Value::Time(43_200_000_000)).contains("time:"));
            assert!(format_value(&Value::Timestamp(1_700_000_000_000_000)).contains("ts:"));
            assert!(format_value(&Value::TimestampTz(1_700_000_000_000_000)).contains("tstz:"));

            let uuid = [0u8; 16];
            let uuid_str = format_value(&Value::Uuid(uuid));
            assert_eq!(uuid_str, "00000000-0000-0000-0000-000000000000");

            let json = serde_json::json!({"key": "value"});
            let json_str = format_value(&Value::Json(json));
            assert!(json_str.contains("key"));

            let arr = vec![Value::Int(1), Value::Int(2)];
            assert_eq!(format_value(&Value::Array(arr)), "[2 items]");
        }

        #[test]
        fn test_plain_mode_output_format() {
            // Verify the console can be created in different modes
            let plain_console = SqlModelConsole::with_mode(OutputMode::Plain);
            assert!(plain_console.is_plain());

            let rich_console = SqlModelConsole::with_mode(OutputMode::Rich);
            assert!(rich_console.is_rich());

            let json_console = SqlModelConsole::with_mode(OutputMode::Json);
            assert!(json_console.is_json());
        }

        #[test]
        fn test_console_mode_detection() {
            // Verify mode checking methods work
            let console = SqlModelConsole::with_mode(OutputMode::Plain);
            assert!(console.is_plain());
            assert!(!console.is_rich());
            assert!(!console.is_json());

            assert_eq!(console.mode(), OutputMode::Plain);
        }

        #[test]
        fn test_format_value_uuid() {
            let uuid: [u8; 16] = [
                0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc,
                0xde, 0xf0,
            ];
            let result = format_value(&Value::Uuid(uuid));
            assert_eq!(result, "12345678-9abc-def0-1234-56789abcdef0");
        }

        #[test]
        fn test_format_value_nested_json() {
            let json = serde_json::json!({
                "users": [
                    {"name": "Alice", "age": 30},
                    {"name": "Bob", "age": 25}
                ]
            });
            let result = format_value(&Value::Json(json));
            assert!(result.contains("users"));
            assert!(result.contains("Alice"));
        }
    }
}
