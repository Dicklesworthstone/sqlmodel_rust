//! Database migration support.
//!
//! This module provides:
//! - Migration file generation from schema diffs
//! - Writing migrations to disk (SQL or Rust format)
//! - Running migrations against a database
//! - Tracking applied migrations

use crate::ddl::{
    DdlGenerator, IRREVERSIBLE_DOWN, SQLITE_REBUILD_BEGIN, UNSUPPORTED_CHECK_CONSTRAINTS,
    UNSUPPORTED_COMPOSITE_FK, UNSUPPORTED_FK_DEFERRABILITY, UNSUPPORTED_INDEX_DEFINITION,
    UNSUPPORTED_INHERITED_FK_DEFERRABILITY, UNSUPPORTED_MYSQL_COLUMN, UNSUPPORTED_PK_REORDER,
    UNSUPPORTED_POSTGRES_COLUMN, UNSUPPORTED_SQLITE_COLUMN, UNSUPPORTED_SQLITE_GENERATED_KEY,
    UNSUPPORTED_TABLE_IDENTITY, UNSUPPORTED_UNIQUE_DEFINITION,
};
use crate::diff::SchemaOperation;
use asupersync::{Cx, Outcome};
use sqlmodel_core::Dialect;
use sqlmodel_core::{
    Connection, Error, MigrationLease, TransactionMode, TransactionOps, TransactionOptions, Value,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// A database migration.
#[derive(Debug, Clone)]
pub struct Migration {
    /// Unique migration ID (typically timestamp-based)
    pub id: String,
    /// Human-readable description
    pub description: String,
    /// SQL to apply the migration
    pub up: String,
    /// SQL to revert the migration
    pub down: String,
}

impl Migration {
    /// Create a new migration.
    pub fn new(
        id: impl Into<String>,
        description: impl Into<String>,
        up: impl Into<String>,
        down: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            description: description.into(),
            up: up.into(),
            down: down.into(),
        }
    }

    /// Versioned fingerprint of the forward and rollback SQL. Each component
    /// uses 64-bit FNV-1a. Legacy 16-digit records cover only the forward SQL.
    ///
    /// Recorded in the tracking table when the migration is applied and
    /// compared on every later run, so a migration edited after it ran is
    /// reported as [`MigrationStatus::Drifted`] instead of silently trusted.
    #[must_use]
    pub fn checksum(&self) -> String {
        format!(
            "v2:{:016x}:{:016x}",
            Self::sql_digest(&self.up),
            Self::sql_digest(&self.down)
        )
    }

    fn sql_digest(sql: &str) -> u64 {
        sql.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        })
    }

    fn matches_history(&self, recorded: &str) -> bool {
        match recorded.len() {
            0 => true,
            16 => recorded == format!("{:016x}", Self::sql_digest(&self.up)),
            _ => recorded == self.checksum(),
        }
    }

    /// Load a SQL document emitted by MigrationWriter, preserving both scripts.
    pub fn from_sql_file(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let path = path.as_ref();
        let sql = std::fs::read_to_string(path)?;
        Self::from_sql_document(&sql).map_err(|reason| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{}: {reason}", path.display()),
            )
        })
    }

    fn from_sql_document(sql: &str) -> Result<Self, &'static str> {
        // Normalize a CRLF checkout only when its envelope also uses CRLF.
        let normalized;
        let sql = if sql
            .split_once('\n')
            .is_some_and(|(line, _)| line.ends_with('\r'))
        {
            normalized = sql.replace("\r\n", "\n");
            normalized.as_str()
        } else {
            sql
        };
        let (header, body) = sql.split_once(SQL_UP).ok_or("missing UP section")?;
        let header = header
            .strip_prefix("-- Migration: ")
            .ok_or("missing migration description")?;
        let (header, generated) = header
            .rsplit_once("\n-- Generated: ")
            .ok_or("missing generation header")?;
        if generated.parse::<u64>().is_err() {
            return Err("invalid generation timestamp");
        }
        let (description, id) = header
            .rsplit_once("\n-- Version: ")
            .ok_or("missing migration ID")?;
        if id.trim().is_empty() || id.contains(['\n', '\r', '\0']) || id.chars().count() > 255 {
            return Err("invalid migration ID");
        }
        let (up, down) = body.rsplit_once(SQL_DOWN).ok_or("missing DOWN section")?;
        let mut rollback = String::new();
        // Older writers emitted an empty section for an empty rollback.
        if !down.is_empty() {
            let down = down.strip_suffix('\n').unwrap_or(down);
            for part in down.split_inclusive(['\n', '\r']) {
                rollback.push_str(
                    part.strip_prefix("-- ")
                        .ok_or("uncommented SQL in DOWN section")?,
                );
            }
        }
        let description = description
            .replace("\n--   ", "\n")
            .replace("\r--   ", "\r");
        Ok(Self::new(id, description, up, rollback))
    }

    /// Generate a new migration version from the current timestamp.
    ///
    /// Format: YYYYMMDDHHMMSS
    #[must_use]
    pub fn new_version() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());

        // Convert to datetime components manually (avoiding chrono dependency)
        let days = now / 86400;
        let secs = now % 86400;
        let hours = secs / 3600;
        let mins = (secs % 3600) / 60;
        let secs = secs % 60;

        // Calculate year/month/day from days since epoch (1970-01-01)
        let mut year = 1970;
        let mut remaining_days = days as i64;

        loop {
            let days_in_year = if is_leap_year(year) { 366 } else { 365 };
            if remaining_days < days_in_year {
                break;
            }
            remaining_days -= days_in_year;
            year += 1;
        }

        let months_days: [i64; 12] = if is_leap_year(year) {
            [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
        } else {
            [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
        };

        let mut month = 1;
        for days_in_month in months_days {
            if remaining_days < days_in_month {
                break;
            }
            remaining_days -= days_in_month;
            month += 1;
        }

        let day = remaining_days + 1;

        format!(
            "{:04}{:02}{:02}{:02}{:02}{:02}",
            year, month, day, hours, mins, secs
        )
    }

    /// Create a migration from schema operations.
    ///
    /// Uses the provided DDL generator to create UP (forward) and DOWN (rollback) SQL.
    #[tracing::instrument(level = "info", skip(ops, ddl, description))]
    pub fn from_operations(
        ops: &[SchemaOperation],
        ddl: &dyn DdlGenerator,
        description: impl Into<String>,
    ) -> Self {
        let description = description.into();
        let version = Self::new_version();

        tracing::info!(
            version = %version,
            description = %description,
            ops_count = ops.len(),
            dialect = ddl.dialect(),
            "Creating migration from schema operations"
        );

        let up_stmts = ddl.generate_all(ops);
        let down_stmts = ddl.generate_rollback(ops);

        // Join statements with semicolons
        let up = up_stmts.join(";\n\n") + if up_stmts.is_empty() { "" } else { ";" };
        let down = down_stmts.join(";\n\n") + if down_stmts.is_empty() { "" } else { ";" };

        tracing::debug!(
            up_statements = up_stmts.len(),
            down_statements = down_stmts.len(),
            "Generated migration SQL"
        );

        Self {
            id: version,
            description,
            up,
            down,
        }
    }
}

/// Check if a year is a leap year.
fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

/// Split a migration script into its statements on top-level semicolons.
///
/// Single- and double-quoted strings, backtick and bracket identifiers, `--` line
/// comments, `/* */` block comments, and PostgreSQL dollar quoting (`$$`,
/// `$tag$`) are respected, so a semicolon inside any of them does not split.
/// SQLite `CREATE [TEMP] TRIGGER` bodies stay intact through their final
/// `; END;`, including statements containing `CASE ... END` expressions.
/// Statements that contain nothing but whitespace or comments are dropped
/// (MySQL rejects an empty query).
/// Block comments use SQLite/MySQL's flat convention. The migration runner
/// selects PostgreSQL's nested-comment convention from its connection dialect.
/// It also preserves MySQL/MariaDB executable comments for server-side version
/// gating, recognizes MySQL `#` and whitespace-qualified `--` comments, and
/// respects explicit PostgreSQL `E'...'` backslash escapes. Session-dependent
/// string modes are not inferred; ordinary quotes retain SQL quote doubling.
/// This standalone helper uses SQLite rules; the runner chooses the dialect.
#[must_use]
pub fn split_statements(sql: &str) -> Vec<String> {
    split_statements_with_dialect(sql, Dialect::Sqlite)
}

fn starts_line_comment(
    first: Option<char>,
    second: Option<char>,
    third: Option<char>,
    dialect: Dialect,
) -> bool {
    (dialect == Dialect::Mysql && first == Some('#'))
        || (first == Some('-')
            && second == Some('-')
            && (dialect != Dialect::Mysql
                || third.is_none_or(|c| c.is_ascii_whitespace() || c.is_ascii_control())))
}

fn ends_line_comment(c: char, dialect: Dialect) -> bool {
    c == '\n' || (dialect == Dialect::Postgres && c == '\r')
}

fn executable_comment_marker(first: Option<char>, second: Option<char>, dialect: Dialect) -> bool {
    dialect == Dialect::Mysql && (first == Some('!') || (first == Some('M') && second == Some('!')))
}

/// PostgreSQL continues one escape string across newline-separated literals,
/// including intervening -- comments. Block comments do not continue a literal.
/// Return the next opening quote, leaving every original character intact.
fn postgres_string_continuation(chars: &[char], mut index: usize) -> Option<usize> {
    let mut newline = false;
    while let Some(&c) = chars.get(index) {
        match c {
            ' ' | '\t' | '\u{000c}' => index += 1,
            '\r' | '\n' => {
                newline = true;
                index += 1;
            }
            '-' if chars.get(index + 1) == Some(&'-') => {
                while index < chars.len() && !ends_line_comment(chars[index], Dialect::Postgres) {
                    index += 1;
                }
            }
            '\'' if newline => return Some(index),
            _ => return None,
        }
    }
    None
}

fn split_statements_with_dialect(sql: &str, dialect: Dialect) -> Vec<String> {
    #[derive(Clone, Copy)]
    enum Prefix {
        Empty,
        Explain,
        Create,
        Trigger,
        Other,
    }

    #[derive(Clone, Copy)]
    enum TriggerHeader {
        BeforeOn,
        Table,
        AfterTable,
        Tail,
    }

    let chars: Vec<char> = sql.chars().collect();
    let mut statements = Vec::new();
    let mut current = String::new();
    let mut has_content = false;
    let mut prefix = Prefix::Empty;
    let mut trigger_header = TriggerHeader::BeforeOn;
    let mut trigger_body = false;
    let mut previous_dot = false;
    // SQLite terminates a trigger with the token sequence `; END;`.
    // A CASE expression's END is inside a statement, not after its semicolon.
    let mut trigger_semicolon = false;
    let mut trigger_end = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if starts_line_comment(
            Some(c),
            chars.get(i + 1).copied(),
            chars.get(i + 2).copied(),
            dialect,
        ) {
            while i < chars.len() && !ends_line_comment(chars[i], dialect) {
                current.push(chars[i]);
                i += 1;
            }
            continue;
        }
        if c == '/' && chars.get(i + 1) == Some(&'*') {
            // These blocks can be complete executable migrations. Preserve the
            // original delimiters and version/flavor guards for the server;
            // treating them as empty would record unapplied migrations as done.
            has_content |= executable_comment_marker(
                chars.get(i + 2).copied(),
                chars.get(i + 3).copied(),
                dialect,
            );
            let start = i;
            i += 2;
            let mut depth = 1;
            while i < chars.len() && depth > 0 {
                if dialect == Dialect::Postgres && chars[i] == '/' && chars.get(i + 1) == Some(&'*')
                {
                    depth += 1;
                    i += 2;
                } else if chars[i] == '*' && chars.get(i + 1) == Some(&'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            current.extend(&chars[start..i]);
            continue;
        }
        if c == '\'' || c == '"' || c == '`' || c == '[' {
            let escape_string = dialect == Dialect::Postgres
                && c == '\''
                && i > 0
                && matches!(chars[i - 1], 'E' | 'e')
                && (i < 2
                    || (chars[i - 2].is_ascii()
                        && !(chars[i - 2].is_ascii_alphanumeric()
                            || matches!(chars[i - 2], '_' | '$'))));
            if matches!(prefix, Prefix::Trigger) {
                trigger_header = match trigger_header {
                    TriggerHeader::Table => TriggerHeader::AfterTable,
                    TriggerHeader::AfterTable => TriggerHeader::Tail,
                    other => other,
                };
            }
            trigger_semicolon = false;
            trigger_end = false;
            previous_dot = false;
            let closing = if c == '[' { ']' } else { c };
            has_content = true;
            current.push(c);
            i += 1;
            while i < chars.len() {
                current.push(chars[i]);
                if escape_string && chars[i] == '\\' && i + 1 < chars.len() {
                    current.push(chars[i + 1]);
                    i += 2;
                    continue;
                }
                if chars[i] == closing {
                    if c != '[' && chars.get(i + 1) == Some(&closing) {
                        current.push(closing);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    if escape_string && let Some(quote) = postgres_string_continuation(&chars, i) {
                        current.extend(&chars[i..=quote]);
                        i = quote + 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        if c == '$' {
            let mut j = i + 1;
            while j < chars.len() && (chars[j].is_alphanumeric() || chars[j] == '_') {
                j += 1;
            }
            let is_tag =
                chars.get(j) == Some(&'$') && (j == i + 1 || !chars[i + 1].is_ascii_digit());
            if is_tag {
                trigger_semicolon = false;
                trigger_end = false;
                previous_dot = false;
                has_content = true;
                let tag: Vec<char> = chars[i..=j].to_vec();
                current.extend(&tag);
                i = j + 1;
                while i < chars.len() {
                    if chars[i] == '$' && chars[i..].starts_with(&tag) {
                        current.extend(&tag);
                        i += tag.len();
                        break;
                    }
                    current.push(chars[i]);
                    i += 1;
                }
                continue;
            }
        }
        if c.is_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len()
                && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '$')
            {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            if matches!(prefix, Prefix::Trigger) {
                match trigger_header {
                    TriggerHeader::BeforeOn => {
                        if word.eq_ignore_ascii_case("ON") {
                            trigger_header = TriggerHeader::Table;
                        }
                    }
                    TriggerHeader::Table => trigger_header = TriggerHeader::AfterTable,
                    TriggerHeader::AfterTable | TriggerHeader::Tail => {
                        trigger_header = TriggerHeader::Tail;
                        // Header names (including a table named begin), qualified
                        // members, and begin /* comment */ () calls are not a
                        // compound body. PostgreSQL triggers never have one.
                        if dialect != Dialect::Postgres
                            && word.eq_ignore_ascii_case("BEGIN")
                            && !previous_dot
                        {
                            let tail: String = chars[i..].iter().collect();
                            if !without_leading_comments(&tail, dialect).starts_with('(') {
                                trigger_body = true;
                            }
                        }
                    }
                }
                trigger_end = trigger_semicolon && word.eq_ignore_ascii_case("END");
                trigger_semicolon = false;
            } else {
                prefix = match prefix {
                    Prefix::Empty if word.eq_ignore_ascii_case("EXPLAIN") => Prefix::Explain,
                    Prefix::Empty | Prefix::Explain if word.eq_ignore_ascii_case("CREATE") => {
                        Prefix::Create
                    }
                    Prefix::Create
                        if word.eq_ignore_ascii_case("TEMP")
                            || word.eq_ignore_ascii_case("TEMPORARY") =>
                    {
                        Prefix::Create
                    }
                    Prefix::Create if word.eq_ignore_ascii_case("TRIGGER") => Prefix::Trigger,
                    _ => Prefix::Other,
                };
            }
            previous_dot = false;
            has_content = true;
            current.push_str(&word);
            continue;
        }
        if c == ';' {
            if trigger_body && !trigger_end {
                current.push(c);
                trigger_semicolon = true;
                i += 1;
                continue;
            }
            if has_content {
                statements.push(current.trim().to_string());
            }
            current.clear();
            has_content = false;
            prefix = Prefix::Empty;
            trigger_header = TriggerHeader::BeforeOn;
            trigger_body = false;
            previous_dot = false;
            trigger_semicolon = false;
            trigger_end = false;
            i += 1;
            continue;
        }
        if !c.is_whitespace() {
            if matches!(prefix, Prefix::Trigger)
                && matches!(trigger_header, TriggerHeader::AfterTable)
            {
                trigger_header = if c == '.' {
                    TriggerHeader::Table
                } else {
                    TriggerHeader::Tail
                };
            }
            has_content = true;
            trigger_semicolon = false;
            trigger_end = false;
            previous_dot = c == '.';
        }
        current.push(c);
        i += 1;
    }
    if has_content {
        statements.push(current.trim().to_string());
    }
    statements
}

/// Whether a top-level statement starts, commits, or rolls back a
/// transaction itself. A `BEGIN`
/// inside a dollar-quoted function body is not a top-level statement and
/// does not count.
fn statement_controls_transaction(statement: &str, dialect: Dialect) -> bool {
    matches!(
        statement_keyword(statement, dialect).as_str(),
        "BEGIN" | "COMMIT" | "END" | "ROLLBACK" | "ABORT" | "SAVEPOINT" | "RELEASE" | "START"
    )
}

/// Remove leading comments for statement classification, without changing the
/// SQL sent to the driver. In particular, a comment before BEGIN must not make
/// a deliberately self-managed script acquire another transaction.
pub(crate) fn without_leading_comments(mut statement: &str, dialect: Dialect) -> &str {
    loop {
        statement = statement.trim_start();
        let mut prefix = statement.chars();
        if starts_line_comment(prefix.next(), prefix.next(), prefix.next(), dialect) {
            statement = statement
                .find(|c| ends_line_comment(c, dialect))
                .map_or("", |end| &statement[end..]);
        } else if statement.starts_with("/*") {
            let mut marker = statement[2..].chars();
            if executable_comment_marker(marker.next(), marker.next(), dialect) {
                return statement;
            }
            let bytes = statement.as_bytes();
            let mut i = 2;
            let mut depth = 1;
            while i < bytes.len() && depth > 0 {
                if dialect == Dialect::Postgres && bytes[i..].starts_with(b"/*") {
                    depth += 1;
                    i += 2;
                } else if bytes[i..].starts_with(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            statement = &statement[i..];
        } else {
            return statement;
        }
    }
}

fn statement_keyword(statement: &str, dialect: Dialect) -> String {
    without_leading_comments(statement, dialect)
        .split(|c: char| !c.is_ascii_alphabetic())
        .next()
        .unwrap_or("")
        .to_ascii_uppercase()
}

#[derive(Debug, PartialEq, Eq)]
struct ScriptGroup<'a> {
    statements: Vec<(usize, &'a str)>,
    sqlite_rebuild: bool,
}

/// Older generator envelopes used plain INSERT INTO ... SELECT for table
/// copies. The destination's IGNORE/REPLACE policy must never discard rows.
/// This is applied only inside a generator-marked rebuild.
fn sqlite_rebuild_copy(sql: &str) -> std::borrow::Cow<'_, str> {
    let mut tokens = crate::introspect::sqlite_tokens(sql);
    if let Some((offset, insert)) = tokens.next()
        && insert.eq_ignore_ascii_case("INSERT")
        && tokens.next().is_some_and(|(_, word)| word.eq_ignore_ascii_case("INTO"))
        && tokens.any(|(_, word)| word.eq_ignore_ascii_case("SELECT"))
    {
        let mut statement = sql.to_owned();
        statement.insert_str(offset + insert.len(), " OR ABORT");
        return statement.into();
    }
    sql.into()
}

impl<'a> ScriptGroup<'a> {
    fn statement(index: usize, sql: &'a str) -> Self {
        Self {
            statements: vec![(index, sql)],
            sqlite_rebuild: false,
        }
    }
}

/// Strip only explicitly marked generator envelopes, keeping each body's
/// original statement index for diagnostics. Several rebuilds and ordinary
/// DDL statements become one migration transaction. Unmarked scripts retain
/// their transaction boundaries; malformed marked scripts fail before SQL.
/// Rebuild boundaries remain explicit so dependent objects are restored before
/// any following ordinary statement, including another generated rebuild.
fn sqlite_rebuild_body(
    statements: &[String],
) -> Result<Option<Vec<ScriptGroup<'_>>>, &'static str> {
    let dialect = Dialect::Sqlite;
    if !statements.iter().any(|statement| {
        without_leading_comments(statement, dialect).trim_end() == SQLITE_REBUILD_BEGIN
    }) {
        return Ok(None);
    }

    let mut body = Vec::new();
    let mut i = 0;
    while i < statements.len() {
        let statement = without_leading_comments(&statements[i], dialect).trim_end();
        if statement.eq_ignore_ascii_case("PRAGMA foreign_keys=OFF")
            && statements.get(i + 1).is_some_and(|next| {
                without_leading_comments(next, dialect).trim_end() == SQLITE_REBUILD_BEGIN
            })
        {
            i += 2;
            let body_start = i;
            let mut group = ScriptGroup {
                statements: Vec::new(),
                sqlite_rebuild: true,
            };
            while i < statements.len()
                && !without_leading_comments(&statements[i], dialect)
                    .trim_end()
                    .eq_ignore_ascii_case("COMMIT")
            {
                if statement_controls_transaction(&statements[i], dialect)
                    || statement_keyword(&statements[i], dialect) == "PRAGMA"
                {
                    return Err("unexpected transaction or PRAGMA statement inside a rebuild");
                }
                group.statements.push((i, statements[i].as_str()));
                i += 1;
            }
            if i == body_start {
                return Err("empty rebuild body");
            }
            if i == statements.len()
                || !statements.get(i + 1).is_some_and(|next| {
                    without_leading_comments(next, dialect)
                        .trim_end()
                        .eq_ignore_ascii_case("PRAGMA foreign_keys=ON")
                })
            {
                return Err("rebuild must end with COMMIT followed by PRAGMA foreign_keys=ON");
            }
            body.push(group);
            i += 2;
        } else {
            if statement_controls_transaction(statement, dialect)
                || statement_keyword(statement, dialect) == "PRAGMA"
            {
                return Err(
                    "unmarked transaction or PRAGMA statement mixed with generated rebuilds",
                );
            }
            body.push(ScriptGroup::statement(i, statements[i].as_str()));
            i += 1;
        }
    }
    Ok(Some(body))
}

/// Which script of a migration to run.
#[derive(Debug, Clone, Copy)]
enum ScriptDirection {
    Up,
    Down,
}

impl ScriptDirection {
    const fn name(self) -> &'static str {
        match self {
            Self::Up => "up",
            Self::Down => "down",
        }
    }
}

/// The error for a statement that failed inside a migration: names the
/// migration, the direction, and the statement, and keeps the driver error
/// as the source.
fn migration_error(
    id: &str,
    direction: &str,
    index: usize,
    statement: &str,
    source: Error,
) -> Error {
    let preview: String = statement.chars().take(80).collect();
    let ellipsis = if statement.chars().count() > 80 {
        "…"
    } else {
        ""
    };
    Error::Schema(sqlmodel_core::error::SchemaError {
        kind: sqlmodel_core::error::SchemaErrorKind::Migration,
        message: format!(
            "migration `{id}` {direction} failed at statement {} (`{preview}{ellipsis}`): {source}",
            index + 1
        ),
        source: Some(Box::new(source)),
    })
}

struct SqliteDependentObject {
    name: String,
    sql: String,
    // Preserve order within each object kind, since recreating triggers in a
    // different order can change their firing.
    is_trigger: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct SqliteColumnLayout {
    name: String,
    hidden: i64,
    primary_key: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct SqliteIndexColumnLayout {
    column_id: i64,
    name: Option<String>,
    descending: i64,
    collation: Option<String>,
    key: i64,
}

#[derive(Debug, PartialEq, Eq)]
struct SqliteIndexLayout {
    unique: i64,
    origin: String,
    partial: i64,
    columns: Vec<SqliteIndexColumnLayout>,
    // PRAGMA metadata does not describe expressions or partial predicates.
    // Preserve their complete definition conservatively.
    expression_or_partial_sql: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
struct SqliteTableLayout {
    columns: Vec<SqliteColumnLayout>,
    indexes: BTreeMap<String, SqliteIndexLayout>,
}

/// Capture the structure that trigger column references, INDEXED BY clauses,
/// and UPSERT conflict targets depend on. Declared types, defaults,
/// nullability, and foreign keys are not compared. Unknown metadata fails closed.
async fn sqlite_table_layouts<T: TransactionOps>(
    cx: &Cx,
    tx: &mut T,
    id: &str,
    direction: &str,
    index: usize,
) -> Outcome<BTreeMap<String, SqliteTableLayout>, Error> {
    macro_rules! checked_outcome {
        ($sql:expr, $outcome:expr) => {
            match $outcome {
                Outcome::Ok(value) => value,
                Outcome::Err(error) => {
                    return Outcome::Err(migration_error(id, direction, index, $sql, error));
                }
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            }
        };
    }
    macro_rules! checked_result {
        ($sql:expr, $result:expr) => {
            match $result {
                Ok(value) => value,
                Err(error) => {
                    return Outcome::Err(migration_error(id, direction, index, $sql, error));
                }
            }
        };
    }

    // GLOB makes the underscore literal; sqlite_sequence is an internal table
    // whose creation is legitimate when AUTOINCREMENT is first introduced.
    let tables_sql = "SELECT name FROM main.sqlite_master \
                      WHERE type = 'table' AND name NOT GLOB 'sqlite_*' ORDER BY name";
    let tables = checked_outcome!(tables_sql, tx.query(cx, tables_sql, &[]).await);
    let dialect = sqlmodel_core::Dialect::Sqlite;
    let mut layouts = BTreeMap::new();
    for table in tables {
        let name = checked_result!(tables_sql, table.get_named::<String>("name"));
        let columns_sql = format!(
            "PRAGMA main.table_xinfo({})",
            dialect.quote_identifier(&name)
        );
        let rows = checked_outcome!(&columns_sql, tx.query(cx, &columns_sql, &[]).await);
        let columns = checked_result!(
            &columns_sql,
            rows.iter()
                .map(|row| {
                    Ok(SqliteColumnLayout {
                        name: row.get_named("name")?,
                        // STORED (3) and VIRTUAL (2) are both readable and
                        // non-writable in triggers. Changing storage alone keeps
                        // their column references and write restrictions intact.
                        hidden: match row.get_named::<i64>("hidden")? {
                            3 => 2,
                            role => role,
                        },
                        primary_key: row.get_named("pk")?,
                    })
                })
                .collect::<Result<Vec<_>, Error>>()
        );
        if columns.is_empty() {
            return Outcome::Err(migration_error(
                id,
                direction,
                index,
                &columns_sql,
                Error::Custom(format!(
                    "Cannot preserve SQLite triggers: table_xinfo returned no columns for `{name}`"
                )),
            ));
        }

        let indexes_sql = format!(
            "PRAGMA main.index_list({})",
            dialect.quote_identifier(&name)
        );
        let rows = checked_outcome!(&indexes_sql, tx.query(cx, &indexes_sql, &[]).await);
        let mut indexes = BTreeMap::new();
        for row in rows {
            let index_name = checked_result!(&indexes_sql, row.get_named::<String>("name"));
            let unique = checked_result!(&indexes_sql, row.get_named::<i64>("unique"));
            let origin = checked_result!(&indexes_sql, row.get_named::<String>("origin"));
            let partial = checked_result!(&indexes_sql, row.get_named::<i64>("partial"));
            let detail_sql = format!(
                "PRAGMA main.index_xinfo({})",
                dialect.quote_identifier(&index_name)
            );
            let rows = checked_outcome!(&detail_sql, tx.query(cx, &detail_sql, &[]).await);
            let index_columns = checked_result!(
                &detail_sql,
                rows.iter()
                    .map(|row| {
                        Ok(SqliteIndexColumnLayout {
                            column_id: row.get_named("cid")?,
                            name: row.get_named("name")?,
                            descending: row.get_named("desc")?,
                            collation: row.get_named("coll")?,
                            key: row.get_named("key")?,
                        })
                    })
                    .collect::<Result<Vec<_>, Error>>()
            );
            if index_columns.is_empty() {
                return Outcome::Err(migration_error(
                    id,
                    direction,
                    index,
                    &detail_sql,
                    Error::Custom(format!(
                        "Cannot preserve SQLite triggers: index_xinfo returned no columns for `{index_name}`"
                    )),
                ));
            }
            let expression_or_partial_sql = if partial != 0
                || index_columns.iter().any(|column| column.column_id == -2)
            {
                let sql = "SELECT sql FROM main.sqlite_master WHERE type = 'index' AND name = ?1";
                let definitions = checked_outcome!(
                    sql,
                    tx.query(cx, sql, &[Value::Text(index_name.clone())]).await
                );
                let Some(definition) = definitions.first() else {
                    return Outcome::Err(migration_error(
                        id,
                        direction,
                        index,
                        sql,
                        Error::Custom(format!(
                            "Cannot preserve SQLite triggers: missing definition for index `{index_name}`"
                        )),
                    ));
                };
                let ddl = checked_result!(sql, definition.get_named::<String>("sql"));
                // Rebuild DDL re-quotes the index/table names. Those names are
                // already layout keys; compare the actual index semantics here.
                let terms = checked_result!(
                    sql,
                    crate::introspect::sqlite_index_terms(&ddl).ok_or_else(|| Error::Custom(
                        format!("Missing key terms for SQLite index {index_name:?}")
                    ))
                );
                Some(terms.to_owned())
            } else {
                None
            };
            indexes.insert(
                index_name,
                SqliteIndexLayout {
                    unique,
                    origin,
                    partial,
                    columns: index_columns,
                    expression_or_partial_sql,
                },
            );
        }
        layouts.insert(name, SqliteTableLayout { columns, indexes });
    }
    Outcome::Ok(layouts)
}

/// Run a generated rebuild with its live dependent objects suspended only
/// around that rebuild. The caller's schema-change transaction owns rollback
/// and FK restoration, including if any query or statement is cancelled.
async fn execute_migration_group<T: TransactionOps>(
    cx: &Cx,
    tx: &mut T,
    id: &str,
    direction: &str,
    group: &ScriptGroup<'_>,
) -> Outcome<(), Error> {
    let first_index = group.statements.first().map_or(0, |(index, _)| *index);

    macro_rules! checked_outcome {
        ($index:expr, $sql:expr, $outcome:expr) => {
            match $outcome {
                Outcome::Ok(value) => value,
                Outcome::Err(error) => {
                    return Outcome::Err(migration_error(id, direction, $index, $sql, error));
                }
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            }
        };
    }

    macro_rules! checked_result {
        ($sql:expr, $result:expr) => {
            match $result {
                Ok(value) => value,
                Err(error) => {
                    return Outcome::Err(migration_error(id, direction, first_index, $sql, error));
                }
            }
        };
    }

    if !group.sqlite_rebuild {
        for &(index, sql) in &group.statements {
            checked_outcome!(index, sql, tx.execute(cx, sql, &[]).await);
        }
        return Outcome::Ok(());
    }

    // Generated table names are unqualified. A TEMP table can shadow a main
    // table, and TEMP view/trigger SQL loses its TEMP qualifier in the catalog.
    // Refuse this unsupported scope before dropping or rebuilding anything.
    let databases_sql = "PRAGMA database_list";
    let databases = checked_outcome!(
        first_index,
        databases_sql,
        tx.query(cx, databases_sql, &[]).await
    );
    let database_names = checked_result!(
        databases_sql,
        databases
            .iter()
            .map(|row| row.get_named::<String>("name"))
            .collect::<Result<Vec<_>, Error>>()
    );
    if database_names
        .iter()
        .any(|name| name.eq_ignore_ascii_case("temp"))
    {
        // Use the unambiguous TEMP alias in a separate query: FrankenSQLite
        // materializes main/temp sqlite_master names independently.
        let temp_sql = "SELECT type, name FROM sqlite_temp_master \
                        WHERE type IN ('table', 'view', 'trigger') LIMIT 1";
        let temporary = checked_outcome!(first_index, temp_sql, tx.query(cx, temp_sql, &[]).await);
        if let Some(object) = temporary.first() {
            let kind = checked_result!(temp_sql, object.get_named::<String>("type"));
            let name = checked_result!(temp_sql, object.get_named::<String>("name"));
            return Outcome::Err(migration_error(
                id,
                direction,
                first_index,
                temp_sql,
                Error::Custom(format!(
                    "SQLite generated rebuild cannot preserve TEMP {kind} `{name}`; \
                     remove temporary schema objects before running this migration"
                )),
            ));
        }
    }

    let catalog_sql = "SELECT type, name, sql FROM main.sqlite_master \
                       WHERE type IN ('view', 'trigger') ORDER BY rowid";
    // A saved migration or a model-only snapshot may predate a live native
    // conflict policy. Verify every affected source while rollback is possible.
    // Older scripts sometimes rename the original first or use unqualified
    // DROP TABLE. Observe the catalog, independent of the script's spelling.
    let candidates = "SELECT name, sql FROM main.sqlite_master WHERE type='table' AND instr(upper(sql),'CONFLICT') > 0";
    let mut live_conflicts = Vec::new();
    for row in checked_outcome!(first_index, candidates, tx.query(cx, candidates, &[]).await) {
        let definition: String = checked_result!(candidates, row.get_named("sql"));
        let policy = crate::ddl::SqliteConflictPolicies::capture(&definition);
        if !policy.is_empty() {
            let name: String = checked_result!(candidates, row.get_named("name"));
            live_conflicts.push((name, definition, policy));
        }
    }
    let catalog = checked_outcome!(
        first_index,
        catalog_sql,
        tx.query(cx, catalog_sql, &[]).await
    );
    let mut objects = Vec::with_capacity(catalog.len());
    let dialect = sqlmodel_core::Dialect::Sqlite;
    for row in catalog {
        let kind = checked_result!(catalog_sql, row.get_named::<String>("type"));
        let name = checked_result!(catalog_sql, row.get_named::<String>("name"));
        let sql = checked_result!(catalog_sql, row.get_named::<String>("sql"));
        let is_trigger = match kind.as_str() {
            "view" => false,
            "trigger" => true,
            _ => {
                return Outcome::Err(migration_error(
                    id,
                    direction,
                    first_index,
                    catalog_sql,
                    Error::Custom(format!("Unexpected SQLite schema object type `{kind}`")),
                ));
            }
        };
        objects.push(SqliteDependentObject {
            name,
            sql,
            is_trigger,
        });
    }
    // Some SQLite-family engines accept invalid trigger bodies at CREATE time
    // and do not validate them through EXPLAIN. Keep trigger-dependent layouts
    // unchanged instead of relying on a validation capability they lack.
    let before_layouts = if objects.iter().any(|object| object.is_trigger) {
        match sqlite_table_layouts(cx, tx, id, direction, first_index).await {
            Outcome::Ok(layouts) => Some(layouts),
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        }
    } else {
        None
    };

    // Triggers on views must be saved before those views are dropped. External
    // triggers and chained views can also make ALTER TABLE RENAME reject the
    // temporarily missing original table, so suspend all main-schema objects.
    for triggers in [true, false] {
        for object in objects
            .iter()
            .filter(|object| object.is_trigger == triggers)
        {
            let kind = if triggers { "TRIGGER" } else { "VIEW" };
            let sql = format!(
                "DROP {kind} main.{}",
                dialect.quote_identifier(&object.name)
            );
            checked_outcome!(first_index, &sql, tx.execute(cx, &sql, &[]).await);
        }
    }
    for &(index, sql) in &group.statements {
        let copy = sqlite_rebuild_copy(sql);
        checked_outcome!(index, sql, tx.execute(cx, &copy, &[]).await);
    }
    for (name, original, policy) in live_conflicts {
        let declaration_sql = "SELECT sql FROM main.sqlite_master WHERE type='table' AND name = ?1 COLLATE NOCASE";
        let args = [Value::Text(name.clone())];
        let rows = checked_outcome!(first_index, declaration_sql, tx.query(cx, declaration_sql, &args).await);
        let definition: String = checked_result!(declaration_sql, rows.first()
            .ok_or_else(|| Error::Custom(format!("Missing rebuilt table {name:?}")))
            .and_then(|row| row.get_named("sql")));
        if original != definition && !matches!(policy.apply(&definition), Ok(sql) if sql == definition) {
            return Outcome::Err(migration_error(id, direction, first_index, declaration_sql, Error::Custom(format!(
                "SQLite rebuild would change an ON CONFLICT policy on {name:?}; generate the migration from the live schema"
            ))));
        }
    }
    if let Some(before) = before_layouts {
        let after = match sqlite_table_layouts(cx, tx, id, direction, first_index).await {
            Outcome::Ok(layouts) => layouts,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        if before != after {
            let changed_table = before
                .keys()
                .chain(after.keys())
                .find(|name| before.get(*name) != after.get(*name))
                .expect("different table layouts contain a changed table");
            let columns_changed = before.get(changed_table).map(|layout| &layout.columns)
                != after.get(changed_table).map(|layout| &layout.columns);
            let pragma = if columns_changed {
                "table_xinfo"
            } else {
                "index_list"
            };
            let sql = format!(
                "PRAGMA main.{pragma}({})",
                dialect.quote_identifier(changed_table)
            );
            return Outcome::Err(migration_error(
                id,
                direction,
                first_index,
                &sql,
                Error::Custom(format!(
                    "SQLite rebuild would change table, column, primary-key, or index layout \
                     for `{changed_table}` while triggers exist; explicitly drop and recreate \
                     all main-schema triggers outside the generated rebuild"
                )),
            ));
        }
    }
    for triggers in [false, true] {
        for object in objects
            .iter()
            .filter(|object| object.is_trigger == triggers)
        {
            // Catalog definitions are complete statements, including trigger
            // bodies. Do not split or rewrite their SQL.
            checked_outcome!(
                first_index,
                &object.sql,
                tx.execute(cx, &object.sql, &[]).await
            );
        }
    }

    // CREATE VIEW can accept references to removed columns. Preparing each
    // restored view catches those errors while transaction rollback is possible.
    for object in objects.iter().filter(|object| !object.is_trigger) {
        let sql = format!(
            "SELECT * FROM main.{} LIMIT 0",
            dialect.quote_identifier(&object.name)
        );
        checked_outcome!(first_index, &sql, tx.query(cx, &sql, &[]).await);
    }
    Outcome::Ok(())
}

// ============================================================================
// Migration Writer
// ============================================================================

const SQL_UP: &str = "\n\n-- ========== UP ==========\n\n";
const SQL_DOWN: &str = "\n\n-- ========== DOWN ==========\n-- Uncomment to enable rollback:\n\n";

/// Format for migration files.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MigrationFormat {
    /// Plain SQL files (.sql)
    #[default]
    Sql,
    /// Rust source files (.rs)
    Rust,
}

/// Writes migrations to the filesystem.
pub struct MigrationWriter {
    /// Directory for migration files.
    migrations_dir: PathBuf,
    /// File format to use.
    format: MigrationFormat,
}

impl MigrationWriter {
    /// Create a new migration writer for the given directory.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            migrations_dir: dir.into(),
            format: MigrationFormat::default(),
        }
    }

    /// Set the output format.
    #[must_use]
    pub fn with_format(mut self, format: MigrationFormat) -> Self {
        self.format = format;
        self
    }

    /// Get the migrations directory.
    pub fn migrations_dir(&self) -> &Path {
        &self.migrations_dir
    }

    /// Get the output format.
    pub fn format(&self) -> MigrationFormat {
        self.format
    }

    /// Write a migration to disk.
    ///
    /// Creates the migrations directory if it doesn't exist.
    /// Returns the path to the written file.
    #[tracing::instrument(level = "info", skip(self, migration))]
    pub fn write(&self, migration: &Migration) -> std::io::Result<PathBuf> {
        tracing::info!(
            version = %migration.id,
            description = %migration.description,
            format = ?self.format,
            dir = %self.migrations_dir.display(),
            "Writing migration file"
        );

        if migration.id.trim().is_empty()
            || migration.id.chars().count() > 255
            || migration.id.contains(['/', '\\', ':', '\0', '\r', '\n'])
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "migration ID must be a valid filename component",
            ));
        }
        std::fs::create_dir_all(&self.migrations_dir)?;

        let filename = self.filename(migration);
        let path = self.migrations_dir.join(&filename);
        let content = self.format_migration(migration);

        std::fs::write(&path, &content)?;

        tracing::info!(
            path = %path.display(),
            bytes = content.len(),
            "Migration file written"
        );

        Ok(path)
    }

    /// Generate the filename for a migration.
    fn filename(&self, m: &Migration) -> String {
        // Sanitize description: lowercase, replace spaces with underscores,
        // remove non-alphanumeric chars except underscores
        let sanitized_desc: String = m
            .description
            .to_lowercase()
            .chars()
            .map(|c| if c.is_alphanumeric() { c } else { '_' })
            .collect::<String>()
            .split('_')
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("_");

        // Truncate to reasonable length
        let desc: String = sanitized_desc.chars().take(50).collect();

        match self.format {
            MigrationFormat::Sql => format!("{}_{}.sql", m.id, desc),
            MigrationFormat::Rust => format!("{}_{}.rs", m.id, desc),
        }
    }

    /// Format the migration content.
    fn format_migration(&self, m: &Migration) -> String {
        match self.format {
            MigrationFormat::Sql => self.format_sql(m),
            MigrationFormat::Rust => self.format_rust(m),
        }
    }

    /// Format as SQL file.
    fn format_sql(&self, m: &Migration) -> String {
        let mut content = String::new();

        // Header
        let description = m
            .description
            .replace('\r', "\r--   ")
            .replace('\n', "\n--   ");
        content.push_str(&format!("-- Migration: {description}\n"));
        content.push_str(&format!("-- Version: {}\n", m.id));
        content.push_str(&format!(
            "-- Generated: {}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs())
        ));

        // UP migration
        content.push_str(SQL_UP);
        content.push_str(&m.up);
        content.push_str(SQL_DOWN);
        // Include the empty final line so reading the file preserves the
        // checksum even for rollback scripts ending in a newline.
        content.push_str("-- ");
        content.push_str(&m.down.replace('\r', "\r-- ").replace('\n', "\n-- "));
        content.push('\n');

        content
    }

    /// Format as Rust source file.
    fn format_rust(&self, m: &Migration) -> String {
        let mut content = String::new();

        // Module header
        content.push_str("//! Auto-generated migration.\n");
        content.push_str(&format!(
            "//! Description: {}\n",
            m.description.replace(['\r', '\n'], " ")
        ));
        content.push_str(&format!("//! Version: {}\n\n", m.id));

        content.push_str("use sqlmodel_schema::Migration;\n\n");

        // Migration function
        content.push_str("/// Returns this migration.\n");
        content.push_str("pub fn migration() -> Migration {\n");
        content.push_str("    Migration::new(\n");
        content.push_str(&format!("        {:?},\n", m.id));
        content.push_str(&format!("        {:?},\n", m.description));

        // Rust literals preserve exact SQL bytes, including raw-string delimiters.
        content.push_str(&format!("        {:?},\n        {:?},\n", m.up, m.down));

        content.push_str("    )\n");
        content.push_str("}\n");

        content
    }
}

/// Status of a migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MigrationStatus {
    /// Migration has not been applied
    Pending,
    /// Migration has been applied
    Applied { at: i64 },
    /// Applied, but its `up` SQL has changed since: the recorded checksum
    /// differs from [`Migration::checksum`] of the current definition.
    /// `migrate` refuses to run while any migration is in this state.
    Drifted {
        at: i64,
        recorded: String,
        current: String,
    },
}

/// Migration runner for executing migrations.
pub struct MigrationRunner {
    /// The migrations to manage
    migrations: Vec<Migration>,
    /// Requested tracking-table reference, validated and resolved per operation.
    table_name: String,
    /// How long `migrate`/`rollback` wait for the server-side migration lock.
    lock_timeout: Duration,
}

/// Default wait for the migration lock held by another runner.
pub const DEFAULT_LOCK_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const DEFAULT_HISTORY_TABLE: &str = "_sqlmodel_migrations";

/// Keep every recorded migration, including definitions not supplied to this
/// runner. Omitting a definition must never make an older migration look like
/// the latest one when deciding which destructive DOWN script to execute.
#[derive(Debug)]
struct AppliedMigration {
    at: i64,
    checksum: String,
}

type MigrationHistory = HashMap<String, AppliedMigration>;

/// One physical history target, captured before locking or reading history.
/// Passing it through the operation prevents search_path/USE in a migration
/// from changing either the tracking table or the lock released at the end.
#[derive(Debug)]
struct HistoryTable {
    sql: String,
    lock_key: u64,
}

impl HistoryTable {
    fn new(namespace: &str, table: &str, dialect: Dialect) -> Result<Self, Error> {
        if namespace.is_empty()
            || table.is_empty()
            || namespace.contains('\0')
            || table.contains('\0')
        {
            return Err(Error::Custom(
                "incomplete migration history identity".into(),
            ));
        }
        let sql = if dialect == Dialect::Sqlite {
            format!("main.{}", dialect.quote_identifier(table))
        } else {
            format!(
                "{}.{}",
                dialect.quote_identifier(namespace),
                dialect.quote_identifier(table)
            )
        };
        // Separators are unambiguous because identifiers cannot contain NUL.
        // Hash decoded catalog identities, not the caller's quoting/spelling.
        let mut lock_key: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in namespace
            .bytes()
            .chain(std::iter::once(0))
            .chain(table.bytes())
        {
            lock_key ^= u64::from(byte);
            lock_key = lock_key.wrapping_mul(0x0100_0000_01b3);
        }
        Ok(Self { sql, lock_key })
    }
}

fn decode_history_table(
    rows: &[sqlmodel_core::Row],
    dialect: Dialect,
    requested_namespace: Option<&str>,
    requested_table: &str,
) -> Result<HistoryTable, Error> {
    let [row] = rows else {
        return Err(Error::Custom(
            "invalid migration history identity response".into(),
        ));
    };
    let namespace = row
        .get_named::<Option<String>>("namespace")?
        .ok_or_else(|| {
            Error::Custom(
                "migration history needs an explicit namespace or a selected default".into(),
            )
        })?;
    let table = row.get_named::<String>("table_name")?;
    if dialect == Dialect::Postgres {
        let limit = row.get_named::<i64>("identifier_limit")?;
        let limit = usize::try_from(limit)
            .ok()
            .filter(|limit| *limit > 0)
            .ok_or_else(|| Error::Custom("invalid PostgreSQL identifier length limit".into()))?;
        if requested_table.len() > limit
            || requested_namespace.is_some_and(|name| name.len() > limit)
            || namespace.len() > limit
            || table.len() > limit
        {
            return Err(Error::Custom(
                "migration history identifier would be truncated by PostgreSQL".into(),
            ));
        }
        let kind = row.get_named::<Option<String>>("relation_kind")?;
        let persistence = row.get_named::<Option<String>>("persistence")?;
        if kind
            .as_deref()
            .is_some_and(|kind| !matches!(kind, "r" | "p"))
            || kind.is_some() != persistence.is_some()
            || persistence
                .as_deref()
                .is_some_and(|kind| !matches!(kind, "p" | "u"))
            || row.get_named::<bool>("temporary_namespace")?
        {
            return Err(Error::Custom(
                "migration history must resolve to a durable table".into(),
            ));
        }
    } else if dialect == Dialect::Mysql {
        if !matches!(row.get_named::<i64>("table_case_mode")?, 0..=2)
            || requested_table.chars().count() > 64
            || requested_namespace.is_some_and(|name| name.chars().count() > 64)
            || namespace.chars().count() > 64
            || table.chars().count() > 64
        {
            return Err(Error::Custom(
                "invalid MySQL migration history identity".into(),
            ));
        }
    } else {
        return Err(Error::Custom(
            "unexpected native migration history dialect".into(),
        ));
    }
    HistoryTable::new(&namespace, &table, dialect)
}

#[allow(clippy::result_large_err)]
fn decode_migration_history(rows: &[sqlmodel_core::Row]) -> Result<MigrationHistory, Error> {
    let mut applied = HashMap::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        let decode = || {
            Ok::<_, Error>((
                row.get_named::<String>("id")?,
                AppliedMigration {
                    at: row.get_named("applied_at")?,
                    // Only an explicitly stored empty string denotes legacy
                    // history. A missing, NULL or undecodable checksum is not
                    // permission to skip drift validation.
                    checksum: row.get_named("checksum")?,
                },
            ))
        };
        let (id, record) = decode().map_err(|error| {
            Error::Custom(format!(
                "invalid migration history row {}: {error}",
                index + 1
            ))
        })?;
        if id.trim().is_empty() || id.contains('\0') {
            return Err(Error::Custom(format!(
                "invalid migration history row {}: migration ID is empty or contains NUL",
                index + 1
            )));
        }
        if applied.insert(id.clone(), record).is_some() {
            return Err(Error::Custom(format!(
                "duplicate migration `{id}` in the history table"
            )));
        }
    }
    Ok(applied)
}

fn lock_acknowledgement(
    rows: &[sqlmodel_core::Row],
    dialect: Dialect,
    operation: &str,
) -> Result<bool, Error> {
    let invalid = || {
        Error::Custom(format!(
            "invalid migration lock {operation} acknowledgement; connection abandoned"
        ))
    };
    if rows.len() != 1 || rows[0].len() != 1 {
        return Err(invalid());
    }
    let value = rows[0].get(0).ok_or_else(invalid)?;
    match dialect {
        Dialect::Postgres => match value {
            Value::Bool(granted) => Ok(*granted),
            _ => Err(invalid()),
        },
        Dialect::Mysql => match value {
            Value::TinyInt(0) | Value::SmallInt(0) | Value::Int(0) | Value::BigInt(0) => Ok(false),
            Value::TinyInt(1) | Value::SmallInt(1) | Value::Int(1) | Value::BigInt(1) => Ok(true),
            _ => Err(invalid()),
        },
        Dialect::Sqlite => Err(invalid()),
    }
}

fn finish_migration_lock<T>(
    result: Outcome<T, Error>,
    release: Outcome<(), Error>,
) -> Outcome<T, Error> {
    match result {
        Outcome::Ok(value) => release.map(|()| value),
        primary => {
            if !release.is_ok() {
                tracing::warn!(outcome = ?release, "migration lock cleanup failed; connection abandoned");
            }
            primary
        }
    }
}

impl MigrationRunner {
    /// Load MigrationWriter SQL files in lexicographic version-ID order.
    /// A malformed SQL file or duplicate ID rejects the directory before
    /// any database operation.
    pub fn from_sql_dir(dir: impl AsRef<Path>) -> std::io::Result<Self> {
        let mut migrations = BTreeMap::new();
        for entry in std::fs::read_dir(dir)? {
            let path = entry?.path();
            if path.extension().is_some_and(|ext| ext == "sql") && path.metadata()?.is_file() {
                let migration = Migration::from_sql_file(&path)?;
                if migrations.insert(migration.id.clone(), migration).is_some() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("duplicate migration ID in {}", path.display()),
                    ));
                }
            }
        }
        Ok(Self::new(migrations.into_values().collect()))
    }

    /// Create a new migration runner with the given migrations.
    pub fn new(migrations: Vec<Migration>) -> Self {
        Self {
            migrations,
            table_name: DEFAULT_HISTORY_TABLE.to_string(),
            lock_timeout: DEFAULT_LOCK_TIMEOUT,
        }
    }

    /// How long to wait for the migration lock another runner holds before
    /// failing (default [`DEFAULT_LOCK_TIMEOUT`], two minutes). On PostgreSQL
    /// the runner polls `pg_try_advisory_lock` until the deadline; on MySQL
    /// the wait is `GET_LOCK`'s own timeout. SQLite holds no server lock.
    /// `Duration::ZERO` fails immediately when the lock is taken.
    #[must_use]
    pub fn lock_timeout(mut self, timeout: Duration) -> Self {
        self.lock_timeout = timeout;
        self
    }

    /// Set the migrations tracking table reference.
    ///
    /// PostgreSQL and MySQL/MariaDB accept `namespace.table`. Quote components
    /// containing literal dots with the dialect's identifier quotes. Components
    /// are validated and quoted without deleting or replacing characters.
    /// Unqualified native references resolve on each operation's connection;
    /// an explicit namespace keeps the same target when its defaults change.
    /// SQLite history always resides in `main` and also accepts `main.table`.
    pub fn table_name(mut self, name: impl Into<String>) -> Self {
        self.table_name = name.into();
        self
    }

    /// Plan a model migration while preserving this runner's tracking table.
    /// Snapshot names follow the introspector's namespace and quoting rules.
    /// Use this method when the runner has a custom tracking-table reference.
    #[allow(clippy::result_large_err)]
    pub fn schema_diff(
        &self,
        current: &crate::DatabaseSchema,
        expected: &crate::DatabaseSchema,
        policy: crate::diff::DestructivePolicy,
    ) -> Result<crate::diff::SchemaDiff, Error> {
        let (namespace, table) = self.history_table_parts(expected.dialect)?;
        Ok(crate::diff::SchemaDiffer::new(policy).diff_with_history(
            current,
            expected,
            namespace.as_deref(),
            &table,
        ))
    }

    fn history_table_parts(&self, dialect: Dialect) -> Result<(Option<String>, String), Error> {
        let (namespace, table) = crate::introspect::native_table_parts(&self.table_name, dialect)
            .filter(|(namespace, table)| {
                !table.contains('\0') && namespace.as_ref().is_none_or(|name| !name.contains('\0'))
            })
            .ok_or_else(|| {
                Error::Custom(format!(
                    "invalid migration history table reference: {:?}",
                    self.table_name
                ))
            })?;
        if dialect == Dialect::Sqlite
            && namespace
                .as_deref()
                .is_some_and(|name| !name.eq_ignore_ascii_case("main"))
        {
            return Err(Error::Custom(
                "SQLite migration history must reside in main".into(),
            ));
        }
        Ok((namespace, table))
    }

    async fn resolve_history_table<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<HistoryTable, Error> {
        let dialect = conn.dialect();
        let (namespace, table) = match self.history_table_parts(dialect) {
            Ok(parts) => parts,
            Err(error) => return Outcome::Err(error),
        };
        if dialect == Dialect::Sqlite {
            return match HistoryTable::new("main", &table, dialect) {
                Ok(history) => Outcome::Ok(history),
                Err(error) => Outcome::Err(error),
            };
        }
        let (sql, params) = if dialect == Dialect::Postgres {
            // Resolve an existing visible relation exactly as an unqualified
            // history query would. If it is absent, CREATE uses the explicit
            // namespace or current_schema(). Existing and new-table runners
            // consequently derive the same lock identity.
            (
                "SELECT COALESCE(n.nspname::text, $2::text, pg_catalog.current_schema()::text) AS namespace, \
                        COALESCE(c.relname::text, $3::text) AS table_name, \
                        c.relkind::text AS relation_kind, c.relpersistence::text AS persistence, \
                        COALESCE(chosen.oid = pg_catalog.pg_my_temp_schema() \
                          OR pg_catalog.pg_is_other_temp_schema(chosen.oid), false) AS temporary_namespace, \
                        pg_catalog.current_setting('max_identifier_length')::integer AS identifier_limit \
                 FROM (SELECT pg_catalog.to_regclass($1) AS oid) resolved \
                 LEFT JOIN pg_catalog.pg_class c ON c.oid = resolved.oid \
                 LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                 LEFT JOIN pg_catalog.pg_namespace chosen \
                   ON chosen.nspname::text = COALESCE(n.nspname::text, $2::text, pg_catalog.current_schema()::text)",
                vec![
                    Value::Text(crate::introspect::quote_table_reference(
                        &self.table_name,
                        dialect,
                    )),
                    namespace.clone().map_or(Value::Null, Value::Text),
                    Value::Text(table.clone()),
                ],
            )
        } else {
            // GET_LOCK is server-wide. Include the selected database, and use
            // the server's own case folding when table/database lookups do so.
            (
                "SELECT IF(@@lower_case_table_names = 0, COALESCE(?, DATABASE()), \
                           LOWER(COALESCE(?, DATABASE()))) AS namespace, \
                        IF(@@lower_case_table_names = 0, ?, LOWER(?)) AS table_name, \
                        @@lower_case_table_names AS table_case_mode",
                vec![
                    namespace.clone().map_or(Value::Null, Value::Text),
                    namespace.clone().map_or(Value::Null, Value::Text),
                    Value::Text(table.clone()),
                    Value::Text(table.clone()),
                ],
            )
        };
        let rows = match conn.query(cx, sql, &params).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        match decode_history_table(&rows, dialect, namespace.as_deref(), &table) {
            Ok(history) => Outcome::Ok(history),
            Err(error) => Outcome::Err(error),
        }
    }

    /// Validate the complete definition list before creating the history table,
    /// acquiring a server lock, or executing a migration. Duplicate IDs used to
    /// select the first definition twice and silently lose the second script.
    #[allow(clippy::result_large_err)]
    fn validate_definitions(&self) -> Result<(), Error> {
        if self.table_name.is_empty() {
            return Err(Error::Custom(
                "migration history table name is empty".into(),
            ));
        }
        let mut ids = HashSet::with_capacity(self.migrations.len());
        for migration in &self.migrations {
            if migration.id.trim().is_empty()
                || migration.id.contains('\0')
                || migration.id.chars().count() > 255
            {
                return Err(Error::Custom(
                    "migration IDs must contain 1 to 255 characters and no NUL".to_string(),
                ));
            }
            if !ids.insert(migration.id.as_str()) {
                return Err(Error::Custom(format!(
                    "duplicate migration ID `{}` in the runner; every migration needs a unique ID",
                    migration.id
                )));
            }
        }
        Ok(())
    }

    /// Ensure the migrations tracking table exists.
    ///
    /// The `id` column is `VARCHAR(255)` rather than `TEXT`: MySQL refuses a
    /// `TEXT` primary key without a key length, while SQLite and PostgreSQL treat
    /// `VARCHAR(255)` as text. Migration ids are short (timestamps or slugs).
    pub async fn init<C: Connection>(&self, cx: &Cx, conn: &C) -> Outcome<(), Error> {
        if let Err(error) = self.validate_definitions() {
            return Outcome::Err(error);
        }
        let history = match self.resolve_history_table(cx, conn).await {
            Outcome::Ok(history) => history,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        Self::init_history(cx, conn, &history).await
    }

    async fn init_history<C: Connection>(
        cx: &Cx,
        conn: &C,
        history: &HistoryTable,
    ) -> Outcome<(), Error> {
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {} (
                id VARCHAR(255) PRIMARY KEY,
                description TEXT NOT NULL,
                applied_at BIGINT NOT NULL,
                checksum VARCHAR(64) NOT NULL DEFAULT ''
            )",
            history.sql
        );

        match conn.execute(cx, &sql, &[]).await {
            Outcome::Ok(_) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        }
        if conn.dialect() == Dialect::Mysql {
            // MySQL can resolve a qualified name to a session TEMPORARY table
            // even when a durable table with the same name exists. SHOW CREATE
            // observes the same object as subsequent history reads and writes.
            let sql = format!("SHOW CREATE TABLE {}", history.sql);
            let rows = match conn.query(cx, &sql, &[]).await {
                Outcome::Ok(rows) => rows,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            };
            if rows.len() != 1
                || rows[0]
                    .get(1)
                    .and_then(Value::as_str)
                    .is_none_or(|definition| !definition.starts_with("CREATE TABLE "))
            {
                return Outcome::Err(Error::Custom(
                    "migration history must resolve to a durable table".into(),
                ));
            }
        }
        Outcome::Ok(())
    }

    /// Get the status of all migrations.
    pub async fn status<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<(String, MigrationStatus)>, Error> {
        if let Err(error) = self.validate_definitions() {
            return Outcome::Err(error);
        }
        let history = match self.resolve_history_table(cx, conn).await {
            Outcome::Ok(history) => history,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        self.history(cx, conn, &history)
            .await
            .map(|applied| self.status_from_history(&applied))
    }

    async fn history<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        history: &HistoryTable,
    ) -> Outcome<MigrationHistory, Error> {
        // First ensure table exists
        match Self::init_history(cx, conn, history).await {
            Outcome::Ok(()) => {}
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }

        // Query applied migrations
        let sql = format!("SELECT id, applied_at, checksum FROM {}", history.sql);
        let rows = match conn.query(cx, &sql, &[]).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        match decode_migration_history(&rows) {
            Ok(applied) => Outcome::Ok(applied),
            Err(error) => Outcome::Err(error),
        }
    }

    fn status_from_history(&self, applied: &MigrationHistory) -> Vec<(String, MigrationStatus)> {
        self.migrations
            .iter()
            .map(|m| {
                let status = match applied.get(&m.id) {
                    None => MigrationStatus::Pending,
                    Some(AppliedMigration {
                        at,
                        checksum: recorded,
                    }) => {
                        if m.matches_history(recorded) {
                            MigrationStatus::Applied { at: *at }
                        } else {
                            MigrationStatus::Drifted {
                                at: *at,
                                recorded: recorded.clone(),
                                current: m.checksum(),
                            }
                        }
                    }
                };
                (m.id.clone(), status)
            })
            .collect()
    }

    /// Preserve declaration-order tie breaking among supplied definitions, but
    /// never infer that a missing definition was applied before that candidate.
    /// Legacy timestamps have second resolution, so equal timestamps are
    /// ambiguous when any potentially newest definition is absent.
    #[allow(clippy::result_large_err)]
    fn rollback_target(&self, applied: &MigrationHistory) -> Result<Option<&Migration>, Error> {
        let latest = self
            .migrations
            .iter()
            .filter_map(|migration| applied.get(&migration.id).map(|record| (migration, record)))
            .max_by_key(|(_, record)| record.at);
        let known: HashSet<_> = self
            .migrations
            .iter()
            .map(|migration| migration.id.as_str())
            .collect();
        let missing = applied
            .iter()
            .filter(|(id, record)| {
                !known.contains(id.as_str())
                    && latest.is_none_or(|(_, latest)| record.at >= latest.at)
            })
            .map(|(id, _)| id.as_str())
            .min();
        if let Some(id) = missing {
            return Err(Error::Custom(format!(
                "cannot roll back: applied migration `{id}` has no supplied definition and may be the latest migration; restore the missing definition before rolling back"
            )));
        }
        let Some((migration, record)) = latest else {
            return Ok(None);
        };
        if !migration.matches_history(&record.checksum) {
            return Err(Error::Custom(format!(
                "migration `{}` was modified after it was applied; restore its original definition before rolling back",
                migration.id
            )));
        }
        Ok(Some(migration))
    }

    #[allow(clippy::result_large_err)]
    fn rollback_plan_to(
        &self, history: &MigrationHistory, id: &str, dialect: Dialect,
    ) -> Result<Vec<&Migration>, Error> {
        let target = history.get(id).ok_or_else(|| Error::Custom(format!(
            "cannot roll back to `{id}`: target is not applied"
        )))?;
        let mut ordered: Vec<_> = self.migrations.iter().enumerate().filter_map(|(ordinal, migration)| {
            let record = history.get(&migration.id)?;
            (record.at >= target.at).then_some((record.at, ordinal, migration, record))
        }).collect();
        // An unknown record tied with the target may be newer. Its DOWN script
        // and its declaration-order tie breaker are both unavailable.
        if ordered.len() != history.values().filter(|record| record.at >= target.at).count() {
            return Err(Error::Custom(format!(
                "cannot roll back to `{id}`: missing definition for a potentially newer applied migration"
            )));
        }
        ordered.sort_unstable_by_key(|(at, ordinal, _, _)| std::cmp::Reverse((*at, *ordinal)));
        let mut plan = Vec::new();
        for (_, _, migration, record) in ordered {
            if !migration.matches_history(&record.checksum) {
                return Err(Error::Custom(format!("migration `{}` was modified after it was applied", migration.id)));
            }
            if migration.id == id {
                return Ok(plan);
            }
            if split_statements_with_dialect(&migration.down, dialect).iter().any(|sql| {
                without_leading_comments(sql, dialect).trim() == IRREVERSIBLE_DOWN
            }) {
                return Err(Error::Custom(format!("migration `{}` has no automatic inverse", migration.id)));
            }
            plan.push(migration);
        }
        Err(Error::Custom(format!("unknown migration target `{id}`")))
    }

    /// Run one migration script (its statements one at a time) and then the
    /// tracking-table statement, in one transaction where the dialect has
    /// transactional DDL.
    async fn run_script<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        migration: &Migration,
        direction: ScriptDirection,
        history: &HistoryTable,
        record: (&str, &[Value]),
    ) -> Outcome<bool, Error> {
        let (record_sql, record_params) = record;
        let id = migration.id.as_str();
        let script = match direction {
            ScriptDirection::Up => migration.up.as_str(),
            ScriptDirection::Down => migration.down.as_str(),
        };
        let direction_kind = direction;
        let direction = direction.name();
        let dialect = conn.dialect();
        let statements = split_statements_with_dialect(script, dialect);
        if statements.iter().any(|statement| {
            without_leading_comments(statement, dialect).trim()
                == UNSUPPORTED_INHERITED_FK_DEFERRABILITY
        }) {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} contains a foreign-key checking policy incompatible with its inheritance mapping"
            )));
        }
        if statements.iter().any(|statement| {
            without_leading_comments(statement, dialect).trim() == UNSUPPORTED_FK_DEFERRABILITY
        }) {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} contains a foreign-key checking policy unsupported by this database"
            )));
        }
        if statements.iter().any(|statement| {
            without_leading_comments(statement, dialect).trim() == UNSUPPORTED_POSTGRES_COLUMN
        }) {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} contains incomplete or conflicting PostgreSQL column attributes, or an explicit generation/identity/collation policy change that requires a hand-written migration"
            )));
        }
        if statements.iter().any(|statement| {
            without_leading_comments(statement, dialect).trim() == crate::ddl::UNSUPPORTED_SQLITE_CONFLICT
        }) {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} cannot preserve a SQLite ON CONFLICT constraint; provide an explicit migration"
            )));
        }
        if statements.iter().any(|statement| {
            without_leading_comments(statement, dialect).trim() == UNSUPPORTED_SQLITE_COLUMN
        }) {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} changes a declared SQLite column collation; use a hand-written migration for this explicit column policy"
            )));
        }
        if statements.iter().any(|statement| {
            without_leading_comments(statement, dialect).trim() == UNSUPPORTED_UNIQUE_DEFINITION
        }) {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} contains unsupported native UNIQUE options or incomplete constraint metadata"
            )));
        }
        if statements.iter().any(|statement| {
            without_leading_comments(statement, dialect).trim() == UNSUPPORTED_MYSQL_COLUMN
        }) {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} cannot safely reconstruct a MySQL column; supply its complete source snapshot and supported native attributes, or use a hand-written migration for an explicit native column-policy change"
            )));
        }
        if statements
            .iter()
            .any(|s| without_leading_comments(s, dialect).trim() == UNSUPPORTED_INDEX_DEFINITION)
        {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} contains an index definition for another dialect or incomplete index metadata"
            )));
        }
        if statements
            .iter()
            .any(|s| without_leading_comments(s, dialect).trim() == UNSUPPORTED_CHECK_CONSTRAINTS)
        {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} cannot safely alter CHECK constraints: verify source definitions and native names; MySQL CHECK/column changes mixed with other DDL require an explicit atomic ALTER TABLE"
            )));
        }
        if statements
            .iter()
            .any(|s| without_leading_comments(s, dialect).trim() == UNSUPPORTED_TABLE_IDENTITY)
        {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} has ambiguous, duplicated or invalid table identities; supply the default namespace and unique table names"
            )));
        }
        if statements.iter().any(|s| {
            without_leading_comments(s, dialect).trim() == UNSUPPORTED_SQLITE_GENERATED_KEY
        }) {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} requires an explicit SQLite migration: an existing primary key is not the INTEGER PRIMARY KEY rowid alias requested for generated IDs"
            )));
        }
        if statements
            .iter()
            .any(|s| without_leading_comments(s, dialect).trim() == UNSUPPORTED_PK_REORDER)
        {
            let reason = match dialect {
                sqlmodel_core::Dialect::Sqlite => {
                    "SQLite requires an explicit migration to preserve table declarations and referenced row identities"
                }
                sqlmodel_core::Dialect::Mysql => {
                    "MySQL requires an explicit migration to preserve incoming foreign keys and resolve temporary table shadows"
                }
                sqlmodel_core::Dialect::Postgres => {
                    "the original and requested keys must contain the same distinct columns"
                }
            };
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} cannot reorder the primary key: {reason}"
            )));
        }
        if statements
            .iter()
            .any(|s| without_leading_comments(s, dialect).trim() == UNSUPPORTED_COMPOSITE_FK)
        {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` {direction} contains an invalid or incomplete composite foreign key change or unsupported PostgreSQL foreign-key policy"
            )));
        }
        if matches!(direction_kind, ScriptDirection::Down)
            && statements
                .iter()
                .any(|s| without_leading_comments(s, dialect).trim() == IRREVERSIBLE_DOWN)
        {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` cannot be rolled back automatically: at least one schema operation has no inverse"
            )));
        }
        let rebuild_body = if conn.dialect() == sqlmodel_core::Dialect::Sqlite {
            match sqlite_rebuild_body(&statements) {
                Ok(body) => body,
                Err(reason) => {
                    return Outcome::Err(Error::Custom(format!(
                        "migration `{id}` {direction} has an invalid generated SQLite rebuild envelope: {reason}"
                    )));
                }
            }
        } else {
            None
        };
        let sqlite_rebuild = rebuild_body.is_some();
        let executable = rebuild_body.unwrap_or_else(|| {
            statements
                .iter()
                .enumerate()
                .map(|(index, statement)| ScriptGroup::statement(index, statement.as_str()))
                .collect()
        });
        // Only the generator's marked envelopes are absorbed. Hand-written
        // self-managed scripts still run as written, recording history after
        // their own transaction boundaries.
        let owns_transaction = executable
            .iter()
            .flat_map(|group| &group.statements)
            .any(|(_, statement)| statement_controls_transaction(statement, dialect));
        if conn.dialect().supports_transactional_ddl() && !owns_transaction {
            // On SQLite take the write lock at BEGIN (IMMEDIATE) so two
            // runners serialize here instead of conflicting at COMMIT.
            let options = if conn.dialect() == sqlmodel_core::Dialect::Sqlite {
                TransactionOptions::default().with_mode(TransactionMode::Immediate)
            } else {
                TransactionOptions::default()
            };
            let transaction = if sqlite_rebuild {
                // The driver owns FK suppression and restoration. Its guard
                // restores the original setting even if this future is dropped
                // or cancellation prevents an explicit rollback from running.
                conn.begin_schema_change(cx).await
            } else {
                conn.begin_with_options(cx, options).await
            };
            let mut tx = match transaction {
                Outcome::Ok(tx) => tx,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };
            // Re-check under the lock: another runner may have applied (or
            // rolled back) this migration between our status read and BEGIN.
            let table = &history.sql;
            let (check_sql, check_params) = match direction_kind {
                ScriptDirection::Up => (
                    format!(
                        "SELECT id, applied_at, checksum FROM {table} WHERE id = {}",
                        dialect.placeholder(1)
                    ),
                    vec![Value::Text(id.to_string())],
                ),
                ScriptDirection::Down => (
                    format!("SELECT id, applied_at, checksum FROM {table}"),
                    Vec::new(),
                ),
            };
            let history = match tx.query(cx, &check_sql, &check_params).await {
                Outcome::Ok(rows) => match decode_migration_history(&rows) {
                    Ok(history) => history,
                    Err(error) => {
                        let _ = tx.rollback(cx).await;
                        return Outcome::Err(error);
                    }
                },
                Outcome::Err(e) => {
                    let _ = tx.rollback(cx).await;
                    return Outcome::Err(e);
                }
                Outcome::Cancelled(r) => {
                    let _ = tx.rollback(cx).await;
                    return Outcome::Cancelled(r);
                }
                Outcome::Panicked(p) => {
                    let _ = tx.rollback(cx).await;
                    return Outcome::Panicked(p);
                }
            };
            let recorded = history.get(id);
            let already_done = match direction_kind {
                ScriptDirection::Up => recorded.is_some(),
                ScriptDirection::Down => recorded.is_none(),
            };
            if let Some(record) = recorded {
                if !migration.matches_history(&record.checksum) {
                    let _ = tx.rollback(cx).await;
                    return Outcome::Err(Error::Custom(format!(
                        "migration `{id}` was modified after it was applied; refusing {direction}"
                    )));
                }
                if matches!(direction_kind, ScriptDirection::Down) {
                    let target = self.rollback_target(&history);
                    let error = match target {
                        Ok(Some(target)) if target.id == id => None,
                        Ok(_) => Some(Error::Custom(format!(
                            "migration history changed while planning rollback of `{id}`; retry with current definitions"
                        ))),
                        Err(error) => Some(error),
                    };
                    if let Some(error) = error {
                        let _ = tx.rollback(cx).await;
                        return Outcome::Err(error);
                    }
                }
            }
            if already_done {
                return tx.rollback(cx).await.map(|()| false);
            }
            for group in &executable {
                match execute_migration_group(cx, &mut tx, id, direction, group).await {
                    Outcome::Ok(()) => {}
                    Outcome::Err(e) => {
                        let _ = tx.rollback(cx).await;
                        return Outcome::Err(e);
                    }
                    Outcome::Cancelled(r) => {
                        let _ = tx.rollback(cx).await;
                        return Outcome::Cancelled(r);
                    }
                    Outcome::Panicked(p) => {
                        let _ = tx.rollback(cx).await;
                        return Outcome::Panicked(p);
                    }
                }
            }
            match tx.execute(cx, record_sql, record_params).await {
                Outcome::Ok(_) => {}
                Outcome::Err(e) => {
                    let _ = tx.rollback(cx).await;
                    return Outcome::Err(e);
                }
                Outcome::Cancelled(r) => {
                    let _ = tx.rollback(cx).await;
                    return Outcome::Cancelled(r);
                }
                Outcome::Panicked(p) => {
                    let _ = tx.rollback(cx).await;
                    return Outcome::Panicked(p);
                }
            }
            if sqlite_rebuild {
                // Validate after every write, including any custom history
                // table constraints or triggers, while rollback is possible.
                let check = "PRAGMA foreign_key_check";
                match tx.query(cx, check, &[]).await {
                    Outcome::Ok(rows) if rows.is_empty() => {}
                    Outcome::Ok(rows) => {
                        let _ = tx.rollback(cx).await;
                        return Outcome::Err(migration_error(
                            id,
                            direction,
                            statements.len(),
                            check,
                            Error::Custom(format!(
                                "SQLite foreign_key_check reported {} violation(s)",
                                rows.len()
                            )),
                        ));
                    }
                    Outcome::Err(error) => {
                        let _ = tx.rollback(cx).await;
                        return Outcome::Err(migration_error(
                            id,
                            direction,
                            statements.len(),
                            check,
                            error,
                        ));
                    }
                    Outcome::Cancelled(reason) => {
                        let _ = tx.rollback(cx).await;
                        return Outcome::Cancelled(reason);
                    }
                    Outcome::Panicked(payload) => {
                        let _ = tx.rollback(cx).await;
                        return Outcome::Panicked(payload);
                    }
                }
            }
            return tx.commit(cx).await.map(|()| true);
        }

        // No transactional DDL (MySQL): statements before a failure stay
        // applied and no tracking row is written; see `migrate`.
        for &(index, statement) in executable.iter().flat_map(|group| &group.statements) {
            match conn.execute(cx, statement, &[]).await {
                Outcome::Ok(_) => {}
                Outcome::Err(e) => {
                    return Outcome::Err(migration_error(id, direction, index, statement, e));
                }
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }
        conn.execute(cx, record_sql, record_params)
            .await
            .map(|_| true)
    }

    /// Take the migration lock: `pg_advisory_lock` on PostgreSQL and
    /// `GET_LOCK` on MySQL, both session-level and held until
    /// [`Self::release_lock`]. SQLite has no server to hold a lock; there the
    /// database file lock and the tracking table's primary key keep a second
    /// runner from applying a migration twice, but it fails instead of
    /// waiting (see [`Self::migrate`]).
    /// The statement that tries to take the migration lock on `dialect`, with
    /// its parameters: `pg_try_advisory_lock(key)` (non-blocking; polled by
    /// [`Self::acquire_lock`]) or `GET_LOCK(name, seconds)` with the configured
    /// timeout. `None` on SQLite, which holds no server lock.
    fn lock_statement(
        &self,
        dialect: sqlmodel_core::Dialect,
        history: &HistoryTable,
    ) -> Option<(String, Vec<Value>)> {
        match dialect {
            sqlmodel_core::Dialect::Postgres => {
                #[allow(clippy::cast_possible_wrap)] // any bigint is a valid key
                let key = history.lock_key as i64;
                Some((
                    "SELECT pg_try_advisory_lock($1)".to_string(),
                    vec![Value::BigInt(key)],
                ))
            }
            sqlmodel_core::Dialect::Mysql => {
                let name = format!("sqlmodel_migrate_{:016x}", history.lock_key);
                let seconds = i64::try_from(self.lock_timeout.as_secs()).unwrap_or(i64::MAX);
                Some((
                    "SELECT GET_LOCK(?, ?)".to_string(),
                    vec![Value::Text(name), Value::BigInt(seconds)],
                ))
            }
            sqlmodel_core::Dialect::Sqlite => None,
        }
    }

    async fn acquire_lock<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<(MigrationLease, HistoryTable), Error> {
        if let Err(error) = self.history_table_parts(conn.dialect()) {
            return Outcome::Err(error);
        }
        let lease = match conn.acquire_migration_lease(cx).await {
            Outcome::Ok(lease) => lease,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        let history = match self.resolve_history_table(cx, conn).await {
            Outcome::Ok(history) => history,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        let dialect = conn.dialect();
        let Some((sql, params)) = self.lock_statement(dialect, &history) else {
            return Outcome::Ok((lease, history));
        };
        let deadline = Instant::now() + self.lock_timeout;
        loop {
            let rows = match conn.query(cx, &sql, &params).await {
                Outcome::Ok(rows) => rows,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };
            let granted = match lock_acknowledgement(&rows, dialect, "acquire") {
                Ok(granted) => granted,
                Err(error) => return Outcome::Err(error),
            };
            if granted {
                return Outcome::Ok((lease, history));
            }
            // MySQL already waited inside GET_LOCK; PostgreSQL's try-lock
            // returns at once, so poll until the deadline.
            if dialect != sqlmodel_core::Dialect::Postgres || Instant::now() >= deadline {
                return Outcome::Err(Error::Custom(format!(
                    "could not acquire the migration lock for `{}` within {:?}; \
                     another runner is still migrating this database",
                    history.sql, self.lock_timeout
                )));
            }
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            asupersync::time::sleep(cx.now(), Duration::from_millis(100)).await;
        }
    }

    /// Keep the driver owner armed until the server confirms release. If the
    /// query cannot run (including an already-cancelled Cx), dropping the owner
    /// disconnects the physical session and prevents pooled/shared reuse.
    async fn release_lock<C: Connection>(
        cx: &Cx,
        conn: &C,
        lease: MigrationLease,
        history: &HistoryTable,
    ) -> Outcome<(), Error> {
        let dialect = conn.dialect();
        let (sql, params) = match dialect {
            sqlmodel_core::Dialect::Postgres => {
                #[allow(clippy::cast_possible_wrap)]
                let key = history.lock_key as i64;
                ("SELECT pg_advisory_unlock($1)", vec![Value::BigInt(key)])
            }
            sqlmodel_core::Dialect::Mysql => {
                let name = format!("sqlmodel_migrate_{:016x}", history.lock_key);
                ("SELECT RELEASE_LOCK(?)", vec![Value::Text(name)])
            }
            sqlmodel_core::Dialect::Sqlite => {
                lease.release();
                return Outcome::Ok(());
            }
        };
        let rows = match conn.query(cx, sql, &params).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        match lock_acknowledgement(&rows, dialect, "release") {
            Ok(true) => {
                lease.release();
                Outcome::Ok(())
            }
            Ok(false) => Outcome::Err(Error::Custom(format!(
                "server did not acknowledge migration lock release for `{}`; connection abandoned",
                history.sql
            ))),
            Err(error) => Outcome::Err(error),
        }
    }

    /// Apply all pending migrations, in order, and return the ids applied.
    ///
    /// Only one runner at a time migrates a given database: on PostgreSQL and
    /// MySQL the call holds a server-side lock keyed by the tracking table
    /// (`pg_try_advisory_lock` polled / `GET_LOCK`, waiting up to
    /// [`Self::lock_timeout`], two minutes by default),
    /// so a second runner waits and then finds nothing pending. SQLite has no
    /// server to hold such a lock; a second runner there fails on the database
    /// file lock or the tracking table's primary key instead of waiting, and
    /// can simply be run again. Either way no migration is applied twice.
    /// A driver-owned lease is armed before lock acquisition. Cancellation,
    /// dropped futures, or an unacknowledged unlock disconnect the physical
    /// native session; that connection must be replaced before further use.
    /// Overlapping runners on shared handles to one session are rejected.
    ///
    /// Each migration's statements are split on top-level semicolons (see
    /// [`split_statements`]) and run one at a time: the PostgreSQL extended
    /// protocol and MySQL's text protocol do not accept several statements in
    /// one `execute`, so a multi-statement migration such as the output of
    /// [`Migration::from_operations`] would otherwise never run there.
    ///
    /// On dialects with transactional DDL (PostgreSQL, SQLite) a migration and
    /// its tracking row are applied in one transaction: a failing statement
    /// rolls the whole migration back and the database is unchanged. On MySQL
    /// every DDL statement commits implicitly, so a failing statement leaves the
    /// statements before it applied and writes no tracking row; the error names
    /// the migration and the statement, and the next `migrate` runs the
    /// migration again from its first statement. Write MySQL migrations so each
    /// statement can be repeated (`CREATE TABLE IF NOT EXISTS`, `DROP ... IF
    /// EXISTS`) or keep one DDL statement per migration.
    ///
    /// Newly generated SQLite rebuild envelopes carry an ownership marker.
    /// All their bodies, ordinary statements in the same migration, the
    /// foreign-key validation, and the tracking row share one transaction.
    /// The driver restores the connection's original foreign-key setting on
    /// commit, error, cancellation, or dropped futures. Unmarked hand-written
    /// transaction scripts retain their own boundaries and record history
    /// after the script; the runner does not reinterpret legacy SQL as owned.
    ///
    /// Refuses to run while any applied migration is
    /// [`MigrationStatus::Drifted`].
    pub async fn migrate<C: Connection>(&self, cx: &Cx, conn: &C) -> Outcome<Vec<String>, Error> {
        self.apply_prefix(cx, conn, self.migrations.len()).await
    }

    /// Apply pending migrations through the specified ID, in declaration order.
    /// Later migrations are left alone, including any already applied. Drift
    /// checks still cover every supplied definition. Returns the IDs applied.
    pub async fn migrate_through<C: Connection>(
        &self, cx: &Cx, conn: &C, id: &str,
    ) -> Outcome<Vec<String>, Error> {
        let Some(position) = self.migrations.iter().position(|m| m.id == id) else {
            return Outcome::Err(Error::Custom(format!("unknown migration target `{id}`")));
        };
        self.apply_prefix(cx, conn, position + 1).await
    }

    async fn apply_prefix<C: Connection>(
        &self, cx: &Cx, conn: &C, count: usize,
    ) -> Outcome<Vec<String>, Error> {
        if let Err(error) = self.validate_definitions() {
            return Outcome::Err(error);
        }
        let (lease, history) = match self.acquire_lock(cx, conn).await {
            Outcome::Ok(locked) => locked,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let result = self.migrate_locked(cx, conn, &history, count).await;
        let release = Self::release_lock(cx, conn, lease, &history).await;
        finish_migration_lock(result, release)
    }

    /// [`Self::migrate`] with the lock already held.
    async fn migrate_locked<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        history: &HistoryTable,
        count: usize,
    ) -> Outcome<Vec<String>, Error> {
        let status = match self.history(cx, conn, history).await {
            Outcome::Ok(applied) => self.status_from_history(&applied),
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        // Refuse to run anything while an applied migration no longer matches
        // what was applied: the history is no longer trustworthy.
        if let Some((
            id,
            MigrationStatus::Drifted {
                recorded, current, ..
            },
        )) = status
            .iter()
            .find(|(_, s)| matches!(s, MigrationStatus::Drifted { .. }))
        {
            return Outcome::Err(Error::Custom(format!(
                "migration `{id}` was modified after it was applied (recorded checksum \
                 {recorded}, current {current}); refusing to run migrations"
            )));
        }

        let mut applied = Vec::new();

        for (migration, (id, s)) in self.migrations.iter().zip(status).take(count) {
            if s == MigrationStatus::Pending {

                // The tracking row. Placeholders must follow the connection's
                // dialect: MySQL rejects `$1`, and SQLite only accepted it by treating
                // `$1` as a named parameter.
                let dialect = conn.dialect();
                let record_sql = format!(
                    "INSERT INTO {} (id, description, applied_at, checksum) VALUES ({}, {}, {}, {})",
                    history.sql,
                    dialect.placeholder(1),
                    dialect.placeholder(2),
                    dialect.placeholder(3),
                    dialect.placeholder(4)
                );
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs() as i64);
                let record_params = [
                    Value::Text(migration.id.clone()),
                    Value::Text(migration.description.clone()),
                    Value::BigInt(now),
                    Value::Text(migration.checksum()),
                ];

                match self
                    .run_script(
                        cx,
                        conn,
                        migration,
                        ScriptDirection::Up,
                        history,
                        (&record_sql, &record_params),
                    )
                    .await
                {
                    Outcome::Ok(true) => applied.push(id),
                    // Another runner got there first; nothing to do.
                    Outcome::Ok(false) => {}
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                }
            }
        }

        Outcome::Ok(applied)
    }

    /// Roll back the last applied migration and return its id, or `None` when
    /// nothing is applied. Holds the same lock as [`Self::migrate`].
    ///
    /// Refuses to execute an edited migration or skip a potentially newer
    /// applied migration whose definition is absent. Restore the original
    /// definitions before rolling back. Earlier unlisted history is permitted
    /// only when its timestamps are strictly older than the rollback target.
    pub async fn rollback<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Option<String>, Error> {
        self.rollback_range(cx, conn, None).await.map(|mut ids| ids.pop())
    }

    /// Undo all migrations applied after `id`, keeping the target applied.
    /// Returns the IDs actually undone, newest first. Known drift, an absent
    /// definition in the rollback range, and generated irreversible migrations
    /// are rejected before the first DOWN script. Each successful migration
    /// keeps the same commit boundary as a single rollback and can be resumed
    /// after a later script fails.
    pub async fn rollback_to<C: Connection>(
        &self, cx: &Cx, conn: &C, id: &str,
    ) -> Outcome<Vec<String>, Error> {
        if !self.migrations.iter().any(|m| m.id == id) {
            return Outcome::Err(Error::Custom(format!("unknown migration target `{id}`")));
        }
        self.rollback_range(cx, conn, Some(id)).await
    }

    async fn rollback_range<C: Connection>(
        &self, cx: &Cx, conn: &C, stop: Option<&str>,
    ) -> Outcome<Vec<String>, Error> {
        if let Err(error) = self.validate_definitions() {
            return Outcome::Err(error);
        }
        let (lease, history) = match self.acquire_lock(cx, conn).await {
            Outcome::Ok(locked) => locked,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let result = self.rollback_locked(cx, conn, &history, stop).await;
        let release = Self::release_lock(cx, conn, lease, &history).await;
        finish_migration_lock(result, release)
    }

    /// [`Self::rollback`] with the lock already held.
    async fn rollback_locked<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        history_table: &HistoryTable,
        stop: Option<&str>,
    ) -> Outcome<Vec<String>, Error> {
        let history = match self.history(cx, conn, history_table).await {
            Outcome::Ok(history) => history,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        let plan = match stop {
            Some(id) => self.rollback_plan_to(&history, id, conn.dialect()),
            None => self.rollback_target(&history).map(|one| one.into_iter().collect()),
        };
        let plan = match plan {
            Ok(plan) => plan,
            Err(error) => return Outcome::Err(error),
        };
        let delete_sql = format!(
            "DELETE FROM {} WHERE id = {}",
            history_table.sql,
            conn.dialect().placeholder(1)
        );
        let mut undone = Vec::new();
        for migration in plan {
            match self.run_script(
                cx, conn, migration, ScriptDirection::Down, history_table,
                (&delete_sql, &[Value::Text(migration.id.clone())]),
            ).await {
                Outcome::Ok(true) => undone.push(migration.id.clone()),
                Outcome::Ok(false) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }
        Outcome::Ok(undone)
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn target_rollback_checks_irreversible_scripts_and_actual_application_order() {
        let definitions: Vec<_> = ["a", "b", "c", "d"].iter().map(|id| {
            Migration::new(*id, *id, "SELECT 1", if *id == "b" { IRREVERSIBLE_DOWN } else { "SELECT 2" })
        }).collect();
        // The database applied b before a. When a and c tie, their declaration
        // order determines which one a single rollback would select first.
        let history: MigrationHistory = definitions.iter().zip([20, 10, 20, 40]).map(|(m, at)| {
            (m.id.clone(), AppliedMigration { at, checksum: m.checksum() })
        }).collect();
        let mut runner = MigrationRunner::new(definitions);
        let plan = runner.rollback_plan_to(&history, "a", Dialect::Sqlite).unwrap();
        assert_eq!(plan.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(), ["d", "c"]);
        // A generated irreversible operation inside the range rejects the
        // whole plan, even though d has a valid inverse.
        runner.migrations[2].down = IRREVERSIBLE_DOWN.into();
        let mut history = history;
        history.get_mut("c").unwrap().checksum = runner.migrations[2].checksum();
        assert!(runner.rollback_plan_to(&history, "a", Dialect::Sqlite).is_err());
    }

    #[test]
    fn test_new_version_format() {
        let version = Migration::new_version();
        // Should be 14 characters: YYYYMMDDHHMMSS
        assert_eq!(version.len(), 14);
        // Should be all digits
        assert!(version.chars().all(|c| c.is_ascii_digit()));
        // Year should be reasonable (2020-2100)
        let year: i32 = version[0..4].parse().unwrap();
        assert!((2020..=2100).contains(&year));
    }

    #[test]
    fn test_version_ordering() {
        // Test that version strings are lexicographically sortable
        // by comparing fixed timestamps rather than relying on wall clock
        let v1 = "20250101_000000";
        let v2 = "20250101_000001";
        let v3 = "20250102_000000";

        // Same day, later second
        assert!(v2 > v1);
        // Next day is always greater
        assert!(v3 > v2);
        // Format is sortable by string comparison
        assert!(v3 > v1);
    }

    #[test]
    fn test_migration_new() {
        let m = Migration::new(
            "001",
            "Create users table",
            "CREATE TABLE users",
            "DROP TABLE users",
        );
        assert_eq!(m.id, "001");
        assert_eq!(m.description, "Create users table");
        assert_eq!(m.up, "CREATE TABLE users");
        assert_eq!(m.down, "DROP TABLE users");
    }

    #[test]
    fn test_migration_from_operations() {
        use crate::ddl::SqliteDdlGenerator;
        use crate::introspect::{ColumnInfo, ParsedSqlType, TableInfo};

        let table = TableInfo {
            name: "heroes".to_string(),
            columns: vec![
                ColumnInfo {
                    name: "id".to_string(),
                    sql_type: "INTEGER".to_string(),
                    parsed_type: ParsedSqlType::parse("INTEGER"),
                    sqlite_collation: None,
                    sqlite_generated: None,
                    mysql: None,
                    postgres: None,
                    nullable: false,
                    default: None,
                    primary_key: true,
                    auto_increment: true,
                    comment: None,
                },
                ColumnInfo {
                    name: "name".to_string(),
                    sql_type: "TEXT".to_string(),
                    parsed_type: ParsedSqlType::parse("TEXT"),
                    sqlite_collation: None,
                    sqlite_generated: None,
                    mysql: None,
                    postgres: None,
                    nullable: false,
                    default: None,
                    primary_key: false,
                    auto_increment: false,
                    comment: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            foreign_keys: Vec::new(),
            unique_constraints: Vec::new(),
            check_constraints: Vec::new(),
            indexes: Vec::new(),
            comment: None,
            sqlite_autoincrement: false,
            sqlite_strict: false,
            sqlite_without_rowid: false,
            sqlite_inline_desc_pk: None,
            sqlite_conflict_policies: Default::default(),
        };

        let ops = vec![crate::diff::SchemaOperation::CreateTable(table)];
        let ddl = SqliteDdlGenerator;
        let m = Migration::from_operations(&ops, &ddl, "Create heroes table");

        assert!(!m.id.is_empty());
        assert_eq!(m.description, "Create heroes table");
        assert!(m.up.contains("CREATE TABLE"));
        assert!(m.up.contains("heroes"));
        assert!(m.down.contains("DROP TABLE"));
    }

    #[test]
    fn test_is_leap_year() {
        assert!(!is_leap_year(2023)); // Not divisible by 4
        assert!(is_leap_year(2024)); // Divisible by 4
        assert!(!is_leap_year(2100)); // Divisible by 100 but not 400
        assert!(is_leap_year(2000)); // Divisible by 400
    }

    #[test]
    fn test_migration_format_default() {
        assert_eq!(MigrationFormat::default(), MigrationFormat::Sql);
    }

    #[test]
    fn test_migration_writer_new() {
        let writer = MigrationWriter::new("/tmp/migrations");
        assert_eq!(writer.migrations_dir(), Path::new("/tmp/migrations"));
        assert_eq!(writer.format(), MigrationFormat::Sql);
    }

    #[test]
    fn test_migration_writer_with_format() {
        let writer = MigrationWriter::new("/tmp/migrations").with_format(MigrationFormat::Rust);
        assert_eq!(writer.format(), MigrationFormat::Rust);
    }

    #[test]
    fn test_filename_sanitization() {
        let writer = MigrationWriter::new("/tmp");
        let m = Migration::new("20260127120000", "Create Users Table!!!", "", "");
        let filename = writer.filename(&m);
        assert!(filename.starts_with("20260127120000_"));
        assert!(
            Path::new(&filename)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("sql"))
        );
        assert!(!filename.contains('!'));
        assert!(!filename.contains(' '));
    }

    #[test]
    fn test_filename_rust_format() {
        let writer = MigrationWriter::new("/tmp").with_format(MigrationFormat::Rust);
        let m = Migration::new("20260127120000", "Test migration", "", "");
        let filename = writer.filename(&m);
        assert!(
            Path::new(&filename)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("rs"))
        );
    }

    #[test]
    fn sql_documents_preserve_script_bytes_and_read_existing_writer_files() {
        let writer = MigrationWriter::new(".");
        let up = format!("SELECT 'quoted{}section';\n", SQL_DOWN);
        let m = Migration::new(
            "0001",
            "新表\nsecond line",
            up,
            "-- comment\r\nDROP TABLE t;\r",
        );
        let loaded = Migration::from_sql_document(&writer.format_sql(&m)).unwrap();
        assert_eq!((&loaded.id, &loaded.description), (&m.id, &m.description));
        assert_eq!((&loaded.up, &loaded.down), (&m.up, &m.down));
        assert_eq!(loaded.checksum(), m.checksum());

        let legacy = format!(
            "-- Migration: old\n-- Version: 01\n-- Generated: 1{SQL_UP}CREATE TABLE old(id){SQL_DOWN}-- DROP TABLE old\n"
        );
        for document in [legacy.clone(), legacy.replace('\n', "\r\n")] {
            let loaded = Migration::from_sql_document(&document).unwrap();
            assert_eq!(loaded.down, "DROP TABLE old");
            assert_eq!(loaded.up, "CREATE TABLE old(id)");
        }
        assert!(Migration::from_sql_document(&legacy.replace("-- DROP", "DROP")).is_err());
    }

    #[test]
    fn test_format_sql_structure() {
        let writer = MigrationWriter::new("/tmp");
        let m = Migration::new(
            "20260127120000",
            "Test migration",
            "CREATE TABLE test (id INT)",
            "DROP TABLE test",
        );
        let content = writer.format_sql(&m);

        // Check header
        assert!(content.contains("-- Migration: Test migration"));
        assert!(content.contains("-- Version: 20260127120000"));

        // Check UP section
        assert!(content.contains("-- ========== UP =========="));
        assert!(content.contains("CREATE TABLE test"));

        // Check DOWN section
        assert!(content.contains("-- ========== DOWN =========="));
        assert!(content.contains("DROP TABLE test"));
    }

    #[test]
    fn test_format_rust_structure() {
        let writer = MigrationWriter::new("/tmp").with_format(MigrationFormat::Rust);
        let m = Migration::new(
            "20260127120000",
            "Test migration",
            "CREATE TABLE test",
            "DROP TABLE test",
        );
        let content = writer.format_rust(&m);

        // Check module header
        assert!(content.contains("//! Auto-generated migration"));
        assert!(content.contains("//! Description: Test migration"));

        // Check import
        assert!(content.contains("use sqlmodel_schema::Migration"));

        // Check function
        assert!(content.contains("pub fn migration() -> Migration"));
        assert!(content.contains("Migration::new("));

        // Check SQL embedded
        assert!(content.contains("CREATE TABLE test"));
        assert!(content.contains("DROP TABLE test"));
    }

    #[test]
    fn test_filename_truncation() {
        let writer = MigrationWriter::new("/tmp");
        let long_desc = "a".repeat(100); // Very long description
        let m = Migration::new("20260127120000", &long_desc, "", "");
        let filename = writer.filename(&m);
        // Filename should be truncated to reasonable length
        assert!(filename.len() < 100);
    }

    #[test]
    fn split_statements_respects_quotes_comments_and_dollar_quoting() {
        assert_eq!(
            split_statements("CREATE TABLE a (id INT);\n\nINSERT INTO a VALUES (1);"),
            vec!["CREATE TABLE a (id INT)", "INSERT INTO a VALUES (1)"]
        );
        assert_eq!(split_statements("SELECT 1"), vec!["SELECT 1"]);
        assert_eq!(split_statements("   ;  ; \n"), Vec::<String>::new());
        assert_eq!(
            split_statements("/* Describe the /* token. */\nCREATE TABLE kept(id INTEGER);"),
            vec!["/* Describe the /* token. */\nCREATE TABLE kept(id INTEGER)"]
        );
        assert_eq!(
            split_statements("INSERT INTO t VALUES ('a;b', \"c;d\", `e;f`); SELECT 'it''s;'"),
            vec![
                "INSERT INTO t VALUES ('a;b', \"c;d\", `e;f`)",
                "SELECT 'it''s;'"
            ]
        );
        // Comments never split and are kept with the statement they precede;
        // a trailing comment-only fragment is dropped.
        assert_eq!(
            split_statements(
                "SELECT 1; -- trailing; comment\n/* block; comment */ SELECT 2; -- only a comment"
            ),
            vec![
                "SELECT 1",
                "-- trailing; comment\n/* block; comment */ SELECT 2"
            ]
        );
        assert_eq!(
            split_statements(
                "CREATE FUNCTION f() RETURNS int AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql; SELECT f()"
            ),
            vec![
                "CREATE FUNCTION f() RETURNS int AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql",
                "SELECT f()"
            ]
        );
        assert_eq!(
            split_statements("DO $body$ BEGIN PERFORM 1; END $body$; SELECT $1; SELECT 2"),
            vec![
                "DO $body$ BEGIN PERFORM 1; END $body$",
                "SELECT $1",
                "SELECT 2"
            ]
        );
        // `from_operations` output: statements joined with ";\n\n" plus a trailing ";".
        let m = Migration::new("1", "d", "A;\n\nB;", "");
        assert_eq!(split_statements(&m.up), vec!["A", "B"]);
    }

    #[test]
    fn mysql_executable_comments_remain_complete_server_gated_statements() {
        let statements = [
            "/*! CREATE TABLE executable (id INTEGER) */",
            "/*!40101 INSERT INTO executable VALUES (1) */",
            "/*M!100100 INSERT INTO executable VALUES (2) */",
            "/*!999999 INSERT INTO executable VALUES (3) */",
        ];
        let script = format!(
            "{}; /* ordinary trailing comment */",
            statements.join(";\n")
        );
        assert_eq!(
            split_statements_with_dialect(&script, Dialect::Mysql),
            statements
        );
        for statement in statements {
            assert_eq!(
                without_leading_comments(statement, Dialect::Mysql),
                statement
            );
        }
        for dialect in [Dialect::Sqlite, Dialect::Postgres] {
            assert!(split_statements_with_dialect(&script, dialect).is_empty());
        }

        let literal =
            "SELECT '/*! CREATE TABLE fake (id INT); */', '/*M!100100 DROP TABLE fake; */'";
        assert_eq!(
            split_statements_with_dialect(&format!("{literal};"), Dialect::Mysql),
            [literal]
        );
        assert!(split_statements_with_dialect(
            "/* ordinary /*! lookalike */; /*+ hint-only */; -- /*! ignored */\n# /*M! ignored */\n",
            Dialect::Mysql,
        ).is_empty());
        let pieces = "/*!50003 CREATE*/ /*!50003 TABLE pieces (id INT) */";
        assert_eq!(
            split_statements_with_dialect(&format!("{pieces};"), Dialect::Mysql),
            [pieces]
        );
        // Let the server reject malformed executable SQL; dropping it would
        // falsely mark the migration as applied without checking its body.
        for incomplete in ["/*! CREATE TABLE unfinished (id INT)", "/*M!100100 broken"] {
            assert_eq!(
                split_statements_with_dialect(incomplete, Dialect::Mysql),
                [incomplete]
            );
        }
    }

    #[test]
    fn mysql_line_comments_do_not_split_commented_sql_or_swallow_subtraction() {
        let protected = "SELECT 1 # do not execute ; DROP TABLE protected;\n";
        let script = format!("{protected}; SELECT 5--1; -- trailing ; ignored\nSELECT 9;");
        assert_eq!(
            split_statements_with_dialect(&script, Dialect::Mysql),
            [
                protected.trim(),
                "SELECT 5--1",
                "-- trailing ; ignored\nSELECT 9",
            ]
        );
        for prefix in ["# comment ;\n", "-- comment ;\n", "--\tcomment ;\n", "--\n"] {
            let sql = format!("{prefix}BEGIN");
            assert_eq!(without_leading_comments(&sql, Dialect::Mysql), "BEGIN");
            assert!(statement_controls_transaction(&sql, Dialect::Mysql));
        }
        assert_eq!(without_leading_comments("--1", Dialect::Mysql), "--1");
        assert_eq!(without_leading_comments("--", Dialect::Mysql), "");
        assert_eq!(
            without_leading_comments("# comment\rBEGIN", Dialect::Mysql),
            ""
        );
        assert!(split_statements_with_dialect("# comment\rBEGIN;", Dialect::Mysql).is_empty());
        assert_eq!(
            without_leading_comments("-- comment\rBEGIN", Dialect::Postgres),
            "BEGIN"
        );
        assert_eq!(
            split_statements_with_dialect("-- comment\rBEGIN;", Dialect::Postgres),
            ["-- comment\rBEGIN"]
        );
        for dialect in [Dialect::Sqlite, Dialect::Postgres] {
            assert_eq!(
                without_leading_comments("# preserved", dialect),
                "# preserved"
            );
            assert!(split_statements_with_dialect("--1; SELECT 2;", dialect).is_empty());
        }
    }

    #[test]
    fn postgres_escape_strings_keep_escaped_quotes_and_literal_continuations() {
        for statement in [
            r"SELECT E'quote\';still literal'",
            r"SELECT e'backslash\\'",
            r"SELECT E'doubled''quote;still literal'",
            concat!(r"SELECT E'first'", "\n", r"'quote\';still literal'"),
            concat!(
                r"SELECT e'first'",
                " -- separator ; ignored\r\n",
                r"'quote\';still literal'"
            ),
            r"SELECT E'first' || 'trailing\'",
            r"SELECT titleE'trailing\'",
            concat!("SELECT \u{0301}", r"E'trailing\'"),
            r"SELECT $$E'quote\';not executable;$$",
        ] {
            let script = format!("{statement}; SELECT 2;");
            assert_eq!(
                split_statements_with_dialect(&script, Dialect::Postgres),
                [statement, "SELECT 2"],
                "{script}"
            );
        }
        // Explicit escape syntax must not change ordinary string semantics or
        // assume MySQL's session-dependent NO_BACKSLASH_ESCAPES/ANSI_QUOTES modes.
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            assert_eq!(
                split_statements_with_dialect(r"SELECT 'trailing\'; SELECT 2;", dialect),
                [r"SELECT 'trailing\'", "SELECT 2"]
            );
        }
    }

    #[test]
    fn split_statements_keeps_sqlite_trigger_bodies_and_case_expressions() {
        let trigger = "CREATE TEMP TRIGGER [audit; trigger] AFTER INSERT ON items\n\
            BEGIN\n\
              INSERT INTO audit VALUES (CASE WHEN NEW.id > 0 THEN 'yes; END;' ELSE 'no' END);\n\
              -- a comment containing ; END; is not the delimiter\n\
              UPDATE audit SET label = 'changed;';\n\
            END";
        let script = format!("{trigger}; SELECT [name; column] FROM audit;");
        assert_eq!(
            split_statements(&script),
            vec![
                trigger.to_string(),
                "SELECT [name; column] FROM audit".into()
            ]
        );
        assert!(!statement_controls_transaction(trigger, Dialect::Sqlite));

        let second = "create /* keyword separator */ temporary trigger t \
            after update on items begin select CASE WHEN 1 THEN 2 ELSE 3 END; \
            select 'END'; /* ; END; */ end";
        let statements = split_statements(&format!("{second};{trigger};SELECT 9;"));
        assert_eq!(statements, vec![second, trigger, "SELECT 9"]);
        assert_eq!(split_statements(second), vec![second]);

        for trigger in [
            "CREATE TRIGGER pg_trigger AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit()",
            "CREATE TRIGGER pg_begin AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION begin()",
            "CREATE TRIGGER begin AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit()",
            "CREATE TRIGGER pg_table AFTER INSERT ON begin FOR EACH ROW EXECUTE FUNCTION audit()",
            "CREATE TRIGGER pg_table AFTER INSERT ON public.begin FOR EACH ROW EXECUTE FUNCTION audit()",
            "CREATE TRIGGER pg_comment AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION begin /* separator */ ()",
            "CREATE TRIGGER pg_line AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION begin -- separator\n()",
            "CREATE TRIGGER mysql_trigger BEFORE INSERT ON items FOR EACH ROW SET NEW.id = 1",
            "CREATE TRIGGER mysql_member BEFORE INSERT ON items FOR EACH ROW SET NEW.begin = 1",
        ] {
            assert_eq!(
                split_statements(&format!("{trigger}; SELECT 2;")),
                vec![trigger, "SELECT 2"]
            );
            assert_eq!(
                split_statements_with_dialect(&format!("{trigger}; SELECT 2;"), Dialect::Postgres),
                vec![trigger, "SELECT 2"]
            );
        }

        let named = "CREATE TRIGGER begin AFTER INSERT ON main.begin WHEN NEW.id > 0.5 \
            BEGIN SELECT CASE WHEN NEW.id > 1 THEN 2 ELSE 3 END; SELECT 4; END";
        assert_eq!(
            split_statements(&format!("{named}; SELECT 5;")),
            vec![named, "SELECT 5"]
        );
    }

    #[test]
    fn splitting_and_boundary_classification_share_dialect_comment_rules() {
        let flat = "/* Describe the /* token. */ BEGIN";
        for dialect in [Dialect::Sqlite, Dialect::Mysql] {
            let statements =
                split_statements_with_dialect(&format!("{flat}; SELECT 1; COMMIT;"), dialect);
            assert_eq!(statements, vec![flat, "SELECT 1", "COMMIT"]);
            assert!(statement_controls_transaction(&statements[0], dialect));
            assert_eq!(statement_keyword(&statements[0], dialect), "BEGIN");
        }
        assert_eq!(split_statements(&format!("{flat};")), vec![flat]);

        let nested = "/* outer /* ; BEGIN; */ still a comment ; */ BEGIN";
        let statements = split_statements_with_dialect(
            &format!("{nested}; SELECT 1; COMMIT;"),
            Dialect::Postgres,
        );
        assert_eq!(statements, vec![nested, "SELECT 1", "COMMIT"]);
        assert!(statement_controls_transaction(
            &statements[0],
            Dialect::Postgres
        ));
        assert_eq!(
            statement_keyword(&statements[0], Dialect::Postgres),
            "BEGIN"
        );

        let trigger = "CREATE TRIGGER begin AFTER INSERT ON begin FOR EACH ROW \
            EXECUTE FUNCTION begin /* outer /* nested */ still comment */ ()";
        assert_eq!(
            split_statements_with_dialect(&format!("{trigger}; SELECT 2;"), Dialect::Postgres),
            vec![trigger, "SELECT 2"]
        );
    }

    #[test]
    fn scripts_that_manage_their_own_transaction_are_detected() {
        for s in [
            "BEGIN",
            "begin transaction",
            "COMMIT",
            "END",
            "ROLLBACK",
            "  Begin;",
            "-- runner must keep this boundary\nBEGIN IMMEDIATE",
            "SAVEPOINT custom_step",
            "RELEASE custom_step",
            "START TRANSACTION",
        ] {
            for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
                assert!(statement_controls_transaction(s, dialect), "{s}");
            }
        }
        for s in [
            "CREATE TABLE t (id INT)",
            "PRAGMA foreign_keys=OFF",
            "DO $$ BEGIN PERFORM 1; END $$",
            "SELECT 'BEGIN'",
        ] {
            for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
                assert!(!statement_controls_transaction(s, dialect), "{s}");
            }
        }
    }

    #[test]
    fn generated_rebuilds_share_one_body_with_original_statement_indices() {
        let script = format!(
            "CREATE TABLE audit (id INT);\n\
             -- first generated rebuild\nPRAGMA foreign_keys=OFF;\n\
             {SQLITE_REBUILD_BEGIN};\n\
             CREATE TABLE replacement_a (id INT);\n\
             COMMIT;\nPRAGMA foreign_keys=ON;\n\
             INSERT INTO audit VALUES (1);\n\
             PRAGMA foreign_keys=OFF;\n{SQLITE_REBUILD_BEGIN};\n\
             CREATE TABLE replacement_b (id INT);\n\
             COMMIT;\nPRAGMA foreign_keys=ON;"
        );
        let statements = split_statements(&script);
        assert_eq!(
            sqlite_rebuild_body(&statements).unwrap().unwrap(),
            vec![
                ScriptGroup::statement(0, "CREATE TABLE audit (id INT)"),
                ScriptGroup {
                    statements: vec![(3, "CREATE TABLE replacement_a (id INT)")],
                    sqlite_rebuild: true,
                },
                ScriptGroup::statement(6, "INSERT INTO audit VALUES (1)"),
                ScriptGroup {
                    statements: vec![(9, "CREATE TABLE replacement_b (id INT)")],
                    sqlite_rebuild: true,
                },
            ]
        );
    }

    #[test]
    fn unmarked_self_managed_scripts_are_not_reclassified_as_rebuilds() {
        for script in [
            "PRAGMA foreign_keys=OFF; BEGIN; CREATE TABLE t (id INT); COMMIT; PRAGMA foreign_keys=ON;",
            "-- custom boundaries\nBEGIN; SELECT 1; COMMIT; BEGIN; SELECT 2; COMMIT;",
            "SELECT 'BEGIN /* sqlmodel:sqlite-rebuild:v1 */';",
            "/* BEGIN /* sqlmodel:sqlite-rebuild:v1 */ */ SELECT 1;",
        ] {
            assert_eq!(
                sqlite_rebuild_body(&split_statements(script)),
                Ok(None),
                "{script}"
            );
        }
    }

    #[test]
    fn malformed_marked_rebuilds_are_rejected_before_execution() {
        for script in [
            format!("{SQLITE_REBUILD_BEGIN}; SELECT 1; COMMIT; PRAGMA foreign_keys=ON"),
            format!(
                "PRAGMA foreign_keys=OFF; {SQLITE_REBUILD_BEGIN}; COMMIT; PRAGMA foreign_keys=ON"
            ),
            format!("PRAGMA foreign_keys=OFF; {SQLITE_REBUILD_BEGIN}; SELECT 1"),
            format!("PRAGMA foreign_keys=OFF; {SQLITE_REBUILD_BEGIN}; SELECT 1; COMMIT"),
            format!(
                "PRAGMA foreign_keys=OFF; {SQLITE_REBUILD_BEGIN}; SAVEPOINT nested; COMMIT; PRAGMA foreign_keys=ON"
            ),
            format!(
                "PRAGMA foreign_keys=OFF; {SQLITE_REBUILD_BEGIN}; PRAGMA foreign_keys=ON; COMMIT; PRAGMA foreign_keys=ON"
            ),
            format!(
                "PRAGMA foreign_keys=OFF; {SQLITE_REBUILD_BEGIN}; SELECT 1; COMMIT; PRAGMA foreign_keys=ON; BEGIN; SELECT 2; COMMIT"
            ),
        ] {
            assert!(
                sqlite_rebuild_body(&split_statements(&script)).is_err(),
                "{script}"
            );
        }
    }

    #[test]
    fn migration_error_names_migration_direction_and_statement() {
        let e = migration_error(
            "0004_partial",
            "up",
            2,
            "INSERT INTO missing (id) VALUES (1)",
            Error::Custom("no such table".into()),
        );
        let text = e.to_string();
        assert!(text.contains("0004_partial"), "{text}");
        assert!(text.contains("up failed at statement 3"), "{text}");
        assert!(text.contains("no such table"), "{text}");
        assert!(matches!(
            e,
            Error::Schema(sqlmodel_core::error::SchemaError {
                kind: sqlmodel_core::error::SchemaErrorKind::Migration,
                ..
            })
        ));
    }

    #[test]
    fn checksum_tracks_both_scripts_and_reads_legacy_forward_only_history() {
        let a = Migration::new(
            "0001",
            "create",
            "CREATE TABLE t (id INTEGER)",
            "DROP TABLE t",
        );
        let same = Migration::new(
            "0001",
            "other description",
            "CREATE TABLE t (id INTEGER)",
            "DROP TABLE t",
        );
        let edited = Migration::new(
            "0001",
            "create",
            "CREATE TABLE t (id BIGINT)",
            "DROP TABLE t",
        );
        assert!(a.checksum().starts_with("v2:"));
        assert_eq!(
            a.checksum(),
            same.checksum(),
            "changing the description does not change executable SQL"
        );
        assert_ne!(a.checksum(), edited.checksum(), "the up SQL does");
        let mut changed_down = a.clone();
        changed_down.down = "DELETE FROM protected_data".into();
        assert!(!changed_down.matches_history(&a.checksum()));
        let old = format!("{:016x}", Migration::sql_digest(&a.up));
        assert!(changed_down.matches_history(&old));
        assert!(!edited.matches_history(&old));
        assert_eq!(a.checksum(), a.checksum(), "deterministic");
    }

    #[test]
    fn test_migration_status_enum() {
        let pending = MigrationStatus::Pending;
        let applied = MigrationStatus::Applied { at: 1_234_567_890 };

        assert_eq!(pending, MigrationStatus::Pending);
        assert_ne!(pending, applied);

        assert!(matches!(
            applied,
            MigrationStatus::Applied { at } if at == 1_234_567_890
        ));
    }

    #[test]
    fn migration_lock_requires_complete_native_acknowledgements() {
        let row = |value| sqlmodel_core::Row::new(vec!["lock".into()], vec![value]);
        for operation in ["acquire", "release"] {
            for (dialect, yes, no) in [
                (Dialect::Postgres, Value::Bool(true), Value::Bool(false)),
                (Dialect::Mysql, Value::BigInt(1), Value::BigInt(0)),
            ] {
                assert!(lock_acknowledgement(&[row(yes.clone())], dialect, operation).unwrap());
                assert!(!lock_acknowledgement(&[row(no)], dialect, operation).unwrap());
                for rows in [
                    vec![],
                    vec![row(Value::Null)],
                    vec![row(Value::Text("1".into()))],
                    vec![row(Value::BigInt(2))],
                    vec![row(yes.clone()), row(yes.clone())],
                    vec![sqlmodel_core::Row::new(vec![], vec![])],
                    vec![sqlmodel_core::Row::new(
                        vec!["lock".into(), "extra".into()],
                        vec![yes.clone(), Value::Null],
                    )],
                ] {
                    assert!(lock_acknowledgement(&rows, dialect, operation).is_err());
                }
            }
            for (dialect, value) in [
                (Dialect::Postgres, Value::BigInt(1)),
                (Dialect::Postgres, Value::Int(0)),
                (Dialect::Mysql, Value::Bool(true)),
                (Dialect::Mysql, Value::Bool(false)),
            ] {
                assert!(lock_acknowledgement(&[row(value)], dialect, operation).is_err());
            }
        }
    }

    #[test]
    fn migration_unlock_failure_is_visible_without_replacing_the_primary_failure() {
        let cleanup_error = || Outcome::Err(Error::Custom("unlock was not acknowledged".into()));
        let failed_success = finish_migration_lock(Outcome::Ok(vec!["applied"]), cleanup_error());
        assert!(
            matches!(failed_success, Outcome::Err(error) if error.to_string().contains("unlock"))
        );

        let failed_migration: Outcome<(), Error> =
            Outcome::Err(Error::Custom("migration failed".into()));
        assert!(matches!(
            finish_migration_lock(failed_migration, cleanup_error()),
            Outcome::Err(error) if error.to_string() == "migration failed"
        ));
        let reason = asupersync::CancelReason::user("migration cancelled");
        assert!(matches!(
            finish_migration_lock(Outcome::<(), Error>::Cancelled(reason.clone()), cleanup_error()),
            Outcome::Cancelled(actual) if actual == reason
        ));
    }

    #[test]
    fn lock_statement_carries_the_configured_timeout() {
        let runner = MigrationRunner::new(vec![]);
        let history = HistoryTable::new("app", "_sqlmodel_migrations", Dialect::Mysql).unwrap();
        assert_eq!(runner.lock_timeout, DEFAULT_LOCK_TIMEOUT);
        let (sql, params) = runner
            .lock_statement(sqlmodel_core::Dialect::Mysql, &history)
            .expect("mysql locks");
        assert_eq!(sql, "SELECT GET_LOCK(?, ?)");
        assert_eq!(params[1], Value::BigInt(120), "default wait is two minutes");

        let quick = MigrationRunner::new(vec![]).lock_timeout(Duration::from_secs(5));
        let (_, params) = quick
            .lock_statement(sqlmodel_core::Dialect::Mysql, &history)
            .expect("mysql locks");
        assert_eq!(params[1], Value::BigInt(5));
        let (sql, params) = quick
            .lock_statement(sqlmodel_core::Dialect::Postgres, &history)
            .expect("postgres locks");
        assert_eq!(sql, "SELECT pg_try_advisory_lock($1)");
        assert!(matches!(params[0], Value::BigInt(_)));
        assert!(
            quick
                .lock_statement(sqlmodel_core::Dialect::Sqlite, &history)
                .is_none(),
            "SQLite holds no server lock"
        );

        let other_namespace =
            HistoryTable::new("tenant", "_sqlmodel_migrations", Dialect::Mysql).unwrap();
        assert_ne!(
            runner.lock_statement(Dialect::Mysql, &history).unwrap().1[0],
            runner
                .lock_statement(Dialect::Mysql, &other_namespace)
                .unwrap()
                .1[0],
            "independent native namespaces do not share a server-wide MySQL lock"
        );
    }

    #[test]
    fn test_migration_runner_new() {
        let migrations = vec![
            Migration::new("001", "First", "UP", "DOWN"),
            Migration::new("002", "Second", "UP", "DOWN"),
        ];
        let runner = MigrationRunner::new(migrations);
        assert_eq!(runner.table_name, "_sqlmodel_migrations");
    }

    #[test]
    fn test_migration_runner_custom_table() {
        let runner = MigrationRunner::new(vec![]).table_name("custom_migrations");
        assert_eq!(runner.table_name, "custom_migrations");
    }

    #[test]
    fn migration_history_references_preserve_names_without_sanitization() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let requested = format!(
                "{}.{}",
                dialect.quote_identifier("tenant.data"),
                dialect.quote_identifier("select")
            );
            let runner = MigrationRunner::new(vec![]).table_name(&requested);
            assert_eq!(runner.table_name, requested);
            assert_eq!(
                runner.history_table_parts(dialect).unwrap(),
                (Some("tenant.data".into()), "select".into())
            );
            for invalid in ["", "schema.", ".history", "a.b.history", "a\0b"] {
                assert!(
                    MigrationRunner::new(vec![])
                        .table_name(invalid)
                        .history_table_parts(dialect)
                        .is_err(),
                    "{invalid:?}"
                );
            }
        }
        let sqlite = MigrationRunner::new(vec![]).table_name("main.\"event.log\"");
        assert_eq!(
            sqlite.history_table_parts(Dialect::Sqlite).unwrap(),
            (Some("main".into()), "event.log".into())
        );
        assert_eq!(
            HistoryTable::new("main", "event.log", Dialect::Sqlite)
                .unwrap()
                .sql,
            "main.\"event.log\""
        );
        assert!(
            MigrationRunner::new(vec![])
                .table_name("temp.history")
                .history_table_parts(Dialect::Sqlite)
                .is_err()
        );
    }

    fn postgres_history_identity_row(namespace: Value, table: Value) -> sqlmodel_core::Row {
        sqlmodel_core::Row::new(
            vec![
                "namespace",
                "table_name",
                "relation_kind",
                "persistence",
                "temporary_namespace",
                "identifier_limit",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            vec![
                namespace,
                table,
                Value::from("r"),
                Value::from("p"),
                Value::Bool(false),
                Value::Int(63),
            ],
        )
    }

    #[test]
    fn native_history_resolution_uses_one_catalog_identity_for_sql_and_lock() {
        let row = postgres_history_identity_row("tenant.data".into(), "event.log".into());
        let unqualified =
            decode_history_table(&[row.clone()], Dialect::Postgres, None, "event.log").unwrap();
        let qualified =
            decode_history_table(&[row], Dialect::Postgres, Some("tenant.data"), "event.log")
                .unwrap();
        assert_eq!(unqualified.sql, "\"tenant.data\".\"event.log\"");
        assert_eq!(unqualified.sql, qualified.sql);
        assert_eq!(unqualified.lock_key, qualified.lock_key);
        let other = decode_history_table(
            &[postgres_history_identity_row(
                "other".into(),
                "event.log".into(),
            )],
            Dialect::Postgres,
            Some("other"),
            "event.log",
        )
        .unwrap();
        assert_ne!(unqualified.lock_key, other.lock_key);

        let mysql = sqlmodel_core::Row::new(
            vec![
                "namespace".into(),
                "table_name".into(),
                "table_case_mode".into(),
            ],
            vec!["tenant".into(), "history".into(), Value::Int(2)],
        );
        let native =
            decode_history_table(&[mysql.clone()], Dialect::Mysql, Some("Tenant"), "History")
                .unwrap();
        let alias = decode_history_table(&[mysql], Dialect::Mysql, None, "history").unwrap();
        assert_eq!(native.sql, "`tenant`.`history`");
        assert_eq!(native.lock_key, alias.lock_key);
    }

    #[test]
    fn native_history_resolution_rejects_missing_or_truncated_identities() {
        let row = postgres_history_identity_row("app".into(), "history".into());
        assert!(decode_history_table(&[], Dialect::Postgres, None, "history").is_err());
        assert!(
            decode_history_table(
                &[row.clone(), row.clone()],
                Dialect::Postgres,
                None,
                "history"
            )
            .is_err()
        );
        assert!(
            decode_history_table(&[row.clone()], Dialect::Postgres, None, &"x".repeat(64)).is_err()
        );
        assert!(
            decode_history_table(&[row], Dialect::Postgres, Some(&"x".repeat(64)), "history")
                .is_err()
        );
        for (namespace, table) in [
            (Value::Null, "history".into()),
            ("app".into(), Value::Null),
            ("".into(), "history".into()),
        ] {
            assert!(
                decode_history_table(
                    &[postgres_history_identity_row(namespace, table)],
                    Dialect::Postgres,
                    None,
                    "history"
                )
                .is_err()
            );
        }
    }

    fn history_row(id: Value, at: Value, checksum: Value) -> sqlmodel_core::Row {
        sqlmodel_core::Row::new(
            vec!["id".into(), "applied_at".into(), "checksum".into()],
            vec![id, at, checksum],
        )
    }

    #[test]
    fn migration_definitions_reject_ambiguous_ids_before_execution() {
        for id in [
            "".to_owned(),
            "  ".to_owned(),
            "nul\0id".to_owned(),
            "x".repeat(256),
        ] {
            let runner = MigrationRunner::new(vec![Migration::new(id, "invalid", "UP", "DOWN")]);
            assert!(runner.validate_definitions().is_err());
        }
        let runner = MigrationRunner::new(vec![
            Migration::new("same", "first", "FIRST UP", "FIRST DOWN"),
            Migration::new("same", "second", "SECOND UP", "SECOND DOWN"),
        ]);
        assert!(
            runner
                .validate_definitions()
                .unwrap_err()
                .to_string()
                .contains("duplicate")
        );
        // Order is chosen by the caller, not by sorting IDs.
        assert!(
            MigrationRunner::new(vec![
                Migration::new("z-first", "first", "UP", "DOWN"),
                Migration::new("a-second", "second", "UP", "DOWN"),
            ])
            .validate_definitions()
            .is_ok()
        );
    }

    #[test]
    fn migration_history_decoding_rejects_a_malformed_suffix_or_duplicate() {
        let valid = history_row("first".into(), Value::BigInt(10), "checksum".into());
        let invalid = [
            history_row(Value::Null, Value::BigInt(20), "checksum".into()),
            history_row("".into(), Value::BigInt(20), "checksum".into()),
            history_row("second".into(), "not a timestamp".into(), "checksum".into()),
            history_row("second".into(), Value::BigInt(20), Value::Null),
            sqlmodel_core::Row::new(
                vec!["id".into(), "applied_at".into()],
                vec!["second".into(), Value::BigInt(20)],
            ),
            valid.clone(),
        ];
        for row in invalid {
            assert!(decode_migration_history(&[valid.clone(), row]).is_err());
        }
        let legacy = history_row("legacy".into(), Value::BigInt(20), "".into());
        let decoded = decode_migration_history(&[valid, legacy]).unwrap();
        assert_eq!(decoded.len(), 2);
        assert!(decoded["legacy"].checksum.is_empty());
    }

    #[test]
    fn rollback_accounts_for_unknown_history_without_changing_known_tie_order() {
        let first = Migration::new("z-first", "first", "FIRST UP", "FIRST DOWN");
        let second = Migration::new("a-second", "second", "SECOND UP", "SECOND DOWN");
        let first_row = history_row(
            first.id.clone().into(),
            Value::BigInt(10),
            first.checksum().into(),
        );
        let second_row = history_row(
            second.id.clone().into(),
            Value::BigInt(10),
            second.checksum().into(),
        );
        let history = decode_migration_history(&[first_row, second_row]).unwrap();
        let full = MigrationRunner::new(vec![first.clone(), second.clone()]);
        assert_eq!(
            full.rollback_target(&history).unwrap().unwrap().id,
            second.id
        );

        let partial = MigrationRunner::new(vec![first]);
        assert!(
            partial
                .rollback_target(&history)
                .unwrap_err()
                .to_string()
                .contains("a-second")
        );
        assert!(
            MigrationRunner::new(vec![])
                .rollback_target(&history)
                .is_err()
        );

        let mut history = history;
        history.get_mut("a-second").unwrap().at = 11;
        assert!(partial.rollback_target(&history).is_err());
        // An older, unlisted prefix need not prevent a known, unambiguous latest rollback.
        let newest_only = MigrationRunner::new(vec![second]);
        assert_eq!(
            newest_only.rollback_target(&history).unwrap().unwrap().id,
            "a-second"
        );
    }

    #[test]
    fn rollback_requires_the_original_up_definition() {
        let original = Migration::new("first", "first", "ORIGINAL UP", "ORIGINAL DOWN");
        let history = decode_migration_history(&[history_row(
            original.id.clone().into(),
            Value::BigInt(10),
            original.checksum().into(),
        )])
        .unwrap();
        let mut changed = original.clone();
        changed.up = "DIFFERENT UP".into();
        changed.down = "DANGEROUS DOWN".into();
        let changed = MigrationRunner::new(vec![changed]);
        assert!(
            changed
                .rollback_target(&history)
                .unwrap_err()
                .to_string()
                .contains("original definition")
        );
        assert!(matches!(
            changed.status_from_history(&history)[0].1,
            MigrationStatus::Drifted { .. }
        ));
        assert_eq!(
            MigrationRunner::new(vec![original])
                .rollback_target(&history)
                .unwrap()
                .unwrap()
                .id,
            "first"
        );
    }
}
