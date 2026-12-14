//! Database introspection.
//!
//! This module provides comprehensive schema introspection for SQLite, PostgreSQL, and MySQL.
//! It extracts metadata about tables, columns, constraints, and indexes.

use asupersync::{Cx, Outcome};
pub use sqlmodel_core::ForeignKeyDeferrability;
use sqlmodel_core::{Connection, Error};
use std::collections::HashMap;

#[cfg(test)]
use sqlmodel_core::sanitize_identifier;

// ============================================================================
// Schema Types
// ============================================================================

/// A SQLite virtual table or one of its module's private storage tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteModuleTable {
    /// The public table provided by a virtual-table module.
    Virtual,
    /// Private storage maintained by a virtual-table module.
    Shadow,
}

/// Complete representation of a database schema.
#[derive(Debug, Clone, Default)]
pub struct DatabaseSchema {
    /// Tables managed by ordinary CREATE/ALTER/DROP migrations, keyed by name.
    pub tables: HashMap<String, TableInfo>,
    /// SQLite module-owned objects in `main`. SQLite manages their layout
    /// through the virtual-table module, including any backing storage.
    pub sqlite_module_tables: HashMap<String, SqliteModuleTable>,
    /// Database dialect
    pub dialect: Dialect,
    /// Namespace in which unqualified native table names were resolved.
    /// Introspector records current_schema()/DATABASE(); hand-built snapshots
    /// can supply it to compare qualified models without guessing identities.
    pub default_namespace: Option<String>,
}

impl DatabaseSchema {
    /// Create a new empty schema for the given dialect.
    pub fn new(dialect: Dialect) -> Self {
        Self {
            tables: HashMap::new(),
            sqlite_module_tables: HashMap::new(),
            dialect,
            default_namespace: None,
        }
    }

    /// Get a table by name.
    pub fn table(&self, name: &str) -> Option<&TableInfo> {
        self.tables.get(name)
    }

    /// Get all table names.
    pub fn table_names(&self) -> Vec<&str> {
        self.tables.keys().map(|s| s.as_str()).collect()
    }
}

/// Parsed SQL type with extracted metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedSqlType {
    /// Base type name (e.g., VARCHAR, INTEGER, DECIMAL)
    pub base_type: String,
    /// Length for character types (e.g., VARCHAR(255) -> 255)
    pub length: Option<u32>,
    /// Precision for numeric types (e.g., DECIMAL(10,2) -> 10)
    pub precision: Option<u32>,
    /// Scale for numeric types (e.g., DECIMAL(10,2) -> 2)
    pub scale: Option<u32>,
    /// Whether the type is unsigned (MySQL)
    pub unsigned: bool,
    /// Whether this is an array type (PostgreSQL)
    pub array: bool,
}

/// Separate a type modifier from its name, including qualifiers after the modifier
/// such as the time zone in PostgreSQL's `timestamp(3) with time zone`.
pub(crate) fn split_type_modifier(sql_type: &str) -> Option<(String, &str)> {
    let (base, rest) = sql_type.split_once('(')?;
    if base.contains('"') {
        return None;
    }
    let (modifier, qualifier) = rest.rsplit_once(')')?;
    let mut name = base.trim().to_owned();
    if !qualifier.trim().is_empty() {
        name.push(' ');
        name.push_str(qualifier.trim());
    }
    Some((name, modifier))
}

impl ParsedSqlType {
    /// Parse a SQL type string into structured metadata.
    ///
    /// # Examples
    /// - `VARCHAR(255)` -> base_type: "VARCHAR", length: 255
    /// - `DECIMAL(10,2)` -> base_type: "DECIMAL", precision: 10, scale: 2
    /// - `INT UNSIGNED` -> base_type: "INT", unsigned: true
    /// - `TEXT[]` -> base_type: "TEXT", array: true
    pub fn parse(type_str: &str) -> Self {
        let type_str = type_str.trim().to_uppercase();

        // Check for array suffix (PostgreSQL)
        let (type_str, array) = if type_str.ends_with("[]") {
            (type_str.trim_end_matches("[]"), true)
        } else {
            (type_str.as_str(), false)
        };

        // Check for UNSIGNED suffix (MySQL)
        let (type_str, unsigned) = if type_str.ends_with(" UNSIGNED") {
            (type_str.trim_end_matches(" UNSIGNED"), true)
        } else {
            (type_str, false)
        };

        // Parse base type and parameters
        if let Some((base_type, params)) = split_type_modifier(type_str) {
            // Check if it's precision,scale or just length
            if params.contains(',') {
                let parts: Vec<&str> = params.split(',').collect();
                let precision = parts.first().and_then(|s| s.trim().parse().ok());
                let scale = parts.get(1).and_then(|s| s.trim().parse().ok());
                Self {
                    base_type,
                    length: None,
                    precision,
                    scale,
                    unsigned,
                    array,
                }
            } else {
                let length = params.trim().parse().ok();
                Self {
                    base_type,
                    length,
                    precision: None,
                    scale: None,
                    unsigned,
                    array,
                }
            }
        } else {
            Self {
                base_type: type_str.to_string(),
                length: None,
                precision: None,
                scale: None,
                unsigned,
                array,
            }
        }
    }

    /// Check if this is a text/string type.
    pub fn is_text(&self) -> bool {
        matches!(
            self.base_type.as_str(),
            "VARCHAR" | "CHAR" | "TEXT" | "CLOB" | "NVARCHAR" | "NCHAR" | "NTEXT"
        )
    }

    /// Check if this is a numeric type.
    pub fn is_numeric(&self) -> bool {
        matches!(
            self.base_type.as_str(),
            "INT"
                | "INTEGER"
                | "BIGINT"
                | "SMALLINT"
                | "TINYINT"
                | "MEDIUMINT"
                | "DECIMAL"
                | "NUMERIC"
                | "FLOAT"
                | "DOUBLE"
                | "REAL"
                | "DOUBLE PRECISION"
        )
    }

    /// Check if this is a date/time type.
    pub fn is_datetime(&self) -> bool {
        matches!(
            self.base_type.as_str(),
            "DATE" | "TIME" | "DATETIME" | "TIMESTAMP" | "TIMESTAMPTZ" | "TIMETZ"
        )
    }
}

/// Unique constraint information.
#[derive(Debug, Clone)]
pub struct UniqueConstraintInfo {
    /// Constraint name
    pub name: Option<String>,
    /// Columns in the constraint
    pub columns: Vec<String>,
    /// PostgreSQL null, coverage, deferral and backing-index storage semantics.
    /// `None` is equivalent to the default PostgreSQL options.
    pub postgres: Option<PostgresUniqueInfo>,
    /// SQLite collation overrides in key ordinal order. Introspection returns
    /// an empty vector when every term inherits its column's collation.
    /// In an expected schema an empty vector omits native policy, preserving
    /// existing overrides. A nonempty vector explicitly specifies the policy:
    /// `Some(name)` selects a collation and `None` inherits the column's
    /// collation, allowing an existing override to be removed deliberately.
    pub sqlite_key_collations: Vec<Option<String>>,
}

impl UniqueConstraintInfo {
    /// A missing quoted column can become a constant expression in SQLite's
    /// CREATE INDEX. Resolve every key (and PostgreSQL INCLUDE column) when
    /// a table snapshot is available, before generating any batch statements.
    pub(crate) fn supported_on(&self, dialect: Dialect, table: Option<&TableInfo>) -> bool {
        let valid_name = |name: &str| !name.is_empty() && !name.contains('\0');
        let valid_column = |name: &str| {
            valid_name(name)
                && table.is_none_or(|table| {
                    table.columns.iter().any(|column| match dialect {
                        Dialect::Postgres => column.name == name,
                        Dialect::Mysql | Dialect::Sqlite => column.name.eq_ignore_ascii_case(name),
                    })
                })
        };
        !self.columns.is_empty()
            && self.name.as_deref().is_none_or(valid_name)
            && self.columns.iter().all(|name| valid_column(name))
            && (self.sqlite_key_collations.is_empty()
                || (self.sqlite_key_collations.len() == self.columns.len()
                    && self
                        .sqlite_key_collations
                        .iter()
                        .flatten()
                        .all(|name| dialect == Dialect::Sqlite && valid_name(name))))
            && self.postgres.as_ref().is_none_or(|options| {
                options.valid_for_columns(&self.columns)
                    && (dialect == Dialect::Postgres || options.is_default())
                    && options
                        .included_columns
                        .iter()
                        .all(|name| valid_column(name))
            })
    }
}

/// PostgreSQL-specific UNIQUE constraint attributes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PostgresUniqueInfo {
    /// Treat NULL key values as equal (PostgreSQL 15 and newer).
    pub nulls_not_distinct: bool,
    /// Non-key columns stored in the backing index, in declared order.
    pub included_columns: Vec<String>,
    /// Permit checking the constraint at transaction end.
    pub deferrable: bool,
    /// Defer the constraint by default; requires `deferrable`.
    pub initially_deferred: bool,
    /// Backing-index storage parameters, such as `fillfactor`.
    pub storage_parameters: std::collections::BTreeMap<String, String>,
}

impl PostgresUniqueInfo {
    pub(crate) fn is_default(&self) -> bool {
        !self.nulls_not_distinct
            && self.included_columns.is_empty()
            && !self.deferrable
            && !self.initially_deferred
            && self.storage_parameters.is_empty()
    }

    pub(crate) fn valid_for_columns(&self, columns: &[String]) -> bool {
        let mut seen = std::collections::HashSet::new();
        !columns.is_empty()
            && (!self.initially_deferred || self.deferrable)
            && columns
                .iter()
                .chain(&self.included_columns)
                .all(|column| !column.is_empty() && !column.contains('\0') && seen.insert(column))
            && self.storage_parameters.iter().all(|(name, value)| {
                !name.is_empty()
                    && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                    && !value.is_empty()
                    && !value.contains('\0')
            })
    }
}

/// Check constraint information.
///
/// This represents ordinary validated, locally declared, enforced CHECKs.
/// Native introspection rejects validation, inheritance or enforcement
/// attributes that cannot be preserved by this representation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckConstraintInfo {
    /// Constraint name
    pub name: Option<String>,
    /// Check expression
    pub expression: String,
}

/// Information about a database table.
#[derive(Debug, Clone)]
pub struct TableInfo {
    /// Table name. PostgreSQL and MySQL accept schema/database-qualified
    /// references, with quoted components to retain literal dots.
    pub name: String,
    /// Columns in the table
    pub columns: Vec<ColumnInfo>,
    /// Primary key column names
    pub primary_key: Vec<String>,
    /// Foreign key constraints
    pub foreign_keys: Vec<ForeignKeyInfo>,
    /// Unique constraints
    pub unique_constraints: Vec<UniqueConstraintInfo>,
    /// Check constraints
    pub check_constraints: Vec<CheckConstraintInfo>,
    /// Indexes on the table
    pub indexes: Vec<IndexInfo>,
    /// Table comment (if any)
    pub comment: Option<String>,
    /// Whether SQLite declared the primary key with explicit `AUTOINCREMENT`.
    ///
    /// This is distinct from `ColumnInfo::auto_increment`, which also reports
    /// implicit rowid assignment for an ordinary `INTEGER PRIMARY KEY`.
    pub sqlite_autoincrement: bool,
    /// Enforce SQLite's lossless type conversion rules on writes.
    pub sqlite_strict: bool,
    /// Store rows under the declared primary key, without a separate rowid.
    pub sqlite_without_rowid: bool,
    /// Column whose PRIMARY KEY was declared inline with DESC. SQLite's
    /// historical exception makes even INTEGER a separate key in this form.
    pub sqlite_inline_desc_pk: Option<String>,
    /// Constraint-level write policies omitted by SQLite's schema PRAGMAs.
    pub sqlite_conflict_policies: crate::ddl::SqliteConflictPolicies,
}

impl TableInfo {
    /// Get a column by name.
    pub fn column(&self, name: &str) -> Option<&ColumnInfo> {
        self.columns.iter().find(|c| c.name == name)
    }

    /// Check if this table has a single-column auto-increment primary key.
    pub fn has_auto_pk(&self) -> bool {
        self.primary_key.len() == 1
            && self
                .column(&self.primary_key[0])
                .is_some_and(|c| c.auto_increment)
    }

    /// The declared column that stores the actual SQLite rowid, if present.
    pub(crate) fn sqlite_rowid_alias(&self) -> Option<&str> {
        let [name] = self.primary_key.as_slice() else {
            return None;
        };
        (!self.sqlite_without_rowid
            && self.sqlite_inline_desc_pk.as_ref() != Some(name)
            && self
                .column(name)?
                .sql_type
                .trim()
                .eq_ignore_ascii_case("INTEGER"))
        .then_some(name)
    }

    /// Whether this table retains SQLite's non-reusing rowid allocator.
    /// Changing or removing the integer primary key removes that allocator.
    pub fn has_sqlite_autoincrement(&self) -> bool {
        self.sqlite_autoincrement
            && self.has_auto_pk()
            && self
                .column(&self.primary_key[0])
                .is_some_and(|column| column.sql_type.trim().eq_ignore_ascii_case("INTEGER"))
    }
}

/// Information about a table column.
#[derive(Debug, Clone)]
pub struct ColumnInfo {
    /// Column name
    pub name: String,
    /// SQL type as raw string
    pub sql_type: String,
    /// Parsed SQL type with extracted metadata
    pub parsed_type: ParsedSqlType,
    /// Collation explicitly declared on this SQLite column, if any.
    /// Expected schemas omit this to preserve the current declaration. An
    /// explicit change uses a reversible table rebuild; use `Some("BINARY")`
    /// to restore SQLite's default comparison policy. Constraint collisions,
    /// incompatible incoming foreign keys and unsupported native dependencies
    /// fail the migration without advancing its history.
    pub sqlite_collation: Option<String>,
    /// SQLite's generated-column clause, including its original expression
    /// and storage mode. Generated columns are readable but cannot be copied
    /// into a new table by INSERT.
    pub sqlite_generated: Option<String>,
    /// Native MySQL/MariaDB attributes that must survive a full-column MODIFY.
    /// Model-derived snapshots set `generation_only`, preserving the live
    /// character, visibility, update and allocation policies when changing
    /// type, nullability or default. Their generated definition is explicit,
    /// including absence of generation on an ordinary stored field.
    /// Explicit ordinary-column policies are applied as one complete MODIFY.
    /// `Some(Default::default())` clears automatic updates/visibility; character
    /// columns must retain an explicit charset/collation pair. Generation and
    /// allocator transitions require a hand-written migration.
    pub mysql: Option<MysqlColumnInfo>,
    /// Native PostgreSQL generation, identity and collation attributes.
    /// Model-derived snapshots set `generation_only` to declare generation
    /// while preserving the live collation and allocation policy.
    /// Explicit ordinary-column collations/comments and existing identity
    /// options are reversible. Generation and ownership transitions require
    /// an explicit migration; changed collations must be namespace-qualified.
    pub postgres: Option<PostgresColumnInfo>,
    /// Whether the column is nullable
    pub nullable: bool,
    /// Default value expression
    pub default: Option<String>,
    /// Whether this is part of the primary key
    pub primary_key: bool,
    /// Whether this column auto-increments
    pub auto_increment: bool,
    /// Column comment (if any)
    pub comment: Option<String>,
}

/// MySQL/MariaDB attributes outside the portable column definition.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MysqlColumnInfo {
    /// Specify only the generated definition, preserving captured character,
    /// visibility and update policies. Model-derived fields set this flag,
    /// including ordinary columns with `generated: None`; catalog snapshots
    /// and explicit complete native policies leave it false.
    pub generation_only: bool,
    /// Character set and collation are both retained, including column overrides.
    pub character_set: Option<String>,
    pub collation: Option<String>,
    /// Native automatic update expression, currently CURRENT_TIMESTAMP[(n)].
    pub on_update: Option<String>,
    /// Complete GENERATED ALWAYS AS (...) VIRTUAL/STORED clause.
    pub generated: Option<String>,
    /// Invisible columns remain excluded from implicit projections/inserts.
    pub invisible: bool,
}

/// PostgreSQL attributes outside the portable column definition.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PostgresColumnInfo {
    /// Specify only the generated definition while preserving the live native
    /// collation and identity policy. `generated: None` explicitly declares an
    /// ordinary column. Complete native snapshots leave this false.
    pub generation_only: bool,
    /// Effective catalog collation, including its namespace and type defaults.
    /// Retaining a domain's default preserves it when the column changes type.
    /// `None` represents a column whose type is not collatable.
    pub collation: Option<String>,
    /// Database-computed expression and its storage mode.
    pub generated: Option<PostgresGeneratedColumn>,
    /// Identity generation policy and sequence definition (not its current value).
    pub identity: Option<PostgresIdentityInfo>,
}

/// A PostgreSQL generated column. Virtual columns require PostgreSQL 18 or newer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresGeneratedColumn {
    /// Catalog expression returned by `pg_get_expr`, without a surrounding clause.
    pub expression: String,
    /// `true` for STORED, `false` for VIRTUAL.
    pub stored: bool,
}

/// Definition of the sequence owned by a PostgreSQL identity column.
/// Altering these options retains the sequence and its current allocation
/// state. `start` configures a future restart; it does not request one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresIdentityInfo {
    /// ALWAYS rejects explicit values unless the statement overrides the policy.
    /// `false` selects BY DEFAULT.
    pub always: bool,
    pub start: i64,
    pub increment: i64,
    pub minimum: i64,
    pub maximum: i64,
    pub cache: i64,
    pub cycle: bool,
}

impl ColumnInfo {
    /// Whether the database computes this column instead of accepting values.
    pub fn is_generated(&self, dialect: Dialect) -> bool {
        match dialect {
            Dialect::Sqlite => self.sqlite_generated.is_some(),
            Dialect::Postgres => self
                .postgres
                .as_ref()
                .is_some_and(|native| native.generated.is_some()),
            Dialect::Mysql => self
                .mysql
                .as_ref()
                .is_some_and(|native| native.generated.is_some()),
        }
    }
}

/// Information about a foreign key constraint.
#[derive(Debug, Clone)]
pub struct ForeignKeyInfo {
    /// Declared constraint name. Unnamed SQLite composite keys receive a
    /// snapshot-local name so their ordered members remain grouped.
    pub name: Option<String>,
    /// Local column name
    pub column: String,
    /// Referenced table. Native database targets outside the default namespace
    /// retain their qualification; quoted components preserve literal dots.
    pub foreign_table: String,
    /// Referenced column, or [`Self::IMPLICIT_PRIMARY_KEY`] for a SQLite
    /// REFERENCES clause whose target column list was omitted.
    pub foreign_column: String,
    /// ON DELETE action
    pub on_delete: Option<String>,
    /// ON UPDATE action
    pub on_update: Option<String>,
    /// Constraint checking policy, retained during rebuilds and rollback.
    pub deferrability: ForeignKeyDeferrability,
    /// Native policy for the complete PostgreSQL constraint. Every member
    /// carries the same policy. Portable model declarations leave it unset.
    pub postgres: Option<PostgresForeignKeyInfo>,
}

/// PostgreSQL foreign-key semantics outside the portable model declaration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PostgresForeignKeyInfo {
    /// MATCH FULL rejects partially NULL referencing tuples.
    pub match_full: bool,
    /// Local columns affected by ON DELETE SET NULL or SET DEFAULT, in
    /// declaration order. An empty list applies the action to the entire key.
    pub delete_columns: Vec<String>,
}

impl ForeignKeyInfo {
    /// An omitted SQLite target column list refers to the parent's primary
    /// key as a whole. This value contains NUL, which cannot occur in a SQL
    /// identifier, so even an explicitly quoted empty identifier stays distinct.
    pub const IMPLICIT_PRIMARY_KEY: &'static str = "\0implicit primary key";

    /// Whether this member references the parent's implicit primary key.
    pub fn references_implicit_primary_key(&self) -> bool {
        self.foreign_column == Self::IMPLICIT_PRIMARY_KEY
    }
}

/// Dialect-specific index key terms and trailing clauses.
///
/// The SQL starts with the parenthesized key list and excludes the index name,
/// table name and access method. It can retain expressions, collations, sort
/// order, INCLUDE columns, NULL treatment, storage options and a WHERE clause.
/// These are trusted schema SQL, like CHECK expressions, not bound values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeIndexTerms {
    /// The dialect in which this definition is meaningful.
    pub dialect: Dialect,
    /// Parenthesized keys followed by any native index clauses.
    pub sql: String,
}

/// Information about an index.
#[derive(Debug, Clone)]
pub struct IndexInfo {
    /// Index name
    pub name: String,
    /// Named key columns in order. Expression terms have no column name;
    /// PostgreSQL INCLUDE columns are retained in the native definition instead.
    pub columns: Vec<String>,
    /// Native definition when column names alone would lose index semantics.
    /// A definition is only executable in its recorded dialect.
    pub native_terms: Option<NativeIndexTerms>,
    /// SQLite's original parenthesized key terms and optional WHERE clause for
    /// an explicitly created index that cannot be represented by column names
    /// alone. The index and table names are deliberately outside this fragment.
    pub sqlite_terms: Option<String>,
    /// Per-term collation overrides for constraint-backed SQLite indexes,
    /// which have no standalone CREATE INDEX statement in the catalog.
    pub sqlite_key_collations: Vec<Option<String>>,
    /// Whether this is a unique index
    pub unique: bool,
    /// Index type (BTREE, HASH, GIN, GIST, etc.)
    pub index_type: Option<String>,
    /// Whether this is a primary key index
    pub primary: bool,
}

/// Database introspector.
pub struct Introspector {
    /// Database type for dialect-specific queries
    dialect: Dialect,
}

/// The database dialect: the same type the drivers report from
/// [`sqlmodel_core::Connection::dialect`], so an introspector or schema can be
/// built directly from a connection (`Introspector::new(conn.dialect())`).
/// This crate used to define its own identical-looking enum here, which could
/// not be passed where the core type was expected.
pub use sqlmodel_core::Dialect;

impl Introspector {
    /// Create a new introspector for the given dialect.
    pub fn new(dialect: Dialect) -> Self {
        Self { dialect }
    }

    /// List table names in the current native namespace, or SQLite's `main`.
    /// Names remain unqualified; use [`Self::table_names_in`] to select an
    /// explicit PostgreSQL schema or MySQL/MariaDB database.
    pub async fn table_names<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<String>, Error> {
        let sql = match self.dialect {
            Dialect::Sqlite => {
                "SELECT name FROM main.sqlite_master WHERE type='table' AND name NOT GLOB 'sqlite_*'"
            }
            Dialect::Postgres => {
                "SELECT table_name
                                   FROM information_schema.tables
                                   WHERE table_schema = current_schema()
                                     AND table_type = 'BASE TABLE'"
            }
            Dialect::Mysql => {
                "SELECT TABLE_NAME FROM information_schema.TABLES \
                 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_TYPE = 'BASE TABLE'"
            }
        };

        let rows = match conn.query(cx, sql, &[]).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        let names: Vec<String> = rows
            .iter()
            .filter_map(|row| row.get(0).and_then(|v| v.as_str().map(String::from)))
            .map(|name| {
                if self.dialect == Dialect::Sqlite {
                    name
                } else {
                    encode_identifier_parts(&[name], self.dialect)
                }
            })
            .collect();

        Outcome::Ok(names)
    }

    /// List tables in one PostgreSQL schema or MySQL/MariaDB database.
    ///
    /// `namespace` is one identifier, with dialect-specific quoting when it
    /// contains a literal dot (for example `"tenant.data"` on PostgreSQL).
    /// Every returned name includes its catalog namespace. An empty existing
    /// namespace returns an empty list; a missing or inaccessible namespace is
    /// an error. This method does not change the connection's default namespace.
    /// SQLite keeps its literal table-name contract and uses [`Self::table_names`].
    pub async fn table_names_in<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        namespace: &str,
    ) -> Outcome<Vec<String>, Error> {
        let namespace = match scoped_namespace(namespace, self.dialect) {
            Ok(namespace) => namespace,
            Err(error) => return Outcome::Err(error),
        };
        let (sql, params) = match self.dialect {
            Dialect::Postgres => (
                "SELECT s.schema_name::text AS namespace_name, t.table_name::text AS table_name \
                 FROM information_schema.schemata s \
                 LEFT JOIN information_schema.tables t \
                   ON t.table_schema = s.schema_name AND t.table_type = 'BASE TABLE' \
                 WHERE s.schema_name = $1 ORDER BY t.table_name",
                vec![sqlmodel_core::Value::Text(namespace.clone())],
            ),
            Dialect::Mysql => (
                "SELECT s.SCHEMA_NAME AS namespace_name, t.TABLE_NAME AS table_name \
                 FROM information_schema.SCHEMATA s \
                 LEFT JOIN information_schema.TABLES t \
                   ON BINARY IF(@@lower_case_table_names = 0, t.TABLE_SCHEMA, LOWER(t.TABLE_SCHEMA)) \
                    = BINARY IF(@@lower_case_table_names = 0, s.SCHEMA_NAME, LOWER(s.SCHEMA_NAME)) \
                  AND t.TABLE_TYPE = 'BASE TABLE' \
                 WHERE BINARY IF(@@lower_case_table_names = 0, s.SCHEMA_NAME, LOWER(s.SCHEMA_NAME)) \
                     = BINARY IF(@@lower_case_table_names = 0, ?, LOWER(?)) \
                 ORDER BY t.TABLE_NAME",
                vec![
                    sqlmodel_core::Value::Text(namespace.clone()),
                    sqlmodel_core::Value::Text(namespace.clone()),
                ],
            ),
            Dialect::Sqlite => unreachable!("scoped_namespace rejects SQLite"),
        };
        let rows = match conn.query(cx, sql, &params).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        match scoped_table_names(&rows, self.dialect) {
            Ok(names) => Outcome::Ok(names),
            Err(error) => Outcome::Err(Error::Custom(format!(
                "Cannot introspect namespace {namespace:?}: {error}"
            ))),
        }
    }

    /// Introspect explicitly selected PostgreSQL schemas or MySQL/MariaDB databases.
    ///
    /// Tables and foreign-key targets retain complete qualified identities,
    /// including same-named tables in different namespaces. Repeated namespace
    /// spellings are deduplicated by their catalog identities. The returned
    /// snapshot has no implicit default namespace; unqualified expected models
    /// must supply one explicitly before comparison. No namespace is created,
    /// selected on the connection, or included implicitly.
    pub async fn introspect_namespaces<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        namespaces: &[&str],
    ) -> Outcome<DatabaseSchema, Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if self.dialect == Dialect::Sqlite {
            return Outcome::Err(Error::Custom(
                "Explicit namespace introspection requires PostgreSQL or MySQL/MariaDB".into(),
            ));
        }
        // Validate the complete request before performing any catalog reads.
        for namespace in namespaces {
            if let Err(error) = scoped_namespace(namespace, self.dialect) {
                return Outcome::Err(error);
            }
        }
        let mut schema = DatabaseSchema::new(self.dialect);
        for namespace in namespaces {
            let names = match self.table_names_in(cx, conn, namespace).await {
                Outcome::Ok(names) => names,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            };
            for name in names {
                if schema.tables.contains_key(&name) {
                    continue;
                }
                let info = match self.table_info(cx, conn, &name).await {
                    Outcome::Ok(info) => info,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                };
                schema.tables.insert(name, info);
            }
        }
        Outcome::Ok(schema)
    }

    /// Get detailed information about a table.
    pub async fn table_info<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<TableInfo, Error> {
        self.table_info_in(cx, conn, table_name, None).await
    }

    async fn table_info_in<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
        sqlite_schema: Option<&str>,
    ) -> Outcome<TableInfo, Error> {
        if self.dialect != Dialect::Sqlite && native_table_parts(table_name, self.dialect).is_none()
        {
            return Outcome::Err(Error::Custom(format!(
                "Invalid qualified table reference: {table_name:?}"
            )));
        }
        let sqlite_catalog = if self.dialect == Dialect::Sqlite {
            let catalog = if let Some(schema) = sqlite_schema {
                sqlite_table_catalog_in(cx, conn, table_name, schema).await
            } else {
                sqlite_table_catalog(cx, conn, table_name).await
            };
            match catalog {
                Outcome::Ok(None) if sqlite_schema.is_some() => {
                    return Outcome::Err(Error::Custom(format!(
                        "SQLite table {table_name:?} disappeared during schema introspection"
                    )));
                }
                Outcome::Ok(catalog) => catalog,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        } else {
            None
        };
        let schema = sqlite_catalog
            .as_ref()
            .map_or("main", |catalog| catalog.schema.as_str());
        let fks = match self.dialect {
            Dialect::Sqlite => self.sqlite_foreign_keys(cx, conn, table_name, schema).await,
            Dialect::Postgres => self.postgres_foreign_keys(cx, conn, table_name).await,
            Dialect::Mysql => self.mysql_foreign_keys(cx, conn, table_name).await,
        };
        let mut foreign_keys = match fks {
            Outcome::Ok(fks) => fks,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let sqlite_sql = sqlite_catalog
            .as_ref()
            .map_or("", |catalog| catalog.table_sql.as_str());
        if self.dialect == Dialect::Sqlite {
            if let Err(error) = set_sqlite_fk_deferrability(sqlite_sql, &mut foreign_keys) {
                return Outcome::Err(error);
            }
            for (index, alias) in sqlite_scalar_fk_aliases(table_name, &foreign_keys) {
                foreign_keys[index].name = Some(alias);
            }
        }
        let columns = match self.dialect {
            Dialect::Sqlite => {
                self.sqlite_columns(cx, conn, table_name, sqlite_sql, schema)
                    .await
            }
            Dialect::Postgres => self.postgres_columns(cx, conn, table_name).await,
            Dialect::Mysql => self.mysql_columns(cx, conn, table_name).await,
        };
        let mut columns = match columns {
            Outcome::Ok(cols) => cols,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let (sqlite_strict, sqlite_without_rowid) = sqlite_table_options(sqlite_sql);
        let sqlite_inline_desc_pk = sqlite_inline_desc_primary_key(sqlite_sql);
        let sqlite_conflict_policies = crate::ddl::SqliteConflictPolicies::capture(sqlite_sql);
        if self.dialect == Dialect::Sqlite {
            set_sqlite_column_collations(sqlite_sql, &mut columns);
            if !sqlite_without_rowid && sqlite_inline_desc_pk.is_none() {
                mark_sqlite_rowid_alias(&mut columns);
            }
        }
        let indexes = match self.dialect {
            Dialect::Sqlite => match &sqlite_catalog {
                Some(catalog) => {
                    self.sqlite_indexes(cx, conn, table_name, catalog, &columns)
                        .await
                }
                None => Outcome::Ok(Vec::new()),
            },
            Dialect::Postgres => self.postgres_indexes(cx, conn, table_name).await,
            Dialect::Mysql => self.mysql_indexes(cx, conn, table_name).await,
        };
        let indexes = match indexes {
            Outcome::Ok(idxs) => idxs,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        // Column declaration order and primary-key order are independent.
        // Reconstructing PRIMARY KEY (b, a) as (a, b) also changes the meaning
        // of SQLite REFERENCES parent clauses that omit the target columns.
        let primary_key = if self.dialect == Dialect::Postgres {
            match self.postgres_primary_key(cx, conn, table_name).await {
                Outcome::Ok(key) => key,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        } else if let Some(index) = indexes.iter().find(|index| index.primary) {
            index.columns.clone()
        } else {
            // SQLite INTEGER PRIMARY KEY is the rowid alias and has no
            // backing index. A single column has no ordering ambiguity.
            columns
                .iter()
                .filter(|column| column.primary_key)
                .map(|column| column.name.clone())
                .collect()
        };
        for column in &mut columns {
            column.primary_key = primary_key.contains(&column.name);
        }

        let unique_constraints = match self.dialect {
            Dialect::Postgres => match self.postgres_unique_constraints(cx, conn, table_name).await
            {
                Outcome::Ok(uks) => uks,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            },
            Dialect::Sqlite | Dialect::Mysql => {
                // For SQLite/MySQL, UNIQUE constraints are represented by UNIQUE indexes.
                // We normalize them into `unique_constraints` and remove them from `indexes`
                // so the diff engine does not try to DROP/CREATE constraint-backed indexes.
                Vec::new()
            }
        };

        // SQLite/MySQL: derive unique_constraints from indexes (unique && !primary).
        // PostgreSQL: unique_constraints already queried from pg_constraint; indexes already
        // exclude constraint-backed indexes (see postgres_indexes()).
        let (unique_constraints, indexes) = match self.dialect {
            Dialect::Sqlite | Dialect::Mysql => {
                let mut uks = Vec::new();
                let mut idxs = Vec::new();
                for idx in indexes {
                    if idx.unique
                        && !idx.primary
                        && idx.sqlite_terms.is_none()
                        && idx.native_terms.is_none()
                        && (self.dialect != Dialect::Mysql
                            || idx
                                .index_type
                                .as_deref()
                                .is_none_or(|method| method.eq_ignore_ascii_case("BTREE")))
                    {
                        uks.push(UniqueConstraintInfo {
                            name: Some(idx.name.clone()),
                            columns: idx.columns.clone(),
                            postgres: None,
                            sqlite_key_collations: idx.sqlite_key_collations.clone(),
                        });
                    } else {
                        idxs.push(idx);
                    }
                }
                (uks, idxs)
            }
            Dialect::Postgres => (unique_constraints, indexes),
        };

        let checks = match self.dialect {
            Dialect::Sqlite => Outcome::Ok(extract_sqlite_check_constraints(sqlite_sql)),
            Dialect::Postgres => self.postgres_check_constraints(cx, conn, table_name).await,
            Dialect::Mysql => self.mysql_check_constraints(cx, conn, table_name).await,
        };
        let check_constraints = match checks {
            Outcome::Ok(checks) => checks,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let sqlite_autoincrement = sqlite_uses_autoincrement(sqlite_sql);

        let comment = match self.table_comment(cx, conn, table_name).await {
            Outcome::Ok(comment) => comment,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        Outcome::Ok(TableInfo {
            name: table_name.to_string(),
            columns,
            primary_key,
            foreign_keys,
            unique_constraints,
            check_constraints,
            indexes,
            comment,
            sqlite_autoincrement,
            sqlite_strict,
            sqlite_without_rowid,
            sqlite_inline_desc_pk,
            sqlite_conflict_policies,
        })
    }

    async fn postgres_unique_constraints<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<UniqueConstraintInfo>, Error> {
        debug_assert_eq!(self.dialect, Dialect::Postgres);

        let sql = "SELECT
                       c.conname AS constraint_name,
                       a.attname AS column_name,
                       u.ord AS ordinal,
                       cardinality(c.conkey) AS key_count,
                       ix.indnkeyatts AS index_key_count,
                       ix.indnatts AS index_attribute_count,
                       COALESCE((to_jsonb(ix)->>'indnullsnotdistinct')::boolean, false) AS nulls_not_distinct,
                       c.condeferrable AS deferrable,
                       c.condeferred AS initially_deferred,
                       COALESCE(i.reloptions, ARRAY[]::text[]) AS storage_parameters,
                       ARRAY(
                           SELECT included.attname::text
                           FROM unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord)
                           LEFT JOIN pg_attribute included
                             ON included.attrelid = t.oid AND included.attnum = k.attnum
                           WHERE k.ord > ix.indnkeyatts ORDER BY k.ord
                       ) AS included_columns,
                       (c.convalidated
                        AND c.conparentid = 0 AND c.conislocal AND c.coninhcount = 0
                        AND ix.indisunique AND ix.indisvalid AND ix.indisready
                        AND ix.indislive AND ix.indimmediate = (NOT c.condeferrable)
                        AND (NOT c.condeferred OR c.condeferrable)
                        AND NOT ix.indisexclusion AND ix.indexprs IS NULL AND ix.indpred IS NULL
                        AND NOT ix.indisclustered AND NOT ix.indisreplident
                        AND NOT i.relispartition AND i.reltablespace = 0
                        AND am.amname = 'btree' AND opc.opcdefault
                        AND ix.indkey[(u.ord - 1)::integer] = u.attnum
                        AND ix.indoption[(u.ord - 1)::integer] = 0
                        AND ix.indcollation[(u.ord - 1)::integer] = a.attcollation
                       ) AS is_supported
                   FROM pg_constraint c
                   JOIN pg_class t ON t.oid = c.conrelid
                   JOIN pg_namespace n ON n.oid = t.relnamespace
                   LEFT JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS u(attnum, ord) ON true
                   LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = u.attnum
                   LEFT JOIN pg_index ix ON ix.indexrelid = c.conindid
                   LEFT JOIN pg_class i ON i.oid = c.conindid
                   LEFT JOIN pg_am am ON am.oid = i.relam
                   LEFT JOIN pg_opclass opc ON opc.oid = ix.indclass[(u.ord - 1)::integer]
                   WHERE t.relname = $1
                     AND n.nspname = COALESCE($2::text, current_schema()::text)
                     AND c.contype = 'u'
                   ORDER BY c.conname, u.ord";

        let rows = match conn
            .query(cx, sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        match postgres_unique_constraints_from_rows(&rows) {
            Ok(constraints) => Outcome::Ok(constraints),
            Err(error) => Outcome::Err(error),
        }
    }

    /// Introspect the current native namespace, or SQLite's durable `main` schema.
    /// SQLite virtual and shadow tables appear in [`DatabaseSchema::sqlite_module_tables`].
    /// When a virtual table exists, the engine must report authoritative
    /// object kinds through `PRAGMA table_list` for migration planning.
    ///
    /// Native catalog reads are pinned to the captured default namespace while
    /// the returned table names retain their unqualified form. Use
    /// [`Self::introspect_namespaces`] for a fully qualified multi-namespace snapshot.
    pub async fn introspect_all<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<DatabaseSchema, Error> {
        let mut schema = DatabaseSchema::new(self.dialect);
        if self.dialect != Dialect::Sqlite {
            let sql = if self.dialect == Dialect::Postgres {
                "SELECT current_schema() AS namespace"
            } else {
                "SELECT DATABASE() AS namespace"
            };
            let row = match conn.query_one(cx, sql, &[]).await {
                Outcome::Ok(Some(row)) => row,
                Outcome::Ok(None) => {
                    return Outcome::Err(Error::Custom(
                        "Database omitted its default namespace".into(),
                    ));
                }
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            };
            schema.default_namespace = match row.get_named::<Option<String>>("namespace") {
                Ok(namespace) => namespace,
                Err(error) => return Outcome::Err(error),
            };
        }
        let names = if self.dialect == Dialect::Sqlite {
            match sqlite_migration_tables(cx, conn).await {
                Outcome::Ok((ordinary, module_tables)) => {
                    schema.sqlite_module_tables = module_tables;
                    Outcome::Ok(ordinary)
                }
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            }
        } else if let Some(namespace) = &schema.default_namespace {
            self.table_names_in(
                cx,
                conn,
                &encode_identifier_parts(std::slice::from_ref(namespace), self.dialect),
            )
            .await
        } else {
            // No current schema/database means there are no implicitly selected
            // tables. Explicit namespace introspection remains available.
            return Outcome::Ok(schema);
        };
        let table_names = match names {
            Outcome::Ok(names) => names,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        for name in table_names {
            // Names came from main.sqlite_master. A TEMP table or view with
            // the same name must not become the source for a migration diff.
            let mut info = match self.table_info_in(cx, conn, &name, Some("main")).await {
                Outcome::Ok(info) => info,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };
            if self.dialect != Dialect::Sqlite {
                let (namespace, local) = native_table_parts(&name, self.dialect)
                    .expect("scoped catalog names are qualified identifiers");
                info.name = encode_identifier_parts(&[local], self.dialect);
                for fk in &mut info.foreign_keys {
                    if let Some((target_namespace, target)) =
                        native_table_parts(&fk.foreign_table, self.dialect)
                        && target_namespace == namespace
                    {
                        fk.foreign_table = encode_identifier_parts(&[target], self.dialect);
                    }
                }
            }
            schema.tables.insert(info.name.clone(), info);
        }

        Outcome::Ok(schema)
    }

    async fn sqlite_columns<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
        table_sql: &str,
        schema: &str,
    ) -> Outcome<Vec<ColumnInfo>, Error> {
        let mut expressions = sqlite_generated_expressions(table_sql);
        // Legacy engines implement table_info for ordinary tables. Generated
        // declarations need table_xinfo to distinguish stored from virtual.
        // An unknown definition also needs the extended metadata to avoid
        // silently overlooking a generated field.
        let extended = table_sql.is_empty() || !expressions.is_empty();
        let pragma = if extended {
            "table_xinfo"
        } else {
            "table_info"
        };
        let sql = format!(
            "PRAGMA {schema}.{pragma}({})",
            quote_sqlite_identifier(table_name)
        );
        let rows = match conn.query(cx, &sql, &[]).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        if rows.is_empty() && !table_sql.is_empty() {
            return Outcome::Err(Error::Custom(format!(
                "SQLite {pragma} returned no columns for {table_name}"
            )));
        }
        let mut columns = Vec::with_capacity(rows.len());
        for row in &rows {
            let column = (|| -> Result<Option<ColumnInfo>, Error> {
                let name = row.get_named::<String>("name")?;
                let hidden = if extended {
                    row.get_named::<i64>("hidden")?
                } else {
                    0
                };
                let mode = match hidden {
                    0 => None,
                    1 => return Ok(None), // Virtual-table module's private column.
                    2 => Some("VIRTUAL"),
                    3 => Some("STORED"),
                    _ => {
                        return Err(Error::Custom(format!(
                            "Unknown SQLite column role {hidden} on {table_name}.{name}"
                        )));
                    }
                };
                let sqlite_generated = match mode {
                    None => None,
                    Some(mode) => {
                        let expression = expressions.remove(&name).ok_or_else(|| {
                            Error::Custom(format!(
                                "Missing generated expression for SQLite column {table_name}.{name}"
                            ))
                        })?;
                        Some(format!("GENERATED ALWAYS AS ({expression}) {mode}"))
                    }
                };
                let sql_type = row.get_named::<String>("type")?;
                let notnull = row.get_named::<i64>("notnull")?;
                let dflt_value = row.get_named::<Option<String>>("dflt_value")?;
                let pk = row.get_named::<i64>("pk")?;
                let parsed_type = ParsedSqlType::parse(&sql_type);

                Ok(Some(ColumnInfo {
                    name,
                    sql_type,
                    parsed_type,
                    sqlite_collation: None,
                    sqlite_generated,
                    mysql: None,
                    postgres: None,
                    // Ordinary rowid tables permit NULL in non-alias primary
                    // keys unless explicitly forbidden. Fix up actual rowid
                    // aliases once the table definition is available.
                    nullable: notnull == 0,
                    default: dflt_value,
                    primary_key: pk > 0,
                    auto_increment: false, // SQLite doesn't report this via PRAGMA
                    comment: None,         // SQLite doesn't support column comments
                }))
            })();
            match column {
                Ok(Some(column)) => columns.push(column),
                Ok(None) => {}
                Err(error) => return Outcome::Err(error),
            }
        }
        if !expressions.is_empty() {
            return Outcome::Err(Error::Custom(format!(
                "SQLite omitted generated columns from table_xinfo for {table_name}"
            )));
        }
        Outcome::Ok(columns)
    }

    async fn postgres_columns<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<ColumnInfo>, Error> {
        // format_type preserves domains/enums, quoted type names, interval/time
        // modifiers and array element modifiers which information_schema's
        // generic data_type cannot reconstruct. Keep generation separate from
        // DEFAULT: a generated expression is not an insert-time default.
        let sql = "SELECT
                       c.column_name,
                       pg_catalog.format_type(a.atttypid, a.atttypmod) AS sql_type,
                       COALESCE(etn.nspname, tn.nspname)::text AS type_schema,
                       COALESCE(et.typname, ty.typname)::text AS type_name,
                       pg_catalog.format_type(COALESCE(et.oid, ty.oid), NULL) AS type_display_name,
                       (et.oid IS NOT NULL) AS type_is_array,
                       c.is_nullable,
                       c.column_default,
                       a.attgenerated::text AS generation_kind,
                       CASE WHEN a.attgenerated <> ''
                            THEN pg_catalog.pg_get_expr(ad.adbin, ad.adrelid)
                            ELSE NULL END AS generation_expression,
                       a.attidentity::text AS identity_kind,
                       seq.seqstart AS identity_start,
                       seq.seqincrement AS identity_increment,
                       seq.seqmin AS identity_minimum,
                       seq.seqmax AS identity_maximum,
                       seq.seqcache AS identity_cache,
                       seq.seqcycle AS identity_cycle,
                       cn.nspname::text AS collation_schema,
                       co.collname::text AS collation_name,
                       COALESCE(d.description, '') as column_comment
                   FROM information_schema.columns c
                   JOIN pg_catalog.pg_namespace n ON n.nspname = c.table_schema
                   JOIN pg_catalog.pg_class t ON t.relnamespace = n.oid AND t.relname = c.table_name
                   JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attnum = c.ordinal_position
                   JOIN pg_catalog.pg_type ty ON ty.oid = a.atttypid
                   JOIN pg_catalog.pg_namespace tn ON tn.oid = ty.typnamespace
                   LEFT JOIN pg_catalog.pg_type et ON et.oid = ty.typelem
                       AND et.typarray = ty.oid AND ty.typstorage <> 'p'
                   LEFT JOIN pg_catalog.pg_namespace etn ON etn.oid = et.typnamespace
                   LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = t.oid AND ad.adnum = a.attnum
                   LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
                   LEFT JOIN pg_catalog.pg_namespace cn ON cn.oid = co.collnamespace
                   LEFT JOIN pg_catalog.pg_depend dep ON a.attidentity <> ''
                       AND dep.refclassid = 'pg_catalog.pg_class'::regclass
                       AND dep.refobjid = t.oid AND dep.refobjsubid = a.attnum
                       AND dep.classid = 'pg_catalog.pg_class'::regclass
                       AND dep.objsubid = 0 AND dep.deptype = 'i'
                   LEFT JOIN pg_catalog.pg_sequence seq ON seq.seqrelid = dep.objid
                   LEFT JOIN pg_catalog.pg_description d ON d.classoid = 'pg_catalog.pg_class'::regclass
                       AND d.objoid = t.oid AND d.objsubid = a.attnum
                   WHERE c.table_name = $1 AND c.table_schema = COALESCE($2::text, current_schema()::text)
                   ORDER BY c.ordinal_position";

        let rows = match conn
            .query(cx, sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        match decode_postgres_columns(&rows) {
            Ok(columns) => Outcome::Ok(columns),
            Err(error) => Outcome::Err(error),
        }
    }

    async fn postgres_primary_key<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<String>, Error> {
        let pk_sql = "SELECT kcu.column_name
                      FROM information_schema.table_constraints tc
                      JOIN information_schema.key_column_usage kcu
                        ON kcu.constraint_name = tc.constraint_name
                       AND kcu.constraint_schema = tc.constraint_schema
                       AND kcu.table_name = tc.table_name
                       AND kcu.table_schema = tc.table_schema
                      WHERE tc.constraint_type = 'PRIMARY KEY'
                        AND tc.table_name = $1
                        AND tc.table_schema = COALESCE($2::text, current_schema()::text)
                      ORDER BY kcu.ordinal_position";
        let pk_rows = match conn
            .query(cx, pk_sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        match pk_rows
            .iter()
            .map(|row| row.get_named::<String>("column_name"))
            .collect::<Result<Vec<_>, Error>>()
        {
            Ok(columns) => Outcome::Ok(columns),
            Err(error) => Outcome::Err(error),
        }
    }

    async fn mysql_columns<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<ColumnInfo>, Error> {
        // MariaDB's catalog quotes literal defaults; SHOW COLUMNS loses that
        // distinction. MySQL identifies expressions through DEFAULT_GENERATED.
        let sql = "SELECT COLUMN_NAME AS column_name, COLUMN_TYPE AS column_type,
                   IS_NULLABLE AS is_nullable, COLUMN_DEFAULT AS column_default,
                   COLUMN_KEY AS column_key, EXTRA AS extra,
                   COLUMN_COMMENT AS column_comment,
                   CHARACTER_SET_NAME AS character_set, COLLATION_NAME AS collation,
                   GENERATION_EXPRESSION AS generation_expression,
                   VERSION() AS server_version
                   FROM information_schema.COLUMNS
                   WHERE TABLE_NAME = ? AND TABLE_SCHEMA = COALESCE(?, DATABASE())
                   ORDER BY ORDINAL_POSITION";
        let rows = match conn
            .query(cx, sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        match decode_mysql_columns(&rows) {
            Ok(columns) => Outcome::Ok(columns),
            Err(error) => Outcome::Err(error),
        }
    }

    // ========================================================================
    // Foreign Key Introspection
    // ========================================================================

    async fn postgres_check_constraints<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<CheckConstraintInfo>, Error> {
        let sql = "SELECT
                       c.conname AS constraint_name,
                       CASE WHEN c.convalidated AND NOT c.connoinherit
                            AND c.conislocal AND c.coninhcount = 0
                            AND COALESCE((to_jsonb(c)->>'conenforced')::boolean, true)
                            THEN 'YES' ELSE 'NO' END AS supported,
                       pg_get_expr(c.conbin, c.conrelid, true) AS constraint_definition
                   FROM pg_constraint c
                   JOIN pg_class t ON t.oid = c.conrelid
                   JOIN pg_namespace n ON n.oid = t.relnamespace
                   WHERE t.relname = $1
                     AND n.nspname = COALESCE($2::text, current_schema()::text)
                     AND c.contype = 'c'
                   ORDER BY c.conname";

        let rows = match conn
            .query(cx, sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        match decode_native_checks(&rows, "constraint_definition") {
            Ok(checks) => Outcome::Ok(checks),
            Err(error) => Outcome::Err(error),
        }
    }

    async fn mysql_check_constraints<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<CheckConstraintInfo>, Error> {
        // MySQL records per-constraint ENFORCED; MariaDB has no such column
        // and instead includes TABLE_NAME in CHECK_CONSTRAINTS. Discover the
        // catalog shape without issuing unsupported SQL on either server.
        let capability_sql = "SELECT TABLE_NAME AS catalog_table, COLUMN_NAME AS catalog_column
            FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'information_schema'
              AND ((TABLE_NAME = 'TABLE_CONSTRAINTS' AND COLUMN_NAME = 'ENFORCED')
                OR (TABLE_NAME = 'CHECK_CONSTRAINTS' AND COLUMN_NAME = 'TABLE_NAME'))";
        let capabilities = match conn.query(cx, capability_sql, &[]).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        let mut has_enforced = false;
        let mut has_table_name = false;
        for row in capabilities {
            let (table, column) = match (
                row.get_named::<String>("catalog_table"),
                row.get_named::<String>("catalog_column"),
            ) {
                (Ok(table), Ok(column)) => (table, column),
                (Err(error), _) | (_, Err(error)) => return Outcome::Err(error),
            };
            has_enforced |= table.eq_ignore_ascii_case("TABLE_CONSTRAINTS")
                && column.eq_ignore_ascii_case("ENFORCED");
            has_table_name |= table.eq_ignore_ascii_case("CHECK_CONSTRAINTS")
                && column.eq_ignore_ascii_case("TABLE_NAME");
        }
        let Some(sql) = mysql_check_catalog_sql(has_enforced, has_table_name) else {
            return Outcome::Err(Error::Custom(
                "Cannot verify CHECK enforcement for this database catalog; an explicit migration is required".into(),
            ));
        };

        let rows = match conn
            .query(cx, &sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        match decode_native_checks(&rows, "check_clause") {
            Ok(checks) => Outcome::Ok(checks),
            Err(error) => Outcome::Err(error),
        }
    }

    async fn table_comment<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Option<String>, Error> {
        match self.dialect {
            Dialect::Sqlite => Outcome::Ok(None),
            Dialect::Postgres => self.postgres_table_comment(cx, conn, table_name).await,
            Dialect::Mysql => self.mysql_table_comment(cx, conn, table_name).await,
        }
    }

    async fn postgres_table_comment<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Option<String>, Error> {
        let sql = "SELECT
                       COALESCE(obj_description(c.oid, 'pg_class'), '') AS table_comment
                   FROM pg_class c
                   JOIN pg_namespace n ON n.oid = c.relnamespace
                   WHERE c.relname = $1
                     AND n.nspname = COALESCE($2::text, current_schema()::text)
                   LIMIT 1";

        let rows = match conn
            .query(cx, sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        let comment = rows.iter().find_map(|row| {
            row.get_named::<String>("table_comment")
                .ok()
                .filter(|s| !s.is_empty())
        });
        Outcome::Ok(comment)
    }

    async fn mysql_table_comment<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Option<String>, Error> {
        let sql = "SELECT TABLE_COMMENT AS table_comment
             FROM information_schema.TABLES
             WHERE TABLE_NAME = ?
               AND TABLE_SCHEMA = COALESCE(?, DATABASE())
             LIMIT 1";

        let rows = match conn
            .query(cx, sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        let comment = rows.iter().find_map(|row| {
            row.get_named::<String>("table_comment")
                .ok()
                .filter(|s| !s.is_empty())
        });
        Outcome::Ok(comment)
    }

    async fn sqlite_foreign_keys<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
        schema: &str,
    ) -> Outcome<Vec<ForeignKeyInfo>, Error> {
        let sql = format!(
            "PRAGMA {schema}.foreign_key_list({})",
            quote_sqlite_identifier(table_name)
        );
        let rows = match conn.query(cx, &sql, &[]).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        let parts = rows
            .iter()
            .map(|row| {
                let id = row.get_named::<i64>("id")?;
                let seq = row.get_named::<i64>("seq")?;
                let target = row
                    .get_named::<Option<String>>("to")?
                    .unwrap_or_else(|| ForeignKeyInfo::IMPLICIT_PRIMARY_KEY.to_owned());
                let fk = ForeignKeyInfo {
                    name: None,
                    column: row.get_named("from")?,
                    foreign_table: row.get_named("table")?,
                    foreign_column: target,
                    on_update: Some(row.get_named::<String>("on_update")?)
                        .filter(|s| s != "NO ACTION"),
                    on_delete: Some(row.get_named::<String>("on_delete")?)
                        .filter(|s| s != "NO ACTION"),
                    deferrability: ForeignKeyDeferrability::NotDeferrable,
                    postgres: None,
                };
                Ok((id, seq, fk))
            })
            .collect::<Result<Vec<_>, Error>>();
        match parts.and_then(group_sqlite_foreign_keys) {
            Ok(fks) => Outcome::Ok(fks),
            Err(error) => Outcome::Err(error),
        }
    }

    async fn postgres_foreign_keys<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<ForeignKeyInfo>, Error> {
        // Both attribute arrays are ordered by the constraint declaration.
        // Unnest them together to preserve pairs, even for non-PK targets.
        let sql = "SELECT c.conname AS constraint_name,
                       src_col.attname AS column_name,
                       ns.nspname AS source_schema,
                       dst_ns.nspname AS foreign_schema,
                       dst.relname AS foreign_table_name,
                       dst_col.attname AS foreign_column_name,
                       c.condeferrable AS deferrable,
                       c.condeferred AS initially_deferred,
                       c.confmatchtype::text AS match_type,
                       pair.ord AS member_position,
                       cardinality(c.conkey)::bigint AS member_count,
                       (c.convalidated AND c.conislocal AND c.coninhcount = 0
                        AND cardinality(c.conkey) = cardinality(c.confkey)
                        AND COALESCE((to_jsonb(c)->>'conenforced')::boolean, true)
                        AND NOT COALESCE((to_jsonb(c)->>'conperiod')::boolean, false)
                        AND COALESCE(to_jsonb(c)->'confdelsetcols' <> '[]'::jsonb, true))
                           AS supported,
                       COALESCE((
                           SELECT string_agg(COALESCE(array_position(c.conkey,
                                      selected.num::smallint)::text, '?'), ',' ORDER BY selected.ord)
                           FROM jsonb_array_elements_text(NULLIF(
                               to_jsonb(c)->'confdelsetcols', 'null'::jsonb))
                               WITH ORDINALITY AS selected(num, ord)
                       ), '') AS delete_positions,
                       CASE c.confdeltype
                         WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT'
                         WHEN 'c' THEN 'CASCADE' WHEN 'n' THEN 'SET NULL'
                         WHEN 'd' THEN 'SET DEFAULT' END AS delete_rule,
                       CASE c.confupdtype
                         WHEN 'a' THEN 'NO ACTION' WHEN 'r' THEN 'RESTRICT'
                         WHEN 'c' THEN 'CASCADE' WHEN 'n' THEN 'SET NULL'
                         WHEN 'd' THEN 'SET DEFAULT' END AS update_rule
                   FROM pg_catalog.pg_constraint c
                   JOIN pg_catalog.pg_class src ON src.oid = c.conrelid
                   JOIN pg_catalog.pg_namespace ns ON ns.oid = src.relnamespace
                   JOIN pg_catalog.pg_class dst ON dst.oid = c.confrelid
                   JOIN pg_catalog.pg_namespace dst_ns ON dst_ns.oid = dst.relnamespace
                   CROSS JOIN LATERAL unnest(c.conkey, c.confkey)
                       WITH ORDINALITY AS pair(src_num, dst_num, ord)
                   JOIN pg_catalog.pg_attribute src_col ON src_col.attrelid = src.oid
                       AND src_col.attnum = pair.src_num
                   JOIN pg_catalog.pg_attribute dst_col ON dst_col.attrelid = dst.oid
                       AND dst_col.attnum = pair.dst_num
                   WHERE c.contype = 'f' AND ns.nspname = COALESCE($2::text, current_schema()::text)
                       AND src.relname = $1
                   ORDER BY c.conname, pair.ord";

        let rows = match conn
            .query(cx, sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        native_foreign_keys(&rows, table_name, self.dialect)
    }

    async fn mysql_foreign_keys<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<ForeignKeyInfo>, Error> {
        // MySQL reports `information_schema` columns in upper case
        // (`CONSTRAINT_NAME`); the aliases pin the names the parser reads.
        // Without them every foreign key was silently dropped (2026-09).
        let sql = "SELECT
                       kcu.constraint_name AS constraint_name,
                       kcu.column_name AS column_name,
                       kcu.table_schema AS source_schema,
                       kcu.referenced_table_schema AS foreign_schema,
                       kcu.referenced_table_name AS foreign_table_name,
                       kcu.referenced_column_name AS foreign_column_name,
                       rc.delete_rule AS delete_rule,
                       rc.update_rule AS update_rule
                   FROM information_schema.key_column_usage AS kcu
                   JOIN information_schema.referential_constraints AS rc
                       ON rc.constraint_name = kcu.constraint_name
                       AND rc.constraint_schema = kcu.constraint_schema
                       AND rc.table_name = kcu.table_name
                   WHERE kcu.table_name = ?
                       AND kcu.table_schema = COALESCE(?, DATABASE())
                       AND kcu.referenced_table_name IS NOT NULL
                   ORDER BY kcu.constraint_name, kcu.ordinal_position";

        let rows = match conn
            .query(cx, sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        native_foreign_keys(&rows, table_name, self.dialect)
    }

    // ========================================================================
    // Index Introspection
    // ========================================================================

    /// Get indexes for a table.
    async fn sqlite_indexes<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
        catalog: &SqliteTableCatalog,
        table_columns: &[ColumnInfo],
    ) -> Outcome<Vec<IndexInfo>, Error> {
        let schema = &catalog.schema;
        let sql = format!(
            "PRAGMA {schema}.index_list({})",
            quote_sqlite_identifier(table_name)
        );
        let rows = match conn.query(cx, &sql, &[]).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        let key_declarations = match sqlite_key_declarations(&catalog.table_sql) {
            Ok(declarations) => declarations,
            Err(error) => return Outcome::Err(error),
        };
        let mut indexes = Vec::with_capacity(rows.len());
        for row in &rows {
            let name = match row.get_named::<String>("name") {
                Ok(name) => name,
                Err(e) => return Outcome::Err(e),
            };
            let unique = match row.get_named::<i64>("unique") {
                Ok(flag) => flag != 0,
                Err(e) => return Outcome::Err(e),
            };
            let origin = row.get_named::<String>("origin").ok().unwrap_or_default();
            let primary = origin == "pk";

            // Autoindexes have no CREATE INDEX entry. Their indexed columns can
            // override the table column's declared collation (including BINARY).
            let autoindex = name.starts_with("sqlite_autoindex_");
            let pragma = if autoindex {
                "index_xinfo"
            } else {
                "index_info"
            };
            let info_sql = format!(
                "PRAGMA {schema}.{pragma}({})",
                quote_sqlite_identifier(&name)
            );
            let info_rows = match conn.query(cx, &info_sql, &[]).await {
                Outcome::Ok(r) => r,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            let mut ordered_columns = Vec::new();
            for row in info_rows {
                if autoindex {
                    match row.get_named::<i64>("key") {
                        Ok(0) => continue, // Auxiliary rowid or WITHOUT ROWID locator.
                        Ok(_) => {}
                        Err(e) => return Outcome::Err(e),
                    }
                }
                let (ordinal, column) = match (
                    row.get_named::<i64>("seqno"),
                    row.get_named::<Option<String>>("name"),
                ) {
                    (Ok(ordinal), Ok(Some(column))) => (ordinal, column),
                    (Ok(_), Ok(None)) => continue, // Expression stored in the catalog SQL.
                    (Err(e), _) | (_, Err(e)) => return Outcome::Err(e),
                };
                let collation = if autoindex {
                    let collation = match row.get_named::<String>("coll") {
                        Ok(value) => value,
                        Err(e) => return Outcome::Err(e),
                    };
                    Some(collation)
                } else {
                    None
                };
                ordered_columns.push((ordinal, column, collation));
            }
            if autoindex && ordered_columns.is_empty() {
                return Outcome::Err(Error::Custom(format!(
                    "Missing key columns for SQLite index {name:?}"
                )));
            }
            ordered_columns.sort_by_key(|(ordinal, _, _)| *ordinal);
            let (columns, catalog_collations): (Vec<_>, Vec<_>) = ordered_columns
                .into_iter()
                .map(|(_, name, collation)| (name, collation))
                .unzip();
            let sqlite_key_collations = if autoindex {
                match sqlite_declared_key_collations(
                    &key_declarations,
                    &columns,
                    &catalog_collations,
                    table_columns,
                    primary,
                ) {
                    Ok(collations) => collations,
                    Err(error) => {
                        return Outcome::Err(Error::Custom(format!(
                            "SQLite index {name:?} on {table_name:?}: {error}"
                        )));
                    }
                }
            } else {
                Vec::new()
            };
            let sqlite_terms = if autoindex {
                None
            } else {
                let Some(terms) = catalog
                    .index_sql
                    .get(&name)
                    .and_then(|sql| sqlite_index_terms(sql))
                else {
                    return Outcome::Err(Error::Custom(format!(
                        "Missing SQLite index definition for {name:?} on {table_name:?}"
                    )));
                };
                (!sqlite_plain_index(terms, &columns)).then(|| terms.to_owned())
            };

            indexes.push(IndexInfo {
                name,
                columns,
                native_terms: None,
                sqlite_terms,
                sqlite_key_collations,
                unique,
                index_type: None, // SQLite doesn't expose index type
                primary,
            });
        }

        Outcome::Ok(indexes)
    }

    async fn postgres_indexes<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<IndexInfo>, Error> {
        // Key attributes can be zero (an expression), and INCLUDE attributes
        // are not part of the key. An inner pg_attribute join silently loses
        // expression keys; treating INCLUDE columns as keys changes uniqueness.
        // The server's non-pretty deparser retains all native term semantics.
        let sql = "SELECT
                       i.relname AS index_name,
                       a.attname AS column_name,
                       k.attnum AS attribute_number,
                       k.ord AS column_ord,
                       ix.indnkeyatts AS key_count,
                       ix.indisunique AS is_unique,
                       am.amname AS index_type,
                       pg_get_indexdef(i.oid, 0, false) AS index_definition,
                       (ix.indisvalid AND ix.indisready AND ix.indislive
                        AND ix.indimmediate AND NOT ix.indisexclusion
                        AND NOT ix.indisclustered AND NOT ix.indisreplident
                        AND NOT i.relispartition AND i.reltablespace = 0) AS is_supported
                   FROM pg_class t
                   JOIN pg_namespace n ON n.oid = t.relnamespace
                   JOIN pg_index ix ON t.oid = ix.indrelid
                   JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord)
                       ON k.ord <= ix.indnkeyatts
                   JOIN pg_class i ON i.oid = ix.indexrelid
                   JOIN pg_am am ON i.relam = am.oid
                   LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
                   WHERE t.relname = $1
                       AND n.nspname = COALESCE($2::text, current_schema()::text)
                       AND t.relkind = 'r'
                       AND NOT EXISTS (
                           SELECT 1
                           FROM pg_constraint c
                           WHERE c.conrelid = t.oid
                             AND c.conindid = i.oid
                             AND c.contype IN ('p', 'u')
                       )
                   ORDER BY i.relname, k.ord";

        let rows = match conn
            .query(cx, sql, &native_table_params(table_name, self.dialect))
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        match postgres_indexes_from_rows(&rows) {
            Ok(indexes) => Outcome::Ok(indexes),
            Err(error) => Outcome::Err(error),
        }
    }

    async fn mysql_indexes<C: Connection>(
        &self,
        cx: &Cx,
        conn: &C,
        table_name: &str,
    ) -> Outcome<Vec<IndexInfo>, Error> {
        // SHOW CREATE retains options that SHOW INDEX cannot describe. Some
        // session modes suppress them, so verify the catalog is complete.
        let context_rows = match conn
            .query(
                cx,
                "SELECT VERSION() AS server_version, @@SESSION.sql_mode AS sql_mode, \
                 @@SESSION.sql_quote_show_create AS quote_identifiers",
                &[],
            )
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let context = match context_rows.as_slice() {
            [row] => match MysqlIndexContext::from_row(row) {
                Ok(context) => context,
                Err(error) => return Outcome::Err(error),
            },
            _ => {
                return Outcome::Err(Error::Custom(
                    "Incomplete MySQL index session metadata".into(),
                ));
            }
        };
        let sql = format!(
            "SHOW INDEX FROM {}",
            quote_table_reference(table_name, self.dialect)
        );
        let rows = match conn.query(cx, &sql, &[]).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let sql = format!(
            "SHOW CREATE TABLE {}",
            quote_table_reference(table_name, self.dialect)
        );
        let create_rows = match conn.query(cx, &sql, &[]).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let definition = match create_rows.as_slice() {
            [row] => match row.get_named::<String>("Create Table") {
                Ok(definition) => definition,
                Err(error) => return Outcome::Err(error),
            },
            _ => {
                return Outcome::Err(Error::Custom(
                    "Incomplete MySQL SHOW CREATE TABLE result".into(),
                ));
            }
        };
        match mysql_indexes_from_rows(&rows, &definition, &context) {
            Ok(indexes) => Outcome::Ok(indexes),
            Err(error) => Outcome::Err(error),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct MysqlIndexContext {
    maria: bool,
    version: u32,
    no_backslash_escapes: bool,
    ansi_quotes: bool,
}

impl MysqlIndexContext {
    fn from_row(row: &sqlmodel_core::Row) -> Result<Self, Error> {
        let version = row.get_named::<String>("server_version")?;
        let maria = version.to_ascii_lowercase().contains("mariadb");
        let number = if maria {
            version.strip_prefix("5.5.5-").unwrap_or(&version)
        } else {
            &version
        };
        let mut parts = number.split('.');
        let major = parts.next().and_then(|part| part.parse::<u32>().ok());
        let minor = parts.next().and_then(|part| part.parse::<u32>().ok());
        let patch = parts.next().and_then(|part| {
            let end = part
                .find(|ch: char| !ch.is_ascii_digit())
                .unwrap_or(part.len());
            part[..end].parse::<u32>().ok()
        });
        let version = match (major, minor, patch) {
            (Some(major), Some(minor), Some(patch))
                if major < 100 && minor < 100 && patch < 100 =>
            {
                major * 10_000 + minor * 100 + patch
            }
            _ => return Err(Error::Custom("Unrecognized MySQL server version".into())),
        };
        let mode = row.get_named::<String>("sql_mode")?.to_ascii_uppercase();
        let modes: Vec<_> = mode.split(',').map(str::trim).collect();
        if row.get_named::<i64>("quote_identifiers")? != 1
            || modes.iter().any(|mode| {
                matches!(
                    *mode,
                    "NO_KEY_OPTIONS" | "ANSI" | "DB2" | "MAXDB" | "MSSQL" | "ORACLE" | "POSTGRESQL"
                )
            })
        {
            return Err(Error::Custom(
                "MySQL index introspection requires quoted SHOW CREATE identifiers and SQL modes that retain native key options".into(),
            ));
        }
        Ok(Self {
            maria,
            version,
            no_backslash_escapes: modes.contains(&"NO_BACKSLASH_ESCAPES"),
            ansi_quotes: modes.contains(&"ANSI_QUOTES"),
        })
    }
}

#[derive(Debug)]
struct MysqlIndexKey {
    column: Option<String>,
    expression: Option<String>,
    prefix: Option<i64>,
    descending: bool,
}

#[derive(Debug)]
struct MysqlIndexDefinition {
    unique: bool,
    primary: bool,
    kind: &'static str,
    keys: Vec<MysqlIndexKey>,
    terms: String,
    visible: bool,
    comment: String,
}

fn mysql_index_error(name: &str, detail: &str) -> Error {
    Error::Custom(format!("Cannot preserve MySQL index {name:?}: {detail}"))
}

/// MySQL and MariaDB use different catalog labels for the same spatial kind.
pub(crate) fn mysql_index_type(method: &str) -> &str {
    if method.eq_ignore_ascii_case("SPATIAL") {
        "RTREE"
    } else {
        method
    }
}

/// Both native catalogs must describe the same complete index. In particular,
/// NULL Column_name denotes a functional key, not a row that can be discarded.
fn mysql_indexes_from_rows(
    rows: &[sqlmodel_core::Row],
    create_sql: &str,
    context: &MysqlIndexContext,
) -> Result<Vec<IndexInfo>, Error> {
    let mut definitions = mysql_index_definitions(create_sql, context)?;
    let mut groups: std::collections::BTreeMap<String, Vec<(i64, &sqlmodel_core::Row)>> =
        std::collections::BTreeMap::new();
    for row in rows {
        let name = row.get_named::<String>("Key_name")?;
        let ordinal = row.get_named::<i64>("Seq_in_index")?;
        if name.is_empty() || ordinal < 1 {
            return Err(mysql_index_error(&name, "invalid key identity or ordinal"));
        }
        groups.entry(name).or_default().push((ordinal, row));
    }
    if groups.len() != definitions.len() {
        return Err(mysql_index_error(
            "",
            "SHOW INDEX and SHOW CREATE disagree about the complete index set",
        ));
    }
    groups
        .into_iter()
        .map(|(name, mut rows)| {
            let definition = definitions
                .remove(&name)
                .ok_or_else(|| mysql_index_error(&name, "missing SHOW CREATE definition"))?;
            rows.sort_by_key(|(ordinal, _)| *ordinal);
            if rows.len() != definition.keys.len() {
                return Err(mysql_index_error(&name, "incomplete key list"));
            }
            let method = mysql_index_type(&rows[0].1.get_named::<String>("Index_type")?)
                .to_ascii_uppercase();
            let supported_method = match definition.kind {
                "INDEX" => matches!(method.as_str(), "BTREE" | "HASH"),
                "FULLTEXT" => method == "FULLTEXT",
                "SPATIAL" => method == "RTREE",
                _ => false,
            };
            if !supported_method {
                return Err(mysql_index_error(
                    &name,
                    "unsupported or inconsistent access method",
                ));
            }
            for (((ordinal, row), key), expected_ordinal) in
                rows.iter().zip(&definition.keys).zip(1_i64..)
            {
                let unique = match row.get_named::<i64>("Non_unique")? {
                    0 => true,
                    1 => false,
                    _ => return Err(mysql_index_error(&name, "invalid uniqueness metadata")),
                };
                let visible = if context.maria {
                    if context.version >= 100_600 || row.contains_column("Ignored") {
                        match row.get_named::<String>("Ignored")?.as_str() {
                            "YES" => false,
                            "NO" => true,
                            _ => return Err(mysql_index_error(&name, "invalid IGNORED metadata")),
                        }
                    } else {
                        true
                    }
                } else if context.version >= 80_000 || row.contains_column("Visible") {
                    match row.get_named::<String>("Visible")?.as_str() {
                        "YES" => true,
                        "NO" => false,
                        _ => return Err(mysql_index_error(&name, "invalid visibility metadata")),
                    }
                } else {
                    true
                };
                if *ordinal != expected_ordinal
                    || unique != definition.unique
                    || visible != definition.visible
                    || !mysql_index_type(&row.get_named::<String>("Index_type")?)
                        .eq_ignore_ascii_case(&method)
                    || row.get_named::<String>("Index_comment")? != definition.comment
                    || !row.get_named::<String>("Comment")?.is_empty()
                    || row
                        .get_named::<Option<String>>("Packed")?
                        .is_some_and(|value| !value.is_empty())
                {
                    return Err(mysql_index_error(
                        &name,
                        "incomplete, inconsistent or unsupported index state",
                    ));
                }
                let column = row.get_named::<Option<String>>("Column_name")?;
                let expression = if row.contains_column("Expression")
                    || (!context.maria && context.version >= 80_013)
                {
                    row.get_named::<Option<String>>("Expression")?
                } else {
                    None
                };
                if column != key.column || column.is_some() == expression.is_some() {
                    return Err(mysql_index_error(
                        &name,
                        "inconsistent column or functional key metadata",
                    ));
                }
                match (expression.as_deref(), key.expression.as_deref()) {
                    (Some(actual), Some(expected))
                        if mysql_index_expression(actual, context)?
                            == mysql_index_expression(expected, context)? => {}
                    (None, None) => {}
                    _ => {
                        return Err(mysql_index_error(
                            &name,
                            "inconsistent functional key expression",
                        ));
                    }
                }
                let prefix = row.get_named::<Option<i64>>("Sub_part")?;
                // SPATIAL indexes expose the engine's internal bounding-box width
                // (for example 32 bytes), not a declared column prefix.
                if prefix.is_some_and(|length| length <= 0)
                    || (method != "RTREE" && prefix != key.prefix)
                    || (method == "RTREE" && key.prefix.is_some())
                {
                    return Err(mysql_index_error(&name, "inconsistent prefix length"));
                }
                match row.get_named::<Option<String>>("Collation")?.as_deref() {
                    Some("A") if !key.descending => {}
                    Some("D") if key.descending => {}
                    None if method != "BTREE" => {}
                    _ => return Err(mysql_index_error(&name, "inconsistent key sort order")),
                }
            }
            let columns: Vec<_> = definition
                .keys
                .iter()
                .filter_map(|key| key.column.clone())
                .collect();
            let plain = native_plain_index(&definition.terms, &columns, Dialect::Mysql);
            if definition.primary && (!plain || method != "BTREE") {
                return Err(mysql_index_error(
                    &name,
                    "native PRIMARY KEY attributes cannot be represented by an ordered column list",
                ));
            }
            Ok(IndexInfo {
                name,
                columns,
                native_terms: (!plain).then(|| NativeIndexTerms {
                    dialect: Dialect::Mysql,
                    sql: definition.terms,
                }),
                sqlite_terms: None,
                sqlite_key_collations: Vec::new(),
                unique: definition.unique,
                index_type: Some(method),
                primary: definition.primary,
            })
        })
        .collect()
}

/// Tokenize the native SHOW CREATE grammar, including its session-dependent
/// quoted strings. Comments stay visible so executable options are not lost.
fn mysql_index_tokens<'a>(
    input: &'a str,
    context: &MysqlIndexContext,
) -> Result<Vec<(usize, &'a str)>, Error> {
    let bytes = input.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let start = i;
        let first = bytes[i];
        i += 1;
        match first {
            byte if byte.is_ascii_whitespace() => continue,
            b'#' => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'-' if bytes.get(i) == Some(&b'-')
                && bytes
                    .get(i + 1)
                    .is_none_or(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control()) =>
            {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i) == Some(&b'*') => {
                i = input[i + 1..]
                    .find("*/")
                    .map(|end| i + end + 3)
                    .ok_or_else(|| mysql_index_error("", "unterminated catalog comment"))?;
            }
            b'\'' | b'"' | b'`' => {
                let identifier = first == b'`' || (first == b'"' && context.ansi_quotes);
                let mut closed = false;
                while i < bytes.len() {
                    let byte = bytes[i];
                    i += 1;
                    if byte == first {
                        if bytes.get(i) == Some(&first) {
                            i += 1;
                        } else {
                            closed = true;
                            break;
                        }
                    } else if byte == b'\\' && !identifier && !context.no_backslash_escapes {
                        if i == bytes.len() {
                            break;
                        }
                        i += 1;
                    }
                }
                if !closed {
                    return Err(mysql_index_error("", "unterminated catalog quote"));
                }
            }
            byte if sqlite_word_byte(byte) => {
                while i < bytes.len() && sqlite_word_byte(bytes[i]) {
                    i += 1;
                }
            }
            _ => {}
        }
        tokens.push((start, &input[start..i]));
    }
    Ok(tokens)
}

fn mysql_index_comment(token: &str) -> bool {
    token.starts_with("/*") || token.starts_with("--") || token.starts_with('#')
}

fn mysql_index_literal(token: &str, context: &MysqlIndexContext) -> Result<String, Error> {
    let delimiter = token
        .chars()
        .next()
        .ok_or_else(|| mysql_index_error("", "missing literal"))?;
    if !matches!(delimiter, '\'' | '"') || !token.ends_with(delimiter) || token.len() < 2 {
        return Err(mysql_index_error("", "invalid index string literal"));
    }
    let mut chars = token[1..token.len() - 1].chars().peekable();
    let mut value = String::new();
    while let Some(ch) = chars.next() {
        if ch == delimiter {
            if chars.next() != Some(delimiter) {
                return Err(mysql_index_error("", "incomplete escaped quote"));
            }
            value.push(ch);
        } else if ch == '\\' && !context.no_backslash_escapes {
            let escaped = chars
                .next()
                .ok_or_else(|| mysql_index_error("", "incomplete string escape"))?;
            match escaped {
                '0' => value.push('\0'),
                'b' => value.push('\u{0008}'),
                'n' => value.push('\n'),
                'r' => value.push('\r'),
                't' => value.push('\t'),
                'Z' => value.push('\u{001a}'),
                '%' | '_' => {
                    value.push('\\');
                    value.push(escaped);
                }
                other => value.push(other),
            }
        } else {
            value.push(ch);
        }
    }
    Ok(value)
}

/// Expand active version comments into ordinary clauses. MariaDB deliberately
/// ignores MySQL comments numbered 50700..99999: retaining such wrappers around
/// INVISIBLE would silently change semantics when a migration changes servers.
fn mysql_normalize_index_sql(sql: &str, context: &MysqlIndexContext) -> Result<String, Error> {
    let mut normalized = String::new();
    let mut end = 0;
    for (start, token) in mysql_index_tokens(sql, context)? {
        normalized.push_str(&sql[end..start]);
        end = start + token.len();
        if mysql_index_comment(token) {
            let executable = token
                .strip_prefix("/*!")
                .map(|body| (false, body))
                .or_else(|| token.strip_prefix("/*M!").map(|body| (true, body)));
            if let Some((maria_only, body)) = executable {
                let body = body
                    .strip_suffix("*/")
                    .ok_or_else(|| mysql_index_error("", "invalid executable option"))?;
                let digits = body.bytes().take_while(u8::is_ascii_digit).count();
                let (version, body) = if digits == 0 {
                    (0, body)
                } else if matches!(digits, 5 | 6) {
                    (
                        body[..digits]
                            .parse::<u32>()
                            .map_err(|_| mysql_index_error("", "invalid option version"))?,
                        &body[digits..],
                    )
                } else {
                    return Err(mysql_index_error(
                        "",
                        "unsupported executable option version",
                    ));
                };
                if (!maria_only || context.maria)
                    && version <= context.version
                    && !(context.maria && !maria_only && (50_700..=99_999).contains(&version))
                {
                    if body.contains("/*") {
                        return Err(mysql_index_error("", "nested executable option"));
                    }
                    normalized.push(' ');
                    normalized.push_str(&mysql_normalize_index_sql(body, context)?);
                }
            }
            normalized.push(' ');
        } else if token.starts_with('"') && context.ansi_quotes {
            let identifier = token[1..token.len() - 1].replace("\"\"", "\"");
            normalized.push_str(&Dialect::Mysql.quote_identifier(&identifier));
        } else if token.starts_with(['\'', '"']) {
            let value = mysql_index_literal(token, context)?;
            if value.contains(['\\', '\0']) {
                return Err(mysql_index_error(
                    "",
                    "mode-dependent backslash or NUL in a native index literal",
                ));
            }
            normalized.push('\'');
            normalized.push_str(&value.replace('\'', "''"));
            normalized.push('\'');
        } else {
            normalized.push_str(token);
        }
    }
    normalized.push_str(&sql[end..]);
    Ok(normalized.trim().to_owned())
}

fn mysql_index_expression(sql: &str, context: &MysqlIndexContext) -> Result<Vec<String>, Error> {
    let sql = mysql_normalize_index_sql(sql, context)?;
    let mut tokens: Vec<_> = mysql_index_tokens(&sql, context)?
        .into_iter()
        .map(|(_, token)| token.to_owned())
        .collect();
    loop {
        if tokens.first().map(String::as_str) != Some("(")
            || tokens.last().map(String::as_str) != Some(")")
        {
            break;
        }
        let mut depth = 0_i64;
        let enclosing = tokens.iter().enumerate().all(|(i, token)| {
            match token.as_str() {
                "(" => depth += 1,
                ")" => depth -= 1,
                _ => {}
            }
            depth > 0 || (depth == 0 && i == tokens.len() - 1)
        });
        if !enclosing {
            break;
        }
        tokens = tokens[1..tokens.len() - 1].to_vec();
    }
    if tokens.is_empty() {
        return Err(mysql_index_error("", "empty functional key"));
    }
    Ok(tokens)
}

fn mysql_index_definitions(
    create_sql: &str,
    context: &MysqlIndexContext,
) -> Result<std::collections::BTreeMap<String, MysqlIndexDefinition>, Error> {
    let tokens = mysql_index_tokens(create_sql, context)?;
    let opening = tokens
        .iter()
        .position(|(_, token)| *token == "(")
        .ok_or_else(|| mysql_index_error("", "missing CREATE TABLE body"))?;
    let mut start = tokens[opening].0 + 1;
    let mut depth = 1_i64;
    let mut fragments = Vec::new();
    let mut closed = false;
    for &(offset, token) in &tokens[opening + 1..] {
        match token {
            "(" => depth += 1,
            ")" => {
                depth -= 1;
                if depth == 0 {
                    fragments.push(&create_sql[start..offset]);
                    closed = true;
                    break;
                }
            }
            "," if depth == 1 => {
                fragments.push(&create_sql[start..offset]);
                start = offset + 1;
            }
            _ => {}
        }
    }
    if !closed {
        return Err(mysql_index_error("", "incomplete CREATE TABLE body"));
    }
    let mut definitions = std::collections::BTreeMap::new();
    for fragment in fragments {
        let initial = mysql_index_tokens(fragment, context)?;
        let Some((_, first)) = initial
            .iter()
            .find(|(_, token)| !mysql_index_comment(token))
        else {
            return Err(mysql_index_error("", "empty CREATE TABLE member"));
        };
        if !matches!(
            first.to_ascii_uppercase().as_str(),
            "PRIMARY" | "UNIQUE" | "KEY" | "INDEX" | "FULLTEXT" | "SPATIAL" | "VECTOR"
        ) {
            continue;
        }
        let sql = mysql_normalize_index_sql(fragment, context)?;
        let tokens = mysql_index_tokens(&sql, context)?;
        let mut i = 0;
        let first = tokens[i].1.to_ascii_uppercase();
        i += 1;
        let primary = first == "PRIMARY";
        let unique = primary || first == "UNIQUE";
        let kind = match first.as_str() {
            "FULLTEXT" => "FULLTEXT",
            "SPATIAL" => "SPATIAL",
            "VECTOR" => {
                return Err(mysql_index_error(
                    "",
                    "VECTOR indexes are not representable",
                ));
            }
            _ => "INDEX",
        };
        if !matches!(first.as_str(), "KEY" | "INDEX") {
            if !tokens.get(i).is_some_and(|(_, token)| {
                token.eq_ignore_ascii_case("KEY") || token.eq_ignore_ascii_case("INDEX")
            }) {
                return Err(mysql_index_error("", "unrecognized index declaration"));
            }
            i += 1;
        }
        let name = if primary {
            "PRIMARY".to_owned()
        } else {
            let (_, token) = tokens
                .get(i)
                .ok_or_else(|| mysql_index_error("", "missing index name"))?;
            let parts = identifier_parts(token, Dialect::Mysql)
                .filter(|parts| parts.len() == 1 && !parts[0].is_empty())
                .ok_or_else(|| mysql_index_error("", "invalid index identifier"))?;
            i += 1;
            parts[0].clone()
        };
        let mut method_seen = false;
        if tokens
            .get(i)
            .is_some_and(|(_, token)| token.eq_ignore_ascii_case("USING"))
        {
            let method = tokens
                .get(i + 1)
                .map(|(_, token)| token.to_ascii_uppercase());
            if !method
                .as_deref()
                .is_some_and(|method| matches!(method, "BTREE" | "HASH" | "RTREE"))
            {
                return Err(mysql_index_error(
                    &name,
                    "unsupported declared access method",
                ));
            }
            method_seen = true;
            i += 2;
        }
        let key_start = i;
        if tokens.get(i).map(|(_, token)| *token) != Some("(") {
            return Err(mysql_index_error(&name, "missing parenthesized keys"));
        }
        let mut depth = 1_i64;
        i += 1;
        let mut part_start = i;
        let mut keys = Vec::new();
        while i < tokens.len() && depth > 0 {
            let token = tokens[i].1;
            if token == "(" {
                depth += 1;
            }
            if token == ")" {
                depth -= 1;
            }
            if (token == "," && depth == 1) || depth == 0 {
                let mut part = &tokens[part_start..i];
                let descending = part
                    .last()
                    .is_some_and(|(_, token)| token.eq_ignore_ascii_case("DESC"));
                if part.last().is_some_and(|(_, token)| {
                    token.eq_ignore_ascii_case("ASC") || token.eq_ignore_ascii_case("DESC")
                }) {
                    part = &part[..part.len() - 1];
                }
                let mut key = MysqlIndexKey {
                    column: None,
                    expression: None,
                    prefix: None,
                    descending,
                };
                if part.first().map(|(_, token)| *token) == Some("(")
                    && part.last().map(|(_, token)| *token) == Some(")")
                    && part.len() >= 3
                {
                    key.expression =
                        Some(sql[part[0].0 + 1..part[part.len() - 1].0].trim().to_owned());
                } else {
                    let column = part
                        .first()
                        .and_then(|(_, token)| identifier_parts(token, Dialect::Mysql))
                        .filter(|parts| parts.len() == 1 && !parts[0].is_empty())
                        .ok_or_else(|| mysql_index_error(&name, "invalid named key"))?;
                    key.column = Some(column[0].clone());
                    match part {
                        [_] => {}
                        [_, (_, "("), (_, length), (_, ")")] => {
                            key.prefix = length.parse::<i64>().ok().filter(|length| *length > 0);
                            if key.prefix.is_none() {
                                return Err(mysql_index_error(&name, "invalid key prefix"));
                            }
                        }
                        _ => return Err(mysql_index_error(&name, "unsupported key attributes")),
                    }
                }
                keys.push(key);
                part_start = i + 1;
            }
            i += 1;
        }
        if depth != 0 || keys.is_empty() {
            return Err(mysql_index_error(&name, "incomplete index keys"));
        }
        let mut terms = sql[tokens[key_start].0..tokens[i - 1].0 + 1].to_owned();
        let mut visible = true;
        let mut comment = String::new();
        let mut options = std::collections::HashSet::new();
        if method_seen {
            options.insert("USING".to_owned());
        }
        while i < tokens.len() {
            let start = tokens[i].0;
            let option = tokens[i].1.to_ascii_uppercase();
            i += 1;
            let identity = match option.as_str() {
                "VISIBLE" | "INVISIBLE" | "IGNORED" | "NOT" => "VISIBILITY",
                _ => &option,
            };
            if !options.insert(identity.to_owned()) {
                return Err(mysql_index_error(&name, "duplicate native index option"));
            }
            if tokens.get(i).map(|(_, token)| *token) == Some("=") {
                i += 1;
            }
            let mut retain = true;
            match option.as_str() {
                "USING" => {
                    if !tokens.get(i).is_some_and(|(_, token)| {
                        matches!(
                            token.to_ascii_uppercase().as_str(),
                            "BTREE" | "HASH" | "RTREE"
                        )
                    }) {
                        return Err(mysql_index_error(&name, "unsupported access method option"));
                    }
                    i += 1;
                    retain = false;
                }
                "COMMENT" | "ENGINE_ATTRIBUTE" | "SECONDARY_ENGINE_ATTRIBUTE" => {
                    if option != "COMMENT" && context.maria {
                        return Err(mysql_index_error(
                            &name,
                            "unsupported MySQL engine attribute on MariaDB",
                        ));
                    }
                    let (_, token) = tokens
                        .get(i)
                        .ok_or_else(|| mysql_index_error(&name, "missing string option"))?;
                    let value = mysql_index_literal(
                        token,
                        &MysqlIndexContext {
                            no_backslash_escapes: true,
                            ..*context
                        },
                    )?;
                    if option == "COMMENT" {
                        comment = value;
                    }
                    i += 1;
                }
                "KEY_BLOCK_SIZE" => {
                    if !tokens
                        .get(i)
                        .is_some_and(|(_, token)| token.parse::<u64>().is_ok())
                    {
                        return Err(mysql_index_error(&name, "invalid key block size"));
                    }
                    i += 1;
                }
                "WITH" => {
                    if !tokens
                        .get(i)
                        .is_some_and(|(_, token)| token.eq_ignore_ascii_case("PARSER"))
                        || !tokens.get(i + 1).is_some_and(|(_, token)| {
                            identifier_parts(token, Dialect::Mysql)
                                .is_some_and(|parts| parts.len() == 1)
                        })
                        || kind != "FULLTEXT"
                    {
                        return Err(mysql_index_error(&name, "invalid full-text parser option"));
                    }
                    i += 2;
                }
                "VISIBLE" | "INVISIBLE" if !context.maria => {
                    visible = option == "VISIBLE";
                    retain = !visible;
                }
                "IGNORED" if context.maria => visible = false,
                "NOT"
                    if context.maria
                        && tokens
                            .get(i)
                            .is_some_and(|(_, token)| token.eq_ignore_ascii_case("IGNORED")) =>
                {
                    i += 1;
                    retain = false;
                }
                "CLUSTERING" if context.maria => {
                    if !tokens.get(i).is_some_and(|(_, token)| {
                        token.eq_ignore_ascii_case("YES") || token.eq_ignore_ascii_case("NO")
                    }) {
                        return Err(mysql_index_error(&name, "invalid clustering option"));
                    }
                    i += 1;
                }
                _ => return Err(mysql_index_error(&name, "unsupported native index option")),
            }
            if retain {
                terms.push(' ');
                let last = tokens[i - 1];
                terms.push_str(&sql[start..last.0 + last.1.len()]);
            }
        }
        let definition = MysqlIndexDefinition {
            unique,
            primary,
            kind,
            keys,
            terms,
            visible,
            comment,
        };
        if definitions.insert(name.clone(), definition).is_some() {
            return Err(mysql_index_error(
                &name,
                "duplicate SHOW CREATE index definition",
            ));
        }
    }
    Ok(definitions)
}

#[derive(Debug)]
struct PostgresUniqueAccumulator {
    columns: Vec<(i64, String)>,
    key_count: usize,
    options: PostgresUniqueInfo,
}

/// Decode both constraint and backing-index metadata before exposing a schema.
/// Reject incomplete rows and unsupported index state instead of losing semantics.
fn postgres_unique_constraints_from_rows(
    rows: &[sqlmodel_core::Row],
) -> Result<Vec<UniqueConstraintInfo>, Error> {
    let mut constraints: std::collections::BTreeMap<String, PostgresUniqueAccumulator> =
        std::collections::BTreeMap::new();
    for row in rows {
        let name = row.get_named::<String>("constraint_name")?;
        if !row.get_named::<bool>("is_supported")? {
            return Err(Error::Custom(format!(
                "PostgreSQL UNIQUE constraint {name:?} has unsupported index state, key, role or tablespace attributes"
            )));
        }
        let column = row.get_named::<String>("column_name")?;
        let ordinal = row.get_named::<i64>("ordinal")?;
        let count = row.get_named::<i64>("key_count")?;
        let key_count = usize::try_from(count)
            .ok()
            .filter(|count| *count > 0)
            .ok_or_else(|| Error::Custom(format!("Invalid UNIQUE key count for {name:?}")))?;
        let index_key_count = row.get_named::<i64>("index_key_count")?;
        let index_attribute_count = row.get_named::<i64>("index_attribute_count")?;
        let included_columns = row.get_named::<Vec<String>>("included_columns")?;
        if index_key_count != count
            || index_attribute_count.checked_sub(index_key_count)
                != i64::try_from(included_columns.len()).ok()
        {
            return Err(Error::Custom(format!(
                "Inconsistent PostgreSQL UNIQUE index coverage for {name:?}"
            )));
        }
        let mut storage_parameters = std::collections::BTreeMap::new();
        for parameter in row.get_named::<Vec<String>>("storage_parameters")? {
            let (key, value) = parameter.split_once('=').ok_or_else(|| {
                Error::Custom(format!(
                    "Invalid PostgreSQL UNIQUE storage parameter for {name:?}"
                ))
            })?;
            if storage_parameters
                .insert(key.to_owned(), value.to_owned())
                .is_some()
            {
                return Err(Error::Custom(format!(
                    "Duplicate PostgreSQL UNIQUE storage parameter for {name:?}"
                )));
            }
        }
        let options = PostgresUniqueInfo {
            nulls_not_distinct: row.get_named::<bool>("nulls_not_distinct")?,
            included_columns,
            deferrable: row.get_named::<bool>("deferrable")?,
            initially_deferred: row.get_named::<bool>("initially_deferred")?,
            storage_parameters,
        };
        let constraint =
            constraints
                .entry(name.clone())
                .or_insert_with(|| PostgresUniqueAccumulator {
                    columns: Vec::new(),
                    key_count,
                    options: options.clone(),
                });
        if constraint.key_count != key_count || constraint.options != options {
            return Err(Error::Custom(format!(
                "Inconsistent PostgreSQL UNIQUE metadata for {name:?}"
            )));
        }
        constraint.columns.push((ordinal, column));
    }

    constraints
        .into_iter()
        .map(|(name, mut constraint)| {
            constraint.columns.sort_by_key(|(ordinal, _)| *ordinal);
            if constraint.columns.len() != constraint.key_count
                || constraint
                    .columns
                    .iter()
                    .zip(1_i64..)
                    .any(|((ordinal, _), expected)| *ordinal != expected)
            {
                return Err(Error::Custom(format!(
                    "Incomplete PostgreSQL UNIQUE key order for {name:?}"
                )));
            }
            let columns: Vec<_> = constraint
                .columns
                .into_iter()
                .map(|(_, column)| column)
                .collect();
            if !constraint.options.valid_for_columns(&columns) {
                return Err(Error::Custom(format!(
                    "Invalid PostgreSQL UNIQUE options for {name:?}"
                )));
            }
            Ok(UniqueConstraintInfo {
                name: Some(name),
                columns,
                postgres: (!constraint.options.is_default()).then_some(constraint.options),
                sqlite_key_collations: Vec::new(),
            })
        })
        .collect()
}

#[derive(Debug)]
struct PostgresIndexAccumulator {
    columns: Vec<(i64, Option<String>)>,
    key_count: usize,
    unique: bool,
    index_type: String,
    definition: String,
}

/// Decode the complete index result before returning any schema metadata.
fn postgres_indexes_from_rows(rows: &[sqlmodel_core::Row]) -> Result<Vec<IndexInfo>, Error> {
    let mut indexes: std::collections::BTreeMap<String, PostgresIndexAccumulator> =
        std::collections::BTreeMap::new();
    for row in rows {
        let name = row.get_named::<String>("index_name")?;
        if !row.get_named::<bool>("is_supported")? {
            return Err(Error::Custom(format!(
                "PostgreSQL index {name:?} has unsupported state, ownership or tablespace attributes"
            )));
        }
        let column = row.get_named::<Option<String>>("column_name")?;
        let attribute = row.get_named::<i64>("attribute_number")?;
        if !((attribute == 0 && column.is_none()) || (attribute > 0 && column.is_some())) {
            return Err(Error::Custom(format!(
                "Missing PostgreSQL key column metadata for index {name:?}"
            )));
        }
        let ordinal = row.get_named::<i64>("column_ord")?;
        let count = row.get_named::<i64>("key_count")?;
        let key_count = usize::try_from(count)
            .ok()
            .filter(|count| *count > 0)
            .ok_or_else(|| Error::Custom(format!("Invalid key count for index {name:?}")))?;
        let unique = row.get_named::<bool>("is_unique")?;
        let index_type = row.get_named::<String>("index_type")?;
        let definition = row.get_named::<String>("index_definition")?;
        if index_type.is_empty() {
            return Err(Error::Custom(format!(
                "Missing PostgreSQL access method for index {name:?}"
            )));
        }
        let index = indexes
            .entry(name.clone())
            .or_insert_with(|| PostgresIndexAccumulator {
                columns: Vec::new(),
                key_count,
                unique,
                index_type: index_type.clone(),
                definition: definition.clone(),
            });
        if index.key_count != key_count
            || index.unique != unique
            || index.index_type != index_type
            || index.definition != definition
        {
            return Err(Error::Custom(format!(
                "Inconsistent PostgreSQL metadata for index {name:?}"
            )));
        }
        index.columns.push((ordinal, column));
    }

    indexes
        .into_iter()
        .map(|(name, mut index)| {
            index.columns.sort_by_key(|(ordinal, _)| *ordinal);
            if index.columns.len() != index.key_count
                || index
                    .columns
                    .iter()
                    .zip(1_i64..)
                    .any(|((ordinal, _), expected)| *ordinal != expected)
            {
                return Err(Error::Custom(format!(
                    "Incomplete PostgreSQL key order for index {name:?}"
                )));
            }
            let columns: Vec<_> = index
                .columns
                .into_iter()
                .filter_map(|(_, column)| column)
                .collect();
            let terms =
                native_index_terms(&index.definition, Dialect::Postgres).ok_or_else(|| {
                    Error::Custom(format!("Missing PostgreSQL definition for index {name:?}"))
                })?;
            let native_terms =
                (!native_plain_index(terms, &columns, Dialect::Postgres)).then(|| {
                    NativeIndexTerms {
                        dialect: Dialect::Postgres,
                        sql: terms.to_owned(),
                    }
                });
            Ok(IndexInfo {
                name,
                columns,
                native_terms,
                sqlite_terms: None,
                sqlite_key_collations: Vec::new(),
                unique: index.unique,
                index_type: Some(index.index_type),
                primary: false,
            })
        })
        .collect()
}

/// The prefix only contains keywords and quoted identifiers. Keep the entire
/// suffix opaque so expression literals and native clauses are never rewritten.
fn native_index_terms(sql: &str, dialect: Dialect) -> Option<&str> {
    let (start, _) = expression_tokens(sql, dialect).find(|(_, token)| *token == "(")?;
    Some(sql[start..].trim_end())
}

fn native_plain_index(terms: &str, columns: &[String], dialect: Dialect) -> bool {
    if columns.is_empty() {
        return false;
    }
    let mut tokens = expression_tokens(terms, dialect).map(|(_, token)| token);
    for (position, column) in columns.iter().enumerate() {
        if tokens.next() != Some(if position == 0 { "(" } else { "," }) {
            return false;
        }
        let Some(token) = tokens.next() else {
            return false;
        };
        if identifier_parts(token, dialect).as_deref() != Some(std::slice::from_ref(column)) {
            return false;
        }
    }
    tokens.next() == Some(")") && tokens.next().is_none()
}

// ============================================================================
// Helper Functions
// ============================================================================

fn scoped_namespace(name: &str, dialect: Dialect) -> Result<String, Error> {
    if dialect == Dialect::Sqlite {
        return Err(Error::Custom(
            "Explicit namespace introspection requires PostgreSQL or MySQL/MariaDB".into(),
        ));
    }
    let mut parts = identifier_parts(name, dialect)
        .filter(|parts| parts.len() == 1 && !parts[0].contains('\0'))
        .ok_or_else(|| Error::Custom(format!("Invalid namespace identifier: {name:?}")))?;
    Ok(parts.pop().expect("exactly one identifier"))
}

fn scoped_table_names(rows: &[sqlmodel_core::Row], dialect: Dialect) -> Result<Vec<String>, Error> {
    if rows.is_empty() {
        return Err(Error::Custom("namespace is missing or inaccessible".into()));
    }
    let mut namespace = None;
    let mut names = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for row in rows {
        let owner = row.get_named::<String>("namespace_name")?;
        if owner.is_empty()
            || owner.contains('\0')
            || namespace
                .as_ref()
                .is_some_and(|previous| previous != &owner)
        {
            return Err(Error::Custom(
                "inconsistent namespace catalog metadata".into(),
            ));
        }
        namespace = Some(owner.clone());
        let Some(table) = row.get_named::<Option<String>>("table_name")? else {
            if rows.len() != 1 {
                return Err(Error::Custom("incomplete namespace table metadata".into()));
            }
            continue;
        };
        if table.is_empty() || table.contains('\0') || !seen.insert(table.clone()) {
            return Err(Error::Custom(
                "invalid or duplicate namespace table metadata".into(),
            ));
        }
        names.push(encode_identifier_parts(&[owner, table], dialect));
    }
    Ok(names)
}

/// Split a native reference without treating quoted dots as separators.
pub(crate) fn identifier_parts(name: &str, dialect: Dialect) -> Option<Vec<String>> {
    let quote = if dialect == Dialect::Mysql { '`' } else { '"' };
    let mut chars = name.chars().peekable();
    let mut parts = Vec::new();
    loop {
        let mut part = String::new();
        if chars.peek() == Some(&quote) {
            chars.next();
            loop {
                match chars.next()? {
                    ch if ch == quote => {
                        if chars.peek() == Some(&quote) {
                            chars.next();
                            part.push(quote);
                        } else {
                            break;
                        }
                    }
                    ch => part.push(ch),
                }
            }
            if chars.peek().is_some_and(|ch| *ch != '.') {
                return None;
            }
        } else {
            while chars.peek().is_some_and(|ch| *ch != '.') {
                part.push(chars.next()?);
            }
        }
        if part.is_empty() {
            return None;
        }
        parts.push(part);
        match chars.next() {
            Some('.') => {}
            None => return Some(parts),
            Some(_) => return None,
        }
    }
}

pub(crate) fn native_table_parts(name: &str, dialect: Dialect) -> Option<(Option<String>, String)> {
    let mut parts = identifier_parts(name, dialect)?;
    if !(1..=2).contains(&parts.len()) {
        return None;
    }
    let table = parts.pop()?;
    Some((parts.pop(), table))
}

/// SQLite retains its literal-name contract; it cannot declare cross-database FKs.
pub(crate) fn quote_table_reference(name: &str, dialect: Dialect) -> String {
    if dialect == Dialect::Sqlite {
        return dialect.quote_identifier(name);
    }
    identifier_parts(name, dialect).map_or_else(
        || dialect.quote_identifier(name),
        |parts| {
            parts
                .iter()
                .map(|part| dialect.quote_identifier(part))
                .collect::<Vec<_>>()
                .join(".")
        },
    )
}

fn native_table_params(name: &str, dialect: Dialect) -> [sqlmodel_core::Value; 2] {
    // table_info validates before any catalog query is dispatched.
    let (schema, table) = native_table_parts(name, dialect).expect("validated table reference");
    [
        sqlmodel_core::Value::Text(table),
        schema.map_or(sqlmodel_core::Value::Null, sqlmodel_core::Value::Text),
    ]
}

pub(crate) fn encode_identifier_parts(parts: &[String], dialect: Dialect) -> String {
    let quote = if dialect == Dialect::Mysql { '`' } else { '"' };
    if parts
        .iter()
        .any(|part| part.contains('.') || part.starts_with(quote))
    {
        parts
            .iter()
            .map(|part| dialect.quote_identifier(part))
            .collect::<Vec<_>>()
            .join(".")
    } else {
        parts.join(".")
    }
}

/// An unqualified FK target in schema metadata belongs to the source table's
/// explicit namespace. Emit that namespace rather than relying on search_path.
pub(crate) fn resolve_table_reference(target: &str, source: &str, dialect: Dialect) -> String {
    if dialect != Dialect::Sqlite
        && let Some((Some(namespace), _)) = native_table_parts(source, dialect)
        && let Some((None, table)) = native_table_parts(target, dialect)
    {
        return encode_identifier_parts(&[namespace, table], dialect);
    }
    target.to_owned()
}

fn catalog_foreign_table(
    source: &str,
    source_schema: &str,
    foreign_schema: &str,
    target: &str,
    dialect: Dialect,
) -> String {
    let qualified_source =
        native_table_parts(source, dialect).is_some_and(|(namespace, _)| namespace.is_some());
    let parts = if qualified_source || foreign_schema != source_schema {
        vec![foreign_schema.to_owned(), target.to_owned()]
    } else {
        vec![target.to_owned()]
    };
    encode_identifier_parts(&parts, dialect)
}

fn native_foreign_keys(
    rows: &[sqlmodel_core::Row],
    table_name: &str,
    dialect: Dialect,
) -> Outcome<Vec<ForeignKeyInfo>, Error> {
    let keys = rows
        .iter()
        .map(|row| {
            let source_schema = row.get_named::<String>("source_schema")?;
            let foreign_schema = row.get_named::<String>("foreign_schema")?;
            let target = row.get_named::<String>("foreign_table_name")?;
            let on_delete = row.get_named::<String>("delete_rule")?;
            let on_update = row.get_named::<String>("update_rule")?;
            Ok(ForeignKeyInfo {
                name: Some(row.get_named::<String>("constraint_name")?),
                column: row.get_named::<String>("column_name")?,
                foreign_table: catalog_foreign_table(
                    table_name,
                    &source_schema,
                    &foreign_schema,
                    &target,
                    dialect,
                ),
                foreign_column: row.get_named::<String>("foreign_column_name")?,
                on_delete: (on_delete != "NO ACTION").then_some(on_delete),
                on_update: (on_update != "NO ACTION").then_some(on_update),
                postgres: None,
                deferrability: if dialect == Dialect::Postgres {
                    match (
                        row.get_named::<bool>("deferrable")?,
                        row.get_named::<bool>("initially_deferred")?,
                    ) {
                        (false, false) => ForeignKeyDeferrability::NotDeferrable,
                        (true, false) => ForeignKeyDeferrability::InitiallyImmediate,
                        (true, true) => ForeignKeyDeferrability::InitiallyDeferred,
                        (false, true) => {
                            return Err(Error::Custom(
                                "PostgreSQL returned an initially deferred, non-deferrable foreign key".into(),
                            ));
                        }
                    }
                } else {
                    ForeignKeyDeferrability::NotDeferrable
                },
            })
        })
        .collect::<Result<Vec<_>, Error>>();
    let keys = keys.and_then(|mut keys| {
        if dialect == Dialect::Postgres {
            postgres_foreign_key_policies(rows, &mut keys)?;
        }
        Ok(keys)
    });
    match keys {
        Ok(keys) => Outcome::Ok(keys),
        Err(error) => Outcome::Err(error),
    }
}

// Resolve selected attnums by their one-based positions in conkey. This keeps
// commas, quotes and arbitrary Unicode in column names out of the wire format.
// On releases before PostgreSQL 15 the JSON field is absent, which means the
// entire referencing tuple receives the action.
fn postgres_foreign_key_policies(
    rows: &[sqlmodel_core::Row],
    keys: &mut [ForeignKeyInfo],
) -> Result<(), Error> {
    let mut seen = std::collections::HashSet::new();
    let mut start = 0;
    while start < keys.len() {
        let row = &rows[start];
        let name = keys[start].name.as_deref().unwrap_or_default();
        let invalid = || {
            Error::Custom(format!(
                "Incomplete or unsupported PostgreSQL foreign key {name:?}; use an explicit migration"
            ))
        };
        let count = usize::try_from(row.get_named::<i64>("member_count")?)
            .ok()
            .filter(|count| *count > 0 && *count <= keys.len() - start)
            .ok_or_else(invalid)?;
        let match_type = row.get_named::<String>("match_type")?;
        let match_full = match match_type.as_str() {
            "s" => false,
            "f" => true,
            _ => return Err(invalid()),
        };
        let selected = row.get_named::<String>("delete_positions")?;
        let members = &keys[start..start + count];
        if name.is_empty() || !seen.insert(name.to_owned()) {
            return Err(invalid());
        }
        for (index, (row, member)) in rows[start..start + count].iter().zip(members).enumerate() {
            if !row.get_named::<bool>("supported")?
                || usize::try_from(row.get_named::<i64>("member_position")?).ok() != Some(index + 1)
                || usize::try_from(row.get_named::<i64>("member_count")?).ok() != Some(count)
                || row.get_named::<String>("match_type")? != match_type
                || row.get_named::<String>("delete_positions")? != selected
                || member.name != members[0].name
                || member.foreign_table != members[0].foreign_table
                || member.on_delete != members[0].on_delete
                || member.on_update != members[0].on_update
                || member.deferrability != members[0].deferrability
            {
                return Err(invalid());
            }
        }
        let mut delete_columns = Vec::new();
        if !selected.is_empty() {
            if !matches!(
                members[0].on_delete.as_deref(),
                Some("SET NULL" | "SET DEFAULT")
            ) {
                return Err(invalid());
            }
            for position in selected.split(',') {
                let column = position
                    .parse::<usize>()
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .and_then(|index| members.get(index))
                    .map(|key| &key.column)
                    .ok_or_else(invalid)?;
                if delete_columns.contains(column) {
                    return Err(invalid());
                }
                delete_columns.push(column.clone());
            }
        }
        let policy = PostgresForeignKeyInfo {
            match_full,
            delete_columns,
        };
        for member in &mut keys[start..start + count] {
            member.postgres = Some(policy.clone());
        }
        start += count;
    }
    Ok(())
}

fn quote_sqlite_identifier(name: &str) -> String {
    let escaped = name.replace('"', "\"\"");
    format!("\"{escaped}\"")
}

#[cfg(test)]
fn quote_mysql_identifier(name: &str) -> String {
    let escaped = name.replace('`', "``");
    format!("`{escaped}`")
}

/// Bind a custom type to its catalog namespace, independent of the search_path
/// used when the migration is replayed. format_type supplies exact modifiers;
/// its unmodified rendering identifies the prefix that can safely be replaced.
fn qualify_postgres_type(row: &sqlmodel_core::Row) -> Result<String, Error> {
    let sql_type: String = row.get_named("sql_type")?;
    let schema: String = row.get_named("type_schema")?;
    let name: String = row.get_named("type_name")?;
    let display_name: String = row.get_named("type_display_name")?;
    let is_array: bool = row.get_named("type_is_array")?;
    let invalid = || {
        Error::Custom(format!(
            "Incomplete or ambiguous PostgreSQL type rendering {sql_type:?} for {schema}.{name}"
        ))
    };
    if sql_type.trim().is_empty()
        || display_name.trim().is_empty()
        || schema.is_empty()
        || name.is_empty()
        || [&sql_type, &schema, &name, &display_name]
            .iter()
            .any(|value| value.contains('\0'))
    {
        return Err(invalid());
    }
    // Builtin types have SQL grammar such as timestamp(3) with time zone;
    // quoting or splitting those names would change their meaning.
    if schema == "pg_catalog" {
        return Ok(sql_type);
    }
    let (display_schema, display_type) =
        native_table_parts(&display_name, Dialect::Postgres).ok_or_else(invalid)?;
    if display_type != name
        || display_schema
            .as_ref()
            .is_some_and(|value| value != &schema)
    {
        return Err(invalid());
    }
    let rendered = if is_array {
        sql_type.strip_suffix("[]").ok_or_else(invalid)?
    } else {
        sql_type.as_str()
    };
    let suffix = rendered.strip_prefix(&display_name).ok_or_else(invalid)?;
    if !suffix.is_empty() && !postgres_type_modifier_is_complete(suffix) {
        return Err(invalid());
    }
    Ok(format!(
        "{}.{}{}{}",
        Dialect::Postgres.quote_identifier(&schema),
        Dialect::Postgres.quote_identifier(&name),
        suffix,
        if is_array { "[]" } else { "" }
    ))
}

/// Extension types can define their own typmod output. Preserve one complete
/// parenthesized modifier rather than assuming numeric precision/scale; refuse
/// incomplete quoting, comments and additional clauses instead of guessing.
fn postgres_type_modifier_is_complete(suffix: &str) -> bool {
    let input = suffix.trim();
    if !input.starts_with('(') || !input.ends_with(')') {
        return false;
    }
    let mut depth = 0_u32;
    let mut previous_end = 0;
    for (offset, token) in expression_tokens(input, Dialect::Postgres) {
        if !input[previous_end..offset].trim().is_empty() {
            return false;
        }
        let end = offset + token.len();
        match token {
            "(" => depth += 1,
            ")" => {
                let Some(next) = depth.checked_sub(1) else {
                    return false;
                };
                depth = next;
                if depth == 0 && end != input.len() {
                    return false;
                }
            }
            ";" | "[" | "]" => return false,
            _ => {
                if token.starts_with('`') {
                    return false;
                }
                if let Some(quote @ ('\'' | '"')) = token.chars().next() {
                    if quote == '\'' && token.contains('\\') {
                        return false;
                    }
                    let mut chars = token[1..].chars().peekable();
                    let mut closed = false;
                    while let Some(ch) = chars.next() {
                        if ch == quote {
                            if chars.peek() == Some(&quote) {
                                chars.next();
                            } else {
                                closed = chars.next().is_none();
                                break;
                            }
                        }
                    }
                    if !closed {
                        return false;
                    }
                } else if token.contains('$') {
                    return false;
                }
            }
        }
        previous_end = end;
    }
    depth == 0 && previous_end == input.len()
}

/// Decode the complete catalog batch or fail without publishing a partial
/// schema. A missing/malformed column must never become a DROP/ADD migration.
fn decode_postgres_columns(rows: &[sqlmodel_core::Row]) -> Result<Vec<ColumnInfo>, Error> {
    let mut names = std::collections::HashSet::new();
    rows.iter()
        .map(|row| {
            let name: String = row.get_named("column_name")?;
            let sql_type = qualify_postgres_type(row)?;
            if name.is_empty() || sql_type.trim().is_empty() || !names.insert(name.clone()) {
                return Err(Error::Custom(format!(
                    "Invalid or duplicate PostgreSQL column {name}"
                )));
            }
            let nullable = match row.get_named::<String>("is_nullable")?.as_str() {
                "YES" => true,
                "NO" => false,
                _ => {
                    return Err(Error::Custom(format!(
                        "Invalid PostgreSQL nullability on {name}"
                    )));
                }
            };
            let default: Option<String> = row.get_named("column_default")?;
            let generation: Option<String> = row.get_named("generation_expression")?;
            let generated = match (
                row.get_named::<String>("generation_kind")?.as_str(),
                generation,
            ) {
                ("", None) => None,
                (kind @ ("s" | "v"), Some(expression)) if !expression.trim().is_empty() => {
                    Some(PostgresGeneratedColumn {
                        expression,
                        stored: kind == "s",
                    })
                }
                _ => {
                    return Err(Error::Custom(format!(
                        "Incomplete PostgreSQL generated column {name}"
                    )));
                }
            };
            let identity = match (
                row.get_named::<String>("identity_kind")?.as_str(),
                row.get_named::<Option<i64>>("identity_start")?,
                row.get_named::<Option<i64>>("identity_increment")?,
                row.get_named::<Option<i64>>("identity_minimum")?,
                row.get_named::<Option<i64>>("identity_maximum")?,
                row.get_named::<Option<i64>>("identity_cache")?,
                row.get_named::<Option<bool>>("identity_cycle")?,
            ) {
                ("", None, None, None, None, None, None) => None,
                (
                    kind @ ("a" | "d"),
                    Some(start),
                    Some(increment),
                    Some(minimum),
                    Some(maximum),
                    Some(cache),
                    Some(cycle),
                ) => Some(PostgresIdentityInfo {
                    always: kind == "a",
                    start,
                    increment,
                    minimum,
                    maximum,
                    cache,
                    cycle,
                }),
                _ => {
                    return Err(Error::Custom(format!(
                        "Incomplete PostgreSQL identity column {name}"
                    )));
                }
            };
            let collation = match (
                row.get_named::<Option<String>>("collation_schema")?,
                row.get_named::<Option<String>>("collation_name")?,
            ) {
                (None, None) => None,
                (Some(schema), Some(name)) if !schema.is_empty() && !name.is_empty() => {
                    Some(encode_identifier_parts(&[schema, name], Dialect::Postgres))
                }
                _ => {
                    return Err(Error::Custom(format!(
                        "Incomplete PostgreSQL collation on {name}"
                    )));
                }
            };
            let comment: String = row.get_named("column_comment")?;
            let auto_increment =
                identity.is_some() || default.as_ref().is_some_and(|d| d.starts_with("nextval("));
            let column = ColumnInfo {
                name,
                parsed_type: ParsedSqlType::parse(&sql_type),
                sql_type,
                sqlite_collation: None,
                sqlite_generated: None,
                mysql: None,
                postgres: Some(PostgresColumnInfo {
                    generation_only: false,
                    collation,
                    generated,
                    identity,
                }),
                nullable,
                auto_increment,
                default,
                primary_key: false, // Filled in by table_info, in key ordinal order.
                comment: (!comment.is_empty()).then_some(comment),
            };
            if !crate::ddl::postgres_column_is_supported(&column) {
                return Err(Error::Custom(format!(
                    "Invalid PostgreSQL column definition {}",
                    column.name
                )));
            }
            Ok(column)
        })
        .collect()
}

fn normalize_check_expression(definition: &str) -> String {
    crate::ddl::model_check_expression(definition).to_owned()
}

/// Quote a decoded native string without depending on NO_BACKSLASH_ESCAPES.
/// Hexadecimal character literals also preserve NUL/control bytes in defaults.
pub(crate) fn mysql_string_literal(value: &str) -> String {
    if value.contains(['\\', '\0']) {
        use std::fmt::Write;
        let mut sql = String::from("_utf8mb4 X'");
        for byte in value.as_bytes() {
            write!(&mut sql, "{byte:02X}").expect("writing to a String cannot fail");
        }
        sql.push('\'');
        sql
    } else {
        format!("'{}'", value.replace('\'', "''"))
    }
}

// MariaDB escapes COLUMN_DEFAULT catalog literals independently of the
// connection's NO_BACKSLASH_ESCAPES setting.
fn mysql_quoted_literal(sql: &str) -> Option<String> {
    let mut chars = sql.strip_prefix('\'')?.chars().peekable();
    let mut value = String::new();
    while let Some(ch) = chars.next() {
        match ch {
            '\'' if chars.peek() == Some(&'\'') => {
                chars.next();
                value.push('\'');
            }
            '\'' => return chars.next().is_none().then_some(value),
            '\\' => {
                let escaped = chars.next()?;
                match escaped {
                    '0' => value.push('\0'),
                    'b' => value.push('\u{0008}'),
                    'n' => value.push('\n'),
                    'r' => value.push('\r'),
                    't' => value.push('\t'),
                    'Z' => value.push('\u{001a}'),
                    '%' | '_' => {
                        value.push('\\');
                        value.push(escaped);
                    }
                    other => value.push(other),
                }
            }
            other => value.push(other),
        }
    }
    None
}

fn mysql_numeric_literal(value: &str) -> bool {
    let value = value.strip_prefix(['+', '-']).unwrap_or(value);
    let mut parts = value.split(['e', 'E']);
    let mantissa = parts.next().unwrap_or_default();
    let mut digits = 0;
    let mut points = 0;
    for ch in mantissa.chars() {
        if ch.is_ascii_digit() {
            digits += 1;
        } else if ch == '.' {
            points += 1;
        } else {
            return false;
        }
    }
    if digits == 0 || points > 1 {
        return false;
    }
    if let Some(exponent) = parts.next() {
        let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
        if exponent.is_empty() || !exponent.bytes().all(|ch| ch.is_ascii_digit()) {
            return false;
        }
    }
    parts.next().is_none()
}

pub(crate) fn mysql_current_timestamp(sql: &str) -> Option<String> {
    let upper = sql.trim().to_ascii_uppercase();
    let precision = upper.strip_prefix("CURRENT_TIMESTAMP")?;
    if precision.is_empty() || precision == "()" || precision == "(0)" {
        return Some("CURRENT_TIMESTAMP".into());
    }
    let digits = precision.strip_prefix('(')?.strip_suffix(')')?;
    (digits.len() == 1 && matches!(digits.as_bytes()[0], b'0'..=b'6'))
        .then(|| format!("CURRENT_TIMESTAMP({digits})"))
}

fn mysql_expression_default(sql: &str) -> Result<String, Error> {
    let sql = sql.trim();
    if sql.is_empty() || sql.contains(['\\', '\0']) {
        return Err(Error::Custom(
            "MySQL default contains a mode-dependent or incomplete expression; use an explicit migration".into(),
        ));
    }
    if mysql_numeric_literal(sql) {
        return Ok(sql.to_owned());
    }
    if let Some(timestamp) = mysql_current_timestamp(sql) {
        return Ok(timestamp);
    }
    // Both engines accept parenthesized expression defaults. Preserve the
    // catalog expression exactly; interpreting it as a literal changes meaning.
    Ok(format!("({sql})"))
}

fn decode_mysql_columns(rows: &[sqlmodel_core::Row]) -> Result<Vec<ColumnInfo>, Error> {
    let mut names = std::collections::HashSet::new();
    rows.iter()
        .map(|row| {
            let name = row.get_named::<String>("column_name")?;
            let sql_type = row.get_named::<String>("column_type")?;
            let nullable = match row.get_named::<String>("is_nullable")?.as_str() {
                "YES" => true,
                "NO" => false,
                _ => return Err(Error::Custom("Invalid native column nullability".into())),
            };
            if name.is_empty() || sql_type.is_empty() || !names.insert(name.clone()) {
                return Err(Error::Custom("Incomplete or duplicate native column metadata".into()));
            }
            let key = row.get_named::<String>("column_key")?;
            if !matches!(key.as_str(), "" | "PRI" | "UNI" | "MUL") {
                return Err(Error::Custom(format!("Unknown MySQL column key role on {name}")));
            }
            let comment = row.get_named::<String>("column_comment")?;
            let mut mysql = MysqlColumnInfo {
                character_set: row.get_named("character_set")?,
                collation: row.get_named("collation")?,
                ..MysqlColumnInfo::default()
            };
            if mysql.character_set.is_some() != mysql.collation.is_some() {
                return Err(Error::Custom(format!("Incomplete MySQL collation on {name}")));
            }
            let generation = row
                .get_named::<Option<String>>("generation_expression")?
                .filter(|s| !s.is_empty());
            let extra = row.get_named::<String>("extra")?.to_ascii_uppercase();
            let mut tokens = extra.split_whitespace();
            let mut auto_increment = false;
            let mut expression_default = false;
            let mut generation_mode = None;
            while let Some(token) = tokens.next() {
                match token {
                    "AUTO_INCREMENT" if !auto_increment => auto_increment = true,
                    "DEFAULT_GENERATED" if !expression_default => expression_default = true,
                    "INVISIBLE" if !mysql.invisible => mysql.invisible = true,
                    "ON" if mysql.on_update.is_none() && tokens.next() == Some("UPDATE") => {
                        mysql.on_update = tokens.next().and_then(mysql_current_timestamp);
                        if mysql.on_update.is_none() {
                            return Err(Error::Custom(format!("Unsupported MySQL ON UPDATE on {name}")));
                        }
                    }
                    "VIRTUAL" | "STORED" if generation_mode.is_none()
                        && tokens.next() == Some("GENERATED") => generation_mode = Some(token),
                    _ => return Err(Error::Custom(format!(
                        "MySQL column {name} has unsupported EXTRA attributes: {extra}"
                    ))),
                }
            }
            mysql.generated = match (generation, generation_mode) {
                (None, None) => None,
                (Some(expression), Some(mode)) if !expression.contains(['\\', '\0']) => {
                    Some(format!("GENERATED ALWAYS AS ({expression}) {mode}"))
                }
                _ => return Err(Error::Custom(format!("Incomplete or mode-dependent MySQL generated column {name}"))),
            };

            let parsed_type = ParsedSqlType::parse(&sql_type);
            let maria = row.get_named::<String>("server_version")?.contains("MariaDB");
            let default = row.get_named::<Option<String>>("column_default")?;
            let default = match default {
                None => None,
                Some(value) if maria && value.eq_ignore_ascii_case("NULL") => None,
                Some(value) => {
                    let literal = if maria {
                        mysql_quoted_literal(&value)
                    } else if expression_default
                        || (matches!(parsed_type.base_type.as_str(), "TIMESTAMP" | "DATETIME")
                            && mysql_current_timestamp(&value).is_some())
                    {
                        None
                    } else {
                        Some(value.clone())
                    };
                    Some(if let Some(value) = literal {
                        if parsed_type.is_numeric() && mysql_numeric_literal(&value) {
                            value
                        } else if parsed_type.base_type == "BIT"
                            && value.strip_prefix("b'").and_then(|s| s.strip_suffix('\''))
                                .is_some_and(|s| !s.is_empty() && s.bytes().all(|ch| matches!(ch, b'0' | b'1')))
                        {
                            value
                        } else {
                            mysql_string_literal(&value)
                        }
                    } else {
                        mysql_expression_default(&value)?
                    })
                }
            };
            let column = ColumnInfo {
                name,
                sql_type,
                parsed_type,
                sqlite_collation: None,
                sqlite_generated: None,
                mysql: Some(mysql),
                postgres: None,
                nullable,
                default,
                primary_key: key == "PRI",
                auto_increment,
                comment: (!comment.is_empty()).then_some(comment),
            };
            if !crate::ddl::mysql_column_is_supported(&column) {
                return Err(Error::Custom(format!(
                    "MySQL column {} contains attributes automatic migrations cannot preserve; use an explicit migration",
                    column.name
                )));
            }
            Ok(column)
        })
        .collect()
}

fn mysql_check_catalog_sql(has_enforced: bool, has_table_name: bool) -> Option<String> {
    if !has_enforced && !has_table_name {
        return None;
    }
    let supported = if has_enforced { "tc.ENFORCED" } else { "'YES'" };
    let table_scope = if has_table_name {
        "AND tc.TABLE_NAME = cc.TABLE_NAME"
    } else {
        ""
    };
    Some(format!(
        "SELECT tc.CONSTRAINT_NAME AS constraint_name,
                {supported} AS supported, cc.CHECK_CLAUSE AS check_clause
         FROM information_schema.TABLE_CONSTRAINTS tc
         JOIN information_schema.CHECK_CONSTRAINTS cc
           ON tc.CONSTRAINT_SCHEMA = cc.CONSTRAINT_SCHEMA
          AND tc.CONSTRAINT_NAME = cc.CONSTRAINT_NAME {table_scope}
         WHERE tc.CONSTRAINT_TYPE = 'CHECK'
           AND tc.TABLE_NAME = ?
           AND tc.TABLE_SCHEMA = COALESCE(?, DATABASE())
         ORDER BY tc.CONSTRAINT_NAME"
    ))
}

fn decode_native_checks(
    rows: &[sqlmodel_core::Row],
    expression_column: &str,
) -> Result<Vec<CheckConstraintInfo>, Error> {
    rows.iter()
        .map(|row| {
            let name = row.get_named::<String>("constraint_name")?;
            let supported = row.get_named::<String>("supported")?;
            if supported != "YES" {
                return Err(Error::Custom(format!(
                    "CHECK constraint `{name}` has validation, inheritance or enforcement attributes that automatic migrations cannot preserve; use an explicit migration"
                )));
            }
            let definition = row.get_named::<String>(expression_column)?;
            let expression = normalize_check_expression(&definition);
            if name.is_empty() || expression.is_empty() {
                return Err(Error::Custom(
                    "Database returned an incomplete CHECK constraint".into(),
                ));
            }
            Ok(CheckConstraintInfo {
                name: Some(name),
                expression,
            })
        })
        .collect()
}

/// An unnamed scalar can use the traditional
/// fk_table_column fallback, but a second constraint on the same column must
/// be addressable without dropping the first one during a rebuild.
pub(crate) fn sqlite_scalar_fk_aliases(
    table: &str,
    keys: &[ForeignKeyInfo],
) -> Vec<(usize, String)> {
    let mut occupied: std::collections::HashSet<_> = keys
        .iter()
        .filter_map(|fk| fk.name.as_ref().map(|name| name.to_ascii_lowercase()))
        .collect();
    let mut aliases = Vec::new();
    for (index, fk) in keys.iter().enumerate().filter(|(_, fk)| fk.name.is_none()) {
        if !occupied.insert(crate::diff::fk_effective_name(table, fk).to_ascii_lowercase()) {
            let mut alias = format!("sqlmodel_sqlite_scalar_{index}");
            while !occupied.insert(alias.clone()) {
                alias.push('_');
            }
            aliases.push((index, alias));
        }
    }
    aliases
}

/// PRAGMA foreign_key_list exposes a shared id and a per-member sequence,
/// but no declaration name. Keep scalar keys unnamed and give each composite
/// a name local to this snapshot. SQLite diffs compare their ordered members.
fn group_sqlite_foreign_keys(
    mut parts: Vec<(i64, i64, ForeignKeyInfo)>,
) -> Result<Vec<ForeignKeyInfo>, Error> {
    parts.sort_by_key(|(id, seq, _)| (*id, *seq));
    for group in parts.chunk_by_mut(|a, b| a.0 == b.0) {
        let id = group[0].0;
        let composite = group.len() > 1;
        for (ordinal, (_, seq, fk)) in group.iter_mut().enumerate() {
            if usize::try_from(*seq) != Ok(ordinal) {
                return Err(Error::Custom(format!(
                    "SQLite foreign key {id} has a missing or duplicated member"
                )));
            }
            if composite {
                fk.name = Some(format!("sqlmodel_sqlite_fk_{id}"));
            }
        }
    }
    Ok(parts.into_iter().map(|(_, _, fk)| fk).collect())
}

struct SqliteForeignKeyDeclaration {
    name: Option<String>,
    columns: Vec<String>,
    foreign_table: String,
    foreign_columns: Vec<String>,
    on_delete: Option<String>,
    on_update: Option<String>,
    deferrability: ForeignKeyDeferrability,
}

fn sqlite_fk_metadata_error(detail: &str) -> Error {
    Error::Custom(format!(
        "Cannot preserve SQLite foreign-key checking policy: {detail}"
    ))
}

/// PRAGMA omits deferral and does not promise declaration order. Match each
/// complete ordered key against the stored SQL instead of assigning policies
/// by PRAGMA id. Identical declarations are interchangeable only when their
/// checking policies agree.
fn set_sqlite_fk_deferrability(sql: &str, keys: &mut [ForeignKeyInfo]) -> Result<(), Error> {
    let mut declarations = sqlite_foreign_key_declarations(sql)?;
    // A genuine user name may look exactly like an anonymous PRAGMA group.
    // Reserve every declaration before assigning any fallback identities.
    let mut reserved = std::collections::HashSet::new();
    for name in declarations.iter().filter_map(|decl| decl.name.as_ref()) {
        if !reserved.insert(name.to_ascii_lowercase()) {
            return Err(sqlite_fk_metadata_error(
                "duplicate declared foreign-key name",
            ));
        }
    }
    let mut visited = vec![false; keys.len()];
    for index in 0..keys.len() {
        if visited[index] {
            continue;
        }
        let first = &keys[index];
        let members: Vec<_> = (index..keys.len())
            .filter(|&i| {
                !visited[i] && (i == index || (first.name.is_some() && keys[i].name == first.name))
            })
            .collect();
        let matches = |declaration: &SqliteForeignKeyDeclaration| {
            declaration.columns.len() == members.len()
                && declaration
                    .foreign_table
                    .eq_ignore_ascii_case(&first.foreign_table)
                && (declaration.foreign_columns.is_empty()
                    || declaration.foreign_columns.len() == members.len())
                && members.iter().enumerate().all(|(ordinal, &i)| {
                    let member = &keys[i];
                    let target_matches = if declaration.foreign_columns.is_empty() {
                        member.references_implicit_primary_key()
                    } else {
                        declaration.foreign_columns[ordinal]
                            .eq_ignore_ascii_case(&member.foreign_column)
                    };
                    declaration.columns[ordinal].eq_ignore_ascii_case(&member.column)
                        && member
                            .foreign_table
                            .eq_ignore_ascii_case(&first.foreign_table)
                        && target_matches
                        && sqlite_fk_action_matches(
                            declaration.on_delete.as_deref(),
                            member.on_delete.as_deref(),
                        )
                        && sqlite_fk_action_matches(
                            declaration.on_update.as_deref(),
                            member.on_update.as_deref(),
                        )
                })
        };
        let Some(position) = declarations
            .iter()
            .position(|declaration| matches(declaration))
        else {
            return Err(sqlite_fk_metadata_error(
                "stored declaration and PRAGMA disagree",
            ));
        };
        let policy = declarations[position].deferrability;
        if declarations
            .iter()
            .any(|declaration| matches(declaration) && declaration.deferrability != policy)
        {
            return Err(sqlite_fk_metadata_error(
                "indistinguishable foreign keys have different checking policies",
            ));
        }
        let name = declarations.remove(position).name.or_else(|| {
            if members.len() < 2 {
                return None;
            }
            let mut alias = first.name.clone()?;
            while !reserved.insert(alias.to_ascii_lowercase()) {
                alias.push('_');
            }
            Some(alias)
        });
        for i in members {
            visited[i] = true;
            keys[i].deferrability = policy;
            keys[i].name.clone_from(&name);
        }
    }
    if !declarations.is_empty() {
        return Err(sqlite_fk_metadata_error(
            "PRAGMA omitted a stored foreign key",
        ));
    }
    Ok(())
}

fn sqlite_fk_action_matches(left: Option<&str>, right: Option<&str>) -> bool {
    left.unwrap_or("NO ACTION")
        .eq_ignore_ascii_case(right.unwrap_or("NO ACTION"))
}

fn sqlite_fk_identifier_list(tokens: &[&str], position: &mut usize) -> Result<Vec<String>, Error> {
    if tokens.get(*position) != Some(&"(") {
        return Err(sqlite_fk_metadata_error("missing key column list"));
    }
    *position += 1;
    let mut columns = Vec::new();
    loop {
        let Some(&column) = tokens.get(*position) else {
            return Err(sqlite_fk_metadata_error("incomplete key column list"));
        };
        if matches!(column, "(" | ")" | ",") {
            return Err(sqlite_fk_metadata_error("invalid key column list"));
        }
        columns.push(sqlite_constraint_name(column));
        *position += 1;
        match tokens.get(*position) {
            Some(&",") => *position += 1,
            Some(&")") => {
                *position += 1;
                return Ok(columns);
            }
            _ => return Err(sqlite_fk_metadata_error("invalid key column separator")),
        }
    }
}

fn sqlite_fk_reference(
    tokens: &[&str],
    position: &mut usize,
    columns: Vec<String>,
) -> Result<SqliteForeignKeyDeclaration, Error> {
    *position += 1; // REFERENCES
    let Some(&target) = tokens.get(*position) else {
        return Err(sqlite_fk_metadata_error("missing referenced table"));
    };
    *position += 1;
    let foreign_columns = if tokens.get(*position) == Some(&"(") {
        sqlite_fk_identifier_list(tokens, position)?
    } else {
        Vec::new()
    };
    let mut declaration = SqliteForeignKeyDeclaration {
        name: None,
        columns,
        foreign_table: sqlite_constraint_name(target),
        foreign_columns,
        on_delete: None,
        on_update: None,
        deferrability: ForeignKeyDeferrability::NotDeferrable,
    };
    while let Some(token) = tokens.get(*position) {
        if token.eq_ignore_ascii_case("ON") {
            let event = tokens
                .get(*position + 1)
                .ok_or_else(|| sqlite_fk_metadata_error("missing referential action"))?;
            let action = tokens
                .get(*position + 2)
                .ok_or_else(|| sqlite_fk_metadata_error("missing referential action"))?;
            *position += 3;
            let action = if action.eq_ignore_ascii_case("SET") || action.eq_ignore_ascii_case("NO")
            {
                let suffix = tokens
                    .get(*position)
                    .ok_or_else(|| sqlite_fk_metadata_error("incomplete referential action"))?;
                *position += 1;
                format!(
                    "{} {}",
                    action.to_ascii_uppercase(),
                    suffix.to_ascii_uppercase()
                )
            } else {
                action.to_ascii_uppercase()
            };
            if !matches!(
                action.as_str(),
                "CASCADE" | "RESTRICT" | "SET NULL" | "SET DEFAULT" | "NO ACTION"
            ) {
                return Err(sqlite_fk_metadata_error("unrecognized referential action"));
            }
            if event.eq_ignore_ascii_case("DELETE") {
                declaration.on_delete = Some(action);
            } else if event.eq_ignore_ascii_case("UPDATE") {
                declaration.on_update = Some(action);
            } else {
                return Err(sqlite_fk_metadata_error("unrecognized referential event"));
            }
        } else if token.eq_ignore_ascii_case("MATCH") {
            // SQLite accepts MATCH names but enforces SIMPLE for all of them.
            if tokens.get(*position + 1).is_none() {
                return Err(sqlite_fk_metadata_error("missing MATCH name"));
            }
            *position += 2;
        } else {
            break;
        }
    }
    Ok(declaration)
}

fn sqlite_fk_checking_policy(
    tokens: &[&str],
    position: &mut usize,
) -> Result<Option<ForeignKeyDeferrability>, Error> {
    let not = tokens
        .get(*position)
        .is_some_and(|token| token.eq_ignore_ascii_case("NOT"));
    let offset = usize::from(not);
    if !tokens
        .get(*position + offset)
        .is_some_and(|token| token.eq_ignore_ascii_case("DEFERRABLE"))
    {
        return Ok(None);
    }
    *position += offset + 1;
    let mut policy = if not {
        ForeignKeyDeferrability::NotDeferrable
    } else {
        ForeignKeyDeferrability::InitiallyImmediate
    };
    if tokens
        .get(*position)
        .is_some_and(|token| token.eq_ignore_ascii_case("INITIALLY"))
    {
        let mode = tokens
            .get(*position + 1)
            .ok_or_else(|| sqlite_fk_metadata_error("missing initial checking mode"))?;
        if mode.eq_ignore_ascii_case("DEFERRED") {
            if !not {
                policy = ForeignKeyDeferrability::InitiallyDeferred;
            }
        } else if !mode.eq_ignore_ascii_case("IMMEDIATE") {
            return Err(sqlite_fk_metadata_error(
                "unrecognized initial checking mode",
            ));
        }
        *position += 2;
    }
    Ok(Some(policy))
}

fn sqlite_foreign_key_declarations(sql: &str) -> Result<Vec<SqliteForeignKeyDeclaration>, Error> {
    let tokens: Vec<_> = sqlite_tokens(sql).map(|(_, token)| token).collect();
    let Some(open) = tokens.iter().position(|&token| token == "(") else {
        return Ok(Vec::new());
    };
    let mut declarations = Vec::new();
    let mut start = open + 1;
    let mut depth = 0usize;
    for i in start..tokens.len() {
        match tokens[i] {
            "(" => depth += 1,
            ")" if depth > 0 => depth -= 1,
            "," | ")" if depth == 0 => {
                let part = &tokens[start..i];
                start = i + 1;
                let mut position = if part
                    .first()
                    .is_some_and(|token| token.eq_ignore_ascii_case("CONSTRAINT"))
                {
                    2
                } else {
                    0
                };
                if part
                    .get(position)
                    .is_some_and(|token| token.eq_ignore_ascii_case("FOREIGN"))
                {
                    position += 1;
                    if !part
                        .get(position)
                        .is_some_and(|token| token.eq_ignore_ascii_case("KEY"))
                    {
                        return Err(sqlite_fk_metadata_error("missing FOREIGN KEY declaration"));
                    }
                    position += 1;
                    let columns = sqlite_fk_identifier_list(part, &mut position)?;
                    if !part
                        .get(position)
                        .is_some_and(|token| token.eq_ignore_ascii_case("REFERENCES"))
                    {
                        return Err(sqlite_fk_metadata_error("missing REFERENCES declaration"));
                    }
                    let mut declaration = sqlite_fk_reference(part, &mut position, columns)?;
                    if part[0].eq_ignore_ascii_case("CONSTRAINT") {
                        declaration.name = Some(sqlite_constraint_name(part[1]));
                    }
                    if let Some(policy) = sqlite_fk_checking_policy(part, &mut position)? {
                        declaration.deferrability = policy;
                    }
                    declarations.push(declaration);
                    if position != part.len() {
                        return Err(sqlite_fk_metadata_error("unrecognized foreign-key suffix"));
                    }
                } else if position == 0 && !part.is_empty() {
                    let column = sqlite_constraint_name(part[0]);
                    let mut nested = 0usize;
                    position = 1;
                    while position < part.len() {
                        match part[position] {
                            "(" => nested += 1,
                            ")" => nested = nested.saturating_sub(1),
                            token if nested == 0 && token.eq_ignore_ascii_case("REFERENCES") => {
                                let name = (position >= 3
                                    && part[position - 2].eq_ignore_ascii_case("CONSTRAINT"))
                                .then(|| sqlite_constraint_name(part[position - 1]));
                                let mut declaration =
                                    sqlite_fk_reference(part, &mut position, vec![column.clone()])?;
                                declaration.name = name;
                                declarations.push(declaration);
                                continue;
                            }
                            _ if nested == 0 => {
                                if let Some(policy) =
                                    sqlite_fk_checking_policy(part, &mut position)?
                                {
                                    // SQLite treats timing as an independent column
                                    // constraint. It updates the most recently declared
                                    // FK, even across another column's declaration.
                                    // Repeated timing clauses use the final policy.
                                    if let Some(declaration) = declarations.last_mut() {
                                        declaration.deferrability = policy;
                                    }
                                    continue;
                                }
                            }
                            _ => {}
                        }
                        position += 1;
                    }
                }
                if tokens[i] == ")" {
                    break;
                }
            }
            _ => {}
        }
    }
    Ok(declarations)
}

/// SQLite auto-assigns a single-column `INTEGER PRIMARY KEY` (the rowid alias)
/// but `PRAGMA table_info` has no way to say so. Report it as `auto_increment`,
/// the way the other engines report their identity / AUTO_INCREMENT columns, so
/// an auto-increment model reads back the same on every engine.
fn mark_sqlite_rowid_alias(columns: &mut [ColumnInfo]) {
    let pk_count = columns.iter().filter(|c| c.primary_key).count();
    if pk_count != 1 {
        return;
    }
    for column in columns.iter_mut() {
        if column.primary_key && column.sql_type.trim().eq_ignore_ascii_case("INTEGER") {
            column.auto_increment = true;
            column.nullable = false;
        }
    }
}

fn sqlite_uses_autoincrement(create_table_sql: &str) -> bool {
    sqlite_tokens(create_table_sql).any(|(_, token)| token.eq_ignore_ascii_case("AUTOINCREMENT"))
}

/// Keep expression bytes between a column-level AS and its matching right
/// parenthesis. Quoted tokens and comments never affect nesting or commas.
fn sqlite_generated_expressions(sql: &str) -> HashMap<String, &str> {
    let mut tokens = sqlite_tokens(sql).peekable();
    let mut expressions = HashMap::new();
    if !tokens.any(|(_, token)| token == "(") {
        return expressions;
    }
    let mut depth = 0;
    let mut column = None;
    let mut expression_start = None;
    while let Some((offset, token)) = tokens.next() {
        match token {
            "(" => depth += 1,
            ")" if depth == 0 => break,
            ")" => {
                depth -= 1;
                if depth == 0
                    && let (Some(name), Some(start)) = (column, expression_start.take())
                {
                    expressions.insert(sqlite_constraint_name(name), &sql[start..offset]);
                }
            }
            "," if depth == 0 => {
                column = None;
                expression_start = None;
            }
            _ if depth == 0 && column.is_none() => column = Some(token),
            _ if depth == 0
                && token.eq_ignore_ascii_case("AS")
                && let Some(&(start, "(")) = tokens.peek() =>
            {
                expression_start = Some(start + 1);
            }
            _ => {}
        }
    }
    expressions
}

/// Introspection expands AS (...) to GENERATED ALWAYS AS (...) VIRTUAL.
/// Compare expression tokens and the effective storage mode so equivalent DDL
/// reaches a fixpoint, while quoted literals retain case and whitespace.
pub(crate) fn sqlite_generation_matches(left: Option<&str>, right: Option<&str>) -> bool {
    fn parts(clause: &str) -> Option<(Vec<&str>, bool)> {
        let mut tokens = sqlite_tokens(clause).map(|(_, token)| token);
        tokens.find(|token| token.eq_ignore_ascii_case("AS"))?;
        if tokens.next()? != "(" {
            return None;
        }
        let mut rest: Vec<_> = tokens.collect();
        let stored = rest.last()?.eq_ignore_ascii_case("STORED");
        if stored || rest.last()?.eq_ignore_ascii_case("VIRTUAL") {
            rest.pop();
        }
        (rest.pop()? == ")").then_some((rest, stored))
    }

    if left == right {
        return true;
    }
    let (Some((a, a_stored)), Some((b, b_stored))) = (left.and_then(parts), right.and_then(parts))
    else {
        return false;
    };
    a_stored == b_stored
        && a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| {
            if a.starts_with(['\'', '"', '`', '[']) {
                *a == b
            } else {
                a.eq_ignore_ascii_case(b)
            }
        })
}

fn sqlite_inline_desc_primary_key(sql: &str) -> Option<String> {
    let mut tokens = sqlite_tokens(sql).map(|(_, token)| token);
    if !tokens.any(|token| token == "(") {
        return None;
    }
    let mut depth = 0;
    let mut column = None;
    let mut previous = ["", ""];
    for token in tokens {
        match token {
            "(" => depth += 1,
            ")" if depth == 0 => break,
            ")" => depth -= 1,
            "," if depth == 0 => column = None,
            _ if depth == 0 && column.is_none() => column = Some(token),
            _ if depth == 0
                && token.eq_ignore_ascii_case("DESC")
                && previous[0].eq_ignore_ascii_case("PRIMARY")
                && previous[1].eq_ignore_ascii_case("KEY") =>
            {
                return column.map(sqlite_constraint_name);
            }
            _ => {}
        }
        previous = [previous[1], token];
    }
    None
}

/// Table options follow the closing parenthesis of the column list. Looking
/// at the suffix keeps column names, defaults and constraint expressions
/// (including quoted parentheses) out of the option grammar.
fn sqlite_table_options(sql: &str) -> (bool, bool) {
    let Some((end, _)) = sqlite_tokens(sql).filter(|(_, token)| *token == ")").last() else {
        return (false, false);
    };
    let mut tokens = sqlite_tokens(&sql[end + 1..]).map(|(_, token)| token);
    let mut strict = false;
    let mut without_rowid = false;
    while let Some(token) = tokens.next() {
        if token.eq_ignore_ascii_case("STRICT") {
            strict = true;
        } else if token.eq_ignore_ascii_case("WITHOUT") {
            without_rowid = tokens
                .next()
                .is_some_and(|t| t.eq_ignore_ascii_case("ROWID"));
        }
    }
    (strict, without_rowid)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SqliteKeyDeclaration {
    primary: bool,
    columns: Vec<String>,
    collations: Vec<Option<String>>,
}

fn sqlite_key_metadata_error(reason: &str) -> Error {
    Error::Custom(format!(
        "Cannot preserve SQLite key collation declarations: {reason}; use an explicit migration"
    ))
}

/// Parenthesized columns and COLLATE expressions are valid indexed terms.
fn sqlite_key_term(
    tokens: &[&str],
    position: &mut usize,
) -> Result<(String, Option<String>), Error> {
    let Some(&token) = tokens.get(*position) else {
        return Err(sqlite_key_metadata_error("missing indexed column"));
    };
    let (column, mut collation) = if token == "(" {
        *position += 1;
        let term = sqlite_key_term(tokens, position)?;
        if tokens.get(*position) != Some(&")") {
            return Err(sqlite_key_metadata_error("unsupported indexed expression"));
        }
        *position += 1;
        term
    } else {
        if !sqlite_key_identifier(token) {
            return Err(sqlite_key_metadata_error("invalid indexed column"));
        }
        *position += 1;
        (sqlite_constraint_name(token), None)
    };
    while tokens
        .get(*position)
        .is_some_and(|token| token.eq_ignore_ascii_case("COLLATE"))
    {
        *position += 1;
        let Some(&name) = tokens
            .get(*position)
            .filter(|name| sqlite_key_identifier(name))
        else {
            return Err(sqlite_key_metadata_error("invalid key collation"));
        };
        collation = Some(sqlite_constraint_name(name));
        *position += 1;
    }
    Ok((column, collation))
}

fn sqlite_key_declarations(sql: &str) -> Result<Vec<SqliteKeyDeclaration>, Error> {
    let tokens: Vec<_> = sqlite_tokens(sql).map(|(_, token)| token).collect();
    let Some(open) = tokens.iter().position(|&token| token == "(") else {
        return Ok(Vec::new());
    };
    let mut declarations = Vec::new();
    let mut start = open + 1;
    let mut depth = 0usize;
    for i in start..tokens.len() {
        match tokens[i] {
            "(" => depth += 1,
            ")" if depth > 0 => depth -= 1,
            "," | ")" if depth == 0 => {
                sqlite_key_declaration(&tokens[start..i], &mut declarations)?;
                start = i + 1;
                if tokens[i] == ")" {
                    return Ok(declarations);
                }
            }
            _ => {}
        }
    }
    Err(sqlite_key_metadata_error("unterminated table declaration"))
}

fn sqlite_key_declaration(
    tokens: &[&str],
    declarations: &mut Vec<SqliteKeyDeclaration>,
) -> Result<(), Error> {
    let Some(first) = tokens.first() else {
        return Err(sqlite_key_metadata_error("empty table declaration"));
    };
    let named = first.eq_ignore_ascii_case("CONSTRAINT");
    let offset = if named { 2 } else { 0 };
    let Some(keyword) = tokens.get(offset) else {
        return Err(sqlite_key_metadata_error("incomplete named constraint"));
    };
    let primary = keyword.eq_ignore_ascii_case("PRIMARY");
    if !primary && !keyword.eq_ignore_ascii_case("UNIQUE") {
        if !named
            && !keyword.eq_ignore_ascii_case("CHECK")
            && !keyword.eq_ignore_ascii_case("FOREIGN")
        {
            sqlite_inline_key_declarations(tokens, declarations)?;
        }
        return Ok(());
    }
    if primary
        && !tokens
            .get(offset + 1)
            .is_some_and(|token| token.eq_ignore_ascii_case("KEY"))
    {
        return Err(sqlite_key_metadata_error("missing PRIMARY KEY declaration"));
    }
    let mut position = offset + if primary { 2 } else { 1 };
    if tokens.get(position) != Some(&"(") {
        return Err(sqlite_key_metadata_error("missing key column list"));
    }
    position += 1;
    let mut columns = Vec::new();
    let mut collations = Vec::new();
    loop {
        let (column, collation) = sqlite_key_term(tokens, &mut position)?;
        columns.push(column);
        collations.push(collation);
        if tokens.get(position).is_some_and(|token| {
            token.eq_ignore_ascii_case("ASC") || token.eq_ignore_ascii_case("DESC")
        }) {
            position += 1;
        }
        match tokens.get(position) {
            Some(&",") => position += 1,
            Some(&")") => break,
            _ => return Err(sqlite_key_metadata_error("unsupported key column list")),
        }
    }
    declarations.push(SqliteKeyDeclaration {
        primary,
        columns,
        collations,
    });
    Ok(())
}

fn sqlite_inline_key_declarations(
    tokens: &[&str],
    declarations: &mut Vec<SqliteKeyDeclaration>,
) -> Result<(), Error> {
    let column = sqlite_constraint_name(tokens[0]);
    let mut position = 1;
    let mut depth = 0usize;
    while position < tokens.len() {
        let token = tokens[position];
        match token {
            "(" => depth += 1,
            ")" => depth = depth.saturating_sub(1),
            _ if depth == 0
                && (token.eq_ignore_ascii_case("CONSTRAINT")
                    || token.eq_ignore_ascii_case("COLLATE")
                    || token.eq_ignore_ascii_case("REFERENCES")) =>
            {
                // These names are not constraints. Column-level COLLATE is
                // always the column default, even when written after UNIQUE.
                if tokens.get(position + 1).is_none() {
                    return Err(sqlite_key_metadata_error("incomplete column constraint"));
                }
                position += 2;
                continue;
            }
            _ if depth == 0
                && (token.eq_ignore_ascii_case("UNIQUE")
                    || (token.eq_ignore_ascii_case("PRIMARY")
                        && tokens
                            .get(position + 1)
                            .is_some_and(|next| next.eq_ignore_ascii_case("KEY")))) =>
            {
                declarations.push(SqliteKeyDeclaration {
                    primary: token.eq_ignore_ascii_case("PRIMARY"),
                    columns: vec![column.clone()],
                    collations: vec![None],
                });
            }
            _ => {}
        }
        position += 1;
    }
    Ok(())
}

fn sqlite_key_identifier(token: &str) -> bool {
    token.as_bytes().first().is_some_and(|&first| {
        sqlite_word_byte(first) || matches!(first, b'\'' | b'"' | b'`' | b'[')
    })
}

/// PRAGMA gives effective collations, not whether a key inherits them. SQLite
/// also coalesces equivalent UNIQUE/PRIMARY KEY clauses into one autoindex;
/// differing inheritance in that group cannot fit one captured constraint.
fn sqlite_declared_key_collations(
    declarations: &[SqliteKeyDeclaration],
    columns: &[String],
    effective_collations: &[Option<String>],
    table_columns: &[ColumnInfo],
    primary: bool,
) -> Result<Vec<Option<String>>, Error> {
    if columns.is_empty()
        || columns.len() != effective_collations.len()
        || effective_collations.iter().any(Option::is_none)
    {
        return Err(sqlite_key_metadata_error("incomplete PRAGMA key metadata"));
    }
    let matches = |declaration: &&SqliteKeyDeclaration| {
        // A rowid-alias PRIMARY KEY has no autoindex and cannot coalesce with
        // an independently declared UNIQUE on the same INTEGER column.
        let rowid_alias = declaration.primary
            && declaration.columns.len() == 1
            && table_columns.iter().any(|column| {
                column.auto_increment && column.name.eq_ignore_ascii_case(&declaration.columns[0])
            });
        !rowid_alias
            && declaration.columns.len() == columns.len()
            && declaration.collations.len() == columns.len()
            && columns.iter().enumerate().all(|(index, name)| {
                let Some(column) = table_columns
                    .iter()
                    .find(|column| column.name.eq_ignore_ascii_case(name))
                else {
                    return false;
                };
                let expected = declaration.collations[index]
                    .as_deref()
                    .or(column.sqlite_collation.as_deref())
                    .unwrap_or("BINARY");
                declaration.columns[index].eq_ignore_ascii_case(name)
                    && effective_collations[index]
                        .as_deref()
                        .is_some_and(|actual| actual.eq_ignore_ascii_case(expected))
            })
    };
    let mut candidates = declarations.iter().filter(matches);
    let Some(first) = candidates.next() else {
        return Err(sqlite_key_metadata_error(
            "stored key declaration and PRAGMA collations disagree",
        ));
    };
    let mut kind_matches = first.primary == primary;
    for candidate in candidates {
        kind_matches |= candidate.primary == primary;
        if first
            .collations
            .iter()
            .zip(&candidate.collations)
            .any(|(left, right)| match (left, right) {
                (Some(left), Some(right)) => !left.eq_ignore_ascii_case(right),
                (None, None) => false,
                _ => true,
            })
        {
            return Err(sqlite_key_metadata_error(
                "coalesced keys have different collation inheritance policies",
            ));
        }
    }
    if !kind_matches {
        return Err(sqlite_key_metadata_error(
            "stored key kind and PRAGMA origin disagree",
        ));
    }
    Ok(if first.collations.iter().all(Option::is_none) {
        Vec::new()
    } else {
        first.collations.clone()
    })
}

/// PRAGMA table_info reports the column type but omits its COLLATE clause.
/// Only a top-level clause in this column's own declaration sets its default
/// collation. Comparisons inside CHECK/default/generated expressions and terms
/// inside table-level UNIQUE or PRIMARY KEY declarations have separate scopes.
fn set_sqlite_column_collations(sql: &str, columns: &mut [ColumnInfo]) {
    let mut tokens = sqlite_tokens(sql).map(|(_, token)| token);
    if !tokens.any(|token| token == "(") {
        return;
    }
    let mut depth = 0;
    let mut column = None;
    let mut collations = HashMap::new();
    while let Some(token) = tokens.next() {
        match token {
            "(" => depth += 1,
            ")" if depth == 0 => break,
            ")" => depth -= 1,
            "," if depth == 0 => column = None,
            _ if depth == 0 && column.is_none() => column = Some(token),
            _ if depth == 0 && token.eq_ignore_ascii_case("COLLATE") => {
                if let (Some(name), Some(collation)) = (column, tokens.next()) {
                    collations.insert(
                        sqlite_constraint_name(name),
                        sqlite_constraint_name(collation),
                    );
                }
            }
            _ => {}
        }
    }
    for column in columns {
        column.sqlite_collation = collations.remove(&column.name);
    }
}

fn extract_sqlite_check_constraints(create_table_sql: &str) -> Vec<CheckConstraintInfo> {
    let tokens: Vec<_> = sqlite_tokens(create_table_sql).collect();
    let mut checks = Vec::new();
    let mut depth = 0usize;
    let mut i = 0;
    while i < tokens.len() {
        let (_, token) = tokens[i];
        match token {
            "(" => depth += 1,
            ")" => depth = depth.saturating_sub(1),
            _ if depth == 1
                && token.eq_ignore_ascii_case("CHECK")
                && tokens.get(i + 1).is_some_and(|(_, next)| *next == "(") =>
            {
                // Name only belongs to a CHECK when CONSTRAINT <name> is
                // immediately before it (one column may have several checks).
                let name = if i >= 2 && tokens[i - 2].1.eq_ignore_ascii_case("CONSTRAINT") {
                    Some(sqlite_constraint_name(tokens[i - 1].1))
                } else {
                    None
                };
                let start = tokens[i + 1].0 + 1;
                i += 2;
                let mut nested = 1;
                while i < tokens.len() {
                    let (offset, part) = tokens[i];
                    match part {
                        "(" => nested += 1,
                        ")" => {
                            nested -= 1;
                            if nested == 0 {
                                // Preserve newlines: a final -- comment needs its
                                // line terminator when this expression is re-emitted.
                                let expression = create_table_sql[start..offset]
                                    .trim_matches([' ', '\t'])
                                    .to_owned();
                                checks.push(CheckConstraintInfo { name, expression });
                                break;
                            }
                        }
                        _ => {}
                    }
                    i += 1;
                }
            }
            _ => {}
        }
        i += 1;
    }
    checks
}

/// SQL token offsets allow CHECK expressions to retain their original bytes,
/// while parentheses, commas and keywords in comments or quotes stay opaque.
pub(crate) fn sqlite_tokens(input: &str) -> impl Iterator<Item = (usize, &str)> {
    expression_tokens(input, Dialect::Sqlite)
}

pub(crate) fn expression_tokens(
    input: &str,
    dialect: Dialect,
) -> impl Iterator<Item = (usize, &str)> {
    let bytes = input.as_bytes();
    let mut i = 0;
    std::iter::from_fn(move || {
        while i < bytes.len() {
            let start = i;
            let first = bytes[i];
            i += 1;
            match first {
                b if b.is_ascii_whitespace() => continue,
                b'-' if bytes.get(i) == Some(&b'-') => {
                    i += 1;
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                    continue;
                }
                b'/' if bytes.get(i) == Some(&b'*') => {
                    i = input[i + 1..]
                        .find("*/")
                        .map_or(bytes.len(), |end| i + end + 3);
                    continue;
                }
                b'\'' | b'"' | b'`' => {
                    let end = first;
                    while i < bytes.len() {
                        i += 1;
                        if bytes[i - 1] == end {
                            if first != b'[' && bytes.get(i) == Some(&end) {
                                i += 1;
                            } else {
                                break;
                            }
                        }
                    }
                }
                b'[' if dialect == Dialect::Sqlite => {
                    while i < bytes.len() {
                        i += 1;
                        if bytes[i - 1] == b']' {
                            break;
                        }
                    }
                }
                b if sqlite_word_byte(b) => {
                    while i < bytes.len() && sqlite_word_byte(bytes[i]) {
                        i += 1;
                    }
                }
                _ => {}
            }
            return Some((start, &input[start..i]));
        }
        None
    })
}

struct SqliteTableCatalog {
    schema: String,
    table_sql: String,
    index_sql: HashMap<String, String>,
}

type SqliteMigrationTables = (Vec<String>, HashMap<String, SqliteModuleTable>);

async fn sqlite_migration_tables<C: Connection>(
    cx: &Cx,
    conn: &C,
) -> Outcome<SqliteMigrationTables, Error> {
    let sql =
        "SELECT name, sql FROM main.sqlite_master WHERE type='table' AND name NOT GLOB 'sqlite_*'";
    let rows = match conn.query(cx, sql, &[]).await {
        Outcome::Ok(rows) => rows,
        Outcome::Err(error) => return Outcome::Err(error),
        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
        Outcome::Panicked(payload) => return Outcome::Panicked(payload),
    };
    let mut declared = HashMap::new();
    for row in &rows {
        let (name, definition) = match (
            row.get_named::<String>("name"),
            row.get_named::<String>("sql"),
        ) {
            (Ok(name), Ok(definition)) => (name, definition),
            (Err(error), _) | (_, Err(error)) => return Outcome::Err(error),
        };
        let mut tokens = sqlite_tokens(&definition).map(|(_, token)| token);
        let create = tokens
            .next()
            .is_some_and(|token| token.eq_ignore_ascii_case("CREATE"));
        let virtual_table = match (create, tokens.next()) {
            (true, Some(kind)) if kind.eq_ignore_ascii_case("TABLE") => false,
            (true, Some(kind))
                if kind.eq_ignore_ascii_case("VIRTUAL")
                    && tokens
                        .next()
                        .is_some_and(|token| token.eq_ignore_ascii_case("TABLE")) =>
            {
                true
            }
            _ => {
                return Outcome::Err(Error::Custom(format!(
                    "Unrecognized SQLite table definition for {name:?}"
                )));
            }
        };
        declared.insert(name, virtual_table);
    }
    // Engines preceding SQLite 3.37 (and compatible drivers with partial
    // PRAGMA support) can still safely plan ordinary schemas. Only a module
    // can own shadows; their names alone never identify them.
    if !declared.values().any(|virtual_table| *virtual_table) {
        return Outcome::Ok((declared.into_keys().collect(), HashMap::new()));
    }
    let rows = match conn.query(cx, "PRAGMA main.table_list", &[]).await {
        Outcome::Ok(rows) => rows,
        Outcome::Err(error) => return Outcome::Err(error),
        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
        Outcome::Panicked(payload) => return Outcome::Panicked(payload),
    };
    match sqlite_migration_table_kinds(declared, &rows) {
        Ok(tables) => Outcome::Ok(tables),
        Err(error) => Outcome::Err(error),
    }
}

fn sqlite_migration_table_kinds(
    mut declared: HashMap<String, bool>,
    rows: &[sqlmodel_core::Row],
) -> Result<SqliteMigrationTables, Error> {
    let mut tables = Vec::new();
    let mut module_tables = HashMap::new();
    for row in rows {
        if !row
            .get_named::<String>("schema")?
            .eq_ignore_ascii_case("main")
        {
            continue;
        }
        let kind = row.get_named::<String>("type")?;
        let name = row.get_named::<String>("name")?;
        if name.starts_with("sqlite_") || kind == "view" {
            continue;
        }
        match (declared.remove(&name), kind.as_str()) {
            (Some(false), "table") => tables.push(name),
            (Some(true), "virtual") => {
                module_tables.insert(name, SqliteModuleTable::Virtual);
            }
            (Some(false), "shadow") => {
                module_tables.insert(name, SqliteModuleTable::Shadow);
            }
            _ => {
                return Err(Error::Custom(format!(
                    "SQLite table_list disagrees with sqlite_master for {name:?} ({kind})"
                )));
            }
        }
    }
    if !declared.is_empty() {
        return Err(Error::Custom(
            "Migration introspection of virtual tables requires complete PRAGMA main.table_list metadata".into()
        ));
    }
    Ok((tables, module_tables))
}

/// Resolve the same unqualified table as PRAGMA table_info. The catalog and
/// subsequent index_info reads must come from that database: different schemas
/// can contain identically named indexes with different definitions.
async fn sqlite_table_catalog<C: Connection>(
    cx: &Cx,
    conn: &C,
    table: &str,
) -> Outcome<Option<SqliteTableCatalog>, Error> {
    let databases = match conn.query(cx, "PRAGMA database_list", &[]).await {
        Outcome::Ok(rows) => rows,
        Outcome::Err(e) => return Outcome::Err(e),
        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
        Outcome::Panicked(p) => return Outcome::Panicked(p),
    };
    let mut schemas = Vec::with_capacity(databases.len());
    for row in databases {
        match (row.get_named::<i64>("seq"), row.get_named::<String>("name")) {
            (Ok(seq), Ok(name)) => schemas.push((seq, name)),
            (Err(e), _) | (_, Err(e)) => return Outcome::Err(e),
        }
    }
    // TEMP shadows main, followed by attached databases in attachment order.
    schemas.sort_by_key(|(seq, name)| (!name.eq_ignore_ascii_case("temp"), *seq));
    for (_, name) in schemas {
        match sqlite_table_catalog_in(cx, conn, table, &name).await {
            Outcome::Ok(None) => {}
            outcome => return outcome,
        }
    }
    Outcome::Ok(None)
}

async fn sqlite_table_catalog_in<C: Connection>(
    cx: &Cx,
    conn: &C,
    table: &str,
    name: &str,
) -> Outcome<Option<SqliteTableCatalog>, Error> {
    let schema = quote_sqlite_identifier(name);
    let catalog = if name.eq_ignore_ascii_case("temp") {
        "sqlite_temp_master".to_owned()
    } else {
        format!("{schema}.sqlite_master")
    };
    let sql = format!(
        "SELECT type, name, sql FROM {catalog} WHERE type IN ('index', 'table', 'view') \
             AND tbl_name=?1 COLLATE NOCASE AND sql IS NOT NULL"
    );
    let rows = match conn
        .query(cx, &sql, &[sqlmodel_core::Value::Text(table.to_owned())])
        .await
    {
        Outcome::Ok(rows) => rows,
        Outcome::Err(e) => return Outcome::Err(e),
        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
        Outcome::Panicked(p) => return Outcome::Panicked(p),
    };
    if !rows.is_empty() {
        let mut entry = SqliteTableCatalog {
            schema,
            table_sql: String::new(),
            index_sql: HashMap::new(),
        };
        for row in rows {
            match (
                row.get_named::<String>("type"),
                row.get_named::<String>("name"),
                row.get_named::<String>("sql"),
            ) {
                (Ok(kind), Ok(name), Ok(sql)) => match kind.as_str() {
                    "table" => entry.table_sql = sql,
                    "index" => {
                        entry.index_sql.insert(name, sql);
                    }
                    _ => {} // A shadowing view has no table constraints or indexes.
                },
                (Err(e), _, _) | (_, Err(e), _) | (_, _, Err(e)) => return Outcome::Err(e),
            }
        }
        return Outcome::Ok(Some(entry));
    }
    Outcome::Ok(None)
}

/// Extract the portion of a catalog CREATE INDEX statement following its
/// table name. Quoted identifiers and comments may themselves contain '('.
pub(crate) fn sqlite_index_terms(sql: &str) -> Option<&str> {
    let mut tokens = sqlite_tokens(sql);
    let (start, _) = tokens.find(|(_, token)| *token == "(")?;
    // SQLite can retain a final -- comment without a newline in sqlite_master.
    // Exclude trailing trivia so the migration's next semicolon is executable.
    let (offset, last) = tokens.last()?;
    Some(&sql[start..offset + last.len()])
}

fn sqlite_plain_index(terms: &str, columns: &[String]) -> bool {
    let mut tokens = sqlite_tokens(terms).map(|(_, token)| token);
    for (i, column) in columns.iter().enumerate() {
        if tokens.next() != Some(if i == 0 { "(" } else { "," })
            || !tokens
                .next()
                .is_some_and(|token| sqlite_constraint_name(token).eq_ignore_ascii_case(column))
        {
            return false;
        }
    }
    tokens.next() == Some(")") && tokens.next().is_none()
}

fn sqlite_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$') || !b.is_ascii()
}

pub(crate) fn sqlite_constraint_name(token: &str) -> String {
    let Some(first) = token.as_bytes().first().copied() else {
        return String::new();
    };
    let last = if first == b'[' { b']' } else { first };
    if matches!(first, b'\'' | b'"' | b'`' | b'[')
        && token.len() >= 2
        && token.as_bytes().last() == Some(&last)
    {
        let delimiter = char::from(last);
        return token[1..token.len() - 1]
            .replace(&format!("{delimiter}{delimiter}"), &delimiter.to_string());
    }
    token.to_owned()
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn virtual_table_inventory_requires_consistent_catalog_kinds() {
        let definitions = HashMap::from([
            ("docs".to_owned(), true),
            ("opaque".to_owned(), false),
            ("docs_backup_data".to_owned(), false),
        ]);
        let row = |name: &str, kind: &str| {
            sqlmodel_core::Row::new(
                vec!["schema".into(), "name".into(), "type".into()],
                vec!["main".into(), name.into(), kind.into()],
            )
        };
        for incomplete in [
            vec![],
            vec![row("docs", "virtual")],
            vec![
                row("docs", "table"),
                row("opaque", "shadow"),
                row("docs_backup_data", "table"),
            ],
        ] {
            assert!(sqlite_migration_table_kinds(definitions.clone(), &incomplete).is_err());
        }
        let (ordinary, modules) = sqlite_migration_table_kinds(
            definitions,
            &[
                row("docs", "virtual"),
                row("opaque", "shadow"),
                row("docs_backup_data", "table"),
            ],
        )
        .unwrap();
        assert_eq!(ordinary, ["docs_backup_data"]);
        assert_eq!(modules["opaque"], SqliteModuleTable::Shadow);
    }

    #[test]
    fn explicit_namespace_identifiers_preserve_quoted_components() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            for name in ["select", "tenant.data", "owner\"name", "owner`name"] {
                assert_eq!(
                    scoped_namespace(&dialect.quote_identifier(name), dialect).unwrap(),
                    name
                );
            }
            for invalid in ["", "tenant.data", "tenant.", "nul\0namespace"] {
                assert!(scoped_namespace(invalid, dialect).is_err(), "{invalid:?}");
            }
        }
        assert!(scoped_namespace("main", Dialect::Sqlite).is_err());
    }

    #[test]
    fn scoped_catalog_names_are_complete_and_keep_namespace_identity() {
        use sqlmodel_core::{Row, Value};
        let row = |namespace: &str, table: Option<&str>| {
            Row::new(
                vec!["namespace_name".into(), "table_name".into()],
                vec![
                    Value::from(namespace),
                    table.map_or(Value::Null, Value::from),
                ],
            )
        };
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let names = scoped_table_names(
                &[
                    row("tenant.data", Some("select")),
                    row("tenant.data", Some("event.log")),
                ],
                dialect,
            )
            .unwrap();
            assert_eq!(
                names,
                vec![
                    format!(
                        "{}.{}",
                        dialect.quote_identifier("tenant.data"),
                        dialect.quote_identifier("select")
                    ),
                    format!(
                        "{}.{}",
                        dialect.quote_identifier("tenant.data"),
                        dialect.quote_identifier("event.log")
                    ),
                ]
            );
            assert!(
                scoped_table_names(&[row("empty", None)], dialect)
                    .unwrap()
                    .is_empty()
            );
            for invalid in [
                Vec::new(),
                vec![row("one", Some("items")), row("two", Some("items"))],
                vec![row("one", Some("items")), row("one", Some("items"))],
                vec![row("one", None), row("one", Some("items"))],
                vec![row("one", Some(""))],
                vec![row("", Some("items"))],
                vec![Row::new(
                    vec!["table_name".into()],
                    vec![Value::from("items")],
                )],
            ] {
                assert!(
                    scoped_table_names(&invalid, dialect).is_err(),
                    "{invalid:?}"
                );
            }
        }
    }

    fn mysql_index_test_context(maria: bool) -> MysqlIndexContext {
        MysqlIndexContext {
            maria,
            version: if maria { 110_809 } else { 80_413 },
            no_backslash_escapes: false,
            ansi_quotes: false,
        }
    }

    fn mysql_index_test_row(
        name: &str,
        ordinal: i64,
        column: Option<&str>,
        overrides: &[(&str, sqlmodel_core::Value)],
    ) -> sqlmodel_core::Row {
        use sqlmodel_core::Value;
        let mut fields = vec![
            ("Key_name", Value::from(name)),
            ("Seq_in_index", Value::BigInt(ordinal)),
            ("Column_name", column.map_or(Value::Null, Value::from)),
            ("Expression", Value::Null),
            ("Non_unique", Value::Int(1)),
            ("Index_type", Value::from("BTREE")),
            ("Sub_part", Value::Null),
            ("Collation", Value::from("A")),
            ("Comment", Value::from("")),
            ("Index_comment", Value::from("")),
            ("Packed", Value::Null),
            ("Visible", Value::from("YES")),
            ("Ignored", Value::from("NO")),
        ];
        for (name, value) in overrides {
            let field = fields.iter_mut().find(|(field, _)| field == name).unwrap();
            field.1 = value.clone();
        }
        sqlmodel_core::Row::new(
            fields.iter().map(|(name, _)| (*name).to_owned()).collect(),
            fields.into_iter().map(|(_, value)| value).collect(),
        )
    }

    #[test]
    fn mysql_indexes_preserve_prefix_function_order_options_and_visibility() {
        use sqlmodel_core::Value;
        let context = mysql_index_test_context(false);
        let sql = r#"CREATE TABLE `items(x)` (
            `code` varchar(64) DEFAULT 'a,b)\'x',
            `tenant` int,
            UNIQUE KEY `prefix,unique` (`code`(4) DESC,`tenant`)
                COMMENT 'owner\'s, prefix' /*!80000 INVISIBLE */,
            KEY `functional` ((lower(`code`)) DESC),
            KEY `plain` (`tenant`,`code`),
            KEY `hashed` USING HASH (`tenant`)
        ) ENGINE=InnoDB"#;
        let prefix_options = [
            ("Non_unique", Value::Int(0)),
            ("Index_comment", Value::from("owner's, prefix")),
            ("Visible", Value::from("NO")),
        ];
        let mut first = prefix_options.to_vec();
        first.extend([("Sub_part", Value::Int(4)), ("Collation", Value::from("D"))]);
        let rows = [
            mysql_index_test_row("plain", 2, Some("code"), &[]),
            mysql_index_test_row("prefix,unique", 2, Some("tenant"), &prefix_options),
            mysql_index_test_row(
                "functional",
                1,
                None,
                &[
                    ("Expression", Value::from("lower(`code`)")),
                    ("Collation", Value::from("D")),
                ],
            ),
            mysql_index_test_row("prefix,unique", 1, Some("code"), &first),
            mysql_index_test_row("plain", 1, Some("tenant"), &[]),
            mysql_index_test_row(
                "hashed",
                1,
                Some("tenant"),
                &[
                    ("Index_type", Value::from("HASH")),
                    ("Collation", Value::Null),
                ],
            ),
        ];
        let indexes = mysql_indexes_from_rows(&rows, sql, &context).unwrap();
        let index = |name| indexes.iter().find(|index| index.name == name).unwrap();
        assert_eq!(index("prefix,unique").columns, ["code", "tenant"]);
        assert!(index("prefix,unique").unique);
        assert_eq!(
            index("prefix,unique").native_terms.as_ref().unwrap().sql,
            "(`code`(4) DESC,`tenant`) COMMENT 'owner''s, prefix' INVISIBLE"
        );
        assert!(index("functional").columns.is_empty());
        assert_eq!(
            index("functional").native_terms.as_ref().unwrap().sql,
            "((lower(`code`)) DESC)"
        );
        assert_eq!(index("plain").columns, ["tenant", "code"]);
        assert!(index("plain").native_terms.is_none());
        assert!(index("hashed").native_terms.is_none());
        assert_eq!(index("hashed").index_type.as_deref(), Some("HASH"));
    }

    #[test]
    fn mysql_index_kinds_do_not_confuse_spatial_width_with_column_prefixes() {
        use sqlmodel_core::Value;
        let sql = r#"CREATE TABLE `items` (
            `body` text, `point` point NOT NULL,
            FULLTEXT KEY `words` (`body`) /*!50100 WITH PARSER `ngram` */,
            SPATIAL KEY `area` (`point`)
        )"#;
        let rows = [
            mysql_index_test_row(
                "words",
                1,
                Some("body"),
                &[
                    ("Index_type", Value::from("FULLTEXT")),
                    ("Collation", Value::Null),
                ],
            ),
            mysql_index_test_row(
                "area",
                1,
                Some("point"),
                &[
                    ("Index_type", Value::from("RTREE")),
                    ("Sub_part", Value::Int(32)),
                    ("Collation", Value::Null),
                ],
            ),
        ];
        let indexes =
            mysql_indexes_from_rows(&rows, sql, &mysql_index_test_context(false)).unwrap();
        assert_eq!(indexes[0].name, "area");
        assert_eq!(indexes[0].index_type.as_deref(), Some("RTREE"));
        assert!(indexes[0].native_terms.is_none());
        assert_eq!(indexes[1].index_type.as_deref(), Some("FULLTEXT"));
        assert_eq!(
            indexes[1].native_terms.as_ref().unwrap().sql,
            "(`body`) WITH PARSER `ngram`"
        );
    }

    #[test]
    fn mariadb_spatial_catalog_labels_preserve_native_index_kind() {
        use sqlmodel_core::Value;
        let row = mysql_index_test_row(
            "area",
            1,
            Some("point"),
            &[
                ("Index_type", Value::from("SPATIAL")),
                ("Sub_part", Value::Int(32)),
                ("Collation", Value::from("A")),
            ],
        );
        let indexes = mysql_indexes_from_rows(
            &[row],
            "CREATE TABLE items (point POINT NOT NULL, SPATIAL KEY area (point))",
            &mysql_index_test_context(true),
        )
        .unwrap();
        assert_eq!(indexes[0].index_type.as_deref(), Some("RTREE"));
        assert_eq!(indexes[0].columns, ["point"]);
        assert!(indexes[0].native_terms.is_none());
    }

    #[test]
    fn mariadb_index_options_and_ansi_identifiers_remain_replayable() {
        use sqlmodel_core::Value;
        let context = MysqlIndexContext {
            ansi_quotes: true,
            no_backslash_escapes: true,
            ..mysql_index_test_context(true)
        };
        let sql = r#"CREATE TABLE "items" (
            "code" varchar(64),
            UNIQUE KEY "owner""s,key" ("code"(8) DESC) USING BTREE
                KEY_BLOCK_SIZE=16 COMMENT 'owner''s key' IGNORED
        )"#;
        let row = mysql_index_test_row(
            "owner\"s,key",
            1,
            Some("code"),
            &[
                ("Non_unique", Value::Int(0)),
                ("Sub_part", Value::Int(8)),
                ("Collation", Value::from("D")),
                ("Ignored", Value::from("YES")),
                ("Index_comment", Value::from("owner's key")),
            ],
        );
        let indexes = mysql_indexes_from_rows(&[row], sql, &context).unwrap();
        assert_eq!(indexes[0].name, "owner\"s,key");
        assert_eq!(
            indexes[0].native_terms.as_ref().unwrap().sql,
            "(`code`(8) DESC) KEY_BLOCK_SIZE=16 COMMENT 'owner''s key' IGNORED"
        );
        assert_eq!(
            mysql_normalize_index_sql(
                "(`code`) /*!80000 INVISIBLE */ /*M!100600 IGNORED */",
                &context
            )
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>(),
            ["(`code`)", "IGNORED"]
        );
    }

    #[test]
    fn mysql_index_catalog_mismatches_reject_the_complete_result() {
        use sqlmodel_core::Value;
        let context = mysql_index_test_context(false);
        let sql = "CREATE TABLE items (a INT, b INT, KEY pair_key (a,b))";
        let first = mysql_index_test_row("pair_key", 1, Some("a"), &[]);
        let second = mysql_index_test_row("pair_key", 2, Some("b"), &[]);
        assert!(mysql_indexes_from_rows(&[first.clone()], sql, &context).is_err());
        assert!(mysql_indexes_from_rows(&[first.clone(), first.clone()], sql, &context).is_err());
        for (field, value) in [
            ("Seq_in_index", Value::Int(3)),
            ("Column_name", Value::Null),
            ("Expression", Value::from("abs(b)")),
            ("Non_unique", Value::Int(0)),
            ("Index_type", Value::from("HASH")),
            ("Sub_part", Value::Int(1)),
            ("Collation", Value::from("D")),
            ("Index_comment", Value::from("unreported")),
            ("Visible", Value::from("NO")),
            ("Comment", Value::from("disabled")),
            ("Packed", Value::from("unknown packing")),
        ] {
            let malformed = mysql_index_test_row("pair_key", 2, Some("b"), &[(field, value)]);
            assert!(
                mysql_indexes_from_rows(&[first.clone(), malformed], sql, &context).is_err(),
                "{field}"
            );
        }
        for missing in ["Visible", "Expression", "Sub_part", "Index_comment"] {
            let values: Vec<_> = second.iter().filter(|(name, _)| *name != missing).collect();
            let malformed = sqlmodel_core::Row::new(
                values.iter().map(|(name, _)| (*name).to_owned()).collect(),
                values.into_iter().map(|(_, value)| value.clone()).collect(),
            );
            assert!(
                mysql_indexes_from_rows(&[first.clone(), malformed], sql, &context).is_err(),
                "{missing}"
            );
        }
        let mut inconsistent = vec![first, second];
        inconsistent.push(mysql_index_test_row("unreported", 1, Some("a"), &[]));
        assert!(mysql_indexes_from_rows(&inconsistent, sql, &context).is_err());
    }

    #[test]
    fn mysql_indexes_refuse_unrepresented_primary_and_native_attributes() {
        use sqlmodel_core::Value;
        let context = mysql_index_test_context(false);
        for definition in [
            "PRIMARY KEY (a DESC)",
            "PRIMARY KEY (a) COMMENT 'primary'",
            "PRIMARY KEY (a) USING HASH",
        ] {
            let sql = format!("CREATE TABLE items (a INT, {definition})");
            let row = mysql_index_test_row(
                "PRIMARY",
                1,
                Some("a"),
                &[
                    ("Non_unique", Value::Int(0)),
                    (
                        "Collation",
                        if definition.contains("DESC") {
                            Value::from("D")
                        } else if definition.contains("HASH") {
                            Value::Null
                        } else {
                            Value::from("A")
                        },
                    ),
                    (
                        "Index_comment",
                        Value::from(if definition.contains("COMMENT") {
                            "primary"
                        } else {
                            ""
                        }),
                    ),
                    (
                        "Index_type",
                        Value::from(if definition.contains("HASH") {
                            "HASH"
                        } else {
                            "BTREE"
                        }),
                    ),
                ],
            );
            assert!(
                mysql_indexes_from_rows(&[row], &sql, &context).is_err(),
                "{definition}"
            );
        }
        for definition in [
            "KEY idx (a) FUTURE_OPTION=1",
            "KEY idx (a) VISIBLE INVISIBLE",
            "KEY idx (a) IGNORED",
            "KEY idx (a) COMMENT 'path\\\\file'",
            "VECTOR INDEX idx (a)",
            "UNIQUE KEY idx (a WITHOUT OVERLAPS)",
        ] {
            let sql = format!("CREATE TABLE items (a INT, {definition})");
            assert!(
                mysql_index_definitions(&sql, &context).is_err(),
                "{definition}"
            );
        }
        let plain = "CREATE TABLE items (a INT, PRIMARY KEY (a))";
        let row = mysql_index_test_row("PRIMARY", 1, Some("a"), &[("Non_unique", Value::Int(0))]);
        let index = mysql_indexes_from_rows(&[row], plain, &context).unwrap();
        assert!(index[0].primary);
        assert_eq!(index[0].columns, ["a"]);
    }

    #[test]
    fn mysql_index_context_rejects_modes_that_hide_native_definitions() {
        use sqlmodel_core::Value;
        let row = |version: &str, mode: &str, quotes: i64| {
            sqlmodel_core::Row::new(
                ["server_version", "sql_mode", "quote_identifiers"]
                    .map(str::to_owned)
                    .to_vec(),
                vec![
                    Value::from(version),
                    Value::from(mode),
                    Value::BigInt(quotes),
                ],
            )
        };
        let maria = MysqlIndexContext::from_row(&row(
            "5.5.5-11.8.9-MariaDB",
            "ANSI_QUOTES,NO_BACKSLASH_ESCAPES",
            1,
        ))
        .unwrap();
        assert!(maria.maria && maria.ansi_quotes && maria.no_backslash_escapes);
        assert_eq!(maria.version, 110_809);
        let mysql =
            MysqlIndexContext::from_row(&row("8.4.13.1", "STRICT_TRANS_TABLES", 1)).unwrap();
        assert_eq!(mysql.version, 80_413);
        assert!(!mysql.maria);
        for mode in [
            "NO_KEY_OPTIONS",
            "ANSI",
            "ORACLE",
            "NO_FIELD_OPTIONS,NO_KEY_OPTIONS,NO_TABLE_OPTIONS",
        ] {
            assert!(
                MysqlIndexContext::from_row(&row("11.8.9-MariaDB", mode, 1)).is_err(),
                "{mode}"
            );
        }
        assert!(MysqlIndexContext::from_row(&row("8.4.13", "", 0)).is_err());
        assert!(MysqlIndexContext::from_row(&row("unrecognized", "", 1)).is_err());
    }

    fn postgres_unique_rows(options: &PostgresUniqueInfo) -> [sqlmodel_core::Row; 2] {
        use sqlmodel_core::Value;
        [(2, "Email"), (1, "tenant")].map(|(ordinal, column)| {
            sqlmodel_core::Row::new(
                [
                    "constraint_name",
                    "column_name",
                    "ordinal",
                    "key_count",
                    "index_key_count",
                    "index_attribute_count",
                    "nulls_not_distinct",
                    "deferrable",
                    "initially_deferred",
                    "storage_parameters",
                    "included_columns",
                    "is_supported",
                ]
                .map(str::to_owned)
                .to_vec(),
                vec![
                    Value::from("tenant_email"),
                    Value::from(column),
                    Value::BigInt(ordinal),
                    Value::BigInt(2),
                    Value::BigInt(2),
                    Value::BigInt(2 + i64::try_from(options.included_columns.len()).unwrap()),
                    Value::Bool(options.nulls_not_distinct),
                    Value::Bool(options.deferrable),
                    Value::Bool(options.initially_deferred),
                    Value::from(
                        options
                            .storage_parameters
                            .iter()
                            .map(|(name, value)| format!("{name}={value}"))
                            .collect::<Vec<_>>(),
                    ),
                    Value::from(options.included_columns.clone()),
                    Value::Bool(true),
                ],
            )
        })
    }

    #[test]
    fn postgres_plain_unique_constraints_preserve_declared_key_order() {
        let rows = postgres_unique_rows(&PostgresUniqueInfo::default());
        let constraints = postgres_unique_constraints_from_rows(&rows).unwrap();
        assert_eq!(constraints.len(), 1);
        assert_eq!(constraints[0].name.as_deref(), Some("tenant_email"));
        assert_eq!(constraints[0].columns, ["tenant", "Email"]);
        assert!(constraints[0].postgres.is_none());
        assert!(constraints[0].sqlite_key_collations.is_empty());
    }

    #[test]
    fn postgres_unique_constraints_preserve_native_checking_and_coverage() {
        let options = PostgresUniqueInfo {
            nulls_not_distinct: true,
            included_columns: vec!["payload".into(), "quoted)column".into()],
            deferrable: true,
            initially_deferred: true,
            storage_parameters: [
                ("fillfactor".into(), "70".into()),
                ("deduplicate_items".into(), "off".into()),
            ]
            .into(),
        };
        let constraints =
            postgres_unique_constraints_from_rows(&postgres_unique_rows(&options)).unwrap();
        assert_eq!(constraints[0].columns, ["tenant", "Email"]);
        assert_eq!(constraints[0].postgres.as_ref(), Some(&options));
        for invalid in [
            PostgresUniqueInfo {
                initially_deferred: true,
                ..Default::default()
            },
            PostgresUniqueInfo {
                included_columns: vec!["tenant".into()],
                ..Default::default()
            },
            PostgresUniqueInfo {
                included_columns: vec!["payload".into(), "payload".into()],
                ..Default::default()
            },
            PostgresUniqueInfo {
                storage_parameters: [("fillfactor".into(), "".into())].into(),
                ..Default::default()
            },
            PostgresUniqueInfo {
                storage_parameters: [("bad key".into(), "70".into())].into(),
                ..Default::default()
            },
        ] {
            assert!(
                postgres_unique_constraints_from_rows(&postgres_unique_rows(&invalid)).is_err()
            );
        }
    }

    fn mysql_catalog_row(
        sql_type: &str,
        default: Option<&str>,
        extra: &str,
        maria: bool,
        overrides: &[(&str, sqlmodel_core::Value)],
    ) -> sqlmodel_core::Row {
        use sqlmodel_core::{Row, Value};
        let mut fields = vec![
            ("column_name", Value::Text("value".into())),
            ("column_type", Value::Text(sql_type.into())),
            ("is_nullable", Value::Text("NO".into())),
            (
                "column_default",
                default.map_or(Value::Null, |s| Value::Text(s.into())),
            ),
            ("column_key", Value::Text(String::new())),
            ("extra", Value::Text(extra.into())),
            ("column_comment", Value::Text("owner's value".into())),
            ("character_set", Value::Null),
            ("collation", Value::Null),
            ("generation_expression", Value::Null),
            (
                "server_version",
                Value::Text(if maria { "11.8.9-MariaDB" } else { "8.4.5" }.into()),
            ),
        ];
        for (name, value) in overrides {
            fields
                .iter_mut()
                .find(|(field, _)| field == name)
                .unwrap()
                .1 = value.clone();
        }
        Row::new(
            fields.iter().map(|(name, _)| (*name).to_owned()).collect(),
            fields.into_iter().map(|(_, value)| value).collect(),
        )
    }

    #[test]
    fn mysql_catalog_defaults_retain_literal_and_expression_meaning() {
        for (maria, raw, extra, sql_type, expected) in [
            (false, "NULL", "", "varchar(24)", "'NULL'"),
            (true, "'NULL'", "", "varchar(24)", "'NULL'"),
            (
                false,
                "CURRENT_TIMESTAMP",
                "",
                "varchar(24)",
                "'CURRENT_TIMESTAMP'",
            ),
            (false, "draft", "", "varchar(24)", "'draft'"),
            (true, "'draft'", "", "varchar(24)", "'draft'"),
            (false, "O'Brien", "", "varchar(24)", "'O''Brien'"),
            (true, "'O''Brien'", "", "varchar(24)", "'O''Brien'"),
            (false, "7", "", "int(11)", "7"),
            (true, "7", "", "int(11)", "7"),
            (
                false,
                "current_timestamp(6)",
                "DEFAULT_GENERATED",
                "timestamp(6)",
                "CURRENT_TIMESTAMP(6)",
            ),
            (
                true,
                "current_timestamp(6)",
                "",
                "timestamp(6)",
                "CURRENT_TIMESTAMP(6)",
            ),
            (false, "(1 + 2)", "DEFAULT_GENERATED", "int", "((1 + 2))"),
            (
                true,
                "concat('a','b')",
                "",
                "varchar(24)",
                "(concat('a','b'))",
            ),
        ] {
            let columns =
                decode_mysql_columns(&[mysql_catalog_row(sql_type, Some(raw), extra, maria, &[])])
                    .unwrap();
            assert_eq!(
                columns[0].default.as_deref(),
                Some(expected),
                "MariaDB={maria}, raw={raw}"
            );
            assert_eq!(columns[0].comment.as_deref(), Some("owner's value"));
        }
        for (maria, raw) in [(false, None), (true, None), (true, Some("NULL"))] {
            let columns =
                decode_mysql_columns(&[mysql_catalog_row("int", raw, "", maria, &[])]).unwrap();
            assert_eq!(columns[0].default, None);
        }
    }

    #[test]
    fn postgres_unique_constraints_refuse_incomplete_or_inconsistent_metadata() {
        use sqlmodel_core::{Row, Value};
        let rows = postgres_unique_rows(&PostgresUniqueInfo::default());
        assert!(postgres_unique_constraints_from_rows(&[rows[0].clone()]).is_err());
        assert!(
            postgres_unique_constraints_from_rows(&[rows[1].clone(), rows[1].clone()]).is_err()
        );
        for (field, value) in [
            (1, Value::Null),
            (2, Value::BigInt(0)),
            (3, Value::BigInt(0)),
            (4, Value::BigInt(3)),
            (5, Value::BigInt(3)),
            (6, Value::Bool(true)),
            (7, Value::Bool(true)),
            (8, Value::Bool(true)),
            (9, Value::from(vec!["missing-equals".to_owned()])),
            (
                9,
                Value::from(vec!["fillfactor=70".to_owned(), "fillfactor=80".to_owned()]),
            ),
            (10, Value::Array(vec![Value::Null])),
            (11, Value::Bool(false)),
        ] {
            let mut values: Vec<_> = rows[0].iter().map(|(_, value)| value.clone()).collect();
            values[field] = value;
            let malformed = Row::new(rows[0].column_names().map(str::to_owned).collect(), values);
            assert!(
                postgres_unique_constraints_from_rows(&[rows[1].clone(), malformed]).is_err(),
                "must reject malformed UNIQUE metadata field {field}",
            );
        }
        let missing = Row::new(vec!["constraint_name".into()], vec![Value::from("missing")]);
        assert!(
            postgres_unique_constraints_from_rows(&[rows[0].clone(), rows[1].clone(), missing])
                .is_err()
        );
    }

    fn postgres_index_row(
        name: &str,
        ordinal: i64,
        column: Option<&str>,
        definition: &str,
    ) -> sqlmodel_core::Row {
        use sqlmodel_core::Value;
        sqlmodel_core::Row::new(
            [
                "index_name",
                "column_name",
                "attribute_number",
                "column_ord",
                "key_count",
                "is_unique",
                "index_type",
                "index_definition",
                "is_supported",
            ]
            .map(str::to_owned)
            .to_vec(),
            vec![
                Value::from(name),
                column.map_or(Value::Null, Value::from),
                Value::BigInt(if column.is_some() { ordinal } else { 0 }),
                Value::BigInt(ordinal),
                Value::BigInt(2),
                Value::Bool(true),
                Value::from("btree"),
                Value::from(definition),
                Value::Bool(true),
            ],
        )
    }

    #[test]
    fn postgres_index_metadata_preserves_expression_keys_and_native_clauses() {
        let terms = "(lower(name) COLLATE \"C\" text_pattern_ops DESC NULLS FIRST, tenant) \
                     INCLUDE (payload) NULLS NOT DISTINCT WITH (fillfactor='70') \
                     WHERE (deleted IS NULL)";
        let definition = format!(
            "CREATE UNIQUE INDEX \"ix(paren\" ON \"s\".\"items(table\" USING btree {terms}"
        );
        let rows = [
            postgres_index_row("ix(paren", 2, Some("tenant"), &definition),
            postgres_index_row("ix(paren", 1, None, &definition),
        ];
        let indexes = postgres_indexes_from_rows(&rows).unwrap();
        assert_eq!(indexes.len(), 1);
        let index = &indexes[0];
        assert_eq!(index.columns, ["tenant"]);
        assert!(index.unique);
        assert!(!index.primary);
        assert_eq!(index.index_type.as_deref(), Some("btree"));
        assert_eq!(
            index.native_terms,
            Some(NativeIndexTerms {
                dialect: Dialect::Postgres,
                sql: terms.to_owned(),
            })
        );
    }

    #[test]
    fn postgres_plain_indexes_keep_declared_order_without_false_native_differences() {
        let definition = "CREATE UNIQUE INDEX pair ON public.items USING btree (c, \"A\")";
        let rows = [
            postgres_index_row("pair", 2, Some("A"), definition),
            postgres_index_row("pair", 1, Some("c"), definition),
        ];
        let indexes = postgres_indexes_from_rows(&rows).unwrap();
        assert_eq!(indexes[0].columns, ["c", "A"]);
        assert!(indexes[0].native_terms.is_none());
    }

    #[test]
    fn postgres_index_metadata_rejects_incomplete_or_inconsistent_batches() {
        let definition = "CREATE INDEX pair ON public.items USING btree (a, b)";
        let first = postgres_index_row("pair", 1, Some("a"), definition);
        let second = postgres_index_row("pair", 2, Some("b"), definition);
        assert!(postgres_indexes_from_rows(&[first.clone()]).is_err());
        assert!(postgres_indexes_from_rows(&[first.clone(), first.clone()]).is_err());
        let changed = postgres_index_row(
            "pair",
            2,
            Some("b"),
            "CREATE INDEX pair ON public.items USING btree (a, b DESC)",
        );
        assert!(postgres_indexes_from_rows(&[first.clone(), changed]).is_err());
        let missing = sqlmodel_core::Row::new(vec!["index_name".into()], vec!["lost".into()]);
        assert!(postgres_indexes_from_rows(&[first.clone(), second.clone(), missing]).is_err());

        let mut values: Vec<_> = second.iter().map(|(_, value)| value.clone()).collect();
        values[8] = sqlmodel_core::Value::Bool(false);
        let unsupported =
            sqlmodel_core::Row::new(second.column_names().map(str::to_owned).collect(), values);
        assert!(postgres_indexes_from_rows(&[first, unsupported]).is_err());
    }

    #[test]
    fn native_index_simplification_requires_exact_plain_key_terms() {
        let columns = vec!["Name".to_owned()];
        assert!(native_plain_index(
            "(\"Name\")",
            &columns,
            Dialect::Postgres
        ));
        for terms in [
            "(name)",
            "(lower(\"Name\"))",
            "(\"Name\" DESC)",
            "(\"Name\" text_pattern_ops)",
            "(\"Name\") INCLUDE (payload)",
            "(\"Name\") WHERE enabled",
            "(\"Name\") NULLS NOT DISTINCT",
        ] {
            assert!(
                !native_plain_index(terms, &columns, Dialect::Postgres),
                "{terms}"
            );
        }
        assert!(!native_plain_index("()", &[], Dialect::Postgres));
    }

    #[test]
    fn mysql_literal_defaults_are_safe_in_both_backslash_modes() {
        // MariaDB uses the same catalog spelling in both execution modes.
        for (maria, raw) in [(false, r"a\b"), (true, r"'a\\b'")] {
            let row = mysql_catalog_row("varchar(24)", Some(raw), "", maria, &[]);
            let columns = decode_mysql_columns(&[row]).unwrap();
            assert_eq!(columns[0].default.as_deref(), Some("_utf8mb4 X'615C62'"));
        }
        // Observed catalog spelling in both MariaDB SQL modes: apostrophes,
        // backslashes, escaped newlines and multibyte text retain their bytes.
        let row = mysql_catalog_row("varchar(24)", Some(r"'a''b\\c\ndé'"), "", true, &[]);
        assert_eq!(
            decode_mysql_columns(&[row]).unwrap()[0].default.as_deref(),
            Some("_utf8mb4 X'6127625C630A64C3A9'")
        );
        assert_eq!(mysql_string_literal("a\0b"), "_utf8mb4 X'610062'");
    }

    #[test]
    fn mysql_native_column_attributes_survive_catalog_decoding() {
        use sqlmodel_core::Value;
        let row = mysql_catalog_row(
            "varchar(24)",
            Some("draft"),
            "INVISIBLE",
            false,
            &[
                ("character_set", Value::Text("utf8mb4".into())),
                ("collation", Value::Text("utf8mb4_bin".into())),
            ],
        );
        let columns = decode_mysql_columns(&[row]).unwrap();
        let native = columns[0].mysql.as_ref().unwrap();
        assert_eq!(native.character_set.as_deref(), Some("utf8mb4"));
        assert_eq!(native.collation.as_deref(), Some("utf8mb4_bin"));
        assert!(native.invisible);

        let row = mysql_catalog_row(
            "bigint(20)",
            None,
            "STORED GENERATED",
            true,
            &[("generation_expression", Value::Text("`qty` * 2".into()))],
        );
        let columns = decode_mysql_columns(&[row]).unwrap();
        assert_eq!(
            columns[0].mysql.as_ref().unwrap().generated.as_deref(),
            Some("GENERATED ALWAYS AS (`qty` * 2) STORED")
        );

        let row = mysql_catalog_row(
            "timestamp(6)",
            Some("current_timestamp(6)"),
            "on update current_timestamp(6)",
            true,
            &[],
        );
        let columns = decode_mysql_columns(&[row]).unwrap();
        assert_eq!(
            columns[0].mysql.as_ref().unwrap().on_update.as_deref(),
            Some("CURRENT_TIMESTAMP(6)")
        );
    }

    #[test]
    fn malformed_or_unrepresented_mysql_columns_reject_the_complete_batch() {
        use sqlmodel_core::Value;
        let first = mysql_catalog_row("int", None, "", false, &[]);
        for (field, bad_value) in [
            ("column_type", Value::Null),
            ("column_type", Value::Text("point".into())),
            ("column_comment", Value::Null),
            ("column_comment", Value::Text(r"unsafe\comment".into())),
            ("is_nullable", Value::Text("UNKNOWN".into())),
            ("extra", Value::Text("STORAGE DISK".into())),
            ("extra", Value::Text("on update other_function()".into())),
            ("extra", Value::Text("VIRTUAL GENERATED".into())),
            ("generation_expression", Value::Text("1 + 2".into())),
            ("collation", Value::Text("utf8mb4_bin".into())),
        ] {
            let bad = mysql_catalog_row(
                "int",
                None,
                "",
                false,
                &[
                    ("column_name", Value::Text("second".into())),
                    (field, bad_value),
                ],
            );
            assert!(
                decode_mysql_columns(&[first.clone(), bad]).is_err(),
                "accepted malformed {field}"
            );
        }
        assert!(
            decode_mysql_columns(&[first.clone(), first]).is_err(),
            "duplicate columns must not publish a partial snapshot"
        );
    }

    #[test]
    fn test_parsed_sql_type_varchar() {
        let t = ParsedSqlType::parse("VARCHAR(255)");
        assert_eq!(t.base_type, "VARCHAR");
        assert_eq!(t.length, Some(255));
        assert_eq!(t.precision, None);
        assert_eq!(t.scale, None);
        assert!(!t.unsigned);
        assert!(!t.array);
    }

    #[test]
    fn test_parsed_sql_type_decimal() {
        let t = ParsedSqlType::parse("DECIMAL(10,2)");
        assert_eq!(t.base_type, "DECIMAL");
        assert_eq!(t.length, None);
        assert_eq!(t.precision, Some(10));
        assert_eq!(t.scale, Some(2));
    }

    #[test]
    fn test_parsed_sql_type_unsigned() {
        let t = ParsedSqlType::parse("INT UNSIGNED");
        assert_eq!(t.base_type, "INT");
        assert!(t.unsigned);
    }

    #[test]
    fn mysql_enum_labels_can_contain_type_punctuation() {
        let parsed = ParsedSqlType::parse(r#"ENUM('x)y','a"b')"#);
        assert_eq!(parsed.base_type, "ENUM");
    }

    #[test]
    fn test_parsed_sql_type_array() {
        let t = ParsedSqlType::parse("TEXT[]");
        assert_eq!(t.base_type, "TEXT");
        assert!(t.array);
    }

    #[test]
    fn test_parsed_sql_type_simple() {
        let t = ParsedSqlType::parse("INTEGER");
        assert_eq!(t.base_type, "INTEGER");
        assert_eq!(t.length, None);
        assert!(!t.unsigned);
        assert!(!t.array);
    }

    #[test]
    fn test_parsed_sql_type_is_text() {
        assert!(ParsedSqlType::parse("VARCHAR(100)").is_text());
        assert!(ParsedSqlType::parse("TEXT").is_text());
        assert!(ParsedSqlType::parse("CHAR(1)").is_text());
        assert!(!ParsedSqlType::parse("INTEGER").is_text());
    }

    #[test]
    fn test_parsed_sql_type_is_numeric() {
        assert!(ParsedSqlType::parse("INTEGER").is_numeric());
        assert!(ParsedSqlType::parse("BIGINT").is_numeric());
        assert!(ParsedSqlType::parse("DECIMAL(10,2)").is_numeric());
        assert!(!ParsedSqlType::parse("TEXT").is_numeric());
    }

    #[test]
    fn test_parsed_sql_type_is_datetime() {
        assert!(ParsedSqlType::parse("DATE").is_datetime());
        assert!(ParsedSqlType::parse("TIMESTAMP").is_datetime());
        assert!(ParsedSqlType::parse("TIMESTAMPTZ").is_datetime());
        assert!(!ParsedSqlType::parse("TEXT").is_datetime());
    }

    #[test]
    fn test_database_schema_new() {
        let schema = DatabaseSchema::new(Dialect::Postgres);
        assert_eq!(schema.dialect, Dialect::Postgres);
        assert!(schema.tables.is_empty());
    }

    #[test]
    fn test_table_info_column() {
        let table = TableInfo {
            name: "test".to_string(),
            columns: vec![ColumnInfo {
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
            }],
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

        assert!(table.column("id").is_some());
        assert!(table.column("nonexistent").is_none());
        assert!(table.has_auto_pk());
        assert!(!table.has_sqlite_autoincrement());
        let mut explicit = table;
        explicit.sqlite_autoincrement = true;
        assert!(explicit.has_sqlite_autoincrement());
        let mut other = explicit.columns[0].clone();
        other.name = "replacement".to_string();
        other.auto_increment = false;
        explicit.columns.push(other);
        explicit.primary_key = vec!["replacement".to_string()];
        assert!(!explicit.has_sqlite_autoincrement());
        explicit.primary_key.clear();
        assert!(!explicit.has_sqlite_autoincrement());
    }

    #[test]
    fn sqlite_recognizes_simple_columns_without_erasing_decorated_terms() {
        let ddl = r#"CREATE INDEX "idx(quoted" ON [tbl(] /* ( */ ("x,)""", [y])"#;
        let terms = sqlite_index_terms(ddl).unwrap();
        assert_eq!(terms, r#"("x,)""", [y])"#);
        assert_eq!(
            sqlite_index_terms("CREATE INDEX i ON t(x) WHERE x /* keep */ > 0 -- tail"),
            Some("(x) WHERE x /* keep */ > 0")
        );
        assert!(sqlite_plain_index(terms, &["x,)\"".into(), "y".into()]));
        for special in [
            "(x) WHERE x > 0",
            "(x COLLATE NOCASE)",
            "(x DESC)",
            "(lower(x))",
            "(x, trim(y, '),('))",
        ] {
            assert!(!sqlite_plain_index(special, &["x".into()]), "{special}");
        }
    }

    #[test]
    fn sqlite_table_options_only_read_the_suffix() {
        let ddl =
            "CREATE TABLE t (\"strict\" TEXT DEFAULT 'WITHOUT ROWID)', b INTEGER CHECK (b > 1))";
        for (suffix, flags) in [
            (" -- STRICT, WITHOUT ROWID", (false, false)),
            (" sTRicT", (true, false)),
            (" WITHOUT /* STRICT */ ROWID", (false, true)),
            (" WITHOUT ROWID, STRICT", (true, true)),
            (" STRICT, WITHOUT ROWID;", (true, true)),
        ] {
            assert_eq!(sqlite_table_options(&format!("{ddl}{suffix}")), flags);
        }
    }

    #[test]
    fn sqlite_explicit_autoincrement_ignores_quoted_text_and_comments() {
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, value TEXT)",
            "CREATE TABLE t (id INTEGER PRIMARY KEY /* allocator */ autoincrement)",
        ] {
            assert!(sqlite_uses_autoincrement(sql), "{sql}");
        }
        for sql in [
            "CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT)",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, value TEXT DEFAULT 'AUTOINCREMENT')",
            "CREATE TABLE t (id INTEGER PRIMARY KEY /* AUTOINCREMENT */)",
            "CREATE TABLE t (id INTEGER PRIMARY KEY -- AUTOINCREMENT\n)",
            "CREATE TABLE \"AUTOINCREMENT\" (id INTEGER PRIMARY KEY)",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, [AUTOINCREMENT] TEXT)",
        ] {
            assert!(!sqlite_uses_autoincrement(sql), "{sql}");
        }
    }

    fn postgres_catalog_row(
        sql_type: &str,
        overrides: &[(&str, sqlmodel_core::Value)],
    ) -> sqlmodel_core::Row {
        use sqlmodel_core::{Row, Value};
        let mut fields = vec![
            ("column_name", Value::Text("value".into())),
            ("sql_type", Value::Text(sql_type.into())),
            ("type_schema", Value::Text("pg_catalog".into())),
            ("type_name", Value::Text("int8".into())),
            ("type_display_name", Value::Text(sql_type.into())),
            ("type_is_array", Value::Bool(false)),
            ("is_nullable", Value::Text("NO".into())),
            ("column_default", Value::Null),
            ("generation_kind", Value::Text(String::new())),
            ("generation_expression", Value::Null),
            ("identity_kind", Value::Text(String::new())),
            ("identity_start", Value::Null),
            ("identity_increment", Value::Null),
            ("identity_minimum", Value::Null),
            ("identity_maximum", Value::Null),
            ("identity_cache", Value::Null),
            ("identity_cycle", Value::Null),
            ("collation_schema", Value::Null),
            ("collation_name", Value::Null),
            ("column_comment", Value::Text(String::new())),
        ];
        for (name, value) in overrides {
            fields
                .iter_mut()
                .find(|(field, _)| field == name)
                .unwrap()
                .1 = value.clone();
        }
        Row::new(
            fields.iter().map(|(name, _)| (*name).to_owned()).collect(),
            fields.into_iter().map(|(_, value)| value).collect(),
        )
    }

    #[test]
    fn postgres_catalog_keeps_precise_scalar_and_array_types() {
        for formatted in [
            "integer[]",
            "character varying(7)[]",
            "numeric(12,3)[]",
            "numeric(5,-2)",
            "timestamp(3) with time zone",
            "time(2) without time zone",
            "interval day to second(4)",
            "bit varying(9)",
        ] {
            let columns = decode_postgres_columns(&[postgres_catalog_row(formatted, &[])]).unwrap();
            assert_eq!(columns[0].sql_type, formatted);
        }

        let parsed = ParsedSqlType::parse("timestamp(3) with time zone[]");
        assert!(parsed.array);
        assert_eq!(parsed.base_type, "TIMESTAMP WITH TIME ZONE");
        assert_eq!(parsed.length, Some(3));
    }

    #[test]
    fn postgres_catalog_keeps_generation_storage_and_collation() {
        use sqlmodel_core::Value;
        for (kind, stored) in [("s", true), ("v", false)] {
            let row = postgres_catalog_row(
                "text",
                &[
                    ("generation_kind", Value::Text(kind.into())),
                    (
                        "generation_expression",
                        Value::Text("('Value:'::text || qty)".into()),
                    ),
                    ("collation_schema", Value::Text("Mixed.Schema".into())),
                    ("collation_name", Value::Text("Mixed\"Collation".into())),
                ],
            );
            let columns = decode_postgres_columns(&[row]).unwrap();
            let column = &columns[0];
            assert!(column.is_generated(Dialect::Postgres));
            assert!(!column.auto_increment);
            assert!(column.default.is_none());
            let native = column.postgres.as_ref().unwrap();
            assert_eq!(native.generated.as_ref().unwrap().stored, stored);
            assert_eq!(
                native.generated.as_ref().unwrap().expression,
                "('Value:'::text || qty)"
            );
            assert_eq!(
                identifier_parts(native.collation.as_ref().unwrap(), Dialect::Postgres).unwrap(),
                ["Mixed.Schema", "Mixed\"Collation"]
            );
        }
    }

    #[test]
    fn postgres_catalog_keeps_identity_policy_and_sequence_options() {
        use sqlmodel_core::Value;
        for (kind, always) in [("a", true), ("d", false)] {
            let columns = decode_postgres_columns(&[postgres_catalog_row(
                "bigint",
                &[
                    ("identity_kind", Value::Text(kind.into())),
                    ("identity_start", 41_i64.into()),
                    ("identity_increment", 7_i64.into()),
                    ("identity_minimum", 3_i64.into()),
                    ("identity_maximum", 1000_i64.into()),
                    ("identity_cache", 9_i64.into()),
                    ("identity_cycle", Value::Bool(true)),
                ],
            )])
            .unwrap();
            assert!(columns[0].auto_increment);
            assert!(!columns[0].is_generated(Dialect::Postgres));
            assert_eq!(
                columns[0].postgres.as_ref().unwrap().identity,
                Some(PostgresIdentityInfo {
                    always,
                    start: 41,
                    increment: 7,
                    minimum: 3,
                    maximum: 1000,
                    cache: 9,
                    cycle: true,
                })
            );
        }
        let columns = decode_postgres_columns(&[postgres_catalog_row(
            "bigint",
            &[(
                "column_default",
                Value::Text("nextval('seq'::regclass)".into()),
            )],
        )])
        .unwrap();
        assert!(columns[0].auto_increment);
        assert!(columns[0].postgres.as_ref().unwrap().identity.is_none());
    }

    #[test]
    fn malformed_postgres_catalog_rows_reject_the_complete_batch() {
        use sqlmodel_core::Value;
        let first = postgres_catalog_row("bigint", &[]);
        for (field, value) in [
            ("column_name", Value::Null),
            ("sql_type", Value::Null),
            ("is_nullable", Value::Text("UNKNOWN".into())),
            ("generation_kind", Value::Text("s".into())),
            ("generation_kind", Value::Text("future-mode".into())),
            ("generation_expression", Value::Text("qty * 2".into())),
            ("identity_kind", Value::Text("a".into())),
            ("identity_start", 1_i64.into()),
            ("collation_name", Value::Text("C".into())),
            ("column_comment", Value::Null),
        ] {
            let bad = postgres_catalog_row(
                "bigint",
                &[
                    ("column_name", Value::Text("second".into())),
                    (field, value),
                ],
            );
            assert!(
                decode_postgres_columns(&[first.clone(), bad]).is_err(),
                "accepted {field}"
            );
        }
        let bad = postgres_catalog_row(
            "bigint",
            &[
                ("generation_kind", Value::Text("s".into())),
                ("generation_expression", Value::Text("qty * 2".into())),
                ("column_default", Value::Text("2".into())),
            ],
        );
        assert!(decode_postgres_columns(&[bad]).is_err());
        assert!(decode_postgres_columns(&[first.clone(), first]).is_err());
    }

    fn postgres_type_row(
        sql_type: &str,
        schema: &str,
        name: &str,
        display_name: &str,
        is_array: bool,
    ) -> sqlmodel_core::Row {
        use sqlmodel_core::{Row, Value};
        Row::new(
            [
                "sql_type",
                "type_schema",
                "type_name",
                "type_display_name",
                "type_is_array",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            vec![
                Value::Text(sql_type.into()),
                Value::Text(schema.into()),
                Value::Text(name.into()),
                Value::Text(display_name.into()),
                Value::Bool(is_array),
            ],
        )
    }

    #[test]
    fn postgres_custom_types_keep_namespace_array_identity_and_extension_modifiers() {
        for (formatted, schema, name, display, array, expected) in [
            (
                "money",
                "ledger",
                "money",
                "money",
                false,
                r#""ledger"."money""#,
            ),
            (
                "mood[]",
                "public",
                "mood",
                "mood",
                true,
                r#""public"."mood"[]"#,
            ),
            (
                "geometry(PointZ,4326)[]",
                "spatial",
                "geometry",
                "geometry",
                true,
                r#""spatial"."geometry"(PointZ,4326)[]"#,
            ),
            (
                "scores",
                "tenant",
                "scores",
                "scores",
                false,
                r#""tenant"."scores""#,
            ),
            (
                r#""domain[]""#,
                "tenant",
                "domain[]",
                r#""domain[]""#,
                false,
                r#""tenant"."domain[]""#,
            ),
            (r#"" "[]"#, " ", " ", r#"" ""#, true, r#"" "." "[]"#),
            (
                r#""Case.Schema"."Geo""Type"(PointZ,4326)[]"#,
                "Case.Schema",
                "Geo\"Type",
                r#""Case.Schema"."Geo""Type""#,
                true,
                r#""Case.Schema"."Geo""Type"(PointZ,4326)[]"#,
            ),
            (
                r#""type(with.dot)"('a)''b', "x,y", -2)"#,
                "tenant",
                "type(with.dot)",
                r#""type(with.dot)""#,
                false,
                r#""tenant"."type(with.dot)"('a)''b', "x,y", -2)"#,
            ),
        ] {
            let row = postgres_type_row(formatted, schema, name, display, array);
            assert_eq!(
                qualify_postgres_type(&row).unwrap(),
                expected,
                "{formatted}"
            );
        }
    }

    #[test]
    fn postgres_builtin_type_grammar_remains_unchanged() {
        for (formatted, name, display, array) in [
            (
                "timestamp(3) with time zone",
                "timestamptz",
                "timestamp with time zone",
                false,
            ),
            ("numeric(15,4)[]", "numeric", "numeric", true),
            ("interval day to second(4)", "interval", "interval", false),
            ("oidvector", "oidvector", "oidvector", false),
        ] {
            let row = postgres_type_row(formatted, "pg_catalog", name, display, array);
            assert_eq!(qualify_postgres_type(&row).unwrap(), formatted);
        }
    }

    #[test]
    fn postgres_custom_type_qualification_refuses_ambiguous_catalog_renderings() {
        for (formatted, schema, name, display, array) in [
            ("mood", "", "mood", "mood", false),
            ("mood", "tenant", "", "mood", false),
            ("mood", "tenant", "mood", "", false),
            ("other", "tenant", "mood", "mood", false),
            ("other.mood", "tenant", "mood", "other.mood", false),
            ("mood", "tenant", "different", "mood", false),
            ("mood", "tenant", "mood", "mood", true),
            ("mood[][]", "tenant", "mood", "mood", true),
            ("mood[]", "tenant", "mood", "mood", false),
            ("mood(4", "tenant", "mood", "mood", false),
            ("mood(4); SELECT 1", "tenant", "mood", "mood", false),
            ("mood(4) /* comment */", "tenant", "mood", "mood", false),
            ("mood(4 /* comment */)", "tenant", "mood", "mood", false),
            ("mood('unterminated)", "tenant", "mood", "mood", false),
            ("mood('escaped'')", "tenant", "mood", "mood", false),
            (r#"mood('mode\dependent')"#, "tenant", "mood", "mood", false),
            ("mood(`non_postgres`)", "tenant", "mood", "mood", false),
            ("mood($tag$x$tag$)", "tenant", "mood", "mood", false),
        ] {
            let row = postgres_type_row(formatted, schema, name, display, array);
            assert!(qualify_postgres_type(&row).is_err(), "accepted {formatted}");
        }
        let missing = sqlmodel_core::Row::new(
            vec!["sql_type".into()],
            vec![sqlmodel_core::Value::Text("mood".into())],
        );
        assert!(qualify_postgres_type(&missing).is_err());
    }

    #[test]
    fn postgres_catalog_decoding_qualifies_custom_types_before_schema_comparison() {
        use sqlmodel_core::Value;
        let row = postgres_catalog_row(
            "mood[]",
            &[
                ("type_schema", Value::Text("tenant".into())),
                ("type_name", Value::Text("mood".into())),
                ("type_display_name", Value::Text("mood".into())),
                ("type_is_array", Value::Bool(true)),
            ],
        );
        assert_eq!(
            decode_postgres_columns(&[row]).unwrap()[0].sql_type,
            r#""tenant"."mood"[]"#
        );
    }

    #[test]
    fn test_sanitize_identifier_normal() {
        assert_eq!(sanitize_identifier("users"), "users");
        assert_eq!(sanitize_identifier("my_table"), "my_table");
        assert_eq!(sanitize_identifier("Table123"), "Table123");
    }

    #[test]
    fn test_sanitize_identifier_sql_injection() {
        // SQL injection attempts should be sanitized
        assert_eq!(sanitize_identifier("users; DROP TABLE--"), "usersDROPTABLE");
        assert_eq!(sanitize_identifier("table`; malicious"), "tablemalicious");
        assert_eq!(sanitize_identifier("users'--"), "users");
        assert_eq!(
            sanitize_identifier("table\"); DROP TABLE users;--"),
            "tableDROPTABLEusers"
        );
    }

    #[test]
    fn test_sanitize_identifier_special_chars() {
        // Various special characters should be stripped
        assert_eq!(sanitize_identifier("table-name"), "tablename");
        assert_eq!(sanitize_identifier("table.name"), "tablename");
        assert_eq!(sanitize_identifier("table name"), "tablename");
        assert_eq!(sanitize_identifier("table\nname"), "tablename");
    }

    #[test]
    fn test_quote_sqlite_identifier_preserves_special_chars() {
        assert_eq!(quote_sqlite_identifier("my table"), "\"my table\"");
        assert_eq!(quote_sqlite_identifier("my\"table"), "\"my\"\"table\"");
    }

    #[test]
    fn test_quote_mysql_identifier_preserves_special_chars() {
        assert_eq!(quote_mysql_identifier("my-table"), "`my-table`");
        assert_eq!(quote_mysql_identifier("my`table"), "`my``table`");
    }

    #[test]
    fn native_references_preserve_namespace_boundaries_and_literal_dots() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let q = |name: &str| dialect.quote_identifier(name);
            let reference = format!("{}.{}", q("tenant.db"), q("odd\"`table"));
            assert_eq!(
                native_table_parts(&reference, dialect),
                Some((Some("tenant.db".into()), "odd\"`table".into()))
            );
            assert_eq!(quote_table_reference(&reference, dialect), reference);
            assert_eq!(
                native_table_params(&reference, dialect),
                [
                    sqlmodel_core::Value::Text("odd\"`table".into()),
                    sqlmodel_core::Value::Text("tenant.db".into())
                ]
            );
            assert_eq!(
                native_table_params("child", dialect),
                [
                    sqlmodel_core::Value::Text("child".into()),
                    sqlmodel_core::Value::Null
                ]
            );
            assert_eq!(
                quote_table_reference("tenant.child", dialect),
                format!("{}.{}", q("tenant"), q("child"))
            );
            for invalid in ["", ".child", "tenant.", "a.b.c"] {
                assert!(native_table_parts(invalid, dialect).is_none(), "{invalid}");
            }
            assert_eq!(
                resolve_table_reference(&q("parent.with.dot"), "tenant.child", dialect),
                format!("{}.{}", q("tenant"), q("parent.with.dot"))
            );
        }
        assert_eq!(
            quote_table_reference("literal.dot", Dialect::Sqlite),
            "\"literal.dot\""
        );
    }

    #[test]
    fn foreign_catalog_targets_keep_cross_namespace_identity() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            assert_eq!(
                catalog_foreign_table("child", "tenant", "tenant", "parent", dialect),
                "parent"
            );
            assert_eq!(
                catalog_foreign_table("child", "tenant", "archive", "parent", dialect),
                "archive.parent"
            );
            assert_eq!(
                catalog_foreign_table("tenant.child", "tenant", "tenant", "parent", dialect),
                "tenant.parent"
            );
            let quoted = format!(
                "{}.{}",
                dialect.quote_identifier("archive.with.dot"),
                dialect.quote_identifier("parent")
            );
            assert_eq!(
                catalog_foreign_table("child", "tenant", "archive.with.dot", "parent", dialect),
                quoted
            );
        }
    }

    #[test]
    fn malformed_native_foreign_key_metadata_fails_the_entire_batch() {
        use sqlmodel_core::{Row, Value};
        let mut names = [
            "constraint_name",
            "column_name",
            "source_schema",
            "foreign_schema",
            "foreign_table_name",
            "foreign_column_name",
            "delete_rule",
            "update_rule",
        ]
        .map(str::to_owned)
        .to_vec();
        let mut values = [
            "fk_parent",
            "parent_id",
            "tenant",
            "archive",
            "parent",
            "id",
            "CASCADE",
            "NO ACTION",
        ]
        .map(|value| Value::Text(value.into()))
        .to_vec();
        names.extend(["deferrable".into(), "initially_deferred".into()]);
        values.extend([Value::Bool(false), Value::Bool(false)]);
        names.extend(
            [
                "match_type",
                "member_position",
                "member_count",
                "supported",
                "delete_positions",
            ]
            .map(str::to_owned),
        );
        values.extend([
            Value::Text("s".into()),
            Value::BigInt(1),
            Value::BigInt(1),
            Value::Bool(true),
            Value::Text(String::new()),
        ]);
        let valid = Row::new(names.clone(), values.clone());
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let Outcome::Ok(keys) =
                native_foreign_keys(std::slice::from_ref(&valid), "tenant.child", dialect)
            else {
                panic!("valid metadata")
            };
            assert_eq!(keys[0].foreign_table, "archive.parent");
            assert_eq!(keys[0].on_delete.as_deref(), Some("CASCADE"));
            assert_eq!(keys[0].on_update, None);
            assert_eq!(
                keys[0].deferrability,
                ForeignKeyDeferrability::NotDeferrable
            );
            let mut malformed = values.clone();
            malformed[3] = Value::Null;
            assert!(matches!(
                native_foreign_keys(
                    &[valid.clone(), Row::new(names.clone(), malformed)],
                    "tenant.child",
                    dialect
                ),
                Outcome::Err(_)
            ));
        }

        for (deferrable, initially_deferred, expected) in [
            (false, false, ForeignKeyDeferrability::NotDeferrable),
            (true, false, ForeignKeyDeferrability::InitiallyImmediate),
            (true, true, ForeignKeyDeferrability::InitiallyDeferred),
        ] {
            let mut data = values.clone();
            data[8] = Value::Bool(deferrable);
            data[9] = Value::Bool(initially_deferred);
            let Outcome::Ok(keys) =
                native_foreign_keys(&[Row::new(names.clone(), data)], "child", Dialect::Postgres)
            else {
                panic!("valid checking policy");
            };
            assert_eq!(keys[0].deferrability, expected);
        }
        // Match the actual pg_constraint query shape, including nontrivial
        // local names and action columns in a different order from the key.
        let member = |position: i64, selected: &str, matched: &str, supported: bool| {
            let mut data = values.clone();
            data[1] = Value::Text(if position == 1 { "tenant" } else { "au,\"thor" }.into());
            data[5] = Value::Text(if position == 1 { "tenant" } else { "author" }.into());
            data[6] = Value::Text("SET DEFAULT".into());
            data[10] = Value::Text(matched.into());
            data[11] = Value::BigInt(position);
            data[12] = Value::BigInt(2);
            data[13] = Value::Bool(supported);
            data[14] = Value::Text(selected.into());
            Row::new(names.clone(), data)
        };
        for (positions, expected) in [
            ("", vec![]),
            ("2", vec!["au,\"thor"]),
            ("2,1", vec!["au,\"thor", "tenant"]),
        ] {
            let rows = [
                member(1, positions, "f", true),
                member(2, positions, "f", true),
            ];
            let Outcome::Ok(keys) = native_foreign_keys(&rows, "child", Dialect::Postgres) else {
                panic!("valid native policy")
            };
            assert_eq!(keys.len(), 2);
            for key in keys {
                let policy = key.postgres.unwrap();
                assert!(policy.match_full);
                assert_eq!(policy.delete_columns, expected);
            }
        }
        let first = member(1, "2", "s", true);
        for second in [
            member(1, "2", "s", true),
            member(2, "2", "f", true),
            member(2, "2", "s", false),
            member(2, "1", "s", true),
        ] {
            assert!(matches!(
                native_foreign_keys(&[first.clone(), second], "child", Dialect::Postgres),
                Outcome::Err(_)
            ));
        }
        assert!(matches!(
            native_foreign_keys(&[first], "child", Dialect::Postgres),
            Outcome::Err(_)
        ));
        for (selected, matched) in [("2,2", "s"), ("0", "s"), ("3", "s"), ("?", "s"), ("2", "p")] {
            let rows = [
                member(1, selected, matched, true),
                member(2, selected, matched, true),
            ];
            assert!(matches!(
                native_foreign_keys(&rows, "child", Dialect::Postgres),
                Outcome::Err(_)
            ));
        }
        for (deferrable, initially_deferred) in [
            (Value::Bool(false), Value::Bool(true)),
            (Value::Null, Value::Bool(false)),
            (Value::Bool(true), Value::Null),
        ] {
            let mut data = values.clone();
            data[8] = deferrable;
            data[9] = initially_deferred;
            assert!(matches!(
                native_foreign_keys(
                    &[valid.clone(), Row::new(names.clone(), data)],
                    "child",
                    Dialect::Postgres,
                ),
                Outcome::Err(_)
            ));
        }
    }

    fn sqlite_test_foreign_key(column: &str, target: &str, remote: &str) -> ForeignKeyInfo {
        ForeignKeyInfo {
            postgres: None,
            name: None,
            column: column.into(),
            foreign_table: target.into(),
            foreign_column: remote.into(),
            on_delete: None,
            on_update: None,
            deferrability: ForeignKeyDeferrability::NotDeferrable,
        }
    }

    #[test]
    fn sqlite_foreign_key_deferrability_follows_grammar_not_keyword_occurrences() {
        use ForeignKeyDeferrability::{InitiallyDeferred, InitiallyImmediate, NotDeferrable};
        for (clause, expected) in [
            ("", NotDeferrable),
            ("DEFERRABLE", InitiallyImmediate),
            ("DEFERRABLE INITIALLY IMMEDIATE", InitiallyImmediate),
            (
                "DEFERRABLE /* ignored INITIALLY IMMEDIATE */ INITIALLY DEFERRED",
                InitiallyDeferred,
            ),
            ("NOT DEFERRABLE", NotDeferrable),
            ("NOT DEFERRABLE INITIALLY IMMEDIATE", NotDeferrable),
            ("NOT DEFERRABLE INITIALLY DEFERRED", NotDeferrable),
            ("NOT NULL DEFERRABLE INITIALLY DEFERRED", InitiallyDeferred),
            (
                "CHECK (fk > 0) DEFERRABLE INITIALLY DEFERRED",
                InitiallyDeferred,
            ),
            (
                "DEFAULT 3 CONSTRAINT timing DEFERRABLE INITIALLY DEFERRED",
                InitiallyDeferred,
            ),
            (
                "COLLATE NOCASE DEFERRABLE INITIALLY DEFERRED",
                InitiallyDeferred,
            ),
            (
                "DEFERRABLE INITIALLY DEFERRED NOT DEFERRABLE",
                NotDeferrable,
            ),
            (
                "NOT DEFERRABLE DEFERRABLE INITIALLY DEFERRED",
                InitiallyDeferred,
            ),
        ] {
            let sql = format!(
                r#"CREATE TABLE c (
                "DEFERRABLE" TEXT DEFAULT 'REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED',
                fk INTEGER CHECK (fk > 0 OR 'INITIALLY DEFERRED' = '')
                    REFERENCES p(id) {clause},
                other INTEGER REFERENCES p(id) NOT DEFERRABLE INITIALLY DEFERRED
            )"#
            );
            // Deliberately reverse PRAGMA order; matching must use the complete key.
            let mut keys = [
                sqlite_test_foreign_key("other", "p", "id"),
                sqlite_test_foreign_key("fk", "p", "id"),
            ];
            set_sqlite_fk_deferrability(&sql, &mut keys).unwrap();
            assert_eq!(keys[0].deferrability, NotDeferrable, "{clause}");
            assert_eq!(keys[1].deferrability, expected, "{clause}");
        }
    }

    #[test]
    fn sqlite_declared_foreign_key_names_cannot_merge_with_generated_groups() {
        let sql = r#"CREATE TABLE c (
            a INTEGER CONSTRAINT "one "" scalar" REFERENCES p(id),
            b INTEGER, c INTEGER,
            CONSTRAINT "SQLMODEL_SQLITE_FK_0" FOREIGN KEY (b,a) REFERENCES q(y,x),
            FOREIGN KEY (a,c) REFERENCES r(x,z)
        )"#;
        let mut keys = group_sqlite_foreign_keys(vec![
            (0, 1, sqlite_test_foreign_key("c", "r", "z")),
            (0, 0, sqlite_test_foreign_key("a", "r", "x")),
            (2, 0, sqlite_test_foreign_key("a", "p", "id")),
            (1, 1, sqlite_test_foreign_key("a", "q", "x")),
            (1, 0, sqlite_test_foreign_key("b", "q", "y")),
        ])
        .unwrap();
        set_sqlite_fk_deferrability(sql, &mut keys).unwrap();
        let names: Vec<_> = keys
            .iter()
            .map(|key| key.name.as_deref().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "sqlmodel_sqlite_fk_0_",
                "sqlmodel_sqlite_fk_0_",
                "SQLMODEL_SQLITE_FK_0",
                "SQLMODEL_SQLITE_FK_0",
                "one \" scalar"
            ]
        );
    }

    #[test]
    fn sqlite_foreign_key_deferrability_matches_complete_tuples_and_independent_references() {
        use ForeignKeyDeferrability::{InitiallyDeferred, InitiallyImmediate, NotDeferrable};
        let sql = r#"CREATE TABLE c (
            [a] INTEGER REFERENCES 'single' ('id') DEFERRABLE INITIALLY IMMEDIATE
                REFERENCES `second` (`key`) ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED,
            b INTEGER,
            CONSTRAINT "quoted, REFERENCES" FOREIGN KEY (b, [a])
                REFERENCES "p""arent" ("key""b", key_a) ON DELETE SET NULL
                MATCH SIMPLE DEFERRABLE INITIALLY DEFERRED,
            FOREIGN KEY (a, b) REFERENCES implicit_parent
                NOT DEFERRABLE INITIALLY DEFERRED
        )"#;
        let mut keys = vec![
            sqlite_test_foreign_key("a", "implicit_parent", ForeignKeyInfo::IMPLICIT_PRIMARY_KEY),
            sqlite_test_foreign_key("b", "implicit_parent", ForeignKeyInfo::IMPLICIT_PRIMARY_KEY),
            sqlite_test_foreign_key("b", "p\"arent", "key\"b"),
            sqlite_test_foreign_key("a", "p\"arent", "key_a"),
            sqlite_test_foreign_key("a", "second", "key"),
            sqlite_test_foreign_key("a", "single", "id"),
        ];
        for key in &mut keys[..2] {
            key.name = Some("pragma_0".into());
        }
        for key in &mut keys[2..4] {
            key.name = Some("pragma_1".into());
            key.on_delete = Some("SET NULL".into());
        }
        keys[4].on_update = Some("CASCADE".into());
        set_sqlite_fk_deferrability(sql, &mut keys).unwrap();
        assert_eq!(
            keys.iter().map(|key| key.deferrability).collect::<Vec<_>>(),
            vec![
                NotDeferrable,
                NotDeferrable,
                InitiallyDeferred,
                InitiallyDeferred,
                InitiallyDeferred,
                InitiallyImmediate
            ]
        );
        keys.swap(2, 3);
        assert!(
            set_sqlite_fk_deferrability(sql, &mut keys).is_err(),
            "a reversed composite tuple must not silently match"
        );
    }

    #[test]
    fn sqlite_late_timing_updates_only_the_most_recent_declared_foreign_key() {
        use ForeignKeyDeferrability::{InitiallyDeferred, NotDeferrable};
        let sql = "CREATE TABLE c (
            no_fk INTEGER DEFERRABLE INITIALLY DEFERRED,
            a INTEGER REFERENCES first_parent(id),
            b INTEGER DEFAULT 1 CONSTRAINT timing DEFERRABLE INITIALLY DEFERRED,
            c INTEGER REFERENCES second_parent(id) REFERENCES third_parent(id)
                NOT NULL CHECK(c > 0) DEFERRABLE INITIALLY DEFERRED,
            d INTEGER REFERENCES fourth_parent(id) DEFERRABLE INITIALLY DEFERRED
                NOT DEFERRABLE INITIALLY DEFERRED,
            e INTEGER DEFERRABLE INITIALLY DEFERRED REFERENCES fifth_parent(id)
        )";
        // The timing at the start of e updates fourth_parent once more; it
        // does not apply to the later fifth_parent reference.
        let mut keys = vec![
            sqlite_test_foreign_key("e", "fifth_parent", "id"),
            sqlite_test_foreign_key("d", "fourth_parent", "id"),
            sqlite_test_foreign_key("c", "third_parent", "id"),
            sqlite_test_foreign_key("c", "second_parent", "id"),
            sqlite_test_foreign_key("a", "first_parent", "id"),
        ];
        set_sqlite_fk_deferrability(sql, &mut keys).unwrap();
        assert_eq!(
            keys.iter().map(|key| key.deferrability).collect::<Vec<_>>(),
            [
                NotDeferrable,
                InitiallyDeferred,
                InitiallyDeferred,
                NotDeferrable,
                InitiallyDeferred
            ]
        );
        let first = "CREATE TABLE c (a INTEGER DEFERRABLE INITIALLY DEFERRED REFERENCES p(id))";
        let mut key = [sqlite_test_foreign_key("a", "p", "id")];
        set_sqlite_fk_deferrability(first, &mut key).unwrap();
        assert_eq!(key[0].deferrability, NotDeferrable);
    }

    #[test]
    fn sqlite_foreign_key_deferrability_refuses_ambiguous_or_incomplete_metadata() {
        let make_keys = || {
            vec![
                sqlite_test_foreign_key("fk", "p", "id"),
                sqlite_test_foreign_key("fk", "p", "id"),
            ]
        };
        let sql = "CREATE TABLE c (fk INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED REFERENCES p(id))";
        assert!(set_sqlite_fk_deferrability(sql, &mut make_keys()).is_err());
        let same = "CREATE TABLE c (fk INTEGER REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)";
        let mut keys = make_keys();
        set_sqlite_fk_deferrability(same, &mut keys).unwrap();
        assert!(
            keys.iter()
                .all(|key| key.deferrability == ForeignKeyDeferrability::InitiallyDeferred)
        );
        assert!(set_sqlite_fk_deferrability(same, &mut keys[..1]).is_err());
        assert!(set_sqlite_fk_deferrability("CREATE TABLE c (fk INTEGER)", &mut keys).is_err());
        keys[0].on_delete = Some("CASCADE".into());
        assert!(set_sqlite_fk_deferrability(same, &mut keys).is_err());
        for malformed in [
            "CREATE TABLE c (FOREIGN KEY (a,b) REFERENCES p(a) DEFERRABLE INITIALLY DEFERRED)",
            "CREATE TABLE c (fk INTEGER REFERENCES p(id) DEFERRABLE INITIALLY)",
            "CREATE TABLE c (fk INTEGER REFERENCES p(id) ON DELETE MISSING)",
        ] {
            assert!(
                set_sqlite_fk_deferrability(malformed, &mut make_keys()).is_err(),
                "{malformed}"
            );
        }
    }

    #[test]
    fn malformed_or_nondefault_native_checks_reject_the_complete_batch() {
        use sqlmodel_core::{Row, Value};
        let names = vec![
            "constraint_name".into(),
            "expression".into(),
            "supported".into(),
        ];
        let valid = Row::new(
            names.clone(),
            vec![
                Value::Text("floor".into()),
                Value::Text("score >= 0".into()),
                Value::Text("YES".into()),
            ],
        );
        assert_eq!(
            decode_native_checks(std::slice::from_ref(&valid), "expression")
                .unwrap()
                .len(),
            1
        );
        for values in [
            vec![
                Value::Null,
                Value::Text("score >= 0".into()),
                Value::Text("YES".into()),
            ],
            vec![
                Value::Text("floor".into()),
                Value::Null,
                Value::Text("YES".into()),
            ],
            vec![
                Value::Text(String::new()),
                Value::Text("score >= 0".into()),
                Value::Text("YES".into()),
            ],
            vec![
                Value::Text("floor".into()),
                Value::Text(String::new()),
                Value::Text("YES".into()),
            ],
            vec![
                Value::Text("floor".into()),
                Value::Text("score >= 0".into()),
                Value::Null,
            ],
            vec![
                Value::Text("floor".into()),
                Value::Text("score >= 0".into()),
                Value::Text("NO".into()),
            ],
            vec![
                Value::Text("floor".into()),
                Value::Text("score >= 0".into()),
                Value::Text("UNKNOWN".into()),
            ],
        ] {
            assert!(
                decode_native_checks(
                    &[valid.clone(), Row::new(names.clone(), values)],
                    "expression"
                )
                .is_err()
            );
        }
    }

    #[test]
    fn check_catalog_queries_preserve_mysql_enforcement_and_mariadb_table_scope() {
        let mysql = mysql_check_catalog_sql(true, false).unwrap();
        assert!(mysql.contains("tc.ENFORCED AS supported"));
        assert!(!mysql.contains("cc.TABLE_NAME"));
        let mariadb = mysql_check_catalog_sql(false, true).unwrap();
        assert!(mariadb.contains("'YES' AS supported"));
        assert!(!mariadb.contains("tc.ENFORCED"));
        assert!(mariadb.contains("AND tc.TABLE_NAME = cc.TABLE_NAME"));
        let both = mysql_check_catalog_sql(true, true).unwrap();
        assert!(both.contains("tc.ENFORCED AS supported"));
        assert!(both.contains("AND tc.TABLE_NAME = cc.TABLE_NAME"));
        assert!(mysql_check_catalog_sql(false, false).is_none());
    }

    #[test]
    fn test_normalize_check_expression_wrapped_check() {
        assert_eq!(
            normalize_check_expression("CHECK ((age >= 0) AND (age <= 150))"),
            "(age >= 0) AND (age <= 150)"
        );
    }

    #[test]
    fn test_normalize_check_expression_raw_clause() {
        assert_eq!(normalize_check_expression("(score > 0)"), "(score > 0)");
    }

    #[test]
    fn test_normalize_check_expression_with_quoted_commas() {
        assert_eq!(
            normalize_check_expression("CHECK (kind IN ('A,B', 'C'))"),
            "kind IN ('A,B', 'C')"
        );
    }

    fn sqlite_key_test_column(name: &str, collation: Option<&str>) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            sql_type: "TEXT".into(),
            parsed_type: ParsedSqlType::parse("TEXT"),
            sqlite_collation: collation.map(str::to_owned),
            sqlite_generated: None,
            mysql: None,
            postgres: None,
            nullable: true,
            default: None,
            primary_key: false,
            auto_increment: false,
            comment: None,
        }
    }

    #[test]
    fn sqlite_key_declarations_respect_quotes_comments_and_column_scope() {
        let declarations = sqlite_key_declarations(
            r#"CREATE TABLE "odd(table" (
            "odd,key" TEXT COLLATE "NOCASE" CONSTRAINT "UNIQUE" UNIQUE,
            "other""key" TEXT COLLATE BINARY,
            note TEXT DEFAULT 'PRIMARY KEY, COLLATE RTRIM' CHECK (note != 'UNIQUE'),
            CONSTRAINT [key)] PRIMARY KEY (
                (("other""key")) COLLATE /* comment , ) */ BINARY DESC,
                "odd,key" COLLATE NOCASE ASC
            ),
            UNIQUE ("other""key" COLLATE "BINARY", "odd,key"),
            UNIQUE (("other""key" COLLATE BINARY))
        )"#,
        )
        .unwrap();
        assert_eq!(declarations.len(), 4);
        assert_eq!(declarations[0].columns, ["odd,key"]);
        assert_eq!(declarations[0].collations, [None]);
        assert!(!declarations[0].primary);
        assert!(declarations[1].primary);
        assert_eq!(declarations[1].columns, ["other\"key", "odd,key"]);
        assert_eq!(
            declarations[1].collations,
            [Some("BINARY".into()), Some("NOCASE".into())]
        );
        assert_eq!(declarations[2].collations, [Some("BINARY".into()), None]);
        assert_eq!(declarations[3].columns, ["other\"key"]);
        assert_eq!(declarations[3].collations, [Some("BINARY".into())]);
        let inline =
            sqlite_key_declarations("CREATE TABLE t(id TEXT PRIMARY KEY COLLATE NOCASE)").unwrap();
        assert!(inline[0].primary);
        assert_eq!(inline[0].collations, [None]);
    }

    #[test]
    fn sqlite_key_capture_keeps_redundant_explicit_policy_across_column_changes() {
        let columns = ["x".to_owned()];
        let effective = [Some("BINARY".to_owned())];
        for primary in [false, true] {
            let kind = if primary { "PRIMARY KEY" } else { "UNIQUE" };
            let declarations = sqlite_key_declarations(&format!(
                "CREATE TABLE t(x TEXT COLLATE BINARY, {kind} ((x) COLLATE BINARY))"
            ))
            .unwrap();
            for default in [None, Some("BINARY"), Some("NOCASE"), Some("RTRIM")] {
                let actual = sqlite_declared_key_collations(
                    &declarations,
                    &columns,
                    &effective,
                    &[sqlite_key_test_column("x", default)],
                    primary,
                )
                .unwrap();
                assert_eq!(actual, [Some("BINARY".to_owned())]);
            }
        }
        let inherited =
            sqlite_key_declarations("CREATE TABLE t(x TEXT UNIQUE COLLATE NOCASE)").unwrap();
        assert!(
            sqlite_declared_key_collations(
                &inherited,
                &columns,
                &[Some("NOCASE".into())],
                &[sqlite_key_test_column("x", Some("NOCASE"))],
                false
            )
            .unwrap()
            .is_empty()
        );
    }

    #[test]
    fn sqlite_coalesced_keys_refuse_different_inheritance_policies() {
        let columns = ["x".to_owned()];
        let effective = [Some("BINARY".to_owned())];
        let table_columns = [sqlite_key_test_column("x", None)];
        for (sql, primary) in [
            (
                "CREATE TABLE t(x TEXT UNIQUE, UNIQUE(x COLLATE BINARY))",
                false,
            ),
            (
                "CREATE TABLE t(x TEXT, UNIQUE(x COLLATE BINARY), UNIQUE(x))",
                false,
            ),
            (
                "CREATE TABLE t(x TEXT PRIMARY KEY, UNIQUE(x COLLATE BINARY))",
                true,
            ),
        ] {
            let declarations = sqlite_key_declarations(sql).unwrap();
            let error = sqlite_declared_key_collations(
                &declarations,
                &columns,
                &effective,
                &table_columns,
                primary,
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("coalesced keys have different collation inheritance policies")
            );
        }
        let declarations = sqlite_key_declarations(
            "CREATE TABLE t(x TEXT, y TEXT, UNIQUE(x COLLATE BINARY, y), UNIQUE(x, y COLLATE BINARY))"
        ).unwrap();
        assert!(
            sqlite_declared_key_collations(
                &declarations,
                &["x".into(), "y".into()],
                &[Some("BINARY".into()), Some("BINARY".into())],
                &[
                    sqlite_key_test_column("x", None),
                    sqlite_key_test_column("y", None)
                ],
                false,
            )
            .is_err()
        );
    }

    #[test]
    fn sqlite_equivalent_key_policies_and_distinct_collations_remain_representable() {
        let columns = ["X".to_owned()];
        let table_columns = [sqlite_key_test_column("x", None)];
        for (sql, expected) in [
            ("CREATE TABLE t(x TEXT UNIQUE, UNIQUE(x))", Vec::new()),
            (
                "CREATE TABLE t(x TEXT, UNIQUE(x COLLATE BINARY), UNIQUE(x COLLATE binary))",
                vec![Some("BINARY".into())],
            ),
        ] {
            let declarations = sqlite_key_declarations(sql).unwrap();
            assert_eq!(
                sqlite_declared_key_collations(
                    &declarations,
                    &columns,
                    &[Some("BINARY".into())],
                    &table_columns,
                    false
                )
                .unwrap(),
                expected
            );
        }
        let declarations =
            sqlite_key_declarations("CREATE TABLE t(x TEXT UNIQUE, UNIQUE(x COLLATE NOCASE))")
                .unwrap();
        assert!(
            sqlite_declared_key_collations(
                &declarations,
                &columns,
                &[Some("BINARY".into())],
                &table_columns,
                false
            )
            .unwrap()
            .is_empty()
        );
        assert_eq!(
            sqlite_declared_key_collations(
                &declarations,
                &columns,
                &[Some("NOCASE".into())],
                &table_columns,
                false
            )
            .unwrap(),
            [Some("NOCASE".into())]
        );
    }

    #[test]
    fn sqlite_rowid_primary_key_does_not_coalesce_with_a_unique_autoindex() {
        let declarations = sqlite_key_declarations(
            "CREATE TABLE t(x INTEGER PRIMARY KEY, UNIQUE(x COLLATE BINARY))",
        )
        .unwrap();
        let mut column = sqlite_key_test_column("x", None);
        column.sql_type = "INTEGER".into();
        column.parsed_type = ParsedSqlType::parse("INTEGER");
        column.primary_key = true;
        column.auto_increment = true;
        assert_eq!(
            sqlite_declared_key_collations(
                &declarations,
                &["x".into()],
                &[Some("BINARY".into())],
                &[column],
                false
            )
            .unwrap(),
            [Some("BINARY".into())]
        );
    }

    #[test]
    fn sqlite_key_capture_refuses_incomplete_or_inconsistent_catalogs() {
        for sql in [
            "CREATE TABLE t(x TEXT, UNIQUE())",
            "CREATE TABLE t(x TEXT, UNIQUE(x COLLATE))",
            "CREATE TABLE t(x TEXT, UNIQUE(x,))",
            "CREATE TABLE t(x TEXT, UNIQUE(lower(x)))",
            "CREATE TABLE t(x TEXT, UNIQUE(x)",
        ] {
            assert!(sqlite_key_declarations(sql).is_err(), "{sql}");
        }
        let declarations =
            sqlite_key_declarations("CREATE TABLE t(x TEXT, UNIQUE(x COLLATE BINARY))").unwrap();
        let columns = ["x".to_owned()];
        let table_columns = [sqlite_key_test_column("x", None)];
        for effective in [vec![], vec![None], vec![Some("NOCASE".into())]] {
            assert!(
                sqlite_declared_key_collations(
                    &declarations,
                    &columns,
                    &effective,
                    &table_columns,
                    false
                )
                .is_err()
            );
        }
        assert!(
            sqlite_declared_key_collations(
                &declarations,
                &columns,
                &[Some("BINARY".into())],
                &table_columns,
                true
            )
            .is_err()
        );
        assert!(
            sqlite_declared_key_collations(
                &declarations,
                &columns,
                &[Some("BINARY".into())],
                &[],
                false
            )
            .is_err()
        );
    }

    #[test]
    fn sqlite_rowid_alias_reports_auto_increment() {
        let col = |name: &str, ty: &str, pk: bool| ColumnInfo {
            name: name.into(),
            sql_type: ty.into(),
            parsed_type: ParsedSqlType::parse(ty),
            sqlite_collation: None,
            sqlite_generated: None,
            mysql: None,
            postgres: None,
            nullable: !pk,
            default: None,
            primary_key: pk,
            auto_increment: false,
            comment: None,
        };
        let mut single = vec![col("id", "INTEGER", true), col("name", "TEXT", false)];
        mark_sqlite_rowid_alias(&mut single);
        assert!(single[0].auto_increment && !single[1].auto_increment);
        // `BIGINT PRIMARY KEY` is not a rowid alias, and neither is a composite key.
        let mut bigint = vec![col("id", "BIGINT", true)];
        mark_sqlite_rowid_alias(&mut bigint);
        assert!(!bigint[0].auto_increment);
        let mut composite = vec![col("a", "INTEGER", true), col("b", "INTEGER", true)];
        mark_sqlite_rowid_alias(&mut composite);
        assert!(composite.iter().all(|c| !c.auto_increment));
    }

    #[test]
    fn test_extract_sqlite_check_constraints_named_and_unnamed() {
        let sql = r"
            CREATE TABLE heroes (
                id INTEGER PRIMARY KEY,
                age INTEGER,
                CONSTRAINT age_non_negative CHECK (age >= 0),
                CHECK (age <= 150)
            )
        ";

        let checks = extract_sqlite_check_constraints(sql);
        assert_eq!(checks.len(), 2);
        assert_eq!(checks[0].name.as_deref(), Some("age_non_negative"));
        assert_eq!(checks[0].expression, "age >= 0");
        assert_eq!(checks[1].name, None);
        assert_eq!(checks[1].expression, "age <= 150");
    }

    #[test]
    fn test_extract_sqlite_check_constraints_column_level_and_nested() {
        let sql = r"
            CREATE TABLE heroes (
                age INTEGER CONSTRAINT age_positive CHECK (age > 0),
                score INTEGER CHECK ((score >= 0) AND (score <= 100)),
                level INTEGER CHECK (level > 0) CHECK (level < 10)
            )
        ";

        let checks = extract_sqlite_check_constraints(sql);
        assert_eq!(checks.len(), 4);
        assert_eq!(checks[0].name.as_deref(), Some("age_positive"));
        assert_eq!(checks[0].expression, "age > 0");
        assert_eq!(checks[1].name, None);
        assert_eq!(checks[1].expression, "(score >= 0) AND (score <= 100)");
        assert_eq!(checks[2].expression, "level > 0");
        assert_eq!(checks[3].expression, "level < 10");
    }

    #[test]
    fn sqlite_check_extraction_ignores_quoted_and_commented_syntax() {
        let sql = r#"CREATE TABLE "odd(table" (
            kind TEXT DEFAULT ')' CONSTRAINT "allowed""kind" CHECK /* ( */ (kind != '),(')
                 CHECK (kind != 'other' -- keep this line ending
),
            -- CHECK (ignored)
            flag INTEGER /* CHECK (ignored) */ CHECK (flag >= 0)
        )"#;
        let checks = extract_sqlite_check_constraints(sql);
        assert_eq!(checks.len(), 3);
        assert_eq!(checks[0].name.as_deref(), Some("allowed\"kind"));
        assert_eq!(checks[0].expression, "kind != '),('");
        assert_eq!(checks[1].name, None);
        assert!(checks[1].expression.ends_with('\n'));
        assert_eq!(checks[2].expression, "flag >= 0");
    }

    #[test]
    fn test_extract_sqlite_check_constraints_handles_quoted_commas() {
        let sql = r"
            CREATE TABLE heroes (
                kind TEXT CHECK (kind IN ('A,B', 'C')),
                note TEXT
            )
        ";

        let checks = extract_sqlite_check_constraints(sql);
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].expression, "kind IN ('A,B', 'C')");
    }
}
