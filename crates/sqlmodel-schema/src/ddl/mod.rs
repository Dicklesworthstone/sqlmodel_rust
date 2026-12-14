//! DDL (Data Definition Language) generation from schema operations.
//!
//! This module converts `SchemaOperation`s from the diff engine into executable
//! SQL statements for each supported database dialect (SQLite, MySQL, PostgreSQL).

mod mysql;
mod postgres;
mod sqlite;
mod sqlite_conflicts;
pub use sqlite_conflicts::SqliteConflictPolicies;

pub use mysql::MysqlDdlGenerator;
pub use postgres::PostgresDdlGenerator;
pub use sqlite::SqliteDdlGenerator;
pub(crate) use sqlite::sqlite_default_needs_rebuild;

/// Marks transaction envelopes owned by the SQLite DDL generator. The runner
/// may combine these into one guarded transaction without changing arbitrary
/// hand-written scripts that intentionally commit between statements.
pub(crate) const SQLITE_REBUILD_BEGIN: &str = "BEGIN /* sqlmodel:sqlite-rebuild:v1 */";

/// Kept in the generated script so exporting and reloading a migration retain
/// the failure. Standalone execution also fails before changing the schema.
pub(crate) const IRREVERSIBLE_DOWN: &str = "SELECT __sqlmodel_no_automatic_rollback__()";

pub(crate) const UNSUPPORTED_COMPOSITE_FK: &str =
    "SELECT __sqlmodel_unsupported_composite_foreign_key__()";
pub(crate) const UNSUPPORTED_CHECK_CONSTRAINTS: &str =
    "SELECT __sqlmodel_unsupported_check_constraints__()";
pub(crate) const UNSUPPORTED_TABLE_IDENTITY: &str =
    "SELECT __sqlmodel_unsupported_table_identity__()";
pub(crate) const UNSUPPORTED_INDEX_DEFINITION: &str =
    "SELECT __sqlmodel_unsupported_index_definition__()";
pub(crate) const UNSUPPORTED_UNIQUE_DEFINITION: &str =
    "SELECT __sqlmodel_unsupported_unique_definition__()";
pub(crate) const UNSUPPORTED_FK_DEFERRABILITY: &str =
    "SELECT __sqlmodel_unsupported_foreign_key_deferrability__()";
pub(crate) const UNSUPPORTED_INHERITED_FK_DEFERRABILITY: &str =
    "SELECT __sqlmodel_unsupported_inherited_foreign_key_deferrability__()";

pub(crate) const UNSUPPORTED_SQLITE_GENERATED_KEY: &str =
    "SELECT __sqlmodel_unsupported_sqlite_generated_key__()";
pub(crate) const UNSUPPORTED_SQLITE_COLUMN: &str =
    "SELECT __sqlmodel_unsupported_sqlite_column_definition__()";
pub(crate) const UNSUPPORTED_SQLITE_CONFLICT: &str =
    "SELECT __sqlmodel_unsupported_sqlite_conflict_policy__()";
pub(crate) const SQLITE_COLUMN_REBUILD_ONLY: &str =
    "SELECT __sqlmodel_sqlite_column_rebuild_requires_sqlite__()";

pub(crate) const UNSUPPORTED_PK_REORDER: &str =
    "SELECT __sqlmodel_unsupported_primary_key_reorder__()";
pub(crate) const UNSUPPORTED_MYSQL_COLUMN: &str =
    "SELECT __sqlmodel_unsupported_mysql_column_definition__()";
pub(crate) const UNSUPPORTED_POSTGRES_COLUMN: &str =
    "SELECT __sqlmodel_unsupported_postgres_column_definition__()";
pub(crate) const UNSUPPORTED_GENERATED_COLUMN: &str =
    "SELECT __sqlmodel_unsupported_model_generated_column__()";

use crate::diff::{SchemaOperation, named_composite_keys};
use crate::introspect::{
    CheckConstraintInfo, ColumnInfo, Dialect, ForeignKeyDeferrability, ForeignKeyInfo, IndexInfo,
    TableInfo, UniqueConstraintInfo, quote_table_reference, resolve_table_reference,
};

/// Generates DDL SQL statements from schema operations.
pub trait DdlGenerator {
    /// The database dialect name.
    fn dialect(&self) -> &'static str;

    /// Generate DDL statement(s) for a single schema operation.
    ///
    /// Some operations (like SQLite DROP COLUMN) may produce multiple statements.
    fn generate(&self, op: &SchemaOperation) -> Vec<String>;

    /// Generate DDL statements for multiple operations.
    fn generate_all(&self, ops: &[SchemaOperation]) -> Vec<String> {
        let dialect = match self.dialect() {
            "postgres" => Dialect::Postgres,
            "mysql" => Dialect::Mysql,
            _ => Dialect::Sqlite,
        };
        if ops
            .iter()
            .any(|op| !foreign_key_operation_is_supported(op, dialect))
        {
            return vec![UNSUPPORTED_FK_DEFERRABILITY.to_owned()];
        }
        if ops
            .iter()
            .any(|op| !postgres_fk_operation_is_supported(op, dialect))
        {
            return vec![UNSUPPORTED_COMPOSITE_FK.to_owned()];
        }
        if ops
            .iter()
            .any(|op| !unique_operation_is_supported(op, dialect))
        {
            return vec![UNSUPPORTED_UNIQUE_DEFINITION.to_owned()];
        }
        // The CHECK combiner reconstructs definitions directly; validate full
        // native edits before taking that path or emitting any earlier DDL.
        if ops.iter().any(|op| {
            matches!(op, SchemaOperation::AlterMysqlColumn { .. })
                && (dialect != Dialect::Mysql || !mysql_column_operation_is_supported(op))
        }) {
            return vec![UNSUPPORTED_MYSQL_COLUMN.to_owned()];
        }
        if ops.iter().any(|op| {
            matches!(op, SchemaOperation::AlterPostgresColumn { .. })
                && (dialect != Dialect::Postgres || !postgres_column_operation_is_supported(op))
        }) {
            return vec![UNSUPPORTED_POSTGRES_COLUMN.to_owned()];
        }
        // MySQL commits each ALTER independently. Keep a checked column
        // change in one statement, including constraint removal/restoration,
        // so invalid existing data cannot leave the old validation removed.
        if self.dialect() == "mysql" && mysql_mixed_check_changes(ops) {
            return mysql_combined_check_change(self, ops);
        }
        let replacements = if self.dialect() == "mysql" {
            match mysql_index_replacement_statements(ops) {
                Ok(replacements) => replacements,
                Err(refusal) => return vec![refusal],
            }
        } else {
            std::collections::BTreeMap::new()
        };
        let mut statements = Vec::new();
        for (position, op) in ops.iter().enumerate() {
            let generated = match replacements.get(&position) {
                Some(Some(statement)) => vec![statement.clone()],
                Some(None) => continue,
                None => self.generate(op),
            };
            if let Some(refusal) = generated.iter().find(|sql| {
                matches!(
                    sql.as_str(),
                    UNSUPPORTED_COMPOSITE_FK
                        | UNSUPPORTED_CHECK_CONSTRAINTS
                        | UNSUPPORTED_TABLE_IDENTITY
                        | UNSUPPORTED_INDEX_DEFINITION
                        | UNSUPPORTED_UNIQUE_DEFINITION
                        | UNSUPPORTED_FK_DEFERRABILITY
                        | UNSUPPORTED_PK_REORDER
                        | UNSUPPORTED_SQLITE_GENERATED_KEY
                        | UNSUPPORTED_SQLITE_COLUMN
                        | UNSUPPORTED_SQLITE_CONFLICT
                        | SQLITE_COLUMN_REBUILD_ONLY
                        | UNSUPPORTED_MYSQL_COLUMN
                        | UNSUPPORTED_POSTGRES_COLUMN
                )
            }) {
                return vec![refusal.clone()];
            }
            statements.extend(generated);
        }
        statements
    }

    /// Generate rollback DDL statements (inverse operations).
    ///
    /// Returns statements in reverse order, suitable for undoing the original operations.
    /// If an operation lacks an inverse, emit a single refusal instead of a
    /// partial down script that would leave the schema ahead of its history.
    fn generate_rollback(&self, ops: &[SchemaOperation]) -> Vec<String> {
        let dialect = match self.dialect() {
            "postgres" => Dialect::Postgres,
            "mysql" => Dialect::Mysql,
            _ => Dialect::Sqlite,
        };
        if ops
            .iter()
            .any(|op| !postgres_fk_operation_is_supported(op, dialect))
        {
            return vec![UNSUPPORTED_COMPOSITE_FK.to_owned()];
        }
        if ops
            .iter()
            .any(|op| !unique_operation_is_supported(op, dialect))
        {
            return vec![UNSUPPORTED_UNIQUE_DEFINITION.to_owned()];
        }
        let mut inverses = Vec::new();
        for op in ops.iter().rev() {
            let table = match op {
                SchemaOperation::CreateTable(table) => Some(table),
                _ => op.table_info_before(),
            };
            if dialect == Dialect::Sqlite
                && table.is_some_and(|table| !table.sqlite_conflict_policies.is_empty())
                && self
                    .generate(op)
                    .iter()
                    .any(|sql| sql == UNSUPPORTED_SQLITE_CONFLICT)
            {
                return vec![UNSUPPORTED_SQLITE_CONFLICT.to_owned()];
            }
            let inverse = match self.dialect() {
                "postgres" => op.inverse_with_dialect(Dialect::Postgres),
                "mysql" => op.inverse_with_dialect(Dialect::Mysql),
                "sqlite" => op.inverse_with_dialect(Dialect::Sqlite),
                _ => op.inverse(),
            };
            let Some(inverse) = inverse else {
                return vec![IRREVERSIBLE_DOWN.to_owned()];
            };
            inverses.push(inverse);
        }
        self.generate_all(&inverses)
    }
}

fn modified_column_name(op: &SchemaOperation) -> Option<&str> {
    match op {
        SchemaOperation::AlterColumnType { column, .. }
        | SchemaOperation::AlterColumnDefault { column, .. } => Some(column),
        SchemaOperation::AlterColumnNullable { column, .. } => Some(&column.name),
        SchemaOperation::AlterMysqlColumn { from, .. } => Some(&from.name),
        _ => None,
    }
}

fn mysql_combined_check_change<G: DdlGenerator + ?Sized>(
    generator: &G,
    ops: &[SchemaOperation],
) -> Vec<String> {
    let Some(source) = ops.iter().find_map(|op| match op {
        SchemaOperation::AlterCheckConstraints { table_info, .. } => Some(table_info),
        _ => None,
    }) else {
        return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
    };
    let prefix = format!(
        "ALTER TABLE {} ",
        quote_table_reference(&source.name, Dialect::Mysql)
    );
    // MODIFY requires the complete final definition. Combining independent
    // type/null/default edits must neither reset attributes nor apply several
    // definitions of the same column in one ALTER.
    let mut modified = std::collections::HashMap::new();
    for op in ops {
        let Some(name) = modified_column_name(op) else {
            continue;
        };
        let Some(before) = source.column(name) else {
            return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
        };
        if !mysql_column_is_supported(before) {
            return vec![UNSUPPORTED_MYSQL_COLUMN.to_owned()];
        }
        let column = modified
            .entry(name.to_owned())
            .or_insert_with(|| before.clone());
        match op {
            SchemaOperation::AlterColumnType { to_type, .. } => column.sql_type.clone_from(to_type),
            SchemaOperation::AlterColumnNullable { to_nullable, .. } => {
                column.nullable = *to_nullable
            }
            SchemaOperation::AlterColumnDefault { to_default, .. } => {
                column.default.clone_from(to_default)
            }
            SchemaOperation::AlterMysqlColumn { to, .. } => *column = to.as_ref().clone(),
            _ => {}
        }
    }
    let mut structural_columns = std::collections::HashSet::new();
    for op in ops {
        let columns: Vec<&str> = match op {
            SchemaOperation::AddColumn { column, .. } => vec![&column.name],
            SchemaOperation::DropColumn { column, .. } => vec![column],
            SchemaOperation::RenameColumn { from, to, .. } => vec![from, to],
            _ => Vec::new(),
        };
        for column in columns {
            if modified.contains_key(column) || !structural_columns.insert(column) {
                return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
            }
        }
    }
    let mut clauses = Vec::new();
    let mut emitted = std::collections::HashSet::new();
    for op in ops {
        // Only combine one table's column/check operations. Interleaving
        // foreign keys, table moves or changes to other tables can carry
        // dependencies which a single ALTER cannot preserve.
        if !matches!(
            op,
            SchemaOperation::AlterCheckConstraints { .. }
                | SchemaOperation::AddColumn { .. }
                | SchemaOperation::DropColumn { .. }
                | SchemaOperation::AlterColumnType { .. }
                | SchemaOperation::AlterColumnNullable { .. }
                | SchemaOperation::AlterColumnDefault { .. }
                | SchemaOperation::AlterMysqlColumn { .. }
                | SchemaOperation::RenameColumn { .. }
        ) || op.table().is_none_or(|table| {
            quote_table_reference(table, Dialect::Mysql)
                != quote_table_reference(&source.name, Dialect::Mysql)
        }) {
            return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
        }
        if let Some(name) = modified_column_name(op) {
            if emitted.insert(name) {
                if !mysql_column_is_supported(&modified[name]) {
                    return vec![UNSUPPORTED_MYSQL_COLUMN.to_owned()];
                }
                clauses.push(format!(
                    "MODIFY COLUMN {}",
                    format_column_def(&modified[name], Dialect::Mysql)
                ));
            }
            continue;
        }
        for sql in generator.generate(op) {
            let Some(clause) = sql.strip_prefix(&prefix) else {
                return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
            };
            clauses.push(clause.to_owned());
        }
    }
    vec![format!("{prefix}{}", clauses.join(", "))]
}

fn mysql_mixed_check_changes(ops: &[SchemaOperation]) -> bool {
    ops.iter().any(|check| {
        let SchemaOperation::AlterCheckConstraints {
            table_info,
            remove,
            add,
        } = check
        else {
            return false;
        };
        if remove.is_empty() && add.is_empty() {
            return false;
        }
        let Some((check_namespace, check_table)) =
            crate::introspect::native_table_parts(&table_info.name, Dialect::Mysql)
        else {
            return true;
        };
        ops.iter().any(|op| {
            if !matches!(
                op,
                SchemaOperation::AddColumn { .. }
                    | SchemaOperation::DropColumn { .. }
                    | SchemaOperation::AlterColumnType { .. }
                    | SchemaOperation::AlterColumnNullable { .. }
                    | SchemaOperation::AlterColumnDefault { .. }
                    | SchemaOperation::AlterMysqlColumn { .. }
                    | SchemaOperation::RenameColumn { .. }
            ) {
                return false;
            }
            let Some((namespace, table)) = op
                .table()
                .and_then(|table| crate::introspect::native_table_parts(table, Dialect::Mysql))
            else {
                return true;
            };
            table.eq_ignore_ascii_case(&check_table)
                && namespace
                    .as_deref()
                    .zip(check_namespace.as_deref())
                    .is_none_or(|(left, right)| left.eq_ignore_ascii_case(right))
        })
    })
}

/// Create a DDL generator for the given dialect.
pub fn generator_for_dialect(dialect: Dialect) -> Box<dyn DdlGenerator> {
    match dialect {
        Dialect::Sqlite => Box::new(SqliteDdlGenerator),
        Dialect::Mysql => Box::new(MysqlDdlGenerator),
        Dialect::Postgres => Box::new(PostgresDdlGenerator),
    }
}

// ============================================================================
// Shared Helpers
// ============================================================================

/// Quote an identifier (table/column name) for SQL.
///
/// Different dialects use different quote characters:
/// - SQLite/PostgreSQL: double quotes
/// - MySQL: backticks
fn quote_identifier(name: &str, dialect: Dialect) -> String {
    match dialect {
        Dialect::Mysql => format!("`{}`", name.replace('`', "``")),
        Dialect::Sqlite | Dialect::Postgres => format!("\"{}\"", name.replace('"', "\"\"")),
    }
}

/// Field metadata accepts either an expression or a complete CHECK clause.
/// Only unwrap the keyword form: parentheses in a bare expression can group
/// separate operands, as in `(a OR b) AND (c OR d)`.
pub(crate) fn model_check_expression(constraint: &str) -> &str {
    let expression = constraint.trim();
    if expression
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CHECK"))
        && let Some(body) = expression[5..]
            .trim()
            .strip_prefix('(')
            .and_then(|s| s.strip_suffix(')'))
    {
        return body.trim();
    }
    expression
}

/// Execute native check replacements as one DDL statement, so a failing
/// validation cannot commit the removal of the old constraint first.
fn alter_check_constraints(
    table: &TableInfo,
    remove: &[CheckConstraintInfo],
    add: &[CheckConstraintInfo],
    dialect: Dialect,
) -> Vec<String> {
    let Some(after) = crate::diff::check_constraints_after(table, remove, add) else {
        return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
    };
    let canonical = |name: &str| {
        if dialect == Dialect::Mysql {
            name.to_ascii_lowercase()
        } else {
            name.to_owned()
        }
    };
    for checks in [table.check_constraints.as_slice(), after.as_slice()] {
        let mut names = std::collections::HashSet::new();
        for check in checks {
            if model_check_expression(&check.expression).trim().is_empty() {
                return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
            }
            if let Some(name) = &check.name
                && (name.is_empty()
                    || name.contains('\0')
                    || (dialect == Dialect::Postgres && name.len() > 63)
                    || (dialect == Dialect::Mysql && name.chars().count() > 64)
                    || !names.insert(canonical(name)))
            {
                return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
            }
        }
    }
    for check in remove.iter().chain(add) {
        let Some(name) = check.name.as_deref() else {
            return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
        };
        // DROP CONSTRAINT is portable across PostgreSQL, MySQL and MariaDB,
        // but an actual MySQL name shared by constraint types is ambiguous.
        if table
            .foreign_keys
            .iter()
            .filter_map(|key| key.name.as_deref())
            .chain(
                table
                    .unique_constraints
                    .iter()
                    .filter_map(|key| key.name.as_deref()),
            )
            .chain(
                table
                    .indexes
                    .iter()
                    .filter(|index| index.unique || index.primary)
                    .map(|index| index.name.as_str()),
            )
            .any(|other| canonical(other) == canonical(name))
        {
            return vec![UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
        }
    }
    let mut clauses = Vec::with_capacity(remove.len() + add.len());
    for check in remove {
        let name = quote_identifier(check.name.as_deref().expect("validated name"), dialect);
        clauses.push(format!("DROP CONSTRAINT {name}"));
    }
    for check in add {
        let name = quote_identifier(check.name.as_deref().expect("validated name"), dialect);
        clauses.push(format!(
            "ADD CONSTRAINT {name} CHECK ({})",
            check.expression
        ));
    }
    if clauses.is_empty() {
        return Vec::new();
    }
    vec![format!(
        "ALTER TABLE {} {}",
        quote_table_reference(&table.name, dialect),
        clauses.join(", ")
    )]
}

/// Serial pseudo-types supply their own sequence-backed default.
pub(crate) fn postgres_is_serial(sql_type: &str) -> bool {
    matches!(
        sql_type.trim().to_ascii_uppercase().as_str(),
        "SERIAL" | "BIGSERIAL" | "SMALLSERIAL" | "SERIAL2" | "SERIAL4" | "SERIAL8"
    )
}

/// Render a model- or catalog-supplied default in column-definition syntax.
pub(crate) fn format_default(default: &str, dialect: Dialect) -> String {
    if dialect != Dialect::Sqlite {
        return default.to_owned();
    }
    let body = crate::diff::default_body(default, dialect);
    // SQLite's catalog removes the outer parentheses, but its DDL grammar
    // requires them around compound expressions.
    let explicitly_grouped = crate::introspect::sqlite_tokens(default)
        .next()
        .is_some_and(|(_, token)| token == "(");
    if sqlite::is_default_atom(body) && !explicitly_grouped {
        body.to_owned()
    } else {
        format!("({body})")
    }
}

/// Format a column definition for CREATE TABLE or ADD COLUMN.
fn format_column_def(col: &ColumnInfo, dialect: Dialect) -> String {
    let mut parts = vec![quote_identifier(&col.name, dialect), col.sql_type.clone()];
    if dialect == Dialect::Sqlite
        && let Some(collation) = &col.sqlite_collation
    {
        parts.push(format!("COLLATE {}", quote_identifier(collation, dialect)));
    }
    if dialect == Dialect::Postgres
        && let Some(native) = &col.postgres
    {
        if let Some(collation) = &native.collation {
            parts.push(format!(
                "COLLATE {}",
                quote_table_reference(collation, dialect)
            ));
        }
        if let Some(generated) = &native.generated {
            let storage = if generated.stored {
                "STORED"
            } else {
                "VIRTUAL"
            };
            parts.push(format!(
                "GENERATED ALWAYS AS ({}) {storage}",
                generated.expression
            ));
        }
    }
    if dialect == Dialect::Mysql
        && let Some(mysql) = &col.mysql
    {
        if mysql_character_type(&col.sql_type) {
            if let Some(charset) = &mysql.character_set {
                parts.push(format!(
                    "CHARACTER SET {}",
                    quote_identifier(charset, dialect)
                ));
            }
            if let Some(collation) = &mysql.collation {
                parts.push(format!("COLLATE {}", quote_identifier(collation, dialect)));
            }
        }
        if let Some(generated) = &mysql.generated {
            parts.push(generated.clone());
        }
    }

    if !col.nullable {
        parts.push("NOT NULL".to_string());
    } else if dialect == Dialect::Mysql
        && col
            .mysql
            .as_ref()
            .is_none_or(|mysql| mysql.generated.is_none())
    {
        // Otherwise a TIMESTAMP can become implicitly NOT NULL when the
        // connection disables explicit_defaults_for_timestamp.
        parts.push("NULL".to_owned());
    }

    if let Some(ref default) = col.default {
        parts.push(format!("DEFAULT {}", format_default(default, dialect)));
    }

    if dialect == Dialect::Sqlite
        && let Some(generated) = &col.sqlite_generated
    {
        parts.push(generated.clone());
    }

    // Auto-increment handling varies by dialect
    match dialect {
        Dialect::Sqlite => {
            // Rowid assignment and explicit AUTOINCREMENT are distinct.
            // The table generator preserves the latter using TableInfo.
        }
        Dialect::Mysql => {
            if col.auto_increment {
                parts.push("AUTO_INCREMENT".to_string());
            }
            if let Some(mysql) = &col.mysql {
                if let Some(on_update) = &mysql.on_update {
                    parts.push(format!("ON UPDATE {on_update}"));
                }
                if mysql.invisible {
                    parts.push("INVISIBLE".to_owned());
                }
            }
            if let Some(comment) = &col.comment {
                parts.push(format!(
                    "COMMENT {}",
                    crate::introspect::mysql_string_literal(comment)
                ));
            }
        }
        Dialect::Postgres => {
            if let Some(identity) = col
                .postgres
                .as_ref()
                .and_then(|native| native.identity.as_ref())
            {
                let policy = if identity.always {
                    "ALWAYS"
                } else {
                    "BY DEFAULT"
                };
                let cycle = if identity.cycle { "CYCLE" } else { "NO CYCLE" };
                parts.push(format!(
                    "GENERATED {policy} AS IDENTITY (START WITH {} INCREMENT BY {} MINVALUE {} MAXVALUE {} CACHE {} {cycle})",
                    identity.start, identity.increment, identity.minimum, identity.maximum, identity.cache,
                ));
            } else if col.auto_increment
                && col.default.is_none()
                && !postgres_is_serial(&col.sql_type)
            {
                parts.push("GENERATED BY DEFAULT AS IDENTITY".to_string());
            }
        }
    }

    parts.join(" ")
}

fn postgres_identity_type_range(sql_type: &str) -> Option<(i64, i64)> {
    // Catalog format_type emits the three canonical spellings. Also accept
    // their ordinary SQL aliases, but never infer an identity type from a
    // domain, array, or arbitrary user-defined type name.
    match sql_type.trim().to_ascii_uppercase().as_str() {
        "SMALLINT" | "INT2" => Some((i64::from(i16::MIN), i64::from(i16::MAX))),
        "INTEGER" | "INT" | "INT4" => Some((i64::from(i32::MIN), i64::from(i32::MAX))),
        "BIGINT" | "INT8" => Some((i64::MIN, i64::MAX)),
        _ => None,
    }
}

pub(crate) fn postgres_column_is_supported(column: &ColumnInfo) -> bool {
    if column.name.is_empty()
        || column.sql_type.trim().is_empty()
        || column.name.contains('\0')
        || column.sql_type.contains('\0')
    {
        return false;
    }
    column.postgres.as_ref().is_none_or(|native| {
        (!native.generation_only || (native.collation.is_none() && native.identity.is_none()))
        && native.collation.as_ref().is_none_or(|name| {
            crate::introspect::identifier_parts(name, Dialect::Postgres).is_some_and(|parts| {
                (1..=2).contains(&parts.len())
                    && parts
                        .iter()
                        .all(|part| !part.is_empty() && !part.contains('\0'))
            })
        }) && native.generated.as_ref().is_none_or(|generated| {
            !generated.expression.trim().is_empty()
                && !generated.expression.contains('\0')
                && column.default.is_none()
                && !column.auto_increment
                && native.identity.is_none()
        }) && native.identity.as_ref().is_none_or(|identity| {
            column.auto_increment
                && !column.nullable
                && column.default.is_none()
                && postgres_identity_type_range(&column.sql_type).is_some_and(
                    |(minimum, maximum)| identity.minimum >= minimum && identity.maximum <= maximum,
                )
                && identity.increment != 0
                && identity.cache > 0
                && identity.minimum < identity.maximum
                && (identity.minimum..=identity.maximum).contains(&identity.start)
        })
    })
}

pub(crate) fn postgres_column_operation_is_supported(op: &SchemaOperation) -> bool {
    match op {
        SchemaOperation::UnsupportedPostgresColumn { .. } => false,
        SchemaOperation::AlterPostgresColumn {
            from,
            to,
            table_info,
        } => postgres_column_change_is_supported(from, to, table_info),
        SchemaOperation::CreateTable(table) => {
            table.columns.iter().all(postgres_column_is_supported)
        }
        SchemaOperation::AddColumn { column, .. } => postgres_column_is_supported(column),
        SchemaOperation::AlterColumnDefault {
            column, table_info, ..
        } => table_info
            .as_ref()
            .and_then(|table| table.column(column))
            .is_none_or(|source| {
                postgres_column_is_supported(source)
                    && source.postgres.as_ref().is_none_or(|native| {
                        native.generated.is_none() && native.identity.is_none()
                    })
            }),
        SchemaOperation::AlterColumnNullable {
            column,
            to_nullable,
            table_info,
            ..
        } => {
            let source = table_info
                .as_ref()
                .and_then(|table| table.column(&column.name))
                .unwrap_or(column);
            postgres_column_is_supported(source)
                && (!to_nullable
                    || source
                        .postgres
                        .as_ref()
                        .is_none_or(|native| native.identity.is_none()))
        }
        SchemaOperation::AlterColumnType {
            column,
            to_type,
            table_info,
            ..
        } => table_info
            .as_ref()
            .and_then(|table| table.column(column))
            .is_none_or(|source| {
                let mut target = source.clone();
                target.sql_type.clone_from(to_type);
                postgres_column_is_supported(source) && postgres_column_is_supported(&target)
            }),
        _ => true,
    }
}

fn postgres_column_change_is_supported(
    from: &ColumnInfo,
    to: &ColumnInfo,
    table: &TableInfo,
) -> bool {
    let Some(source) = table.column(&from.name) else {
        return false;
    };
    let native = |column: &ColumnInfo| column.postgres.clone().unwrap_or_default();
    let before = native(from);
    let after = native(to);
    if from.name != to.name
        || from.primary_key != to.primary_key
        || source.sql_type != from.sql_type
        || source.nullable != from.nullable
        || source.default != from.default
        || source.auto_increment != from.auto_increment
        || source.comment.as_deref().unwrap_or_default()
            != from.comment.as_deref().unwrap_or_default()
        || native(source) != before
        || from.auto_increment != to.auto_increment
        || before.generated.is_some()
        || after.generated.is_some()
        || before.identity.is_some() != after.identity.is_some()
        || [from, to].iter().any(|column| {
            !postgres_column_is_supported(column)
                || column
                    .comment
                    .as_ref()
                    .is_some_and(|value| value.contains('\0'))
                || column
                    .default
                    .as_ref()
                    .is_some_and(|value| value.contains('\0'))
        })
    {
        return false;
    }
    // A serial column owns an opaque nextval default. Preserve that allocator;
    // exchanging/removing sequences requires live ownership/state handling.
    if from.auto_increment && before.identity.is_none() && from.default != to.default {
        return false;
    }
    if !crate::diff::postgres_collation_matches(
        before.collation.as_deref(),
        after.collation.as_deref(),
    ) {
        // None describes a noncollatable type, not a request to guess its
        // default. Explicit changes require two complete catalog identities.
        return [before.collation, after.collation].iter().all(|name| {
            name.as_ref().is_some_and(|name| {
                crate::introspect::identifier_parts(name, Dialect::Postgres)
                    .is_some_and(|parts| parts.len() == 2)
            })
        });
    }
    true
}

fn mysql_character_type(sql_type: &str) -> bool {
    matches!(
        sql_type
            .split('(')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_uppercase()
            .as_str(),
        "CHAR"
            | "VARCHAR"
            | "NCHAR"
            | "NVARCHAR"
            | "TINYTEXT"
            | "TEXT"
            | "MEDIUMTEXT"
            | "LONGTEXT"
            | "ENUM"
            | "SET"
    )
}

pub(crate) fn mysql_column_is_supported(column: &ColumnInfo) -> bool {
    // MySQL stores spatial SRID restrictions outside COLUMN_TYPE/EXTRA, in
    // SRS_ID. The shared MariaDB catalog has no equivalent field. Until we
    // capture that metadata, automatic MODIFY must not erase the restriction.
    let base_type = column
        .sql_type
        .trim()
        .split(|ch: char| ch.is_whitespace() || ch == '(')
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    if matches!(
        base_type.as_str(),
        "GEOMETRY"
            | "POINT"
            | "LINESTRING"
            | "POLYGON"
            | "MULTIPOINT"
            | "MULTILINESTRING"
            | "MULTIPOLYGON"
            | "GEOMETRYCOLLECTION"
    ) {
        return false;
    }
    // COMMENT accepts a text token, not a default expression. Backslash/NUL
    // comments cannot be exported safely across SQL modes, so refuse them
    // rather than change their value during a MODIFY.
    if column.sql_type.contains(['\\', '\0'])
        || column
            .comment
            .as_ref()
            .is_some_and(|s| s.contains(['\\', '\0']))
    {
        return false;
    }
    column.mysql.as_ref().is_none_or(|mysql| {
        (!mysql.generation_only || (mysql.character_set.is_none()
            && mysql.collation.is_none() && mysql.on_update.is_none() && !mysql.invisible))
            && mysql.character_set.is_some() == mysql.collation.is_some()
            && [&mysql.character_set, &mysql.collation]
                .into_iter()
                .flatten()
                .all(|s| !s.is_empty() && !s.contains('\0'))
            && mysql
                .on_update
                .as_deref()
                .is_none_or(|s| crate::introspect::mysql_current_timestamp(s).is_some())
            && mysql.generated.as_ref().is_none_or(|generated| {
                !generated.is_empty()
                    && !generated.contains(['\\', '\0'])
                    && column.default.is_none()
                    && !column.auto_increment
                    && mysql.on_update.is_none()
            })
    })
}

/// Full native changes need two reproducible ordinary definitions and a source
/// snapshot that still describes the column. In particular, an omitted text
/// charset/collation cannot tell us how to restore an inherited table default.
pub(crate) fn mysql_column_operation_is_supported(op: &SchemaOperation) -> bool {
    let SchemaOperation::AlterMysqlColumn {
        from,
        to,
        table_info,
    } = op
    else {
        return !matches!(op, SchemaOperation::UnsupportedMysqlColumn { .. });
    };
    let Some(source) = table_info.column(&from.name) else {
        return false;
    };
    let native = |column: &ColumnInfo| column.mysql.clone().unwrap_or_default();
    if from.name != to.name
        || from.name.is_empty()
        || from.name.contains('\0')
        || source.sql_type != from.sql_type
        || source.nullable != from.nullable
        || source.default != from.default
        || source.auto_increment != from.auto_increment
        || source.comment.as_deref().unwrap_or_default()
            != from.comment.as_deref().unwrap_or_default()
        || native(source) != native(from)
        || from.auto_increment != to.auto_increment
        || from.primary_key != to.primary_key
    {
        return false;
    }
    for column in [from.as_ref(), to.as_ref()] {
        let policy = native(column);
        let sql_type = column.sql_type.trim().to_ascii_uppercase();
        let base = sql_type.split('(').next().unwrap_or_default().trim();
        if !mysql_column_is_supported(column)
            || policy.generated.is_some()
            || mysql_character_type(&column.sql_type) != policy.character_set.is_some()
            || column.default.as_ref().is_some_and(|value| value.contains(['\\', '\0']))
            || policy.invisible && !column.nullable && column.default.is_none() && !column.auto_increment
            // With explicit_defaults_for_timestamp disabled, omitting both
            // NULL and DEFAULT can silently install automatic timestamp rules.
            || base == "TIMESTAMP" && !column.nullable && column.default.is_none()
        {
            return false;
        }
        if let Some(update) = policy.on_update {
            let Some(update) = crate::introspect::mysql_current_timestamp(&update) else {
                return false;
            };
            if !matches!(base, "TIMESTAMP" | "DATETIME") {
                return false;
            }
            let precision = |value: &str| -> Option<u8> {
                match value.split_once('(') {
                    Some((_, digits)) => digits
                        .strip_suffix(')')?
                        .trim()
                        .parse::<u8>()
                        .ok()
                        .filter(|n| *n <= 6),
                    None => Some(0),
                }
            };
            if precision(&sql_type).is_none() || precision(&sql_type) != precision(&update) {
                return false;
            }
        }
    }
    // Both engines require at least one visible column. Check the final
    // definition before another operation in this migration can run.
    table_info.columns.iter().any(|column| {
        let column = if column.name == from.name {
            to.as_ref()
        } else {
            column
        };
        column.mysql.as_ref().is_none_or(|policy| !policy.invisible)
    })
}

/// Format the ON DELETE/UPDATE action for foreign keys.
fn format_referential_action(action: Option<&String>) -> &str {
    match action.map(|s| s.to_uppercase()).as_deref() {
        Some("CASCADE") => "CASCADE",
        Some("SET NULL") => "SET NULL",
        Some("SET DEFAULT") => "SET DEFAULT",
        Some("RESTRICT") => "RESTRICT",
        _ => "NO ACTION",
    }
}

/// Format a foreign key constraint clause.
fn format_fk_constraint(table: &str, fk: &ForeignKeyInfo, dialect: Dialect) -> String {
    format_fk_columns(
        table,
        fk,
        dialect,
        &quote_identifier(&fk.column, dialect),
        &quote_identifier(&fk.foreign_column, dialect),
    )
}

fn format_fk_columns(
    owner: &str,
    fk: &ForeignKeyInfo,
    dialect: Dialect,
    source: &str,
    target: &str,
) -> String {
    let table = quote_table_reference(
        &resolve_table_reference(&fk.foreign_table, owner, dialect),
        dialect,
    );
    let mut sql = format!("FOREIGN KEY ({source}) REFERENCES {table}");
    if !fk.references_implicit_primary_key() {
        sql.push_str(&format!("({target})"));
    }
    if dialect == Dialect::Postgres && fk.postgres.as_ref().is_some_and(|policy| policy.match_full)
    {
        sql.push_str(" MATCH FULL");
    }

    let on_delete = format_referential_action(fk.on_delete.as_ref());
    let on_update = format_referential_action(fk.on_update.as_ref());

    if on_delete != "NO ACTION" {
        sql.push_str(&format!(" ON DELETE {}", on_delete));
        if dialect == Dialect::Postgres
            && let Some(policy) = &fk.postgres
            && !policy.delete_columns.is_empty()
        {
            let columns = format_key_columns(&policy.delete_columns, &[], dialect);
            sql.push_str(&format!(" ({columns})"));
        }
    }
    if on_update != "NO ACTION" {
        sql.push_str(&format!(" ON UPDATE {}", on_update));
    }
    match fk.deferrability {
        ForeignKeyDeferrability::NotDeferrable => {}
        ForeignKeyDeferrability::InitiallyImmediate => {
            sql.push_str(" DEFERRABLE INITIALLY IMMEDIATE")
        }
        ForeignKeyDeferrability::InitiallyDeferred => {
            sql.push_str(" DEFERRABLE INITIALLY DEFERRED")
        }
    }

    sql
}

fn composite_fk_clause(
    table: &str,
    members: &[&ForeignKeyInfo],
    dialect: Dialect,
) -> Option<String> {
    let [first, _, ..] = members else { return None };
    let name = first.name.as_deref()?;
    if members.iter().any(|fk| {
        fk.name.as_deref() != Some(name)
            || fk.references_implicit_primary_key() != first.references_implicit_primary_key()
            || fk.foreign_table != first.foreign_table
            || fk.deferrability != first.deferrability
            || fk.postgres != first.postgres
            || format_referential_action(fk.on_delete.as_ref())
                != format_referential_action(first.on_delete.as_ref())
            || format_referential_action(fk.on_update.as_ref())
                != format_referential_action(first.on_update.as_ref())
    }) {
        return None;
    }
    let source: Vec<_> = members
        .iter()
        .map(|fk| quote_identifier(&fk.column, dialect))
        .collect();
    let target: Vec<_> = members
        .iter()
        .map(|fk| quote_identifier(&fk.foreign_column, dialect))
        .collect();
    let clause = format_fk_columns(
        table,
        first,
        dialect,
        &source.join(", "),
        &target.join(", "),
    );
    Some(format!(
        "CONSTRAINT {} {clause}",
        quote_identifier(name, dialect)
    ))
}

fn alter_composite_fk(
    table: &str,
    replaces: Option<&str>,
    members: &[ForeignKeyInfo],
    dialect: Dialect,
) -> Vec<String> {
    let members: Vec<_> = members.iter().collect();
    let Some(clause) = composite_fk_clause(table, &members, dialect) else {
        return vec![UNSUPPORTED_COMPOSITE_FK.to_owned()];
    };
    let drop = replaces.map_or_else(String::new, |old| {
        let kind = if dialect == Dialect::Mysql {
            "FOREIGN KEY"
        } else {
            "CONSTRAINT"
        };
        format!("DROP {kind} {}, ", quote_identifier(old, dialect))
    });
    vec![format!(
        "ALTER TABLE {} {drop}ADD {clause}",
        quote_table_reference(table, dialect)
    )]
}

fn format_key_columns(
    columns: &[String],
    collations: &[Option<String>],
    dialect: Dialect,
) -> String {
    let terms: Vec<_> = columns
        .iter()
        .enumerate()
        .map(|(ordinal, name)| {
            let column = quote_identifier(name, dialect);
            if dialect == Dialect::Sqlite
                && let Some(Some(collation)) = collations.get(ordinal)
            {
                format!("{column} COLLATE {}", quote_identifier(collation, dialect))
            } else {
                column
            }
        })
        .collect();
    terms.join(", ")
}

/// Format a unique constraint clause.
fn format_unique_constraint(unique: &UniqueConstraintInfo, dialect: Dialect) -> String {
    let cols = format_key_columns(&unique.columns, &unique.sqlite_key_collations, dialect);
    let mut clause = unique.name.as_ref().map_or_else(String::new, |name| {
        format!("CONSTRAINT {} ", quote_identifier(name, dialect))
    });
    clause.push_str("UNIQUE");
    if dialect == Dialect::Postgres
        && unique
            .postgres
            .as_ref()
            .is_some_and(|options| options.nulls_not_distinct)
    {
        clause.push_str(" NULLS NOT DISTINCT");
    }
    clause.push_str(&format!(" ({cols})"));
    if dialect == Dialect::Postgres
        && let Some(options) = &unique.postgres
    {
        if !options.included_columns.is_empty() {
            let included = format_key_columns(&options.included_columns, &[], dialect);
            clause.push_str(&format!(" INCLUDE ({included})"));
        }
        if !options.storage_parameters.is_empty() {
            let parameters = options
                .storage_parameters
                .iter()
                .map(|(name, value)| {
                    let value = value.replace('\\', "\\\\").replace('\'', "''");
                    format!("{} = E'{value}'", quote_identifier(name, dialect))
                })
                .collect::<Vec<_>>()
                .join(", ");
            clause.push_str(&format!(" WITH ({parameters})"));
        }
        if options.deferrable {
            clause.push_str(" DEFERRABLE");
            if options.initially_deferred {
                clause.push_str(" INITIALLY DEFERRED");
            }
        }
    }
    clause
}

fn unique_operation_is_supported(op: &SchemaOperation, dialect: Dialect) -> bool {
    let table = match op {
        SchemaOperation::UnsupportedUniqueDefinition { .. } => return false,
        SchemaOperation::CreateTable(table) => Some(table),
        _ => op.table_info_before(),
    };
    if let SchemaOperation::AddUnique { constraint, .. } = op
        && (!constraint.supported_on(dialect, table)
            || (dialect == Dialect::Sqlite
                && table.is_none()
                && sqlite::is_inline_unique(constraint)))
    {
        return false;
    }
    table.is_none_or(|table| {
        table
            .unique_constraints
            .iter()
            .all(|unique| unique.supported_on(dialect, Some(table)))
    })
}

/// A column-selective action belongs to one complete key. Never accept an
/// action list pointing at a different constraint or inconsistent member
/// metadata, even when a portable model otherwise matches the source.
pub(crate) fn postgres_fk_policies_supported(keys: &[ForeignKeyInfo], dialect: Dialect) -> bool {
    if keys.iter().all(|fk| fk.postgres.is_none()) {
        return true;
    }
    if dialect != Dialect::Postgres {
        return false;
    }
    let groups = named_composite_keys(keys);
    let valid = |members: &[&ForeignKeyInfo]| {
        let first = members[0];
        if members.iter().any(|fk| fk.postgres != first.postgres) {
            return false;
        }
        let Some(native) = &first.postgres else {
            return true;
        };
        if members.iter().any(|fk| {
            fk.references_implicit_primary_key()
                || fk.foreign_table != first.foreign_table
                || fk.deferrability != first.deferrability
                || format_referential_action(fk.on_delete.as_ref())
                    != format_referential_action(first.on_delete.as_ref())
                || format_referential_action(fk.on_update.as_ref())
                    != format_referential_action(first.on_update.as_ref())
        }) {
            return false;
        }
        if native.delete_columns.is_empty() {
            return true;
        }
        let mut seen = std::collections::HashSet::new();
        matches!(
            format_referential_action(first.on_delete.as_ref()),
            "SET NULL" | "SET DEFAULT"
        ) && native.delete_columns.iter().all(|column| {
            !column.is_empty()
                && !column.contains('\0')
                && seen.insert(column)
                && members.iter().filter(|fk| fk.column == *column).count() == 1
        })
    };
    groups.values().all(|members| valid(members))
        && keys.iter().all(|fk| {
            fk.name
                .as_deref()
                .is_some_and(|name| groups.contains_key(name))
                || valid(&[fk])
        })
}

fn postgres_fk_operation_is_supported(op: &SchemaOperation, dialect: Dialect) -> bool {
    let table = match op {
        SchemaOperation::CreateTable(table) => Some(table),
        _ => op.table_info_before(),
    };
    if table.is_some_and(|table| !postgres_fk_policies_supported(&table.foreign_keys, dialect)) {
        return false;
    }
    match op {
        SchemaOperation::AddForeignKey { fk, .. } => {
            postgres_fk_policies_supported(std::slice::from_ref(fk), dialect)
        }
        SchemaOperation::SetCompositeForeignKey { members, .. } => {
            postgres_fk_policies_supported(members, dialect)
        }
        _ => true,
    }
}

fn foreign_key_operation_is_supported(op: &SchemaOperation, dialect: Dialect) -> bool {
    if dialect != Dialect::Mysql {
        return true;
    }
    let supported =
        |fk: &ForeignKeyInfo| fk.deferrability == ForeignKeyDeferrability::NotDeferrable;
    let new_keys_supported = match op {
        SchemaOperation::AddForeignKey { fk, .. } => supported(fk),
        SchemaOperation::SetCompositeForeignKey { members, .. } => members.iter().all(supported),
        _ => true,
    };
    let table = match op {
        SchemaOperation::CreateTable(table) => Some(table),
        _ => op.table_info_before(),
    };
    new_keys_supported && table.is_none_or(|table| table.foreign_keys.iter().all(supported))
}

/// Generate CREATE TABLE SQL with configurable `IF NOT EXISTS`.
///
/// Kept private to `ddl` and its submodules (SQLite drop-column needs a
/// strict create without IF NOT EXISTS for table recreation).
fn generate_create_table_with_if_not_exists(
    table: &TableInfo,
    dialect: Dialect,
    if_not_exists: bool,
) -> String {
    if !postgres_fk_policies_supported(&table.foreign_keys, dialect) {
        return UNSUPPORTED_COMPOSITE_FK.to_owned();
    }
    if dialect == Dialect::Mysql
        && table
            .foreign_keys
            .iter()
            .any(|fk| fk.deferrability != ForeignKeyDeferrability::NotDeferrable)
    {
        return UNSUPPORTED_FK_DEFERRABILITY.to_owned();
    }
    if table
        .unique_constraints
        .iter()
        .any(|unique| !unique.supported_on(dialect, Some(table)))
    {
        return UNSUPPORTED_UNIQUE_DEFINITION.to_owned();
    }
    tracing::debug!(
        dialect = %match dialect {
            Dialect::Sqlite => "sqlite",
            Dialect::Mysql => "mysql",
            Dialect::Postgres => "postgres",
        },
        table = %table.name,
        columns = table.columns.len(),
        "Generating CREATE TABLE DDL"
    );

    let mut parts = Vec::new();

    let sqlite_autoincrement_pk = if dialect == Dialect::Sqlite && table.has_sqlite_autoincrement()
    {
        Some(table.primary_key[0].as_str())
    } else {
        None
    };
    let sqlite_desc_pk = table.sqlite_inline_desc_pk.as_deref().filter(|name| {
        dialect == Dialect::Sqlite && table.primary_key.len() == 1 && table.primary_key[0] == *name
    });

    // Column definitions
    for col in &table.columns {
        let mut definition = format_column_def(col, dialect);
        if sqlite_autoincrement_pk == Some(col.name.as_str()) {
            definition.push_str(" PRIMARY KEY AUTOINCREMENT");
        } else if sqlite_desc_pk == Some(col.name.as_str()) {
            definition.push_str(" PRIMARY KEY DESC");
        }
        parts.push(format!("  {definition}"));
    }

    // Primary key constraint (if not embedded in column definition)
    if !table.primary_key.is_empty()
        && sqlite_autoincrement_pk.is_none()
        && sqlite_desc_pk.is_none()
    {
        let collations = table
            .indexes
            .iter()
            .find(|index| index.primary && index.columns == table.primary_key)
            .map_or(&[][..], |index| index.sqlite_key_collations.as_slice());
        let keys = format_key_columns(&table.primary_key, collations, dialect);
        parts.push(format!("  PRIMARY KEY ({keys})"));
    }

    // Unique constraints
    for unique in &table.unique_constraints {
        parts.push(format!("  {}", format_unique_constraint(unique, dialect)));
    }

    for check in &table.check_constraints {
        let clause = format!("CHECK ({})", check.expression);
        parts.push(match &check.name {
            Some(name) => format!("  CONSTRAINT {} {clause}", quote_identifier(name, dialect)),
            None => format!("  {clause}"),
        });
    }

    // Foreign key constraints
    let groups = named_composite_keys(&table.foreign_keys);
    for fk in &table.foreign_keys {
        if !fk
            .name
            .as_deref()
            .is_some_and(|name| groups.contains_key(name))
        {
            let clause = format_fk_constraint(&table.name, fk, dialect);
            parts.push(match &fk.name {
                Some(name) => format!("  CONSTRAINT {} {clause}", quote_identifier(name, dialect)),
                None => format!("  {clause}"),
            });
        }
    }
    for members in groups.values() {
        let Some(clause) = composite_fk_clause(&table.name, members, dialect) else {
            return UNSUPPORTED_COMPOSITE_FK.to_owned();
        };
        parts.push(format!("  {clause}"));
    }

    let table_name = quote_table_reference(&table.name, dialect);
    let ine = if if_not_exists { " IF NOT EXISTS" } else { "" };
    let options = match (dialect, table.sqlite_strict, table.sqlite_without_rowid) {
        (Dialect::Sqlite, true, true) => " STRICT, WITHOUT ROWID",
        (Dialect::Sqlite, true, false) => " STRICT",
        (Dialect::Sqlite, false, true) => " WITHOUT ROWID",
        _ => "",
    };
    let sql = format!(
        "CREATE TABLE{} {} (\n{}\n){}",
        ine,
        table_name,
        parts.join(",\n"),
        options
    );

    tracing::trace!(sql = %sql, "Generated CREATE TABLE statement");
    if dialect == Dialect::Sqlite {
        return table
            .sqlite_conflict_policies
            .apply(&sql)
            .unwrap_or_else(|_| UNSUPPORTED_SQLITE_CONFLICT.to_owned());
    }
    sql
}

/// Generate CREATE TABLE SQL (defaulting to `IF NOT EXISTS`).
fn generate_create_table(table: &TableInfo, dialect: Dialect) -> String {
    generate_create_table_with_if_not_exists(table, dialect, true)
}

/// Migration snapshots describe main on SQLite. Unlike CREATE TABLE,
/// unqualified ALTER and DROP resolve a TEMP shadow before a main object.
fn migration_target(name: &str, dialect: Dialect) -> String {
    if dialect == Dialect::Sqlite {
        format!("main.{}", quote_identifier(name, dialect))
    } else {
        quote_table_reference(name, dialect)
    }
}

/// Generate DROP TABLE SQL.
fn generate_drop_table(table_name: &str, dialect: Dialect) -> String {
    tracing::debug!(table = %table_name, "Generating DROP TABLE DDL");
    format!(
        "DROP TABLE IF EXISTS {}",
        migration_target(table_name, dialect)
    )
}

/// Generate RENAME TABLE SQL.
fn generate_rename_table(from: &str, to: &str, dialect: Dialect) -> String {
    tracing::debug!(from = %from, to = %to, "Generating RENAME TABLE DDL");
    match dialect {
        Dialect::Sqlite => format!(
            "ALTER TABLE main.{} RENAME TO {}",
            quote_identifier(from, dialect),
            quote_identifier(to, dialect)
        ),
        Dialect::Mysql => format!(
            "RENAME TABLE {} TO {}",
            quote_table_reference(from, dialect),
            quote_table_reference(&resolve_table_reference(to, from, dialect), dialect)
        ),
        Dialect::Postgres => format!(
            "ALTER TABLE {} RENAME TO {}",
            quote_table_reference(from, dialect),
            quote_identifier(to, dialect)
        ),
    }
}

/// Generate ADD COLUMN SQL.
fn generate_add_column(table: &str, column: &ColumnInfo, dialect: Dialect) -> String {
    tracing::debug!(table = %table, column = %column.name, "Generating ADD COLUMN DDL");
    format!(
        "ALTER TABLE {} ADD COLUMN {}",
        migration_target(table, dialect),
        format_column_def(column, dialect)
    )
}

/// Generate RENAME COLUMN SQL.
fn generate_rename_column(table: &str, from: &str, to: &str, dialect: Dialect) -> String {
    tracing::debug!(table = %table, from = %from, to = %to, "Generating RENAME COLUMN DDL");
    match dialect {
        Dialect::Sqlite => {
            // SQLite 3.25.0+ supports RENAME COLUMN
            format!(
                "ALTER TABLE main.{} RENAME COLUMN {} TO {}",
                quote_identifier(table, dialect),
                quote_identifier(from, dialect),
                quote_identifier(to, dialect)
            )
        }
        Dialect::Mysql => format!(
            "ALTER TABLE {} RENAME COLUMN {} TO {}",
            quote_table_reference(table, dialect),
            quote_identifier(from, dialect),
            quote_identifier(to, dialect)
        ),
        Dialect::Postgres => format!(
            "ALTER TABLE {} RENAME COLUMN {} TO {}",
            quote_table_reference(table, dialect),
            quote_identifier(from, dialect),
            quote_identifier(to, dialect)
        ),
    }
}

/// Refuse a complete operation before exposing any partial CREATE/rebuild SQL.
fn preflight_index_statements(statements: Vec<String>) -> Vec<String> {
    if let Some(refusal) = statements.iter().find(|sql| {
        matches!(
            sql.as_str(),
            UNSUPPORTED_INDEX_DEFINITION
                | UNSUPPORTED_UNIQUE_DEFINITION
                | UNSUPPORTED_SQLITE_CONFLICT
        )
    }) {
        vec![refusal.clone()]
    } else {
        statements
    }
}

/// Generate CREATE INDEX SQL.
fn generate_create_index(table: &str, index: &IndexInfo, dialect: Dialect) -> String {
    tracing::debug!(
        table = %table,
        index = %index.name,
        columns = ?index.columns,
        unique = index.unique,
        "Generating CREATE INDEX DDL"
    );

    let unique = if index.unique { "UNIQUE " } else { "" };
    if dialect != Dialect::Sqlite && index.sqlite_terms.is_some() {
        return UNSUPPORTED_INDEX_DEFINITION.to_owned();
    }
    if let Some(terms) = &index.native_terms
        && (terms.dialect != dialect
            || dialect == Dialect::Sqlite
            || index.sqlite_terms.is_some()
            || !terms.sql.trim_start().starts_with('('))
    {
        return UNSUPPORTED_INDEX_DEFINITION.to_owned();
    }
    if dialect == Dialect::Sqlite
        && let Some(terms) = &index.sqlite_terms
    {
        return format!(
            // A caller-supplied expression may end with a SQL line comment.
            "CREATE {unique}INDEX main.{} ON {}{terms}\n",
            quote_identifier(&index.name, dialect),
            quote_identifier(table, dialect),
        );
    }
    let cols: Vec<String> = index
        .columns
        .iter()
        .map(|c| quote_identifier(c, dialect))
        .collect();

    if dialect == Dialect::Mysql {
        return generate_mysql_index(table, index, false);
    }
    let using = if dialect == Dialect::Postgres {
        index
            .index_type
            .as_ref()
            .map_or_else(String::new, |method| format!(" USING {method}"))
    } else {
        String::new()
    };

    if let Some(terms) = &index.native_terms {
        return format!(
            "CREATE {unique}INDEX {} ON {}{using}{}\n",
            quote_identifier(&index.name, dialect),
            quote_table_reference(table, dialect),
            terms.sql,
        );
    }

    // In SQLite's CREATE INDEX syntax the schema belongs on the index
    // name. SQLite then resolves the table in that same schema.
    let schema = if dialect == Dialect::Sqlite {
        "main."
    } else {
        ""
    };
    format!(
        "CREATE {}INDEX {schema}{} ON {}{}({})",
        unique,
        quote_identifier(&index.name, dialect),
        quote_table_reference(table, dialect),
        using,
        cols.join(", ")
    )
}

/// Emit either a standalone CREATE INDEX or an ADD INDEX clause. Keeping the
/// structured parts here avoids reparsing names or expressions out of SQL.
fn generate_mysql_index(table: &str, index: &IndexInfo, for_alter: bool) -> String {
    let dialect = Dialect::Mysql;
    if index.primary
        || (index.native_terms.is_none() && index.columns.is_empty())
        || index.sqlite_terms.is_some()
        || !index.sqlite_key_collations.is_empty()
        || index.native_terms.as_ref().is_some_and(|terms| {
            terms.dialect != dialect || !terms.sql.trim_start().starts_with('(')
        })
    {
        return UNSUPPORTED_INDEX_DEFINITION.to_owned();
    }
    let method =
        crate::introspect::mysql_index_type(index.index_type.as_deref().unwrap_or("BTREE"))
            .to_ascii_uppercase();
    let unique = if index.unique { "UNIQUE " } else { "" };
    let (kind, using) = match method.as_str() {
        "BTREE" | "HASH" => (unique, Some(method.as_str())),
        "FULLTEXT" if !index.unique => ("FULLTEXT ", None),
        "RTREE" if !index.unique => ("SPATIAL ", None),
        _ => return UNSUPPORTED_INDEX_DEFINITION.to_owned(),
    };
    let keys = index.native_terms.as_ref().map_or_else(
        || {
            format!(
                "({})",
                index
                    .columns
                    .iter()
                    .map(|column| quote_identifier(column, dialect))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        },
        |terms| terms.sql.clone(),
    );
    let (verb, on) = if for_alter {
        ("ADD", String::new())
    } else {
        (
            "CREATE",
            format!(" ON {}", quote_table_reference(table, dialect)),
        )
    };
    let statement = format!(
        "{verb} {kind}INDEX {}{on}{keys}",
        quote_identifier(&index.name, dialect)
    );
    match using {
        // A suffix method is valid in both CREATE and ALTER. Explicit BTREE
        // avoids silently selecting MEMORY's default HASH index.
        Some(method) if index.native_terms.is_some() => format!("{statement}\nUSING {method}\n"),
        Some(method) => format!("{statement} USING {method}"),
        None if index.native_terms.is_some() => format!("{statement}\n"),
        None => statement,
    }
}

#[derive(Default)]
struct MysqlIndexChanges<'a> {
    drops: Vec<(usize, &'a str)>,
    creates: Vec<(usize, &'a IndexInfo)>,
}

/// MySQL commits each DDL statement independently. A failed stricter index
/// must leave its old rule intact, so each replacement is one ALTER TABLE.
/// Diff sorting can put all drops before all creates. Pair by native identity
/// within index-only runs, without moving work across any other kind of DDL.
fn mysql_index_replacement_statements(
    ops: &[SchemaOperation],
) -> Result<std::collections::BTreeMap<usize, Option<String>>, String> {
    let mut replacements = std::collections::BTreeMap::new();
    let mut all_changes: std::collections::BTreeMap<(&str, String), MysqlIndexChanges<'_>> =
        std::collections::BTreeMap::new();
    let mut cursor = 0;
    while cursor < ops.len() {
        let mut changes: std::collections::BTreeMap<(&str, String), MysqlIndexChanges<'_>> =
            std::collections::BTreeMap::new();
        while cursor < ops.len() {
            match &ops[cursor] {
                SchemaOperation::DropIndex { table, name, .. } => {
                    // Index identifiers are case-insensitive on both servers;
                    // table identity retains its separate native case rules.
                    let key = (table.as_str(), name.to_lowercase());
                    changes
                        .entry(key.clone())
                        .or_default()
                        .drops
                        .push((cursor, name));
                    all_changes
                        .entry(key)
                        .or_default()
                        .drops
                        .push((cursor, name));
                }
                SchemaOperation::CreateIndex { table, index } => {
                    let key = (table.as_str(), index.name.to_lowercase());
                    changes
                        .entry(key.clone())
                        .or_default()
                        .creates
                        .push((cursor, index));
                    all_changes
                        .entry(key)
                        .or_default()
                        .creates
                        .push((cursor, index));
                }
                _ => break,
            }
            cursor += 1;
        }
        for ((table, _), changes) in changes {
            if let ([(drop, name)], [(create, index)]) =
                (changes.drops.as_slice(), changes.creates.as_slice())
                && drop < create
            {
                let add = generate_mysql_index(table, index, true);
                if add == UNSUPPORTED_INDEX_DEFINITION {
                    return Err(add);
                }
                replacements.insert(
                    *drop,
                    Some(format!(
                        "ALTER TABLE {} DROP INDEX {}, {add}",
                        quote_table_reference(table, Dialect::Mysql),
                        quote_identifier(name, Dialect::Mysql),
                    )),
                );
                replacements.insert(*create, None);
            }
        }
        // The next operation, when present, is the non-index ordering barrier.
        cursor += usize::from(cursor < ops.len());
    }
    // A replacement across another DDL operation cannot be moved safely, and
    // repeated identities cannot be paired unambiguously. Refuse the complete
    // plan instead of falling back to an auto-committing DROP followed by ADD.
    for changes in all_changes.values() {
        let forward = changes
            .drops
            .first()
            .zip(changes.creates.last())
            .is_some_and(|((drop, _), (create, _))| drop < create);
        if forward {
            let paired = matches!(
                (changes.drops.as_slice(), changes.creates.as_slice()),
                ([(drop, _)], [(create, _)])
                    if matches!(replacements.get(drop), Some(Some(_)))
                        && matches!(replacements.get(create), Some(None))
            );
            if !paired {
                return Err(UNSUPPORTED_INDEX_DEFINITION.to_owned());
            }
        }
    }
    Ok(replacements)
}

/// Generate DROP INDEX SQL.
fn generate_drop_index(table: &str, index_name: &str, dialect: Dialect) -> String {
    tracing::debug!(table = %table, index = %index_name, "Generating DROP INDEX DDL");
    match dialect {
        Dialect::Sqlite => format!(
            "DROP INDEX IF EXISTS main.{}",
            quote_identifier(index_name, dialect)
        ),
        Dialect::Mysql => format!(
            "DROP INDEX {} ON {}",
            quote_identifier(index_name, dialect),
            quote_table_reference(table, dialect)
        ),
        Dialect::Postgres => {
            let index = match crate::introspect::native_table_parts(table, dialect) {
                Some((Some(namespace), _)) => format!(
                    "{}.{}",
                    quote_identifier(&namespace, dialect),
                    quote_identifier(index_name, dialect)
                ),
                _ => quote_identifier(index_name, dialect),
            };
            format!("DROP INDEX IF EXISTS {index}")
        }
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::introspect::ParsedSqlType;

    #[test]
    fn unique_blueprints_preflight_complete_batches_and_rollback() {
        let key = UniqueConstraintInfo {
            name: Some("uq_pair".into()),
            columns: vec!["a".into(), "b".into()],
            sqlite_key_collations: vec![],
            postgres: None,
        };
        let table = make_table(
            "pairs",
            vec![
                make_column("a", "TEXT", false),
                make_column("b", "TEXT", false),
            ],
            vec![],
        );
        for dialect in [Dialect::Sqlite, Dialect::Mysql, Dialect::Postgres] {
            let ddl = generator_for_dialect(dialect);
            let bad = [
                UniqueConstraintInfo {
                    columns: vec![],
                    ..key.clone()
                },
                UniqueConstraintInfo {
                    columns: vec!["missing".into()],
                    ..key.clone()
                },
                UniqueConstraintInfo {
                    sqlite_key_collations: vec![None],
                    ..key.clone()
                },
                UniqueConstraintInfo {
                    sqlite_key_collations: vec![None, Some(String::new())],
                    ..key.clone()
                },
            ];
            for constraint in bad {
                let mut source = table.clone();
                source.unique_constraints.push(constraint.clone());
                let create = SchemaOperation::CreateTable(source);
                let add = SchemaOperation::AddUnique {
                    table: "pairs".into(),
                    constraint,
                    table_info: Some(table.clone()),
                };
                for op in [create, add] {
                    let ops = [
                        SchemaOperation::RenameTable {
                            from: "old".into(),
                            to: "new".into(),
                        },
                        op,
                    ];
                    assert_eq!(ddl.generate(&ops[1]), [UNSUPPORTED_UNIQUE_DEFINITION]);
                    assert_eq!(ddl.generate_all(&ops), [UNSUPPORTED_UNIQUE_DEFINITION]);
                    assert_eq!(ddl.generate_rollback(&ops), [UNSUPPORTED_UNIQUE_DEFINITION]);
                }
            }
            let mut source = table.clone();
            source.unique_constraints.push(UniqueConstraintInfo {
                sqlite_key_collations: vec![None, Some("NOCASE".into())],
                ..key.clone()
            });
            let sql = ddl.generate(&SchemaOperation::CreateTable(source));
            if dialect == Dialect::Sqlite {
                assert!(sql[0].contains(r#""a", "b" COLLATE "NOCASE""#), "{sql:?}");
            } else {
                assert_eq!(sql, [UNSUPPORTED_UNIQUE_DEFINITION]);
            }
        }
    }

    #[test]
    fn postgres_unique_ddl_retains_native_semantics_and_refuses_other_dialects() {
        let unique = UniqueConstraintInfo {
            name: Some("tenant_email".into()),
            columns: vec!["tenant".into(), "Email".into()],
            postgres: Some(crate::PostgresUniqueInfo {
                nulls_not_distinct: true,
                included_columns: vec!["pay\"load".into()],
                deferrable: true,
                initially_deferred: true,
                storage_parameters: [("fillfactor".into(), "70".into())].into(),
            }),
            sqlite_key_collations: vec![],
        };
        let body = r#"CONSTRAINT "tenant_email" UNIQUE NULLS NOT DISTINCT ("tenant", "Email") INCLUDE ("pay""load") WITH ("fillfactor" = E'70') DEFERRABLE INITIALLY DEFERRED"#;
        let add = SchemaOperation::AddUnique {
            table: "tenant.accounts".into(),
            constraint: unique.clone(),
            table_info: None,
        };
        assert_eq!(
            generator_for_dialect(Dialect::Postgres).generate(&add),
            [format!("ALTER TABLE \"tenant\".\"accounts\" ADD {body}")]
        );
        let mut table = make_table(
            "tenant.accounts",
            vec![
                make_column("tenant", "INTEGER", false),
                make_column("Email", "TEXT", true),
                make_column("pay\"load", "TEXT", true),
            ],
            vec![],
        );
        table.unique_constraints.push(unique.clone());
        let create = SchemaOperation::CreateTable(table);
        assert!(generator_for_dialect(Dialect::Postgres).generate(&create)[0].contains(body));
        for dialect in [Dialect::Mysql, Dialect::Sqlite] {
            let ddl = generator_for_dialect(dialect);
            assert_eq!(ddl.generate(&add), [UNSUPPORTED_UNIQUE_DEFINITION]);
            assert_eq!(ddl.generate(&create), [UNSUPPORTED_UNIQUE_DEFINITION]);
            assert_eq!(
                ddl.generate_all(&[SchemaOperation::DropTable("keep".into()), add.clone()]),
                [UNSUPPORTED_UNIQUE_DEFINITION]
            );
        }
        let mut invalid = unique;
        invalid.postgres.as_mut().unwrap().deferrable = false;
        assert_eq!(
            generator_for_dialect(Dialect::Postgres).generate(&SchemaOperation::AddUnique {
                table: "accounts".into(),
                constraint: invalid,
                table_info: None,
            }),
            [UNSUPPORTED_UNIQUE_DEFINITION]
        );
    }

    fn make_column(name: &str, sql_type: &str, nullable: bool) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            sql_type: sql_type.to_string(),
            parsed_type: ParsedSqlType::parse(sql_type),
            sqlite_collation: None,
            sqlite_generated: None,
            mysql: None,
            postgres: None,
            nullable,
            default: None,
            primary_key: false,
            auto_increment: false,
            comment: None,
        }
    }

    fn make_table(name: &str, columns: Vec<ColumnInfo>, pk: Vec<&str>) -> TableInfo {
        TableInfo {
            name: name.to_string(),
            columns,
            primary_key: pk.into_iter().map(String::from).collect(),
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
        }
    }

    #[test]
    fn mysql_refuses_deferred_foreign_keys_before_any_forward_or_rollback_ddl() {
        let ddl = MysqlDdlGenerator;
        let mut table = make_table(
            "children",
            vec![make_column("parent_id", "INTEGER", true)],
            vec![],
        );
        for policy in [
            ForeignKeyDeferrability::InitiallyImmediate,
            ForeignKeyDeferrability::InitiallyDeferred,
        ] {
            let key = ForeignKeyInfo {
                postgres: None,
                name: Some("child_fk".into()),
                column: "parent_id".into(),
                foreign_table: "parents".into(),
                foreign_column: "id".into(),
                on_delete: None,
                on_update: None,
                deferrability: policy,
            };
            table.foreign_keys = vec![key.clone()];
            let create = SchemaOperation::CreateTable(table.clone());
            let add = SchemaOperation::AddForeignKey {
                table: table.name.clone(),
                fk: key,
                table_info: None,
            };
            let alter = SchemaOperation::AlterColumnDefault {
                table: table.name.clone(),
                column: "parent_id".into(),
                from_default: None,
                to_default: Some("0".into()),
                table_info: Some(table.clone()),
            };
            for operation in [create, add, alter] {
                assert_eq!(ddl.generate(&operation), [UNSUPPORTED_FK_DEFERRABILITY]);
                assert_eq!(
                    ddl.generate_all(&[SchemaOperation::DropTable("protected".into()), operation]),
                    [UNSUPPORTED_FK_DEFERRABILITY]
                );
            }
            let drop = SchemaOperation::DropForeignKey {
                table: table.name.clone(),
                name: "child_fk".into(),
                table_info: Some(table.clone()),
            };
            assert_eq!(
                ddl.generate_rollback(&[drop]),
                [UNSUPPORTED_FK_DEFERRABILITY]
            );
        }
        table.foreign_keys[0].deferrability = ForeignKeyDeferrability::NotDeferrable;
        let create = ddl.generate(&SchemaOperation::CreateTable(table));
        assert!(!create[0].contains("DEFERRABLE"));
        assert!(create[0].contains("CONSTRAINT `child_fk` FOREIGN KEY"));
    }

    #[test]
    fn invalid_or_ambiguous_native_check_names_refuse_before_other_statements() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let ddl = generator_for_dialect(dialect);
            let table = make_table(
                "checked",
                vec![make_column("qty", "INTEGER", false)],
                vec![],
            );
            let check = CheckConstraintInfo {
                name: Some("floor".into()),
                expression: "qty >= 0".into(),
            };
            for name in [
                None,
                Some(String::new()),
                Some("bad\0name".into()),
                Some("n".repeat(65)),
            ] {
                let mut added = check.clone();
                added.name = name;
                let op = SchemaOperation::AlterCheckConstraints {
                    table_info: table.clone(),
                    remove: vec![],
                    add: vec![added],
                };
                assert_eq!(
                    ddl.generate_all(&[SchemaOperation::DropTable("keep_me".into()), op]),
                    [UNSUPPORTED_CHECK_CONSTRAINTS]
                );
            }
            let mut duplicate = table.clone();
            duplicate.check_constraints = vec![check.clone(), check.clone()];
            let op = SchemaOperation::AlterCheckConstraints {
                table_info: duplicate,
                remove: vec![check.clone(), check.clone()],
                add: vec![],
            };
            assert_eq!(
                ddl.generate_all(&[SchemaOperation::DropTable("keep_me".into()), op]),
                [UNSUPPORTED_CHECK_CONSTRAINTS]
            );
            let mut collision = table.clone();
            collision.check_constraints.push(check.clone());
            collision.unique_constraints.push(UniqueConstraintInfo {
                name: Some("floor".into()),
                columns: vec!["qty".into()],
                postgres: None,
                sqlite_key_collations: vec![],
            });
            let op = SchemaOperation::AlterCheckConstraints {
                table_info: collision,
                remove: vec![check.clone()],
                add: vec![],
            };
            assert_eq!(
                ddl.generate_all(&[SchemaOperation::DropTable("keep_me".into()), op]),
                [UNSUPPORTED_CHECK_CONSTRAINTS]
            );
            let mut unicode = check;
            unicode.name = Some("é".repeat(32));
            let op = SchemaOperation::AlterCheckConstraints {
                table_info: table,
                remove: vec![],
                add: vec![unicode],
            };
            let sql = ddl.generate_all(&[op]);
            assert_eq!(
                sql == [UNSUPPORTED_CHECK_CONSTRAINTS],
                dialect == Dialect::Postgres,
                "PostgreSQL counts bytes; MySQL counts characters"
            );
        }
    }

    #[test]
    fn sqlite_check_changes_preserve_duplicate_declarations_and_comment_endings() {
        let mut table = make_table(
            "checked",
            vec![make_column("qty", "INTEGER", false)],
            vec![],
        );
        let check = CheckConstraintInfo {
            name: None,
            expression: "qty >= 0 -- keep this newline\n".into(),
        };
        table.check_constraints = vec![check.clone(), check.clone()];
        let op = SchemaOperation::AlterCheckConstraints {
            table_info: table,
            remove: vec![check],
            add: vec![],
        };
        let ddl = generator_for_dialect(Dialect::Sqlite);
        let up = ddl.generate_all(std::slice::from_ref(&op)).join("\n");
        let down = ddl.generate_rollback(&[op]).join("\n");
        assert_eq!(
            up.matches("CHECK (qty >= 0 -- keep this newline\n)")
                .count(),
            1
        );
        assert_eq!(
            down.matches("CHECK (qty >= 0 -- keep this newline\n)")
                .count(),
            2
        );
    }

    #[test]
    fn test_quote_identifier_sqlite() {
        assert_eq!(quote_identifier("name", Dialect::Sqlite), "\"name\"");
        assert_eq!(quote_identifier("table", Dialect::Sqlite), "\"table\"");
        assert_eq!(
            quote_identifier("col\"name", Dialect::Sqlite),
            "\"col\"\"name\""
        );
    }

    #[test]
    fn test_quote_identifier_mysql() {
        assert_eq!(quote_identifier("name", Dialect::Mysql), "`name`");
        assert_eq!(quote_identifier("table", Dialect::Mysql), "`table`");
        assert_eq!(quote_identifier("col`name", Dialect::Mysql), "`col``name`");
    }

    #[test]
    fn test_format_column_def_basic() {
        let col = make_column("name", "TEXT", false);
        let def = format_column_def(&col, Dialect::Sqlite);
        assert!(def.contains("\"name\""));
        assert!(def.contains("TEXT"));
        assert!(def.contains("NOT NULL"));
    }

    #[test]
    fn test_format_column_def_nullable() {
        let col = make_column("name", "TEXT", true);
        let def = format_column_def(&col, Dialect::Sqlite);
        assert!(!def.contains("NOT NULL"));
    }

    #[test]
    fn test_format_column_def_with_default() {
        let mut col = make_column("status", "TEXT", false);
        col.default = Some("'active'".to_string());
        let def = format_column_def(&col, Dialect::Sqlite);
        assert!(def.contains("DEFAULT 'active'"));
    }

    #[test]
    fn test_format_column_def_auto_increment_mysql() {
        let mut col = make_column("id", "INT", false);
        col.auto_increment = true;
        let def = format_column_def(&col, Dialect::Mysql);
        assert!(def.contains("AUTO_INCREMENT"));
    }

    #[test]
    fn postgres_auto_increment_uses_exactly_one_value_generator() {
        let mut col = make_column("id", "BIGINT", false);
        col.auto_increment = true;
        assert!(
            format_column_def(&col, Dialect::Postgres).contains("GENERATED BY DEFAULT AS IDENTITY")
        );

        col.sql_type = "bigserial".into();
        assert!(!format_column_def(&col, Dialect::Postgres).contains("IDENTITY"));

        col.sql_type = "BIGINT".into();
        col.default = Some("nextval('custom_seq')".into());
        let sql = format_column_def(&col, Dialect::Postgres);
        assert!(sql.contains("DEFAULT nextval('custom_seq')"));
        assert!(!sql.contains("IDENTITY"));
    }

    #[test]
    fn test_generate_create_table_basic() {
        let table = make_table(
            "heroes",
            vec![
                make_column("id", "INTEGER", false),
                make_column("name", "TEXT", false),
            ],
            vec!["id"],
        );
        let sql = generate_create_table(&table, Dialect::Sqlite);
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS"));
        assert!(sql.contains("\"heroes\""));
        assert!(sql.contains("\"id\""));
        assert!(sql.contains("\"name\""));
        assert!(sql.contains("PRIMARY KEY"));
    }

    #[test]
    fn create_preserves_named_checks_and_expression_grouping() {
        use crate::introspect::CheckConstraintInfo;
        let mut table = make_table(
            "items",
            vec![make_column("checked", "INTEGER", false)],
            vec![],
        );
        table.check_constraints = vec![CheckConstraintInfo {
            name: Some("valid item".into()),
            expression: model_check_expression("cHeCk ((checked >= 0) AND (checked <= 5))").into(),
        }];
        for dialect in [Dialect::Mysql, Dialect::Postgres, Dialect::Sqlite] {
            let sql = generate_create_table(&table, dialect);
            let name = quote_identifier("valid item", dialect);
            assert!(sql.contains(&format!(
                "CONSTRAINT {name} CHECK ((checked >= 0) AND (checked <= 5))"
            )));
        }
        assert_eq!(model_check_expression("checked > 0"), "checked > 0");
        assert_eq!(
            model_check_expression("(a OR b) AND (c OR d)"),
            "(a OR b) AND (c OR d)"
        );
    }

    #[test]
    fn test_generate_create_table_with_fk() {
        let mut table = make_table(
            "heroes",
            vec![
                make_column("id", "INTEGER", false),
                make_column("team_id", "INTEGER", true),
            ],
            vec!["id"],
        );
        table.foreign_keys.push(ForeignKeyInfo {
            postgres: None,
            deferrability: Default::default(),
            name: Some("fk_heroes_team".to_string()),
            column: "team_id".to_string(),
            foreign_table: "teams".to_string(),
            foreign_column: "id".to_string(),
            on_delete: Some("CASCADE".to_string()),
            on_update: None,
        });

        let sql = generate_create_table(&table, Dialect::Sqlite);
        assert!(sql.contains("FOREIGN KEY"));
        assert!(sql.contains("REFERENCES"));
        assert!(sql.contains("ON DELETE CASCADE"));
    }

    #[test]
    fn test_generate_drop_table() {
        let sql = generate_drop_table("heroes", Dialect::Sqlite);
        assert_eq!(sql, "DROP TABLE IF EXISTS main.\"heroes\"");
    }

    #[test]
    fn qualified_native_tables_and_foreign_keys_keep_their_namespaces() {
        use crate::diff::schema_diff;
        use crate::introspect::DatabaseSchema;
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let generator = generator_for_dialect(dialect);
            let q = |name: &str| dialect.quote_identifier(name);
            let table_name = format!("{}.{}", q("tenant.db"), q("child"));
            let mut table = make_table(
                &table_name,
                vec![
                    make_column("tenant", "INTEGER", false),
                    make_column("parent_id", "INTEGER", false),
                ],
                vec!["tenant", "parent_id"],
            );
            for column in ["tenant", "parent_id"] {
                table.foreign_keys.push(ForeignKeyInfo {
                    postgres: None,
                    deferrability: Default::default(),
                    name: Some("fk_parent".into()),
                    column: column.into(),
                    foreign_table: "archive.parent".into(),
                    foreign_column: column.into(),
                    on_delete: Some("CASCADE".into()),
                    on_update: None,
                });
            }
            let create = generator.generate(&SchemaOperation::CreateTable(table.clone()));
            assert!(create[0].contains(&format!("CREATE TABLE IF NOT EXISTS {table_name}")));
            assert!(create[0].contains(&format!("REFERENCES {}.{}", q("archive"), q("parent"))));
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(table_name.clone(), table.clone());
            let mut expected = current.clone();
            for fk in &mut expected.tables.get_mut(&table_name).unwrap().foreign_keys {
                fk.foreign_table = format!("{}.{}", q("archive"), q("parent"));
            }
            assert!(
                schema_diff(&current, &expected).is_empty(),
                "quoted names compare by component"
            );
            for fk in &mut expected.tables.get_mut(&table_name).unwrap().foreign_keys {
                fk.foreign_table = "replacement.parent".into();
            }
            let changes = schema_diff(&current, &expected);
            assert_eq!(changes.operations.len(), 1);
            let up = generator.generate_all(&changes.operations);
            let down = generator.generate_rollback(&changes.operations);
            assert_eq!(up.len(), 1);
            assert_eq!(down.len(), 1);
            assert!(up[0].starts_with(&format!("ALTER TABLE {table_name} ")));
            assert!(up[0].contains(&format!("REFERENCES {}.{}", q("replacement"), q("parent"))));
            assert!(down[0].contains(&format!("REFERENCES {}.{}", q("archive"), q("parent"))));

            // A local target on an explicitly qualified source is emitted in
            // that namespace and compares equal to catalog qualification.
            for fk in &mut current.tables.get_mut(&table_name).unwrap().foreign_keys {
                fk.foreign_table = format!("{}.{}", q("tenant.db"), q("parent"));
            }
            for fk in &mut expected.tables.get_mut(&table_name).unwrap().foreign_keys {
                fk.foreign_table = "parent".into();
            }
            assert!(schema_diff(&current, &expected).is_empty());
            let create = generator.generate(&SchemaOperation::CreateTable(
                expected.tables[&table_name].clone(),
            ));
            assert!(create[0].contains(&format!("REFERENCES {}.{}", q("tenant.db"), q("parent"))));
        }
    }

    #[test]
    fn postgres_qualified_rename_and_rollback_retain_both_namespaces() {
        let generator = PostgresDdlGenerator;
        let within = SchemaOperation::RenameTable {
            from: "tenant.old".into(),
            to: "tenant.new".into(),
        };
        assert_eq!(
            generator.generate(&within),
            vec!["ALTER TABLE \"tenant\".\"old\" RENAME TO \"new\""]
        );
        assert_eq!(
            generator.generate_rollback(&[within]),
            vec!["ALTER TABLE \"tenant\".\"new\" RENAME TO \"old\""]
        );
        let relative = SchemaOperation::RenameTable {
            from: "tenant.old".into(),
            to: "new".into(),
        };
        assert!(relative.inverse().is_none());
        assert_eq!(
            generator.generate(&relative.inverse_with_dialect(Dialect::Postgres).unwrap()),
            vec!["ALTER TABLE \"tenant\".\"new\" RENAME TO \"old\""]
        );
        assert_eq!(
            SqliteDdlGenerator.generate(&relative.inverse_with_dialect(Dialect::Sqlite).unwrap()),
            vec!["ALTER TABLE main.\"new\" RENAME TO \"tenant.old\""]
        );
        assert_eq!(
            generator.generate_rollback(&[relative]),
            vec!["ALTER TABLE \"tenant\".\"new\" RENAME TO \"old\""]
        );
        let moved = SchemaOperation::RenameTable {
            from: "tenant.old".into(),
            to: "archive.new".into(),
        };
        assert_eq!(
            generator.generate(&moved),
            vec![
                "ALTER TABLE \"tenant\".\"old\" SET SCHEMA \"archive\"",
                "ALTER TABLE \"archive\".\"old\" RENAME TO \"new\""
            ]
        );
        assert_eq!(
            generator.generate_rollback(&[moved]),
            vec![
                "ALTER TABLE \"archive\".\"new\" SET SCHEMA \"tenant\"",
                "ALTER TABLE \"tenant\".\"new\" RENAME TO \"old\""
            ]
        );
        let unknown_source = SchemaOperation::RenameTable {
            from: "old".into(),
            to: "archive.new".into(),
        };
        assert!(unknown_source.inverse().is_none());
        assert!(
            unknown_source
                .inverse_with_dialect(Dialect::Postgres)
                .is_none()
        );
        assert_eq!(
            generator.generate_rollback(&[unknown_source]),
            vec![IRREVERSIBLE_DOWN]
        );
        assert_eq!(
            generate_drop_index("tenant.child", "same_name", Dialect::Postgres),
            "DROP INDEX IF EXISTS \"tenant\".\"same_name\""
        );
    }

    #[test]
    fn ambiguous_table_identity_refuses_the_entire_plan() {
        for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
            let generator = generator_for_dialect(dialect);
            let operations = [
                SchemaOperation::DropTable("valuable".into()),
                SchemaOperation::UnsupportedTableIdentity {
                    name: "child / tenant.child".into(),
                },
            ];
            assert_eq!(
                generator.generate_all(&operations),
                vec![UNSUPPORTED_TABLE_IDENTITY]
            );
            assert_eq!(
                generator.generate_rollback(&operations),
                vec![IRREVERSIBLE_DOWN]
            );
        }
    }

    #[test]
    fn test_generate_rename_table_sqlite() {
        let sql = generate_rename_table("old_name", "new_name", Dialect::Sqlite);
        assert!(sql.contains("ALTER TABLE"));
        assert!(sql.contains("RENAME TO"));
    }

    #[test]
    fn test_generate_rename_table_mysql() {
        let sql = generate_rename_table("old_name", "new_name", Dialect::Mysql);
        assert!(sql.contains("RENAME TABLE"));
    }

    #[test]
    fn test_generate_add_column() {
        let col = make_column("age", "INTEGER", true);
        let sql = generate_add_column("heroes", &col, Dialect::Sqlite);
        assert!(sql.contains("ALTER TABLE"));
        assert!(sql.contains("ADD COLUMN"));
        assert!(sql.contains("\"age\""));
    }

    #[test]
    fn test_generate_rename_column() {
        let sql = generate_rename_column("heroes", "old_name", "new_name", Dialect::Postgres);
        assert!(sql.contains("ALTER TABLE"));
        assert!(sql.contains("RENAME COLUMN"));
    }

    #[test]
    fn test_generate_create_index() {
        let index = IndexInfo {
            sqlite_key_collations: Vec::new(),
            name: "idx_heroes_name".to_string(),
            native_terms: None,
            sqlite_terms: None,
            columns: vec!["name".to_string()],
            unique: false,
            index_type: None,
            primary: false,
        };
        let sql = generate_create_index("heroes", &index, Dialect::Sqlite);
        assert!(sql.contains("CREATE INDEX"));
        assert!(sql.contains("\"idx_heroes_name\""));
        assert!(sql.contains("ON \"heroes\""));
    }

    #[test]
    fn test_generate_create_unique_index() {
        let index = IndexInfo {
            sqlite_key_collations: Vec::new(),
            name: "idx_heroes_name_unique".to_string(),
            native_terms: None,
            sqlite_terms: None,
            columns: vec!["name".to_string()],
            unique: true,
            index_type: None,
            primary: false,
        };
        let sql = generate_create_index("heroes", &index, Dialect::Sqlite);
        assert!(sql.contains("CREATE UNIQUE INDEX"));
    }

    #[test]
    fn native_index_ddl_preserves_terms_and_qualified_table_names() {
        let terms = "(lower(name) COLLATE \"C\" DESC NULLS LAST, tenant) \
                     INCLUDE (payload) NULLS NOT DISTINCT WHERE active";
        let index = IndexInfo {
            name: "per_tenant\"active".into(),
            columns: vec!["tenant".into()],
            native_terms: Some(crate::NativeIndexTerms {
                dialect: Dialect::Postgres,
                sql: terms.into(),
            }),
            sqlite_terms: None,
            sqlite_key_collations: vec![],
            unique: true,
            index_type: Some("btree".into()),
            primary: false,
        };
        assert_eq!(
            generate_create_index("tenant.items", &index, Dialect::Postgres),
            format!(
                "CREATE UNIQUE INDEX \"per_tenant\"\"active\" ON \"tenant\".\"items\" USING btree{terms}\n"
            )
        );
    }

    #[test]
    fn mysql_index_ddl_preserves_native_options_and_uses_real_index_kinds() {
        let mut index = IndexInfo {
            name: "by`value".into(),
            columns: vec!["value".into()],
            native_terms: None,
            sqlite_terms: None,
            sqlite_key_collations: vec![],
            unique: false,
            primary: false,
            index_type: None,
        };
        assert_eq!(
            generate_create_index("tenant.items", &index, Dialect::Mysql),
            "CREATE INDEX `by``value` ON `tenant`.`items`(`value`) USING BTREE"
        );
        index.unique = true;
        index.native_terms = Some(crate::NativeIndexTerms {
            dialect: Dialect::Mysql,
            sql: "(`value`(8) DESC) COMMENT 'prefix' INVISIBLE".into(),
        });
        assert_eq!(
            generate_create_index("tenant.items", &index, Dialect::Mysql),
            "CREATE UNIQUE INDEX `by``value` ON `tenant`.`items`(`value`(8) DESC) COMMENT 'prefix' INVISIBLE\nUSING BTREE\n"
        );
        index.native_terms = None;
        index.index_type = Some("hash".into());
        assert_eq!(
            generate_create_index("tenant.items", &index, Dialect::Mysql),
            "CREATE UNIQUE INDEX `by``value` ON `tenant`.`items`(`value`) USING HASH"
        );
        index.unique = false;
        index.index_type = Some("FULLTEXT".into());
        index.native_terms = Some(crate::NativeIndexTerms {
            dialect: Dialect::Mysql,
            sql: "(`value`) WITH PARSER `ngram`".into(),
        });
        assert_eq!(
            generate_create_index("tenant.items", &index, Dialect::Mysql),
            "CREATE FULLTEXT INDEX `by``value` ON `tenant`.`items`(`value`) WITH PARSER `ngram`\n"
        );
        index.native_terms = None;
        index.index_type = Some("RTREE".into());
        assert_eq!(
            generate_create_index("tenant.items", &index, Dialect::Mysql),
            "CREATE SPATIAL INDEX `by``value` ON `tenant`.`items`(`value`)"
        );
    }

    #[test]
    fn mysql_index_replacements_are_atomic_across_nonadjacent_pairs() {
        let index = |name: &str, prefix: usize| IndexInfo {
            name: name.into(),
            columns: vec!["code".into()],
            native_terms: Some(crate::NativeIndexTerms {
                dialect: Dialect::Mysql,
                sql: format!("(`code`({prefix})) COMMENT 'native key'"),
            }),
            sqlite_terms: None,
            sqlite_key_collations: vec![],
            unique: true,
            primary: false,
            index_type: Some("BTREE".into()),
        };
        let drop = |name: &str| SchemaOperation::DropIndex {
            table: "tenant.items".into(),
            name: name.into(),
            index: Some(index(name, 4)),
        };
        let create = |name: &str| SchemaOperation::CreateIndex {
            table: "tenant.items".into(),
            index: index(name, 6),
        };
        let ops = [
            drop("first"),
            drop("second"),
            create("first"),
            create("second"),
        ];
        let ddl = generator_for_dialect(Dialect::Mysql);
        let up = ddl.generate_all(&ops);
        assert_eq!(up.len(), 2);
        for (sql, name) in up.iter().zip(["first", "second"]) {
            assert!(sql.starts_with(&format!(
                "ALTER TABLE `tenant`.`items` DROP INDEX `{name}`, ADD UNIQUE INDEX `{name}`"
            )));
            assert!(sql.contains("(`code`(6)) COMMENT 'native key'"));
            assert!(sql.contains("USING BTREE"));
        }
        let down = ddl.generate_rollback(&ops);
        assert_eq!(down.len(), 2);
        assert!(down[0].contains("DROP INDEX `second`, ADD UNIQUE INDEX `second`"));
        assert!(down.iter().all(|sql| sql.contains("(`code`(4))")));

        let barrier = SchemaOperation::AddColumn {
            table: "tenant.items".into(),
            column: make_column("extra", "INTEGER", true),
        };
        assert_eq!(
            ddl.generate_all(&[
                SchemaOperation::DropTable("keep_data".into()),
                drop("first"),
                barrier,
                create("first"),
            ]),
            [UNSUPPORTED_INDEX_DEFINITION]
        );
        assert_eq!(
            ddl.generate_all(&[
                SchemaOperation::DropTable("keep_data".into()),
                drop("first"),
                create("first"),
                drop("FIRST"),
                create("FiRsT"),
            ]),
            [UNSUPPORTED_INDEX_DEFINITION]
        );
        let mixed_case = ddl.generate_all(&[drop("first"), create("FiRsT")]);
        assert_eq!(mixed_case.len(), 1);
        assert!(mixed_case[0].contains("DROP INDEX `first`, ADD UNIQUE INDEX `FiRsT`"));
        let temporary = ddl.generate_all(&[create("first"), drop("FIRST")]);
        assert_eq!(temporary.len(), 2);
        assert!(temporary[0].starts_with("CREATE UNIQUE INDEX `first`"));
        assert!(temporary[1].starts_with("DROP INDEX `FIRST`"));

        let mut invalid = index("first", 6);
        invalid.native_terms.as_mut().unwrap().dialect = Dialect::Postgres;
        assert_eq!(
            ddl.generate_all(&[
                SchemaOperation::DropTable("keep_data".into()),
                drop("first"),
                SchemaOperation::CreateIndex {
                    table: "tenant.items".into(),
                    index: invalid
                },
            ]),
            [UNSUPPORTED_INDEX_DEFINITION]
        );
    }

    #[test]
    fn mysql_unrepresentable_index_kinds_refuse_before_other_ddl() {
        let ddl = generator_for_dialect(Dialect::Mysql);
        for (method, unique, primary) in [
            ("GIN", false, false),
            ("FULLTEXT", true, false),
            ("RTREE", true, false),
            ("BTREE", true, true),
        ] {
            let index = IndexInfo {
                name: "invalid".into(),
                columns: vec!["value".into()],
                native_terms: None,
                sqlite_terms: None,
                sqlite_key_collations: vec![],
                unique,
                primary,
                index_type: Some(method.into()),
            };
            assert_eq!(
                ddl.generate_all(&[
                    SchemaOperation::DropTable("keep_data".into()),
                    SchemaOperation::CreateIndex {
                        table: "items".into(),
                        index
                    },
                ]),
                [UNSUPPORTED_INDEX_DEFINITION],
                "{method}"
            );
        }
    }

    #[test]
    fn mismatched_native_index_definitions_refuse_complete_ddl_batches() {
        let index = IndexInfo {
            name: "advanced".into(),
            columns: vec!["name".into()],
            native_terms: Some(crate::NativeIndexTerms {
                dialect: Dialect::Postgres,
                sql: "(lower(name)) WHERE active".into(),
            }),
            sqlite_terms: None,
            sqlite_key_collations: vec![],
            unique: true,
            index_type: None,
            primary: false,
        };
        for dialect in [Dialect::Mysql, Dialect::Sqlite] {
            let ddl = generator_for_dialect(dialect);
            let create = SchemaOperation::CreateIndex {
                table: "items".into(),
                index: index.clone(),
            };
            assert_eq!(
                ddl.generate_all(&[SchemaOperation::DropTable("keep_me".into()), create]),
                [UNSUPPORTED_INDEX_DEFINITION]
            );
            let mut table = make_table("items", vec![make_column("name", "TEXT", false)], vec![]);
            table.indexes.push(index.clone());
            assert_eq!(
                ddl.generate(&SchemaOperation::CreateTable(table)),
                [UNSUPPORTED_INDEX_DEFINITION]
            );
        }
    }

    #[test]
    fn test_generate_drop_index_sqlite() {
        let sql = generate_drop_index("heroes", "idx_heroes_name", Dialect::Sqlite);
        assert_eq!(sql, "DROP INDEX IF EXISTS main.\"idx_heroes_name\"");
    }

    #[test]
    fn test_generate_drop_index_mysql() {
        let sql = generate_drop_index("heroes", "idx_heroes_name", Dialect::Mysql);
        assert!(sql.contains("DROP INDEX"));
        assert!(sql.contains("ON `heroes`"));
    }

    #[test]
    fn test_generator_for_dialect() {
        let sqlite = generator_for_dialect(Dialect::Sqlite);
        assert_eq!(sqlite.dialect(), "sqlite");

        let mysql = generator_for_dialect(Dialect::Mysql);
        assert_eq!(mysql.dialect(), "mysql");

        let postgres = generator_for_dialect(Dialect::Postgres);
        assert_eq!(postgres.dialect(), "postgres");
    }

    #[test]
    fn test_referential_action_formatting() {
        assert_eq!(
            format_referential_action(Some(&"CASCADE".to_string())),
            "CASCADE"
        );
        assert_eq!(
            format_referential_action(Some(&"cascade".to_string())),
            "CASCADE"
        );
        assert_eq!(
            format_referential_action(Some(&"SET NULL".to_string())),
            "SET NULL"
        );
        assert_eq!(format_referential_action(None), "NO ACTION");
    }
}
