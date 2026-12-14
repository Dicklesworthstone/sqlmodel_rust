//! Schema diff engine for comparing database schemas.
//!
//! This module provides utilities to compare a current database schema
//! against an expected schema and generate operations to bring them
//! into alignment.

use crate::introspect::{
    CheckConstraintInfo, ColumnInfo, DatabaseSchema, Dialect, ForeignKeyInfo, IndexInfo,
    ParsedSqlType, TableInfo, UniqueConstraintInfo,
};
use std::collections::{HashMap, HashSet};

pub(crate) fn fk_effective_name(table: &str, fk: &ForeignKeyInfo) -> String {
    fk.name
        .clone()
        .unwrap_or_else(|| format!("fk_{}_{}", table, fk.column))
}

fn unique_effective_name(table: &str, constraint: &UniqueConstraintInfo) -> String {
    constraint
        .name
        .clone()
        .unwrap_or_else(|| format!("uk_{}_{}", table, constraint.columns.join("_")))
}

// ============================================================================
// Schema Operations
// ============================================================================

/// A single schema modification operation.
#[derive(Debug, Clone)]
pub enum SchemaOperation {
    // Tables
    /// Namespace metadata is missing, duplicated or malformed; automatic
    /// migration must stop before exposing potentially destructive SQL.
    UnsupportedTableIdentity { name: String },
    /// The existing SQLite primary key cannot supply the model's generated ID.
    UnsupportedSqliteGeneratedKey { table: String, column: String },
    /// A SQLite column policy cannot be safely reconstructed from its snapshot.
    UnsupportedSqliteColumn { table: String, column: String },
    /// A PostgreSQL column policy cannot be safely reconstructed or reversed.
    UnsupportedPostgresColumn { table: String, column: String },
    /// A MySQL column definition cannot be changed without losing native
    /// semantics; portable snapshots omit the policy to preserve it instead.
    UnsupportedMysqlColumn { table: String, column: String },
    /// Create a new table.
    CreateTable(TableInfo),
    /// Drop an existing table.
    DropTable(String),
    /// Rename a table.
    RenameTable { from: String, to: String },

    // Columns
    /// Add a column to a table.
    AddColumn { table: String, column: ColumnInfo },
    /// Add a database-defaulted column to a populated SQLite table. SQLite
    /// cannot apply clock or expression defaults with ALTER TABLE ADD COLUMN.
    AddSqliteDefaultColumn {
        table_info: TableInfo,
        column: ColumnInfo,
    },
    /// Install new SQLite columns together when a STORED column or a forward
    /// reference needs the complete schema during backfill.
    AddSqliteColumns {
        table_info: TableInfo,
        columns: Vec<ColumnInfo>,
    },
    /// Remove the entire set installed by a generated-column rebuild.
    DropSqliteColumns {
        table_info: TableInfo,
        columns: Vec<String>,
    },
    /// Drop a column from a table.
    ///
    /// For SQLite, safely dropping a column on versions < 3.35 requires table
    /// recreation. When `table_info` is present, the SQLite DDL generator can
    /// emit a correct recreate-copy-drop sequence (preserving indexes we track).
    DropColumn {
        table: String,
        column: String,
        table_info: Option<TableInfo>,
    },
    /// Change a column's type.
    AlterColumnType {
        table: String,
        column: String,
        from_type: String,
        to_type: String,
        table_info: Option<TableInfo>,
    },
    /// Change a column's nullability.
    AlterColumnNullable {
        table: String,
        column: ColumnInfo,
        from_nullable: bool,
        to_nullable: bool,
        table_info: Option<TableInfo>,
    },
    /// Change a column's default value.
    AlterColumnDefault {
        table: String,
        column: String,
        from_default: Option<String>,
        to_default: Option<String>,
        table_info: Option<TableInfo>,
    },
    /// Change a SQLite column's declared comparison policy by rebuilding the
    /// table. Writable values are copied without casts; generated columns are
    /// recomputed. Index and constraint overrides retain their own collations;
    /// terms which inherit this column's policy follow the new declaration.
    AlterSqliteColumnCollation {
        column: String,
        from_collation: Option<String>,
        to_collation: Option<String>,
        table_info: TableInfo,
    },
    /// Replace an ordinary MySQL/MariaDB column's complete definition. Native
    /// character, automatic-update, visibility and comment changes are folded
    /// together with type, nullability and default edits in one MODIFY COLUMN.
    /// Generation and allocator transitions require an explicit migration.
    AlterMysqlColumn {
        from: Box<ColumnInfo>,
        to: Box<ColumnInfo>,
        table_info: TableInfo,
    },
    /// Change an ordinary PostgreSQL column's native definition, folding
    /// type/default/nullability edits into the same reversible operation.
    /// Existing identity options change without restarting the sequence.
    AlterPostgresColumn {
        from: Box<ColumnInfo>,
        to: Box<ColumnInfo>,
        table_info: TableInfo,
    },
    /// Change whether or how SQLite generates a column. An ordinary source
    /// holds independently writable values that cannot be recovered on rollback.
    AlterSqliteGeneratedColumn {
        from: Box<ColumnInfo>,
        to: Box<ColumnInfo>,
        table_info: TableInfo,
    },
    /// Rename a column.
    RenameColumn {
        table: String,
        from: String,
        to: String,
    },

    // Primary Keys
    /// Add a primary key constraint.
    AddPrimaryKey {
        table: String,
        columns: Vec<String>,
        table_info: Option<TableInfo>,
    },
    /// Drop a primary key constraint.
    DropPrimaryKey {
        table: String,
        table_info: Option<TableInfo>,
    },

    /// Change the order of an existing composite key without first removing it.
    ReorderPrimaryKey {
        table_info: TableInfo,
        columns: Vec<String>,
    },

    // Foreign Keys
    /// This change to a named composite key requires an explicit migration.
    UnsupportedCompositeForeignKey { table: String, name: String },
    /// Install one ordered, named foreign key. Replacing an existing key is
    /// one ALTER on server databases and one table rebuild on SQLite.
    SetCompositeForeignKey {
        replaces: Option<String>,
        members: Vec<ForeignKeyInfo>,
        table_info: TableInfo,
    },
    /// Add a foreign key constraint.
    AddForeignKey {
        table: String,
        fk: ForeignKeyInfo,
        table_info: Option<TableInfo>,
    },
    /// Drop a foreign key constraint.
    DropForeignKey {
        table: String,
        name: String,
        table_info: Option<TableInfo>,
    },

    // Unique Constraints
    /// A UNIQUE definition cannot be represented on the target database.
    UnsupportedUniqueDefinition { table: String },
    /// Add a unique constraint.
    AddUnique {
        table: String,
        constraint: UniqueConstraintInfo,
        table_info: Option<TableInfo>,
    },
    /// Drop a unique constraint.
    DropUnique {
        table: String,
        name: String,
        table_info: Option<TableInfo>,
    },

    /// Add, remove or replace complete CHECK constraints. Native databases
    /// execute all clauses in one ALTER TABLE. SQLite rebuilds the table.
    /// Added native constraints must have names so rollback can identify them.
    AlterCheckConstraints {
        table_info: TableInfo,
        remove: Vec<CheckConstraintInfo>,
        add: Vec<CheckConstraintInfo>,
    },

    // Indexes
    /// Create an index.
    CreateIndex { table: String, index: IndexInfo },
    /// Drop an index, retaining its complete definition when known so rollback
    /// can restore its expressions, predicate and native options.
    DropIndex {
        table: String,
        name: String,
        index: Option<IndexInfo>,
    },
}

fn mysql_identifier_matches(left: Option<&str>, right: Option<&str>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.eq_ignore_ascii_case(right),
        (None, None) => true,
        _ => false,
    }
}

fn mysql_policy_matches(left: &crate::MysqlColumnInfo, right: &crate::MysqlColumnInfo) -> bool {
    let update = |value: Option<&str>| {
        value.map(|value| {
            crate::introspect::mysql_current_timestamp(value).unwrap_or_else(|| value.to_owned())
        })
    };
    mysql_identifier_matches(
        left.character_set.as_deref(),
        right.character_set.as_deref(),
    ) && mysql_identifier_matches(left.collation.as_deref(), right.collation.as_deref())
        && update(left.on_update.as_deref()) == update(right.on_update.as_deref())
        && left.generated == right.generated
        && left.invisible == right.invisible
}

/// Read the expression and storage mode without interpreting quoted SQL or
/// confusing inner parentheses with the generated clause's closing delimiter.
fn mysql_generated_parts(clause: &str) -> Option<(&str, bool)> {
    let tokens: Vec<_> = crate::introspect::expression_tokens(clause, Dialect::Mysql).collect();
    let start = match tokens.as_slice() {
        [(_, generated), (_, always), (_, keyword), ..]
            if generated.eq_ignore_ascii_case("GENERATED")
                && always.eq_ignore_ascii_case("ALWAYS")
                && keyword.eq_ignore_ascii_case("AS") =>
        {
            3
        }
        [(_, keyword), ..] if keyword.eq_ignore_ascii_case("AS") => 1,
        _ => return None,
    };
    let &(open, "(") = tokens.get(start)? else {
        return None;
    };
    let mut depth = 1;
    for (index, &(offset, token)) in tokens.iter().enumerate().skip(start + 1) {
        match token {
            "(" => depth += 1,
            ")" => {
                depth -= 1;
                if depth == 0 {
                    let stored = match &tokens[index + 1..] {
                        [] => false,
                        [(_, storage)] if storage.eq_ignore_ascii_case("STORED") => true,
                        [(_, storage)] if storage.eq_ignore_ascii_case("VIRTUAL") => false,
                        _ => return None,
                    };
                    return Some((&clause[open + 1..offset], stored));
                }
            }
            _ => {}
        }
    }
    None
}

fn mysql_generated_matches(
    left: Option<&str>,
    right: Option<&str>,
    columns: &[ColumnInfo],
) -> bool {
    if left == right {
        return true;
    }
    let (Some((left, left_stored)), Some((right, right_stored))) = (
        left.and_then(mysql_generated_parts),
        right.and_then(mysql_generated_parts),
    ) else {
        return false;
    };
    left_stored == right_stored
        && check_expression_signature(left, columns, Dialect::Mysql)
            == check_expression_signature(right, columns, Dialect::Mysql)
}

fn postgres_generated_matches(
    left: Option<&crate::PostgresGeneratedColumn>,
    right: Option<&crate::PostgresGeneratedColumn>,
    columns: &[ColumnInfo],
) -> bool {
    if left == right {
        return true;
    }
    let (Some(left), Some(right)) = (left, right) else {
        return false;
    };
    left.stored == right.stored
        && check_expression_signature(&left.expression, columns, Dialect::Postgres)
            == check_expression_signature(&right.expression, columns, Dialect::Postgres)
}

/// A model declares generation without redeclaring the catalog's character or
/// visibility policies. Resolve that partial intent to a complete definition
/// before planning native changes, so any inverse retains the captured policy.
fn resolve_model_generation(
    current: &ColumnInfo,
    expected: &ColumnInfo,
    columns: &[ColumnInfo],
    dialect: Dialect,
) -> Option<ColumnInfo> {
    let mut resolved = expected.clone();
    match dialect {
        Dialect::Mysql => {
            let requested = expected
                .mysql
                .as_ref()
                .filter(|native| native.generation_only)?;
            let mut native = current.mysql.clone().unwrap_or_default();
            if !mysql_generated_matches(
                native.generated.as_deref(),
                requested.generated.as_deref(),
                columns,
            ) {
                native.generated.clone_from(&requested.generated);
            }
            native.generation_only = false;
            resolved.mysql = Some(native);
        }
        Dialect::Postgres => {
            let requested = expected
                .postgres
                .as_ref()
                .filter(|native| native.generation_only)?;
            let mut native = current.postgres.clone().unwrap_or_default();
            if !postgres_generated_matches(
                native.generated.as_ref(),
                requested.generated.as_ref(),
                columns,
            ) {
                native.generated.clone_from(&requested.generated);
            }
            native.generation_only = false;
            resolved.postgres = Some(native);
        }
        Dialect::Sqlite => return None,
    }
    if expected.comment.is_none() {
        resolved.comment.clone_from(&current.comment);
    }
    // A portable model cannot request clearing an allocator by omitting its
    // auto_increment marker. Preserve native identities and serial defaults
    // just as the previous native=None representation did.
    resolved.auto_increment |= current.auto_increment;
    if dialect == Dialect::Postgres
        && current.auto_increment
        && expected.default.is_none()
        && current
            .default
            .as_deref()
            .is_some_and(|value| value.starts_with("nextval("))
    {
        resolved.default.clone_from(&current.default);
    }
    Some(resolved)
}

fn mysql_column_conversion(from: &ColumnInfo, to: &ColumnInfo) -> bool {
    let empty = crate::MysqlColumnInfo::default();
    let before = from.mysql.as_ref().unwrap_or(&empty);
    let after = to.mysql.as_ref().unwrap_or(&empty);
    normalize_type(&from.sql_type, Dialect::Mysql) != normalize_type(&to.sql_type, Dialect::Mysql)
        || !mysql_identifier_matches(
            before.character_set.as_deref(),
            after.character_set.as_deref(),
        )
        || !mysql_identifier_matches(before.collation.as_deref(), after.collation.as_deref())
}

pub(crate) fn postgres_collation_matches(left: Option<&str>, right: Option<&str>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => match (
            crate::introspect::identifier_parts(left, Dialect::Postgres),
            crate::introspect::identifier_parts(right, Dialect::Postgres),
        ) {
            (Some(left), Some(right)) => left == right,
            _ => left == right,
        },
        (None, None) => true,
        _ => false,
    }
}

fn postgres_policy_matches(
    left: &crate::PostgresColumnInfo,
    right: &crate::PostgresColumnInfo,
) -> bool {
    postgres_collation_matches(left.collation.as_deref(), right.collation.as_deref())
        && left.generated == right.generated
        && left.identity == right.identity
}

pub(crate) fn postgres_column_conversion(from: &ColumnInfo, to: &ColumnInfo) -> bool {
    normalize_type(&from.sql_type, Dialect::Postgres)
        != normalize_type(&to.sql_type, Dialect::Postgres)
        || !postgres_collation_matches(
            from.postgres
                .as_ref()
                .and_then(|native| native.collation.as_deref()),
            to.postgres
                .as_ref()
                .and_then(|native| native.collation.as_deref()),
        )
}

impl SchemaOperation {
    /// Check if this operation potentially loses data.
    pub fn is_destructive(&self) -> bool {
        if let Self::AlterMysqlColumn { from, to, .. } = self {
            return mysql_column_conversion(from, to);
        }
        if let Self::AlterPostgresColumn { from, to, .. } = self {
            return postgres_column_conversion(from, to);
        }
        matches!(
            self,
            SchemaOperation::DropTable(_)
                | SchemaOperation::DropColumn { .. }
                | SchemaOperation::DropSqliteColumns { .. }
                | SchemaOperation::AlterColumnType { .. }
                | SchemaOperation::AlterSqliteColumnCollation { .. }
                | SchemaOperation::AlterSqliteGeneratedColumn { .. }
        )
    }

    /// The table snapshot this operation carries: the table as it is right
    /// before the operation runs (SQLite recreation needs it).
    pub(crate) fn table_info_before(&self) -> Option<&TableInfo> {
        match self {
            SchemaOperation::AddSqliteDefaultColumn { table_info, .. }
            | SchemaOperation::AddSqliteColumns { table_info, .. }
            | SchemaOperation::DropSqliteColumns { table_info, .. }
            | SchemaOperation::AlterMysqlColumn { table_info, .. }
            | SchemaOperation::AlterPostgresColumn { table_info, .. }
            | SchemaOperation::AlterSqliteColumnCollation { table_info, .. }
            | SchemaOperation::AlterSqliteGeneratedColumn { table_info, .. }
            | SchemaOperation::ReorderPrimaryKey { table_info, .. }
            | SchemaOperation::SetCompositeForeignKey { table_info, .. }
            | SchemaOperation::AlterCheckConstraints { table_info, .. } => Some(table_info),
            SchemaOperation::DropColumn { table_info, .. }
            | SchemaOperation::AlterColumnType { table_info, .. }
            | SchemaOperation::AlterColumnNullable { table_info, .. }
            | SchemaOperation::AlterColumnDefault { table_info, .. }
            | SchemaOperation::AddPrimaryKey { table_info, .. }
            | SchemaOperation::DropPrimaryKey { table_info, .. }
            | SchemaOperation::AddForeignKey { table_info, .. }
            | SchemaOperation::DropForeignKey { table_info, .. }
            | SchemaOperation::AddUnique { table_info, .. }
            | SchemaOperation::DropUnique { table_info, .. } => table_info.as_ref(),
            _ => None,
        }
    }

    /// The table as it is after this operation ran: the snapshot the inverse
    /// operation needs. Without it a SQLite rollback of any recreate-based
    /// change rendered as an unrunnable `SELECT __sqlmodel_error__(...)`
    /// (found by the e2e schema fixpoint scenario, 2026-09).
    pub(crate) fn table_info_after(&self) -> Option<TableInfo> {
        let mut after = self.table_info_before()?.clone();
        apply_op_to_table_info(&mut after, self);
        Some(after)
    }

    /// Get the inverse operation for rollback, if possible.
    ///
    /// Some operations are not reversible (e.g., dropping a table/column) because the
    /// original schema and data cannot be reconstructed from the operation alone.
    /// Inverses of recreate-based operations carry the table snapshot as it is
    /// after the forward operation, so SQLite can rebuild the table on rollback.
    /// Mixed qualified/unqualified renames require [`Self::inverse_with_dialect`]
    /// because a dot can be either a native namespace separator or a literal
    /// SQLite table-name character.
    pub fn inverse(&self) -> Option<Self> {
        match self {
            SchemaOperation::CreateTable(table) => {
                Some(SchemaOperation::DropTable(table.name.clone()))
            }
            SchemaOperation::DropTable(_)
            | SchemaOperation::UnsupportedSqliteGeneratedKey { .. }
            | SchemaOperation::UnsupportedSqliteColumn { .. }
            | SchemaOperation::UnsupportedPostgresColumn { .. }
            | SchemaOperation::UnsupportedMysqlColumn { .. }
            | SchemaOperation::UnsupportedUniqueDefinition { .. }
            | SchemaOperation::UnsupportedTableIdentity { .. }
            | SchemaOperation::UnsupportedCompositeForeignKey { .. } => None,
            SchemaOperation::RenameTable { from, to } => {
                let qualified = |name: &str| {
                    [Dialect::Postgres, Dialect::Mysql]
                        .into_iter()
                        .any(|dialect| {
                            crate::introspect::native_table_parts(name, dialect)
                                .is_some_and(|(namespace, _)| namespace.is_some())
                        })
                };
                (qualified(from) == qualified(to)).then(|| SchemaOperation::RenameTable {
                    from: to.clone(),
                    to: from.clone(),
                })
            }
            SchemaOperation::AddColumn { table, column } => Some(SchemaOperation::DropColumn {
                table: table.clone(),
                column: column.name.clone(),
                table_info: None,
            }),
            SchemaOperation::AddSqliteDefaultColumn { table_info, column } => {
                Some(SchemaOperation::DropColumn {
                    table: table_info.name.clone(),
                    column: column.name.clone(),
                    table_info: self.table_info_after(),
                })
            }
            SchemaOperation::AddSqliteColumns { columns, .. } => Some(Self::DropSqliteColumns {
                table_info: self.table_info_after()?,
                columns: columns.iter().map(|col| col.name.clone()).collect(),
            }),
            SchemaOperation::DropColumn { .. } | SchemaOperation::DropSqliteColumns { .. } => None,
            SchemaOperation::AlterColumnType {
                table,
                column,
                from_type,
                to_type,
                ..
            } => Some(SchemaOperation::AlterColumnType {
                table: table.clone(),
                column: column.clone(),
                from_type: to_type.clone(),
                to_type: from_type.clone(),
                table_info: self.table_info_after(),
            }),
            SchemaOperation::AlterColumnNullable {
                table,
                column,
                from_nullable,
                to_nullable,
                ..
            } => Some(SchemaOperation::AlterColumnNullable {
                table: table.clone(),
                column: {
                    let mut col = column.clone();
                    col.nullable = *from_nullable;
                    col
                },
                from_nullable: *to_nullable,
                to_nullable: *from_nullable,
                table_info: self.table_info_after(),
            }),
            SchemaOperation::AlterColumnDefault {
                table,
                column,
                from_default,
                to_default,
                ..
            } => Some(SchemaOperation::AlterColumnDefault {
                table: table.clone(),
                column: column.clone(),
                from_default: to_default.clone(),
                to_default: from_default.clone(),
                table_info: self.table_info_after(),
            }),
            SchemaOperation::AlterSqliteColumnCollation {
                column,
                from_collation,
                to_collation,
                ..
            } => Some(SchemaOperation::AlterSqliteColumnCollation {
                column: column.clone(),
                from_collation: to_collation.clone(),
                to_collation: from_collation.clone(),
                table_info: self.table_info_after()?,
            }),
            SchemaOperation::AlterMysqlColumn { from, to, .. } => {
                Some(SchemaOperation::AlterMysqlColumn {
                    from: to.clone(),
                    to: from.clone(),
                    table_info: self.table_info_after()?,
                })
            }
            SchemaOperation::AlterPostgresColumn { from, to, .. } => {
                Some(SchemaOperation::AlterPostgresColumn {
                    from: to.clone(),
                    to: from.clone(),
                    table_info: self.table_info_after()?,
                })
            }
            SchemaOperation::AlterSqliteGeneratedColumn { from, to, .. } => {
                // Recomputing an ordinary column overwrites its original values.
                from.sqlite_generated.as_ref()?;
                Some(SchemaOperation::AlterSqliteGeneratedColumn {
                    from: to.clone(),
                    to: from.clone(),
                    table_info: self.table_info_after()?,
                })
            }
            SchemaOperation::RenameColumn { table, from, to } => {
                Some(SchemaOperation::RenameColumn {
                    table: table.clone(),
                    from: to.clone(),
                    to: from.clone(),
                })
            }
            SchemaOperation::ReorderPrimaryKey { table_info, .. } => {
                Some(Self::ReorderPrimaryKey {
                    columns: table_info.primary_key.clone(),
                    table_info: self.table_info_after()?,
                })
            }
            SchemaOperation::AddPrimaryKey { table, .. } => Some(SchemaOperation::DropPrimaryKey {
                table: table.clone(),
                table_info: self.table_info_after(),
            }),
            // The dropped key's columns are in the pre-forward snapshot, so the
            // rollback can put it back (a recreation on SQLite, which needs the
            // post-forward snapshot). Until 2026-09 this was `None`: a migration
            // that changed a primary key could never be rolled back.
            SchemaOperation::DropPrimaryKey { table, table_info } => table_info
                .as_ref()
                .filter(|before| !before.primary_key.is_empty())
                .map(|before| SchemaOperation::AddPrimaryKey {
                    table: table.clone(),
                    columns: before.primary_key.clone(),
                    table_info: self.table_info_after(),
                }),
            SchemaOperation::AddForeignKey { table, fk, .. } => {
                Some(SchemaOperation::DropForeignKey {
                    table: table.clone(),
                    name: fk_effective_name(table, fk),
                    table_info: self.table_info_after(),
                })
            }
            SchemaOperation::DropForeignKey {
                table,
                name,
                table_info,
            } => {
                let mut matches = table_info
                    .as_ref()?
                    .foreign_keys
                    .iter()
                    .filter(|fk| fk_effective_name(table, fk) == *name);
                let fk = matches.next()?;
                if let Some(second) = matches.next() {
                    let members = [fk, second].into_iter().chain(matches).cloned().collect();
                    return Some(SchemaOperation::SetCompositeForeignKey {
                        replaces: None,
                        members,
                        table_info: self.table_info_after()?,
                    });
                }
                Some(SchemaOperation::AddForeignKey {
                    table: table.clone(),
                    fk: fk.clone(),
                    table_info: self.table_info_after(),
                })
            }
            SchemaOperation::SetCompositeForeignKey {
                replaces,
                members,
                table_info,
            } => {
                let name = members.first()?.name.clone()?;
                let after = self.table_info_after()?;
                match replaces {
                    None => Some(Self::DropForeignKey {
                        table: table_info.name.clone(),
                        name,
                        table_info: Some(after),
                    }),
                    Some(previous) => Some(Self::SetCompositeForeignKey {
                        replaces: Some(name),
                        members: named_composite_keys(&table_info.foreign_keys)
                            .get(previous.as_str())?
                            .iter()
                            .map(|fk| (**fk).clone())
                            .collect(),
                        table_info: after,
                    }),
                }
            }
            SchemaOperation::AddUnique {
                table, constraint, ..
            } => Some(SchemaOperation::DropUnique {
                table: table.clone(),
                name: unique_effective_name(table, constraint),
                table_info: self.table_info_after(),
            }),
            SchemaOperation::DropUnique {
                table,
                name,
                table_info,
            } => table_info
                .as_ref()?
                .unique_constraints
                .iter()
                .find(|constraint| unique_effective_name(table, constraint) == *name)
                .map(|constraint| SchemaOperation::AddUnique {
                    table: table.clone(),
                    constraint: constraint.clone(),
                    table_info: self.table_info_after(),
                }),
            SchemaOperation::AlterCheckConstraints {
                table_info,
                remove,
                add,
            } => {
                check_constraints_after(table_info, remove, add)?;
                Some(Self::AlterCheckConstraints {
                    table_info: self.table_info_after()?,
                    remove: add.clone(),
                    add: remove.clone(),
                })
            }
            SchemaOperation::CreateIndex { table, index } => Some(SchemaOperation::DropIndex {
                table: table.clone(),
                name: index.name.clone(),
                index: Some(index.clone()),
            }),
            SchemaOperation::DropIndex { table, name, index } => index
                .as_ref()
                .filter(|index| index.name == *name)
                .map(|index| SchemaOperation::CreateIndex {
                    table: table.clone(),
                    index: index.clone(),
                }),
        }
    }

    /// Resolve namespace-relative rename inverses under a known dialect.
    /// A move out of an implicit source namespace has no automatic inverse:
    /// its original namespace cannot be recovered from the operation alone.
    pub fn inverse_with_dialect(&self, dialect: Dialect) -> Option<Self> {
        if dialect != Dialect::Sqlite
            && matches!(
                self,
                Self::AddSqliteDefaultColumn { .. }
                    | Self::AddSqliteColumns { .. }
                    | Self::DropSqliteColumns { .. }
            )
        {
            return None;
        }
        if let Self::RenameTable { from, to } = self {
            if dialect == Dialect::Sqlite {
                return Some(Self::RenameTable {
                    from: to.clone(),
                    to: from.clone(),
                });
            }
            let (source_namespace, _) = crate::introspect::native_table_parts(from, dialect)?;
            let (target_namespace, _) = crate::introspect::native_table_parts(to, dialect)?;
            if source_namespace.is_none() && target_namespace.is_some() {
                return None;
            }
            return Some(Self::RenameTable {
                from: crate::introspect::resolve_table_reference(to, from, dialect),
                to: from.clone(),
            });
        }
        self.inverse()
    }

    /// Get the table this operation affects.
    pub fn table(&self) -> Option<&str> {
        match self {
            SchemaOperation::AddSqliteDefaultColumn { table_info, .. }
            | SchemaOperation::AddSqliteColumns { table_info, .. }
            | SchemaOperation::DropSqliteColumns { table_info, .. }
            | SchemaOperation::AlterMysqlColumn { table_info, .. }
            | SchemaOperation::AlterPostgresColumn { table_info, .. }
            | SchemaOperation::AlterSqliteColumnCollation { table_info, .. }
            | SchemaOperation::AlterSqliteGeneratedColumn { table_info, .. }
            | SchemaOperation::ReorderPrimaryKey { table_info, .. }
            | SchemaOperation::SetCompositeForeignKey { table_info, .. }
            | SchemaOperation::AlterCheckConstraints { table_info, .. } => Some(&table_info.name),
            SchemaOperation::CreateTable(t) => Some(&t.name),
            SchemaOperation::UnsupportedTableIdentity { name } => Some(name),
            SchemaOperation::UnsupportedSqliteGeneratedKey { table, .. } => Some(table),
            SchemaOperation::UnsupportedSqliteColumn { table, .. } => Some(table),
            SchemaOperation::UnsupportedPostgresColumn { table, .. } => Some(table),
            SchemaOperation::UnsupportedMysqlColumn { table, .. } => Some(table),
            SchemaOperation::DropTable(name) => Some(name),
            SchemaOperation::RenameTable { from, .. } => Some(from),
            SchemaOperation::UnsupportedUniqueDefinition { table }
            | SchemaOperation::UnsupportedCompositeForeignKey { table, .. }
            | SchemaOperation::AddColumn { table, .. }
            | SchemaOperation::DropColumn { table, .. }
            | SchemaOperation::AlterColumnType { table, .. }
            | SchemaOperation::AlterColumnNullable { table, .. }
            | SchemaOperation::AlterColumnDefault { table, .. }
            | SchemaOperation::RenameColumn { table, .. }
            | SchemaOperation::AddPrimaryKey { table, .. }
            | SchemaOperation::DropPrimaryKey { table, .. }
            | SchemaOperation::AddForeignKey { table, .. }
            | SchemaOperation::DropForeignKey { table, .. }
            | SchemaOperation::AddUnique { table, .. }
            | SchemaOperation::DropUnique { table, .. }
            | SchemaOperation::CreateIndex { table, .. }
            | SchemaOperation::DropIndex { table, .. } => Some(table),
        }
    }

    /// Get a priority value for ordering operations.
    fn priority(&self) -> u8 {
        // Order:
        // 1. Drop foreign keys (remove constraints before modifying)
        // 2. Drop indexes
        // 3. Drop unique constraints
        // 4. Drop primary keys
        // 5. Drop columns
        // 6. Alter columns
        // 7. Add columns
        // 8. Create tables (in FK order)
        // 9. Add primary keys
        // 10. Add unique constraints
        // 11. Add indexes
        // 12. Add foreign keys
        // 13. Drop tables (last, after FK removal)
        match self {
            SchemaOperation::UnsupportedUniqueDefinition { .. }
            | SchemaOperation::UnsupportedCompositeForeignKey { .. }
            | SchemaOperation::UnsupportedTableIdentity { .. }
            | SchemaOperation::UnsupportedSqliteGeneratedKey { .. } => 0,
            SchemaOperation::UnsupportedPostgresColumn { .. }
            | SchemaOperation::UnsupportedMysqlColumn { .. }
            | SchemaOperation::UnsupportedSqliteColumn { .. } => 0,
            SchemaOperation::AlterCheckConstraints { add, .. } if add.is_empty() => 1,
            SchemaOperation::AlterCheckConstraints { .. } => 14,
            SchemaOperation::DropForeignKey { .. } => 1,
            SchemaOperation::DropIndex { .. } => 2,
            SchemaOperation::DropUnique { .. } => 3,
            SchemaOperation::DropPrimaryKey { .. } => 4,
            SchemaOperation::DropColumn { .. } | SchemaOperation::DropSqliteColumns { .. } => 5,
            SchemaOperation::AlterColumnType { .. }
            | SchemaOperation::AlterSqliteColumnCollation { .. }
            | SchemaOperation::AlterMysqlColumn { .. }
            | SchemaOperation::AlterPostgresColumn { .. } => 6,
            SchemaOperation::AlterColumnNullable { .. } => 7,
            SchemaOperation::AlterColumnDefault { .. } => 8,
            SchemaOperation::AddColumn { column, .. } if column.sqlite_generated.is_some() => 13,
            SchemaOperation::AddColumn { .. } | SchemaOperation::AddSqliteDefaultColumn { .. } => 9,
            SchemaOperation::CreateTable(_) => 10,
            SchemaOperation::RenameTable { .. } => 11,
            SchemaOperation::RenameColumn { .. } => 12,
            // The new expression may reference an added or renamed column.
            SchemaOperation::AlterSqliteGeneratedColumn { .. }
            | SchemaOperation::AddSqliteColumns { .. }
            | SchemaOperation::AddPrimaryKey { .. }
            | SchemaOperation::ReorderPrimaryKey { .. } => 13,
            SchemaOperation::AddUnique { .. } => 14,
            SchemaOperation::CreateIndex { .. } => 15,
            SchemaOperation::AddForeignKey { .. }
            | SchemaOperation::SetCompositeForeignKey { .. } => 16,
            SchemaOperation::DropTable(_) => 17,
        }
    }
}

// ============================================================================
// Diff Result
// ============================================================================

/// Warning severity levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarningSeverity {
    /// Informational message.
    Info,
    /// Warning that should be reviewed.
    Warning,
    /// Potential data loss.
    DataLoss,
}

/// A warning about a schema operation.
#[derive(Debug, Clone)]
pub struct DiffWarning {
    /// Severity of the warning.
    pub severity: WarningSeverity,
    /// Warning message.
    pub message: String,
    /// Index into operations that caused this warning.
    pub operation_index: Option<usize>,
}

/// How to handle destructive schema operations (drops, type changes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DestructivePolicy {
    /// Skip destructive operations entirely.
    Skip,
    /// Include destructive operations, but require explicit confirmation.
    #[default]
    Warn,
    /// Include destructive operations without additional confirmation gating.
    Allow,
}

/// The result of comparing two schemas.
#[derive(Debug)]
pub struct SchemaDiff {
    /// Policy used when generating this diff.
    pub destructive_policy: DestructivePolicy,
    /// Operations to transform current schema to expected schema.
    pub operations: Vec<SchemaOperation>,
    /// Warnings about potential issues.
    pub warnings: Vec<DiffWarning>,
}

impl SchemaDiff {
    /// Create an empty diff with the provided destructive policy.
    pub fn new(destructive_policy: DestructivePolicy) -> Self {
        Self {
            destructive_policy,
            operations: Vec::new(),
            warnings: Vec::new(),
        }
    }

    /// Check if there are any changes.
    pub fn is_empty(&self) -> bool {
        self.operations.is_empty()
    }

    /// Count of all operations.
    pub fn len(&self) -> usize {
        self.operations.len()
    }

    /// Check if there are any destructive operations.
    pub fn has_destructive(&self) -> bool {
        self.operations.iter().any(|op| op.is_destructive())
    }

    /// Get only destructive operations.
    pub fn destructive_operations(&self) -> Vec<&SchemaOperation> {
        self.operations
            .iter()
            .filter(|op| op.is_destructive())
            .collect()
    }

    /// Whether this diff requires explicit confirmation before applying.
    pub fn requires_confirmation(&self) -> bool {
        self.destructive_policy == DestructivePolicy::Warn && self.has_destructive()
    }

    /// Reorder operations for safe execution.
    pub fn order_operations(&mut self) {
        self.operations.sort_by_key(|op| op.priority());
    }

    /// Refresh each operation's snapshot to the table immediately before it runs.
    ///
    /// The diff can contain multiple SQLite operations for the same table that each require
    /// recreation (DROP COLUMN / ALTER COLUMN / ADD/DROP PK/FK/UNIQUE). If each op carries the
    /// original `TableInfo`, later ops become stale once the first recreation is applied.
    ///
    /// MySQL full-column MODIFY and native rollback have the same requirement:
    /// a nullability change after a type/default change must retain those edits.
    /// This pass simulates the operations against an in-memory `TableInfo` per table.
    fn refresh_table_infos(&mut self, current: &DatabaseSchema) {
        let mut state: HashMap<String, TableInfo> = current
            .tables
            .iter()
            .map(|(name, t)| (name.clone(), t.clone()))
            .collect();

        for op in &mut self.operations {
            match op {
                SchemaOperation::CreateTable(t) => {
                    state.insert(t.name.clone(), t.clone());
                    continue;
                }
                SchemaOperation::DropTable(name) => {
                    state.remove(name);
                    continue;
                }
                SchemaOperation::RenameTable { from, to } => {
                    let alias = HashMap::from([(
                        crate::introspect::quote_table_reference(from, current.dialect),
                        to.clone(),
                    )]);
                    for table in state.values_mut() {
                        follow_table_renames(table, &alias, current.dialect);
                    }
                    if let Some(mut t) = state.remove(from) {
                        t.name.clone_from(to);
                        state.insert(to.clone(), t);
                    }
                    continue;
                }
                _ => {}
            }

            let Some(table) = op.table().map(str::to_string) else {
                continue;
            };

            let before = state.get(&table).cloned();

            match op {
                SchemaOperation::AddSqliteDefaultColumn { table_info, .. }
                | SchemaOperation::AddSqliteColumns { table_info, .. }
                | SchemaOperation::DropSqliteColumns { table_info, .. }
                | SchemaOperation::AlterMysqlColumn { table_info, .. }
                | SchemaOperation::AlterPostgresColumn { table_info, .. }
                | SchemaOperation::AlterSqliteColumnCollation { table_info, .. }
                | SchemaOperation::AlterSqliteGeneratedColumn { table_info, .. }
                | SchemaOperation::ReorderPrimaryKey { table_info, .. }
                | SchemaOperation::SetCompositeForeignKey { table_info, .. }
                | SchemaOperation::AlterCheckConstraints { table_info, .. } => {
                    if let Some(snapshot) = before {
                        *table_info = snapshot;
                    }
                }
                SchemaOperation::DropColumn { table_info, .. }
                | SchemaOperation::AlterColumnType { table_info, .. }
                | SchemaOperation::AlterColumnNullable { table_info, .. }
                | SchemaOperation::AlterColumnDefault { table_info, .. }
                | SchemaOperation::AddPrimaryKey { table_info, .. }
                | SchemaOperation::DropPrimaryKey { table_info, .. }
                | SchemaOperation::AddForeignKey { table_info, .. }
                | SchemaOperation::DropForeignKey { table_info, .. }
                | SchemaOperation::AddUnique { table_info, .. }
                | SchemaOperation::DropUnique { table_info, .. } => {
                    table_info.clone_from(&before);
                }
                _ => {}
            }

            if let Some(table_state) = state.get_mut(&table) {
                apply_op_to_table_info(table_state, op);
            }
        }
    }

    /// Add an operation.
    fn add_op(&mut self, op: SchemaOperation) -> usize {
        let index = self.operations.len();
        self.operations.push(op);
        index
    }

    /// Add a warning.
    fn warn(
        &mut self,
        severity: WarningSeverity,
        message: impl Into<String>,
        operation_index: Option<usize>,
    ) {
        self.warnings.push(DiffWarning {
            severity,
            message: message.into(),
            operation_index,
        });
    }

    fn add_destructive_op(
        &mut self,
        op: SchemaOperation,
        warn_severity: WarningSeverity,
        warn_message: impl Into<String>,
    ) {
        let warn_message = warn_message.into();
        match self.destructive_policy {
            DestructivePolicy::Skip => {
                self.warn(
                    WarningSeverity::Warning,
                    format!("Skipped destructive operation: {}", warn_message),
                    None,
                );
            }
            DestructivePolicy::Warn => {
                let op_index = self.add_op(op);
                self.warn(warn_severity, warn_message, Some(op_index));
            }
            DestructivePolicy::Allow => {
                self.add_op(op);
            }
        }
    }
}

impl Default for SchemaDiff {
    fn default() -> Self {
        Self::new(DestructivePolicy::Warn)
    }
}

// ============================================================================
// Diff Algorithm
// ============================================================================

/// Compare two schemas and generate operations to transform current to expected.
///
/// # Example
///
/// ```ignore
/// use sqlmodel_schema::{expected_schema, Dialect};
/// use sqlmodel_schema::diff::schema_diff;
///
/// let current = introspector.introspect_all(&cx, &conn).await?;
/// let expected = expected_schema::<(Hero, Team)>(Dialect::Sqlite);
///
/// let diff = schema_diff(&current, &expected);
/// for op in &diff.operations {
///     println!("  {:?}", op);
/// }
/// ```
pub fn schema_diff(current: &DatabaseSchema, expected: &DatabaseSchema) -> SchemaDiff {
    schema_diff_with_policy(current, expected, DestructivePolicy::Warn)
}

/// Order tables so that every table comes after the tables its foreign keys
/// reference (within the given set); ties and tables outside any dependency
/// chain are ordered by name, so the result is deterministic. A reference
/// cycle uses a deterministic name-order break. Native migrations install
/// the resulting forward references only after all target tables exist.
fn order_tables_by_foreign_keys(mut tables: Vec<&TableInfo>, dialect: Dialect) -> Vec<&TableInfo> {
    tables.sort_by(|a, b| a.name.cmp(&b.name));
    let mut ordered: Vec<&TableInfo> = Vec::with_capacity(tables.len());
    let mut placed: HashSet<&str> = HashSet::new();
    while ordered.len() < tables.len() {
        let next = tables.iter().find(|t| {
            !placed.contains(t.name.as_str())
                && t.foreign_keys.iter().all(|fk| {
                    let target = crate::introspect::quote_table_reference(
                        &crate::introspect::resolve_table_reference(
                            &fk.foreign_table,
                            &t.name,
                            dialect,
                        ),
                        dialect,
                    );
                    tables
                        .iter()
                        .find(|other| {
                            crate::introspect::quote_table_reference(&other.name, dialect) == target
                        })
                        .is_none_or(|other| {
                            other.name == t.name || placed.contains(other.name.as_str())
                        })
                })
        });
        // No table is free of unplaced references: a cycle. Take the first
        // remaining table by name rather than looping forever.
        let next = next
            .or_else(|| tables.iter().find(|t| !placed.contains(t.name.as_str())))
            .copied();
        let Some(table) = next else { break };
        placed.insert(table.name.as_str());
        ordered.push(table);
    }
    ordered
}

/// Foreign-key member indices whose target is created later in this order.
/// Defer a named composite constraint as one group, even if malformed metadata
/// gives its members different targets: DDL validation must see the whole rule.
/// Self references and references outside the created/dropped set stay inline.
fn forward_foreign_key_groups(
    table: &TableInfo,
    position: usize,
    positions: &HashMap<String, usize>,
    dialect: Dialect,
) -> Vec<Vec<usize>> {
    let forward: HashSet<usize> = table
        .foreign_keys
        .iter()
        .enumerate()
        .filter_map(|(index, fk)| {
            let target = crate::introspect::quote_table_reference(
                &crate::introspect::resolve_table_reference(
                    &fk.foreign_table,
                    &table.name,
                    dialect,
                ),
                dialect,
            );
            positions
                .get(&target)
                .is_some_and(|target| *target > position)
                .then_some(index)
        })
        .collect();
    let names: HashSet<&str> = forward
        .iter()
        .filter_map(|index| table.foreign_keys[*index].name.as_deref())
        .collect();
    let mut emitted = HashSet::new();
    let mut groups = Vec::new();
    for (index, fk) in table.foreign_keys.iter().enumerate() {
        if let Some(name) = fk.name.as_deref() {
            if names.contains(name) && emitted.insert(name) {
                groups.push(
                    table
                        .foreign_keys
                        .iter()
                        .enumerate()
                        .filter_map(|(member, fk)| {
                            (fk.name.as_deref() == Some(name)).then_some(member)
                        })
                        .collect(),
                );
            }
        } else if forward.contains(&index) {
            groups.push(vec![index]);
        }
    }
    groups
}

fn table_positions(tables: &[&TableInfo], dialect: Dialect) -> HashMap<String, usize> {
    tables
        .iter()
        .enumerate()
        .map(|(position, table)| {
            (
                crate::introspect::quote_table_reference(&table.name, dialect),
                position,
            )
        })
        .collect()
}

/// Compare two schemas and generate operations to transform current to expected.
/// The default migration history is outside the model schema. Use
/// [`crate::MigrationRunner::schema_diff`] for a custom tracking table.
pub fn schema_diff_with_policy(
    current: &DatabaseSchema,
    expected: &DatabaseSchema,
    destructive_policy: DestructivePolicy,
) -> SchemaDiff {
    SchemaDiffer::new(destructive_policy).diff(current, expected)
}

/// Schema diff engine.
#[derive(Debug, Clone, Copy)]
pub struct SchemaDiffer {
    destructive_policy: DestructivePolicy,
}

impl SchemaDiffer {
    pub const fn new(destructive_policy: DestructivePolicy) -> Self {
        Self { destructive_policy }
    }

    pub fn diff(&self, current: &DatabaseSchema, expected: &DatabaseSchema) -> SchemaDiff {
        self.diff_with_history(
            current,
            expected,
            None,
            crate::migrate::DEFAULT_HISTORY_TABLE,
        )
    }

    pub(crate) fn diff_with_history(
        &self,
        current: &DatabaseSchema,
        expected: &DatabaseSchema,
        history_namespace: Option<&str>,
        history_table: &str,
    ) -> SchemaDiff {
        let mut diff = SchemaDiff::new(self.destructive_policy);
        if expected.dialect == Dialect::Sqlite
            && !(current.sqlite_module_tables.is_empty()
                && expected.sqlite_module_tables.is_empty())
        {
            let module_names: HashSet<_> = current
                .sqlite_module_tables
                .keys()
                .chain(expected.sqlite_module_tables.keys())
                .map(|name| name.to_ascii_lowercase())
                .collect();
            if let Some(name) = current
                .tables
                .iter()
                .chain(&expected.tables)
                .flat_map(|(key, table)| [key, &table.name])
                .find(|name| module_names.contains(&name.to_ascii_lowercase()))
            {
                let index =
                    diff.add_op(SchemaOperation::UnsupportedTableIdentity { name: name.clone() });
                diff.warn(
                    WarningSeverity::Warning,
                    format!(
                        "Ordinary table '{name}' conflicts with a SQLite virtual or shadow table"
                    ),
                    Some(index),
                );
                return diff;
            }
        }
        let native = if expected.dialect == Dialect::Sqlite {
            None
        } else {
            let current_native =
                canonical_native_schema(current, current.default_namespace.as_deref());
            let expected_native = canonical_native_schema(
                expected,
                expected
                    .default_namespace
                    .as_deref()
                    .or(current.default_namespace.as_deref()),
            );
            match (current_native, expected_native) {
                (Ok(current), Ok(expected)) => {
                    if let Some(name) = ambiguous_native_identity(&current, &expected) {
                        diff.add_op(SchemaOperation::UnsupportedTableIdentity { name });
                        return diff;
                    }
                    Some((current, expected))
                }
                (Err(name), _) | (_, Err(name)) => {
                    diff.add_op(SchemaOperation::UnsupportedTableIdentity { name });
                    return diff;
                }
            }
        };
        let (current, expected) = native
            .as_ref()
            .map_or((current, expected), |(current, expected)| {
                (current, expected)
            });
        // Old and hand-built SQLite snapshots can contain several unnamed
        // scalar constraints on one column. Give the differ and its rebuild
        // simulation the same individually addressable constraint names.
        let mut snapshot = std::borrow::Cow::Borrowed(current);
        let mut target = std::borrow::Cow::Borrowed(expected);
        let matches_history = |table: &TableInfo| {
            if expected.dialect == Dialect::Sqlite {
                return table.name.eq_ignore_ascii_case(history_table);
            }
            let Some((owner, name)) =
                crate::introspect::native_table_parts(&table.name, expected.dialect)
            else {
                return false;
            };
            let matches_name = |left: &str, right: &str| {
                left == right
                    || (expected.dialect == Dialect::Mysql
                        && looks_like_migration_history(table)
                        && left.eq_ignore_ascii_case(right))
            };
            matches_name(&name, history_table)
                && match (
                    history_namespace.or(current.default_namespace.as_deref()),
                    owner.as_deref(),
                ) {
                    (Some(wanted), Some(owner)) => matches_name(owner, wanted),
                    (None, Some(_)) => looks_like_migration_history(table),
                    (Some(_), None) => looks_like_migration_history(table),
                    (None, None) => true,
                }
        };
        // Remove history before matching table renames as well as before
        // scheduling drops. Legacy or damaged tracking rows need to survive.
        let mut protected = Vec::new();
        for table in current
            .tables
            .values()
            .filter(|table| matches_history(table))
        {
            if expected.dialect == Dialect::Mysql
                && protected
                    .iter()
                    .any(|name: &&str| name.eq_ignore_ascii_case(&table.name))
            {
                diff.add_op(SchemaOperation::UnsupportedTableIdentity {
                    name: table.name.clone(),
                });
                return diff;
            }
            protected.push(table.name.as_str());
            snapshot.to_mut().tables.remove(&table.name);
        }
        for table in expected.tables.values().filter(|table| {
            matches_history(table)
                || protected.iter().any(|name| {
                    *name == table.name
                        || (expected.dialect == Dialect::Mysql
                            && name.eq_ignore_ascii_case(&table.name))
                })
        }) {
            if !looks_like_migration_history(table) {
                let index = diff.add_op(SchemaOperation::UnsupportedTableIdentity {
                    name: table.name.clone(),
                });
                diff.warn(
                    WarningSeverity::Warning,
                    format!("Table '{}' is reserved for migration history", table.name),
                    Some(index),
                );
                return diff;
            }
            target.to_mut().tables.remove(&table.name);
        }
        let expected = target.as_ref();
        if expected.dialect == Dialect::Sqlite {
            for (name, table) in &current.tables {
                if !snapshot.tables.contains_key(name) {
                    continue;
                }
                for (index, alias) in
                    crate::introspect::sqlite_scalar_fk_aliases(name, &table.foreign_keys)
                {
                    snapshot
                        .to_mut()
                        .tables
                        .get_mut(name)
                        .expect("existing table")
                        .foreign_keys[index]
                        .name = Some(alias);
                }
            }
        }
        let current = snapshot.as_ref();
        // Validate before rename or equality matching can hide an invalid
        // definition and let unrelated destructive operations proceed.
        if let Some(table) = current
            .tables
            .values()
            .chain(expected.tables.values())
            .find(|table| {
                !crate::ddl::postgres_fk_policies_supported(&table.foreign_keys, expected.dialect)
            })
        {
            let index = diff.add_op(SchemaOperation::UnsupportedCompositeForeignKey {
                table: table.name.clone(),
                name: table
                    .foreign_keys
                    .iter()
                    .find(|fk| fk.postgres.is_some())
                    .map(|fk| fk_effective_name(&table.name, fk))
                    .unwrap_or_default(),
            });
            diff.warn(
                WarningSeverity::Warning,
                format!(
                    "Table '{}' has an incomplete or unsupported PostgreSQL foreign-key policy",
                    table.name
                ),
                Some(index),
            );
            return diff;
        }
        if let Some(table) = current
            .tables
            .values()
            .chain(expected.tables.values())
            .find(|table| {
                table
                    .unique_constraints
                    .iter()
                    .any(|key| !key.supported_on(expected.dialect, Some(table)))
            })
        {
            let index = diff.add_op(SchemaOperation::UnsupportedUniqueDefinition {
                table: table.name.clone(),
            });
            diff.warn(
                WarningSeverity::Warning,
                format!(
                    "Table '{}' has an invalid or unsupported UNIQUE constraint definition",
                    table.name
                ),
                Some(index),
            );
            return diff;
        }
        // Detect table renames (identical structure, different name).
        let renames = detect_table_renames(current, expected, expected.dialect);
        // Incoming references already follow their targets during a native rename.
        let aliases: HashMap<_, _> = renames
            .iter()
            .map(|(from, to)| {
                (
                    crate::introspect::quote_table_reference(from, expected.dialect),
                    to.clone(),
                )
            })
            .collect();
        let mut renamed_from: HashSet<&str> = HashSet::new();
        let mut renamed_to: HashSet<&str> = HashSet::new();
        for (from, to) in &renames {
            renamed_from.insert(from.as_str());
            renamed_to.insert(to.as_str());
            diff.add_op(SchemaOperation::RenameTable {
                from: from.clone(),
                to: to.clone(),
            });
            // The existing rename heuristic accepts the same key members.
            // Apply any ordering change to the renamed table, preserving rows.
            let wanted = &expected.tables[to].primary_key;
            let before = &current.tables[from];
            if &before.primary_key != wanted {
                let mut renamed = before.clone();
                renamed.name.clone_from(to);
                diff_primary_key(&renamed, wanted, &mut diff);
            }
            // The rename signature deliberately ignores native attributes
            // omitted by portable models. An explicit target policy still
            // needs validation even when the table itself was renamed.
            let mut renamed = before.clone();
            renamed.name.clone_from(to);
            let first = diff.operations.len();
            for column in &renamed.columns {
                if let Some(target) = expected.tables[to].column(&column.name) {
                    // Native column edits run before RENAME TABLE. Their source and
                    // FK dependencies must therefore use the current identity.
                    let source = if expected.dialect != Dialect::Sqlite {
                        before
                    } else {
                        &renamed
                    };
                    diff_column_details(source, column, target, expected.dialect, &mut diff);
                }
            }
            if expected.dialect != Dialect::Sqlite {
                let changed = diff.operations[first..]
                    .iter()
                    .filter_map(|op| match op {
                        SchemaOperation::AlterMysqlColumn { from, .. }
                        | SchemaOperation::AlterPostgresColumn { from, .. } => {
                            Some(from.name.clone())
                        }
                        _ => None,
                    })
                    .collect();
                let checks_start = diff.operations.len();
                diff_check_constraints(
                    before,
                    &expected.tables[to],
                    expected.dialect,
                    &changed,
                    &mut diff,
                );
                if expected.dialect == Dialect::Postgres {
                    for operation in &mut diff.operations[checks_start..] {
                        if let SchemaOperation::AlterCheckConstraints {
                            table_info, add, ..
                        } = operation
                            && !add.is_empty()
                        {
                            table_info.name.clone_from(to);
                        }
                    }
                    // The portable rename signature cannot distinguish a
                    // requested MATCH or selective delete-action change.
                    // Drops run before RENAME, additions and replacements after.
                    if expected.tables[to]
                        .foreign_keys
                        .iter()
                        .any(|fk| fk.postgres.is_some())
                    {
                        let mut followed = before.clone();
                        follow_table_renames(&mut followed, &aliases, expected.dialect);
                        followed.name.clone_from(to);
                        let start = diff.operations.len();
                        diff_foreign_keys(
                            &followed,
                            &expected.tables[to].foreign_keys,
                            expected.dialect,
                            &mut diff,
                        );
                        for op in &mut diff.operations[start..] {
                            if let SchemaOperation::DropForeignKey { table, .. } = op {
                                table.clone_from(from);
                            }
                        }
                    }
                }
            }
            if expected.dialect == Dialect::Sqlite {
                // A native UNIQUE policy is not part of the portable rename
                // signature. Drop it before the rename, then install the
                // explicit target policy on the renamed table.
                let first = diff.operations.len();
                diff_unique_constraints(
                    before,
                    &expected.tables[to],
                    expected.dialect,
                    &mut diff,
                );
                for operation in &mut diff.operations[first..] {
                    if let SchemaOperation::AddUnique { table, .. } = operation {
                        table.clone_from(to);
                    }
                }
            }
        }

        // Find new tables (in expected but not current), created in
        // foreign-key dependency order: a table must exist before another
        // table references it (MySQL refuses otherwise; PostgreSQL too unless
        // the hash order happened to be right).
        let new_tables: Vec<&TableInfo> = expected
            .tables
            .iter()
            .filter(|(name, _)| {
                !renamed_to.contains(name.as_str()) && !current.tables.contains_key(*name)
            })
            .map(|(_, table)| table)
            .collect();
        let new_tables = order_tables_by_foreign_keys(new_tables, expected.dialect);
        let positions = if expected.dialect == Dialect::Sqlite {
            HashMap::new()
        } else {
            table_positions(&new_tables, expected.dialect)
        };
        for (position, table) in new_tables.iter().enumerate() {
            // SQLite accepts forward REFERENCES at CREATE time. Native
            // servers require the target to exist, so split only the forward
            // constraints out of CREATE without disabling FK enforcement.
            let deferred = if expected.dialect == Dialect::Sqlite {
                Vec::new()
            } else {
                forward_foreign_key_groups(table, position, &positions, expected.dialect)
            };
            if deferred.is_empty() {
                diff.add_op(SchemaOperation::CreateTable((*table).clone()));
                continue;
            }
            let deferred_members: HashSet<usize> = deferred.iter().flatten().copied().collect();
            let mut created = (*table).clone();
            created.foreign_keys = table
                .foreign_keys
                .iter()
                .enumerate()
                .filter(|(index, _)| !deferred_members.contains(index))
                .map(|(_, fk)| fk.clone())
                .collect();
            diff.add_op(SchemaOperation::CreateTable(created.clone()));
            for group in deferred {
                let members: Vec<_> = group
                    .into_iter()
                    .map(|index| table.foreign_keys[index].clone())
                    .collect();
                if let [fk] = members.as_slice() {
                    diff.add_op(SchemaOperation::AddForeignKey {
                        table: table.name.clone(),
                        fk: fk.clone(),
                        table_info: Some(created.clone()),
                    });
                } else {
                    diff.add_op(SchemaOperation::SetCompositeForeignKey {
                        replaces: None,
                        members,
                        table_info: created.clone(),
                    });
                }
            }
        }

        // Find dropped tables (in current but not expected), dropped in the
        // reverse order: dependents before the tables they reference.
        let dropped_tables: Vec<&TableInfo> = current
            .tables
            .iter()
            .filter(|(name, _)| {
                !renamed_from.contains(name.as_str()) && !expected.tables.contains_key(*name)
            })
            .map(|(_, table)| table)
            .collect();
        let dropped_tables = order_tables_by_foreign_keys(dropped_tables, current.dialect);
        // Break the same forward edges before reverse-order DROP. Removing a
        // table is skipped as a whole under Skip policy: never weaken its
        // constraints when the table itself will remain in the database.
        if current.dialect != Dialect::Sqlite && self.destructive_policy != DestructivePolicy::Skip
        {
            let positions = table_positions(&dropped_tables, current.dialect);
            for (position, table) in dropped_tables.iter().enumerate() {
                for group in
                    forward_foreign_key_groups(table, position, &positions, current.dialect)
                {
                    diff.add_op(SchemaOperation::DropForeignKey {
                        table: table.name.clone(),
                        name: fk_effective_name(&table.name, &table.foreign_keys[group[0]]),
                        table_info: Some((*table).clone()),
                    });
                }
            }
        }
        for table in dropped_tables.into_iter().rev() {
            diff.add_destructive_op(
                SchemaOperation::DropTable(table.name.clone()),
                WarningSeverity::DataLoss,
                format!("Dropping table '{}' will delete all data", table.name),
            );
        }

        // Compare existing tables
        for (name, expected_table) in &expected.tables {
            if let Some(current_table) = current.tables.get(name) {
                let mut followed = std::borrow::Cow::Borrowed(current_table);
                if !aliases.is_empty() && !current_table.foreign_keys.is_empty() {
                    follow_table_renames(followed.to_mut(), &aliases, expected.dialect);
                }
                diff_table(&followed, expected_table, expected.dialect, &mut diff);
            }
        }

        prepare_native_foreign_key_type_changes(current, &mut diff);

        // Order operations for safe execution
        diff.order_operations();

        diff.refresh_table_infos(current);

        diff
    }
}

/// A native column type or character-policy change can be blocked by a foreign key on either
/// side of the relationship. Remove each affected complete constraint before
/// altering any columns, then restore it after every target type is installed.
/// Existing constraint removals/replacements remain authoritative, so a rule
/// deliberately removed by the diff is never accidentally resurrected.
fn prepare_native_foreign_key_type_changes(current: &DatabaseSchema, diff: &mut SchemaDiff) {
    let dialect = current.dialect;
    if dialect == Dialect::Sqlite {
        return;
    }
    let mut changed = HashMap::<String, HashSet<String>>::new();
    for op in &diff.operations {
        let affected = match op {
            SchemaOperation::AlterColumnType { table, column, .. } => Some((table, column)),
            SchemaOperation::AlterMysqlColumn {
                from,
                to,
                table_info,
            } if mysql_column_conversion(from, to) => Some((&table_info.name, &from.name)),
            SchemaOperation::AlterPostgresColumn {
                from,
                to,
                table_info,
            } if postgres_column_conversion(from, to) => Some((&table_info.name, &from.name)),
            _ => None,
        };
        if let Some((table, column)) = affected {
            changed
                .entry(crate::introspect::quote_table_reference(table, dialect))
                .or_default()
                .insert(column.clone());
        }
    }
    // DestructivePolicy::Skip omits type changes. It must also leave the
    // constraints protecting those unchanged columns in place.
    if changed.is_empty() {
        return;
    }
    let mut renamed_tables = HashMap::new();
    let mut removed_tables = HashSet::new();
    let mut removed_keys = HashSet::new();
    for op in &diff.operations {
        match op {
            SchemaOperation::RenameTable { from, to } => {
                renamed_tables.insert(from.clone(), to.clone());
            }
            SchemaOperation::DropTable(table) => {
                removed_tables.insert(table.clone());
            }
            SchemaOperation::DropForeignKey { table, name, .. } => {
                removed_keys.insert((table.clone(), name.clone()));
            }
            _ => {}
        }
    }
    let mut tables: Vec<_> = current.tables.values().collect();
    tables.sort_by(|a, b| a.name.cmp(&b.name));
    let mut extra = Vec::new();
    for table in tables {
        let local = crate::introspect::quote_table_reference(&table.name, dialect);
        let composites = named_composite_keys(&table.foreign_keys);
        let mut groups: Vec<Vec<&ForeignKeyInfo>> = composites.values().cloned().collect();
        groups.extend(
            table
                .foreign_keys
                .iter()
                .filter(|fk| {
                    !fk.name
                        .as_deref()
                        .is_some_and(|name| composites.contains_key(name))
                })
                .map(|fk| vec![fk]),
        );
        for group in groups {
            let affected = group.iter().any(|fk| {
                let target = crate::introspect::quote_table_reference(
                    &crate::introspect::resolve_table_reference(
                        &fk.foreign_table,
                        &table.name,
                        dialect,
                    ),
                    dialect,
                );
                changed
                    .get(&local)
                    .is_some_and(|columns| columns.contains(&fk.column))
                    || changed
                        .get(&target)
                        .is_some_and(|columns| columns.contains(&fk.foreign_column))
            });
            let name = fk_effective_name(&table.name, group[0]);
            if !affected || !removed_keys.insert((table.name.clone(), name.clone())) {
                continue;
            }
            extra.push(SchemaOperation::DropForeignKey {
                table: table.name.clone(),
                name: name.clone(),
                table_info: Some(table.clone()),
            });

            // A composite replacement normally drops/adds in one late ALTER.
            // Its old rule now has to go before the intervening type changes;
            // leave its already-planned target members as the eventual ADD.
            let replacement = diff.operations.iter_mut().find_map(|op| match op {
                SchemaOperation::SetCompositeForeignKey {
                    replaces,
                    table_info,
                    ..
                } if (table_info.name == table.name
                    || renamed_tables.get(&table.name) == Some(&table_info.name))
                    && replaces.as_deref() == Some(&name) =>
                {
                    Some(replaces)
                }
                _ => None,
            });
            if let Some(replaces) = replacement {
                *replaces = None;
                continue;
            }
            if removed_tables.contains(&table.name) {
                continue;
            }

            let restored_name = renamed_tables.get(&table.name).unwrap_or(&table.name);
            let mut members: Vec<_> = group.into_iter().cloned().collect();
            for fk in &mut members {
                let target = crate::introspect::resolve_table_reference(
                    &fk.foreign_table,
                    &table.name,
                    dialect,
                );
                if let Some(renamed) = renamed_tables.get(&target) {
                    fk.foreign_table.clone_from(renamed);
                }
            }
            if let [fk] = members.as_slice() {
                extra.push(SchemaOperation::AddForeignKey {
                    table: restored_name.clone(),
                    fk: fk.clone(),
                    table_info: Some(table.clone()),
                });
            } else {
                let mut restored = table.clone();
                restored.name.clone_from(restored_name);
                extra.push(SchemaOperation::SetCompositeForeignKey {
                    replaces: None,
                    members,
                    table_info: restored,
                });
            }
        }
    }
    diff.operations.extend(extra);
}

// A multi-namespace snapshot has no implicit owner. Recognize ledgers by
// their key and fields without reserving unrelated same-named tables there.
fn looks_like_migration_history(table: &TableInfo) -> bool {
    table.primary_key == ["id"]
        && ["id", "description", "applied_at", "checksum"]
            .iter()
            .all(|name| table.column(name).is_some())
}

/// Canonicalize component spelling before table matching. Otherwise a quoted
/// alias plus a column change could become CREATE IF NOT EXISTS followed by
/// DROP of the very same physical table.
fn canonical_native_schema(
    schema: &DatabaseSchema,
    namespace: Option<&str>,
) -> Result<DatabaseSchema, String> {
    let canonical = |name: &str| {
        let (owner, table) = crate::introspect::native_table_parts(name, schema.dialect)?;
        let parts: Vec<_> = owner
            .or_else(|| namespace.map(str::to_owned))
            .into_iter()
            .chain(std::iter::once(table))
            .collect();
        Some(crate::introspect::encode_identifier_parts(
            &parts,
            schema.dialect,
        ))
    };
    let mut result = DatabaseSchema::new(schema.dialect);
    result.default_namespace = namespace.map(str::to_owned);
    for (key, table) in &schema.tables {
        let name = canonical(&table.name).ok_or_else(|| table.name.clone())?;
        if canonical(key).as_deref() != Some(name.as_str()) || result.tables.contains_key(&name) {
            return Err(name);
        }
        let mut table = table.clone();
        table.name = name.clone();
        for fk in &mut table.foreign_keys {
            fk.foreign_table = crate::introspect::resolve_table_reference(
                &fk.foreign_table,
                &table.name,
                schema.dialect,
            );
            let parts = crate::introspect::identifier_parts(&fk.foreign_table, schema.dialect)
                .filter(|parts| parts.len() <= 2)
                .ok_or_else(|| fk.foreign_table.clone())?;
            fk.foreign_table = crate::introspect::encode_identifier_parts(&parts, schema.dialect);
        }
        result.tables.insert(name, table);
    }
    Ok(result)
}

/// An unqualified snapshot with no recorded default namespace cannot prove
/// that a same-leaf qualified table is different. Refuse to create/drop either.
fn ambiguous_native_identity(
    current: &DatabaseSchema,
    expected: &DatabaseSchema,
) -> Option<String> {
    for left in current.tables.keys() {
        let (left_namespace, left_table) =
            crate::introspect::native_table_parts(left, current.dialect)?;
        for right in expected.tables.keys() {
            let (right_namespace, right_table) =
                crate::introspect::native_table_parts(right, expected.dialect)?;
            if left_table == right_table && left_namespace.is_some() != right_namespace.is_some() {
                return Some(format!("{left} / {right}"));
            }
        }
    }
    None
}

fn apply_op_to_table_info(table: &mut TableInfo, op: &SchemaOperation) {
    match op {
        SchemaOperation::AlterSqliteColumnCollation {
            column,
            to_collation,
            ..
        } => {
            if let Some(col) = table.columns.iter_mut().find(|col| col.name == *column) {
                col.sqlite_collation.clone_from(to_collation);
            }
        }
        SchemaOperation::AlterMysqlColumn { from, to, .. }
        | SchemaOperation::AlterPostgresColumn { from, to, .. } => {
            if let Some(column) = table
                .columns
                .iter_mut()
                .find(|column| column.name == from.name)
            {
                // Key membership is owned by separate constraint operations.
                let primary_key = column.primary_key;
                *column = to.as_ref().clone();
                column.primary_key = primary_key;
            }
        }
        SchemaOperation::AlterCheckConstraints { remove, add, .. } => {
            if let Some(checks) = check_constraints_after(table, remove, add) {
                table.check_constraints = checks;
            }
        }
        SchemaOperation::SetCompositeForeignKey {
            replaces, members, ..
        } => {
            if let Some(name) = replaces {
                table
                    .foreign_keys
                    .retain(|fk| fk.name.as_ref() != Some(name));
            }
            table.foreign_keys.extend_from_slice(members);
        }
        SchemaOperation::AlterSqliteGeneratedColumn { to, .. } => {
            if let Some(col) = table.columns.iter_mut().find(|c| c.name == to.name) {
                col.sqlite_generated.clone_from(&to.sqlite_generated);
                col.sql_type.clone_from(&to.sql_type);
                col.parsed_type.clone_from(&to.parsed_type);
                col.default.clone_from(&to.default);
                col.nullable = to.nullable;
            }
        }
        SchemaOperation::AddColumn { column, .. }
        | SchemaOperation::AddSqliteDefaultColumn { column, .. } => {
            table.columns.push(column.clone());
        }
        SchemaOperation::AddSqliteColumns { columns, .. } => {
            table.columns.extend_from_slice(columns);
        }
        SchemaOperation::DropSqliteColumns { columns, .. } => {
            table
                .columns
                .retain(|column| !columns.contains(&column.name));
        }
        SchemaOperation::DropColumn { column, .. } => {
            table.columns.retain(|c| c.name != *column);
            table.primary_key.retain(|c| c != column);
            table.foreign_keys.retain(|fk| fk.column != *column);
            table.unique_constraints.retain(|uc| {
                !uc.columns.iter().any(|c| c == column)
                    && !uc
                        .postgres
                        .as_ref()
                        .is_some_and(|options| options.included_columns.iter().any(|c| c == column))
            });
            table
                .indexes
                .retain(|idx| !idx.columns.iter().any(|c| c == column));
        }
        SchemaOperation::AlterColumnType {
            column, to_type, ..
        } => {
            if let Some(col) = table.columns.iter_mut().find(|c| c.name == *column) {
                col.sql_type.clone_from(to_type);
                col.parsed_type = ParsedSqlType::parse(to_type);
            }
        }
        SchemaOperation::AlterColumnNullable {
            column,
            to_nullable,
            ..
        } => {
            if let Some(col) = table.columns.iter_mut().find(|c| c.name == column.name) {
                col.nullable = *to_nullable;
            }
        }
        SchemaOperation::AlterColumnDefault {
            column, to_default, ..
        } => {
            if let Some(col) = table.columns.iter_mut().find(|c| c.name == *column) {
                col.default.clone_from(to_default);
            }
        }
        SchemaOperation::RenameColumn { from, to, .. } => {
            table.sqlite_conflict_policies.rename_column(from, to);
            if let Some(col) = table.columns.iter_mut().find(|c| c.name == *from) {
                col.name.clone_from(to);
            }
            for pk in &mut table.primary_key {
                if pk == from {
                    pk.clone_from(to);
                }
            }
            for fk in &mut table.foreign_keys {
                if fk.column == *from {
                    fk.column.clone_from(to);
                }
                if let Some(policy) = &mut fk.postgres {
                    for column in &mut policy.delete_columns {
                        if column == from {
                            column.clone_from(to);
                        }
                    }
                }
            }
            for uc in &mut table.unique_constraints {
                for c in &mut uc.columns {
                    if c == from {
                        c.clone_from(to);
                    }
                }
                if let Some(options) = &mut uc.postgres {
                    for column in &mut options.included_columns {
                        if column == from {
                            column.clone_from(to);
                        }
                    }
                }
            }
            for idx in &mut table.indexes {
                for c in &mut idx.columns {
                    if c == from {
                        c.clone_from(to);
                    }
                }
            }
        }
        SchemaOperation::ReorderPrimaryKey { columns, .. } => {
            table.primary_key.clone_from(columns);
        }
        SchemaOperation::AddPrimaryKey { columns, .. } => {
            table.primary_key.clone_from(columns);
            for col in &mut table.columns {
                col.primary_key = table.primary_key.iter().any(|c| c == &col.name);
            }
        }
        SchemaOperation::DropPrimaryKey { .. } => {
            table.primary_key.clear();
            for col in &mut table.columns {
                col.primary_key = false;
            }
        }
        SchemaOperation::AddForeignKey { fk, .. } => {
            let name = fk_effective_name(&table.name, fk);
            table
                .foreign_keys
                .retain(|existing| fk_effective_name(&table.name, existing) != name);
            table.foreign_keys.push(fk.clone());
        }
        SchemaOperation::DropForeignKey { name, .. } => {
            table
                .foreign_keys
                .retain(|fk| fk_effective_name(&table.name, fk) != *name);
        }
        SchemaOperation::AddUnique { constraint, .. } => {
            let name = unique_effective_name(&table.name, constraint);
            table
                .unique_constraints
                .retain(|existing| unique_effective_name(&table.name, existing) != name);
            table.unique_constraints.push(constraint.clone());
        }
        SchemaOperation::DropUnique { name, .. } => {
            table
                .unique_constraints
                .retain(|uc| unique_effective_name(&table.name, uc) != *name);
        }
        SchemaOperation::CreateIndex { index, .. } => {
            table.indexes.retain(|i| i.name != index.name);
            table.indexes.push(index.clone());
        }
        SchemaOperation::DropIndex { name, .. } => {
            table.indexes.retain(|i| i.name != *name);
        }
        SchemaOperation::CreateTable(_)
        | SchemaOperation::DropTable(_)
        | SchemaOperation::RenameTable { .. }
        | SchemaOperation::UnsupportedSqliteGeneratedKey { .. }
        | SchemaOperation::UnsupportedSqliteColumn { .. }
        | SchemaOperation::UnsupportedPostgresColumn { .. }
        | SchemaOperation::UnsupportedMysqlColumn { .. }
        | SchemaOperation::UnsupportedUniqueDefinition { .. }
        | SchemaOperation::UnsupportedTableIdentity { .. }
        | SchemaOperation::UnsupportedCompositeForeignKey { .. } => {}
    }
}

/// Compare two tables.
fn diff_table(current: &TableInfo, expected: &TableInfo, dialect: Dialect, diff: &mut SchemaDiff) {
    let table = &current.name;

    // SQLite's INTEGER affinity alone does not make a key a rowid alias.
    // Automatically merging a separate PK and rowid could change identities;
    // the snapshot also cannot reproduce every clause of a custom table.
    if dialect == Dialect::Sqlite
        && current.primary_key == expected.primary_key
        && expected.has_auto_pk()
        && let Some(key) = expected.sqlite_rowid_alias()
        && current.sqlite_rowid_alias() != Some(key)
    {
        let index = diff.add_op(SchemaOperation::UnsupportedSqliteGeneratedKey {
            table: table.clone(),
            column: key.to_owned(),
        });
        diff.warn(
            WarningSeverity::Warning,
            format!("SQLite key '{table}.{key}' cannot generate the model's IDs; an explicit migration must reconcile its stored primary keys and rowids"),
            Some(index),
        );
        return;
    }

    // Checks can refer to renamed/dropped columns, and MySQL requires them
    // removed before altering a referenced column.
    let columns_start = diff.operations.len();
    diff_columns(current, expected, dialect, diff);
    let changed_columns: HashSet<String> = diff.operations[columns_start..]
        .iter()
        .filter_map(|op| match op {
            SchemaOperation::DropColumn { column, .. }
            | SchemaOperation::AlterColumnType { column, .. }
            | SchemaOperation::AlterSqliteColumnCollation { column, .. }
            | SchemaOperation::AlterColumnDefault { column, .. } => Some(column.clone()),
            SchemaOperation::AlterColumnNullable { column, .. } => Some(column.name.clone()),
            SchemaOperation::RenameColumn { from, .. } => Some(from.clone()),
            SchemaOperation::AlterSqliteGeneratedColumn { from, .. }
            | SchemaOperation::AlterMysqlColumn { from, .. }
            | SchemaOperation::AlterPostgresColumn { from, .. } => Some(from.name.clone()),
            _ => None,
        })
        .collect();
    diff_check_constraints(current, expected, dialect, &changed_columns, diff);

    // Diff primary key
    diff_primary_key(current, &expected.primary_key, diff);

    // Diff foreign keys
    diff_foreign_keys(current, &expected.foreign_keys, dialect, diff);

    // Diff unique constraints
    diff_unique_constraints(current, expected, dialect, diff);

    // Diff indexes
    diff_indexes(
        table,
        &current.indexes,
        &expected.indexes,
        &current.foreign_keys,
        dialect,
        diff,
    );
}

/// Apply an explicitly identified constraint change without losing duplicate
/// anonymous checks. A stale or incomplete source snapshot is rejected.
pub(crate) fn check_constraints_after(
    table: &TableInfo,
    remove: &[CheckConstraintInfo],
    add: &[CheckConstraintInfo],
) -> Option<Vec<CheckConstraintInfo>> {
    let mut checks = table.check_constraints.clone();
    for constraint in remove {
        let position = checks.iter().position(|current| current == constraint)?;
        checks.remove(position);
    }
    if add.iter().any(|check| check.expression.trim().is_empty()) {
        return None;
    }
    checks.extend_from_slice(add);
    Some(checks)
}

/// Normalize cosmetic catalog spelling only. Quoted values and operator
/// grouping remain significant. Dialect-specific escape/comment syntax is
/// compared verbatim instead of guessing how the server interpreted it.
fn check_expression_signature(
    expression: &str,
    columns: &[ColumnInfo],
    dialect: Dialect,
) -> Vec<String> {
    let expression = crate::ddl::model_check_expression(expression);
    if expression.contains(['\\', '$'])
        || expression.contains("/*")
        || expression.contains("--")
        || (dialect == Dialect::Mysql && expression.contains('#'))
    {
        return vec![format!("raw:{expression}")];
    }
    let lexical: Vec<_> = crate::introspect::expression_tokens(expression, dialect).collect();
    let operator = |token: &str| token.len() == 1 && "+-*/<>=~!@#%^&|?:".contains(token);
    if lexical.windows(2).any(|pair| {
        operator(pair[0].1) && operator(pair[1].1) && pair[0].0 + pair[0].1.len() != pair[1].0
    }) {
        // User-defined PostgreSQL operators retain their token boundaries:
        // `qty ++ 1` need not mean the same thing as `qty + +1`.
        return vec![format!("raw:{expression}")];
    }
    let mut tokens: Vec<String> = lexical
        .into_iter()
        .map(|(_, token)| {
            let quoted = token.starts_with(['"', '`', '[']);
            let column_quote = match dialect {
                Dialect::Sqlite => quoted,
                Dialect::Postgres => token.starts_with('"'),
                Dialect::Mysql => token.starts_with('`'),
            };
            let name = if column_quote {
                crate::introspect::sqlite_constraint_name(token)
            } else {
                token.to_owned()
            };
            let identifier = token
                .chars()
                .next()
                .is_some_and(|ch| ch.is_alphabetic() || ch == '_')
                && !matches!(
                    token.to_ascii_lowercase().as_str(),
                    "true"
                        | "false"
                        | "null"
                        | "current_date"
                        | "current_time"
                        | "current_timestamp"
                        | "current_user"
                        | "current_role"
                        | "session_user"
                        | "user"
                        | "localtime"
                        | "localtimestamp"
                        | "current_schema"
                        | "current_catalog"
                        | "utc_date"
                        | "utc_time"
                        | "utc_timestamp"
                        | "and"
                        | "or"
                        | "not"
                        | "between"
                        | "case"
                        | "select"
                        | "xor"
                );
            // SQLite resolves TRUE/FALSE to a column when that column exists;
            // native databases treat their unquoted forms as boolean values.
            let identifier = identifier
                || (dialect == Dialect::Sqlite
                    && (token.eq_ignore_ascii_case("true") || token.eq_ignore_ascii_case("false")));
            let name = if dialect == Dialect::Postgres && !quoted {
                name.to_ascii_lowercase()
            } else {
                name
            };
            let column = columns.iter().find(|column| {
                if dialect == Dialect::Postgres {
                    column.name == name
                } else {
                    column.name.eq_ignore_ascii_case(&name)
                }
            });
            if (identifier || column_quote)
                && let Some(column) = column
            {
                return format!("column:{}", column.name);
            }
            if token.starts_with(['\'', '"', '`', '[']) {
                token.to_owned()
            } else {
                token.to_ascii_lowercase()
            }
        })
        .collect();
    while tokens.first().is_some_and(|token| token == "(")
        && tokens.last().is_some_and(|token| token == ")")
    {
        let mut depth = 0_i64;
        let wraps_all = tokens.iter().enumerate().all(|(index, token)| {
            match token.as_str() {
                "(" => depth += 1,
                ")" => depth -= 1,
                _ => {}
            }
            depth > 0 || (depth == 0 && index + 1 == tokens.len())
        });
        if !wraps_all {
            break;
        }
        tokens.remove(0);
        tokens.pop();
    }
    if tokens
        .iter()
        .any(|token| matches!(token.as_str(), "between" | "case" | "select" | "xor"))
    {
        return tokens;
    }
    check_boolean_signature(&tokens, columns, dialect, 0)
}

/// Normalize only AND/OR precedence and redundant whole-operand grouping.
/// Arithmetic, custom operators and non-text casts stay opaque operands.
fn check_boolean_signature(
    mut tokens: &[String],
    columns: &[ColumnInfo],
    dialect: Dialect,
    nesting: usize,
) -> Vec<String> {
    while tokens.first().is_some_and(|token| token == "(")
        && tokens.last().is_some_and(|token| token == ")")
    {
        let mut depth = 0_i64;
        let wraps_all = tokens.iter().enumerate().all(|(index, token)| {
            match token.as_str() {
                "(" => depth += 1,
                ")" => depth -= 1,
                _ => {}
            }
            depth > 0 || (depth == 0 && index + 1 == tokens.len())
        });
        if !wraps_all || tokens.len() < 2 {
            break;
        }
        tokens = &tokens[1..tokens.len() - 1];
    }
    // Bound recursion for unusually large user-provided expressions. Beyond
    // this limit an exact operand comparison is conservative.
    if nesting < 64 {
        for operator in ["or", "and"] {
            let mut depth = 0_i64;
            let mut boundaries = Vec::new();
            for (index, token) in tokens.iter().enumerate() {
                match token.as_str() {
                    "(" | "[" => depth += 1,
                    ")" | "]" => depth -= 1,
                    token if depth == 0 && token == operator => boundaries.push(index),
                    _ => {}
                }
            }
            if boundaries.is_empty()
                || boundaries[0] == 0
                || boundaries.last() == Some(&(tokens.len() - 1))
            {
                continue;
            }
            let marker = format!("boolean:{operator}");
            let mut key = vec![marker.clone()];
            let mut start = 0;
            for end in boundaries.into_iter().chain(std::iter::once(tokens.len())) {
                let child =
                    check_boolean_signature(&tokens[start..end], columns, dialect, nesting + 1);
                if child.first() == Some(&marker) {
                    key.extend(child.into_iter().skip(1));
                } else {
                    key.push("begin".into());
                    key.extend(child);
                    key.push("end".into());
                }
                start = end + 1;
            }
            return key;
        }
    }
    let operand = if dialect == Dialect::Postgres {
        normalize_postgres_check(tokens, columns, 0).unwrap_or_else(|| tokens.to_vec())
    } else {
        tokens.to_vec()
    };
    std::iter::once("operand".to_owned())
        .chain(operand)
        .collect()
}

/// Recognize a deliberately small boolean grammar before discarding catalog
/// parentheses. Unsupported expressions retain their complete token signature;
/// in particular, BETWEEN/CASE, function calls and arbitrary casts are not
/// guessed at. OR, AND and NOT retain PostgreSQL's precedence and operand order.
fn normalize_postgres_check(
    tokens: &[String],
    columns: &[ColumnInfo],
    depth: usize,
) -> Option<Vec<String>> {
    if depth >= 64 {
        return None;
    }
    let tokens = check_without_parentheses(tokens);
    let top_level = check_top_level_tokens(tokens)?;
    for operator in ["or", "and"] {
        let separators: Vec<_> = top_level
            .iter()
            .copied()
            .filter(|&index| tokens[index] == operator)
            .collect();
        if !separators.is_empty() {
            let mut normalized = vec!["(".to_owned()];
            let mut start = 0;
            for end in separators.into_iter().chain(std::iter::once(tokens.len())) {
                if start > 0 {
                    normalized.push(operator.to_owned());
                }
                let operand = normalize_postgres_check(&tokens[start..end], columns, depth + 1)?;
                let nested = check_without_parentheses(&operand);
                let same_operator = check_top_level_tokens(nested)?
                    .into_iter()
                    .any(|index| nested[index] == operator);
                // PostgreSQL flattens associative BoolExpr nodes. Preserve
                // operand order and every mixed-operator/NOT boundary.
                if same_operator {
                    normalized.extend_from_slice(nested);
                } else {
                    normalized.extend(operand);
                }
                start = end + 1;
            }
            normalized.push(")".to_owned());
            return Some(normalized);
        }
    }
    if tokens.first().is_some_and(|token| token == "not") {
        let mut normalized = vec!["not".to_owned(), "(".to_owned()];
        normalized.extend(normalize_postgres_check(&tokens[1..], columns, depth + 1)?);
        normalized.push(")".to_owned());
        return Some(normalized);
    }
    normalize_postgres_check_predicate(tokens, &top_level, columns)
}

fn check_without_parentheses(mut tokens: &[String]) -> &[String] {
    while tokens.first().is_some_and(|token| token == "(")
        && tokens.last().is_some_and(|token| token == ")")
    {
        let mut depth = 0_isize;
        let wraps_all = tokens.iter().enumerate().all(|(index, token)| {
            match token.as_str() {
                "(" => depth += 1,
                ")" => depth -= 1,
                _ => {}
            }
            depth > 0 || (depth == 0 && index + 1 == tokens.len())
        });
        if !wraps_all {
            break;
        }
        tokens = &tokens[1..tokens.len() - 1];
    }
    tokens
}

/// Parentheses and array constructors hide their internal operators/commas.
/// Reject mismatched delimiters rather than partially normalizing a clause.
fn check_top_level_tokens(tokens: &[String]) -> Option<Vec<usize>> {
    let mut delimiters = Vec::new();
    let mut positions = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        match token.as_str() {
            "(" => delimiters.push(")"),
            "[" => delimiters.push("]"),
            ")" | "]" => {
                if delimiters.pop() != Some(token.as_str()) {
                    return None;
                }
            }
            _ if delimiters.is_empty() => positions.push(index),
            _ => {}
        }
    }
    delimiters.is_empty().then_some(positions)
}

/// Only unbounded string casts are redundant in a comparison already known to
/// use TEXT/VARCHAR. Length-limited VARCHAR truncates; CHAR trims trailing spaces.
fn check_without_text_casts(mut tokens: &[String], array: bool) -> &[String] {
    loop {
        tokens = check_without_parentheses(tokens);
        let suffixes: &[&[&str]] = if array {
            &[
                &[":", ":", "text", "[", "]"],
                &[":", ":", "varchar", "[", "]"],
                &[":", ":", "character", "varying", "[", "]"],
            ]
        } else {
            &[
                &[":", ":", "text"],
                &[":", ":", "varchar"],
                &[":", ":", "character", "varying"],
            ]
        };
        let Some(suffix) = suffixes.iter().find(|suffix| {
            tokens.len() >= suffix.len()
                && tokens[tokens.len() - suffix.len()..]
                    .iter()
                    .map(String::as_str)
                    .eq(suffix.iter().copied())
        }) else {
            return tokens;
        };
        tokens = &tokens[..tokens.len() - suffix.len()];
    }
}

fn postgres_check_text_column<'a>(tokens: &'a [String], columns: &[ColumnInfo]) -> Option<&'a str> {
    let [token] = check_without_text_casts(tokens, false) else {
        return None;
    };
    let column = token.strip_prefix("column:")?;
    columns
        .iter()
        .any(|field| {
            field.name == column
                && !field.parsed_type.array
                && matches!(
                    field.parsed_type.base_type.as_str(),
                    "TEXT" | "VARCHAR" | "CHARACTER VARYING"
                )
        })
        .then_some(token.as_str())
}

fn postgres_check_scalar(tokens: &[String], columns: &[ColumnInfo], text: bool) -> Option<String> {
    let tokens = if text {
        check_without_text_casts(tokens, false)
    } else {
        check_without_parentheses(tokens)
    };
    match tokens {
        [token] if token.starts_with('\'') && token.ends_with('\'') => Some(token.clone()),
        [token] if token == "null" => Some(token.clone()),
        [token] if token.starts_with("column:") => {
            (!text || postgres_check_text_column(tokens, columns).is_some()).then(|| token.clone())
        }
        [token]
            if !text
                && (token == "true"
                    || token == "false"
                    || (!token.is_empty() && token.bytes().all(|byte| byte.is_ascii_digit()))) =>
        {
            Some(token.clone())
        }
        [sign, number]
            if !text
                && matches!(sign.as_str(), "+" | "-")
                && !number.is_empty()
                && number.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            Some(format!("{sign}{number}"))
        }
        _ => None,
    }
}

fn postgres_check_text_values(tokens: &[String], columns: &[ColumnInfo]) -> Option<Vec<String>> {
    let separators = check_top_level_tokens(tokens)?;
    let mut values = Vec::new();
    let mut start = 0;
    for end in separators
        .into_iter()
        .filter(|&index| tokens[index] == ",")
        .chain(std::iter::once(tokens.len()))
    {
        let value = postgres_check_scalar(&tokens[start..end], columns, true)?;
        if value != "null" && !value.starts_with('\'') {
            return None;
        }
        values.push(value);
        start = end + 1;
    }
    Some(values)
}

fn postgres_check_membership(column: &str, values: Vec<String>, negated: bool) -> Vec<String> {
    if values.len() == 1 {
        return vec![
            column.to_owned(),
            if negated { "<>" } else { "=" }.to_owned(),
            values[0].clone(),
        ];
    }
    let mut normalized = vec![
        column.to_owned(),
        if negated { "not in" } else { "in" }.to_owned(),
        "(".to_owned(),
    ];
    for value in values {
        if normalized.len() > 3 {
            normalized.push(",".to_owned());
        }
        normalized.push(value);
    }
    normalized.push(")".to_owned());
    normalized
}

fn normalize_postgres_check_predicate(
    tokens: &[String],
    top_level: &[usize],
    columns: &[ColumnInfo],
) -> Option<Vec<String>> {
    if let [token] = tokens
        && (matches!(token.as_str(), "true" | "false")
            || columns.iter().any(|column| {
                token == &format!("column:{}", column.name)
                    && !column.parsed_type.array
                    && matches!(column.parsed_type.base_type.as_str(), "BOOL" | "BOOLEAN")
            }))
    {
        return Some(tokens.to_vec());
    }
    let operator = top_level
        .iter()
        .copied()
        .find(|&index| matches!(tokens[index].as_str(), "=" | "<" | ">" | "!" | "in" | "is"))?;
    if tokens[operator] == "in" {
        let negated = operator > 0 && tokens[operator - 1] == "not";
        let column =
            postgres_check_text_column(&tokens[..operator - usize::from(negated)], columns)?;
        let list = &tokens[operator + 1..];
        if list.first()?.as_str() != "(" || list.last()?.as_str() != ")" {
            return None;
        }
        return Some(postgres_check_membership(
            column,
            postgres_check_text_values(&list[1..list.len() - 1], columns)?,
            negated,
        ));
    }
    let left = &tokens[..operator];
    if tokens[operator] == "is" {
        let right = &tokens[operator + 1..];
        if right != ["null"] && right != ["not", "null"] {
            return None;
        }
        let mut normalized = vec![
            postgres_check_scalar(
                left,
                columns,
                postgres_check_text_column(left, columns).is_some(),
            )?,
            "is".to_owned(),
        ];
        normalized.extend_from_slice(right);
        return Some(normalized);
    }
    let mut end = operator + 1;
    if tokens
        .get(end)
        .is_some_and(|token| matches!(token.as_str(), "=" | ">"))
    {
        end += 1;
    }
    let operator = tokens[operator..end].concat();
    if !matches!(
        operator.as_str(),
        "=" | "<>" | "!=" | "<" | ">" | "<=" | ">="
    ) {
        return None;
    }
    let operator = if operator == "!=" { "<>" } else { &operator };
    let right = check_without_parentheses(&tokens[end..]);
    if let Some(column) = postgres_check_text_column(left, columns)
        && ((operator == "=" && right.first().is_some_and(|token| token == "any"))
            || (operator == "<>" && right.first().is_some_and(|token| token == "all")))
    {
        if right.get(1)?.as_str() != "(" || right.last()?.as_str() != ")" {
            return None;
        }
        let array = check_without_text_casts(&right[2..right.len() - 1], true);
        if array.get(..2)? != ["array", "["] || array.last()?.as_str() != "]" {
            return None;
        }
        let values = postgres_check_text_values(&array[2..array.len() - 1], columns)?;
        return Some(postgres_check_membership(column, values, operator == "<>"));
    }
    let text = postgres_check_text_column(left, columns).is_some()
        || postgres_check_text_column(right, columns).is_some();
    Some(vec![
        postgres_check_scalar(left, columns, text)?,
        operator.to_owned(),
        postgres_check_scalar(right, columns, text)?,
    ])
}

fn diff_check_constraints(
    current: &TableInfo,
    expected: &TableInfo,
    dialect: Dialect,
    changed_columns: &HashSet<String>,
    diff: &mut SchemaDiff,
) {
    let mut matched = vec![false; current.check_constraints.len()];
    let current_signatures: Vec<_> = current
        .check_constraints
        .iter()
        .map(|check| check_expression_signature(&check.expression, &current.columns, dialect))
        .collect();
    let suspend: Vec<bool> = current_signatures
        .iter()
        .map(|signature| {
            !changed_columns.is_empty()
                && (signature
                    .first()
                    .is_some_and(|token| token.starts_with("raw:"))
                    || changed_columns
                        .iter()
                        .any(|column| signature.contains(&format!("column:{column}"))))
        })
        .collect();
    let mut add = Vec::new();
    let mut used_names: HashSet<String> = current
        .check_constraints
        .iter()
        .chain(&expected.check_constraints)
        .filter_map(|check| check.name.as_ref())
        .map(|name| {
            if dialect == Dialect::Mysql {
                name.to_ascii_lowercase()
            } else {
                name.clone()
            }
        })
        .collect();
    // MySQL has separate constraint namespaces, making DROP CONSTRAINT
    // ambiguous when a CHECK shares a name with a foreign/unique key.
    for table in [current, expected] {
        for name in table
            .foreign_keys
            .iter()
            .filter_map(|key| key.name.as_ref())
            .chain(
                table
                    .unique_constraints
                    .iter()
                    .filter_map(|key| key.name.as_ref()),
            )
            .chain(table.indexes.iter().map(|index| &index.name))
        {
            used_names.insert(if dialect == Dialect::Mysql {
                name.to_ascii_lowercase()
            } else {
                name.clone()
            });
        }
    }
    // Explicit names own their catalog identities, even when their expression
    // changes. Anonymous expectations may consume only unreserved checks.
    let reserved_names: HashSet<String> = expected
        .check_constraints
        .iter()
        .filter_map(|check| check.name.as_ref())
        .map(|name| {
            if dialect == Dialect::Mysql {
                name.to_ascii_lowercase()
            } else {
                name.clone()
            }
        })
        .collect();
    let mut expected_checks: Vec<_> = expected.check_constraints.iter().enumerate().collect();
    expected_checks.sort_by_key(|(_, check)| check.name.is_none());
    for (ordinal, check) in expected_checks {
        let signature = check_expression_signature(&check.expression, &expected.columns, dialect);
        let existing = current
            .check_constraints
            .iter()
            .enumerate()
            .find(|(index, previous)| {
                !matched[*index]
                    && if let Some(name) = &check.name {
                        previous.name.as_ref().is_some_and(|existing| {
                            if dialect == Dialect::Mysql {
                                existing.eq_ignore_ascii_case(name)
                            } else {
                                existing == name
                            }
                        })
                    } else {
                        previous.name.as_ref().is_none_or(|name| {
                            let canonical = if dialect == Dialect::Mysql {
                                name.to_ascii_lowercase()
                            } else {
                                name.clone()
                            };
                            !reserved_names.contains(&canonical)
                        })
                    }
                    && signature == current_signatures[*index]
            });
        if let Some((index, previous)) = existing {
            matched[index] = true;
            if suspend[index] {
                add.push(previous.clone());
            }
            continue;
        }
        let mut check = check.clone();
        if check.name.is_none() && dialect != Dialect::Sqlite {
            // Native catalogs assign arbitrary names to anonymous checks.
            // Name new checks explicitly so the down migration is reproducible.
            let mut hash = 0xcbf2_9ce4_8422_2325_u64;
            for byte in current
                .name
                .bytes()
                .chain(std::iter::once(0))
                .chain(check.expression.bytes())
            {
                hash = (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
            }
            let base = format!("sqlmodel_check_{hash:016x}_{ordinal}");
            let mut name = base.clone();
            let mut suffix = 0;
            while used_names.contains(&name) {
                suffix += 1;
                name = format!("{base}_{suffix}");
            }
            used_names.insert(name.clone());
            check.name = Some(name);
        }
        add.push(check);
    }
    let remove: Vec<_> = current
        .check_constraints
        .iter()
        .enumerate()
        .filter(|(index, _)| suspend[*index] || !matched[*index])
        .map(|(_, check)| check.clone())
        .collect();
    if remove.is_empty() && add.is_empty() {
        return;
    }
    if suspend.iter().any(|affected| *affected) && !remove.is_empty() {
        diff.add_op(SchemaOperation::AlterCheckConstraints {
            table_info: current.clone(),
            remove: remove.clone(),
            add: Vec::new(),
        });
        if !add.is_empty() {
            let mut after_removal = current.clone();
            after_removal.check_constraints = check_constraints_after(current, &remove, &[])
                .expect("removal consists of current checks");
            diff.add_op(SchemaOperation::AlterCheckConstraints {
                table_info: after_removal,
                remove: Vec::new(),
                add,
            });
        }
    } else {
        diff.add_op(SchemaOperation::AlterCheckConstraints {
            table_info: current.clone(),
            remove,
            add,
        });
    }
}

/// A VIRTUAL expression can be added natively after its inputs. Forward
/// references among generated columns and all STORED additions need a rebuild.
fn sqlite_additions_need_rebuild(added: &[&ColumnInfo]) -> bool {
    added.iter().enumerate().any(|(i, col)| {
        let Some(clause) = col.sqlite_generated.as_deref() else {
            return false;
        };
        let mut tokens = crate::introspect::sqlite_tokens(clause).map(|(_, token)| token);
        if !tokens.any(|token| token.eq_ignore_ascii_case("AS")) {
            return false;
        }
        let mut expression: Vec<_> = tokens.collect();
        if expression
            .last()
            .is_some_and(|token| token.eq_ignore_ascii_case("STORED"))
        {
            return true;
        }
        if expression
            .last()
            .is_some_and(|token| token.eq_ignore_ascii_case("VIRTUAL"))
        {
            expression.pop();
        }
        expression.iter().any(|token| {
            if token.starts_with('\'') {
                return false;
            }
            let name = crate::introspect::sqlite_constraint_name(token);
            added[i + 1..].iter().any(|next| {
                next.sqlite_generated.is_some() && next.name.eq_ignore_ascii_case(&name)
            })
        })
    })
}

/// Compare columns between tables.
fn diff_columns(
    current_table: &TableInfo,
    expected_table: &TableInfo,
    dialect: Dialect,
    diff: &mut SchemaDiff,
) {
    let table = current_table.name.as_str();
    let current = current_table.columns.as_slice();
    let expected = expected_table.columns.as_slice();
    let current_map: HashMap<&str, &ColumnInfo> =
        current.iter().map(|c| (c.name.as_str(), c)).collect();
    let expected_map: HashMap<&str, &ColumnInfo> =
        expected.iter().map(|c| (c.name.as_str(), c)).collect();

    // Detect column renames (identical definition, different name) within the table.
    let removed: Vec<&ColumnInfo> = current
        .iter()
        .filter(|c| !expected_map.contains_key(c.name.as_str()) && !c.is_generated(dialect))
        .collect();
    let added: Vec<&ColumnInfo> = expected
        .iter()
        .filter(|c| !current_map.contains_key(c.name.as_str()))
        .collect();

    let col_renames = detect_column_renames(&removed, &added, dialect);
    let mut renamed_from: HashSet<&str> = HashSet::new();
    let mut renamed_to: HashSet<&str> = HashSet::new();
    for (from, to) in &col_renames {
        renamed_from.insert(from.as_str());
        renamed_to.insert(to.as_str());
        diff.add_op(SchemaOperation::RenameColumn {
            table: table.to_string(),
            from: from.clone(),
            to: to.clone(),
        });
        // Portable models omit native catalog attributes. A rename keeps
        // those attributes; an explicit policy change must still reach
        // the native-policy path instead of disappearing in rename detection.
        diff_column_details(
            current_table,
            current_map[from.as_str()],
            expected_map[to.as_str()],
            dialect,
            diff,
        );
    }

    let added: Vec<_> = added
        .into_iter()
        .filter(|col| !renamed_to.contains(col.name.as_str()))
        .collect();
    if dialect == Dialect::Sqlite && sqlite_additions_need_rebuild(&added) {
        diff.add_op(SchemaOperation::AddSqliteColumns {
            table_info: current_table.clone(),
            columns: added.into_iter().cloned().collect(),
        });
    } else {
        for col in added {
            if dialect == Dialect::Sqlite
                && col
                    .default
                    .as_deref()
                    .is_some_and(crate::ddl::sqlite_default_needs_rebuild)
            {
                diff.add_op(SchemaOperation::AddSqliteDefaultColumn {
                    table_info: current_table.clone(),
                    column: col.clone(),
                });
            } else {
                diff.add_op(SchemaOperation::AddColumn {
                    table: table.to_string(),
                    column: col.clone(),
                });
            }
        }
    }

    // Dropped columns
    for (name, column) in &current_map {
        if renamed_from.contains(*name) {
            continue;
        }
        // Model schemas describe writable fields. A catalog-generated column
        // can remain database-managed. Dropping it requires an explicit op.
        if !expected_map.contains_key(name) && !column.is_generated(dialect) {
            diff.add_destructive_op(
                SchemaOperation::DropColumn {
                    table: table.to_string(),
                    column: (*name).to_string(),
                    table_info: Some(current_table.clone()),
                },
                WarningSeverity::DataLoss,
                format!("Dropping column '{}.{}' will delete data", table, name),
            );
        }
    }

    // Changed columns
    for (name, expected_col) in &expected_map {
        if let Some(current_col) = current_map.get(name) {
            diff_column_details(current_table, current_col, expected_col, dialect, diff);
        }
    }
}

/// Compare column details.
fn diff_column_details(
    current_table: &TableInfo,
    current: &ColumnInfo,
    expected: &ColumnInfo,
    dialect: Dialect,
    diff: &mut SchemaDiff,
) {
    let table = current_table.name.as_str();
    let col = &current.name;

    if dialect == Dialect::Sqlite
        && expected
            .sqlite_collation
            .as_deref()
            .is_some_and(|collation| {
                !current
                    .sqlite_collation
                    .as_deref()
                    .unwrap_or("BINARY")
                    .eq_ignore_ascii_case(collation)
            })
    {
        diff.add_destructive_op(
            SchemaOperation::AlterSqliteColumnCollation {
                column: col.clone(),
                from_collation: current.sqlite_collation.clone(),
                to_collation: expected.sqlite_collation.clone(),
                table_info: current_table.clone(),
            },
            WarningSeverity::Warning,
            format!("Changing the SQLite collation of '{table}.{col}' changes comparison semantics and may conflict with existing unique or foreign keys"),
        );
    }

    let generation = resolve_model_generation(current, expected, &current_table.columns, dialect);
    let expected = generation.as_ref().unwrap_or(expected);
    let comments_differ = current.comment.as_deref().unwrap_or_default()
        != expected.comment.as_deref().unwrap_or_default();
    let mysql_policy_changed = dialect == Dialect::Mysql
        && ((expected.auto_increment && !current.auto_increment)
            || (expected.comment.is_some() && comments_differ)
            || expected.mysql.as_ref().is_some_and(|native| {
                !mysql_policy_matches(
                    current.mysql.as_ref().unwrap_or(&Default::default()),
                    native,
                ) || current.auto_increment != expected.auto_increment
                    || comments_differ
            }));
    if mysql_policy_changed {
        let mut target = expected.clone();
        // MODIFY precedes a separately detected column rename. Missing native
        // policy/comment/allocator fields in a portable model preserve the
        // captured definition; an explicit native policy can clear attributes.
        target.name.clone_from(&current.name);
        target.primary_key = current.primary_key;
        if expected.mysql.is_none() {
            target.mysql.clone_from(&current.mysql);
            target.auto_increment |= current.auto_increment;
            if expected.comment.is_none() {
                target.comment.clone_from(&current.comment);
            }
        }
        target.parsed_type = ParsedSqlType::parse(&target.sql_type);
        let operation = SchemaOperation::AlterMysqlColumn {
            from: Box::new(current.clone()),
            to: Box::new(target),
            table_info: current_table.clone(),
        };
        if !crate::ddl::mysql_column_operation_is_supported(&operation) {
            let index = diff.add_op(SchemaOperation::UnsupportedMysqlColumn {
                table: table.to_owned(),
                column: col.clone(),
            });
            diff.warn(
                WarningSeverity::Warning,
                format!("Changing MySQL generation or allocation, resetting an unknown character policy, or reconstructing unsupported attributes on '{table}.{col}' requires an explicit migration"),
                Some(index),
            );
        } else if operation.is_destructive() {
            diff.add_destructive_op(
                operation,
                WarningSeverity::Warning,
                format!("Changing the MySQL type or character policy of '{table}.{col}' may convert stored values or change comparison semantics"),
            );
        } else {
            let index = diff.add_op(operation);
            if current.nullable && !expected.nullable {
                diff.warn(WarningSeverity::Warning,
                    format!("Making '{table}.{col}' NOT NULL may fail if the column contains NULL values"),
                    Some(index));
            }
        }
        return;
    }

    let postgres_policy_changed = dialect == Dialect::Postgres
        && ((expected.auto_increment && !current.auto_increment)
            || (expected.comment.is_some() && comments_differ)
            || expected.postgres.as_ref().is_some_and(|native| {
                !postgres_policy_matches(
                    current.postgres.as_ref().unwrap_or(&Default::default()),
                    native,
                ) || current.auto_increment != expected.auto_increment
                    || comments_differ
            }));
    if postgres_policy_changed {
        let mut target = expected.clone();
        target.name.clone_from(&current.name);
        target.primary_key = current.primary_key;
        target.parsed_type = ParsedSqlType::parse(&target.sql_type);
        if expected.postgres.is_none() {
            target.postgres.clone_from(&current.postgres);
            target.auto_increment |= current.auto_increment;
            if expected.comment.is_none() {
                target.comment.clone_from(&current.comment);
            }
            if current.auto_increment
                && expected.default.is_none()
                && current
                    .default
                    .as_deref()
                    .is_some_and(|value| value.starts_with("nextval("))
            {
                target.default.clone_from(&current.default);
            }
        }
        let operation = SchemaOperation::AlterPostgresColumn {
            from: Box::new(current.clone()),
            to: Box::new(target),
            table_info: current_table.clone(),
        };
        if !crate::ddl::postgres_column_operation_is_supported(&operation) {
            let index = diff.add_op(SchemaOperation::UnsupportedPostgresColumn {
                table: table.to_owned(),
                column: col.clone(),
            });
            diff.warn(WarningSeverity::Warning,
                format!("Changing PostgreSQL generation/allocation ownership or reconstructing incomplete native attributes on '{table}.{col}' requires an explicit migration"),
                Some(index));
        } else if operation.is_destructive() {
            diff.add_destructive_op(operation, WarningSeverity::Warning,
                format!("Changing the PostgreSQL type or collation of '{table}.{col}' may convert stored values or change comparison semantics"));
        } else {
            let index = diff.add_op(operation);
            if current.nullable && !expected.nullable {
                diff.warn(WarningSeverity::Warning,
                    format!("Making '{table}.{col}' NOT NULL may fail if the column contains NULL values"),
                    Some(index));
            }
        }
        return;
    }

    if dialect == Dialect::Sqlite
        && !crate::introspect::sqlite_generation_matches(
            current.sqlite_generated.as_deref(),
            expected.sqlite_generated.as_deref(),
        )
    {
        diff.add_destructive_op(
            SchemaOperation::AlterSqliteGeneratedColumn {
                from: Box::new(current.clone()),
                to: Box::new(expected.clone()),
                table_info: current_table.clone(),
            },
            if current.sqlite_generated.is_none() { WarningSeverity::DataLoss } else { WarningSeverity::Warning },
            if current.sqlite_generated.is_none() {
                format!("Generating '{table}.{col}' will overwrite its stored values and cannot be rolled back automatically")
            } else {
                format!("Changing the generated definition of '{table}.{col}' rebuilds its existing values")
            },
        );
        // Install the complete target column together: generated columns cannot
        // carry defaults and a replacement expression can change nullability.
        return;
    }

    // Type change (normalize for comparison)
    let current_type = normalize_type(&current.sql_type, dialect);
    let expected_type = normalize_type(&expected.sql_type, dialect);

    if current_type != expected_type {
        diff.add_destructive_op(
            SchemaOperation::AlterColumnType {
                table: table.to_string(),
                column: col.clone(),
                from_type: current.sql_type.clone(),
                to_type: expected.sql_type.clone(),
                table_info: Some(current_table.clone()),
            },
            WarningSeverity::Warning,
            format!(
                "Changing type of '{}.{}' from {} to {} may cause data conversion issues",
                table, col, current.sql_type, expected.sql_type
            ),
        );
    }

    // Nullable change
    if current.nullable != expected.nullable {
        let op_index = diff.add_op(SchemaOperation::AlterColumnNullable {
            table: table.to_string(),
            column: (*expected).clone(),
            from_nullable: current.nullable,
            to_nullable: expected.nullable,
            table_info: Some(current_table.clone()),
        });

        if !expected.nullable {
            diff.warn(
                WarningSeverity::Warning,
                format!(
                    "Making '{}.{}' NOT NULL may fail if column contains NULL values",
                    table, col
                ),
                Some(op_index),
            );
        }
    }

    // PostgreSQL exposes a serial generator as a nextval default. Removing it
    // to match an auto-increment model would disable future key generation.
    let sequence_supplies_key = dialect == Dialect::Postgres
        && current.auto_increment
        && (expected.auto_increment || crate::ddl::postgres_is_serial(&expected.sql_type))
        && expected.default.is_none()
        && current
            .default
            .as_deref()
            .is_some_and(|d| d.starts_with("nextval("));
    if !column_defaults_equal(
        current.default.as_deref(),
        expected.default.as_deref(),
        dialect,
    ) && !sequence_supplies_key
    {
        diff.add_op(SchemaOperation::AlterColumnDefault {
            table: table.to_string(),
            column: col.clone(),
            from_default: current.default.clone(),
            to_default: expected.default.clone(),
            table_info: Some(current_table.clone()),
        });
    }
}

/// Compare primary keys.
fn diff_primary_key(current_table: &TableInfo, expected_pk: &[String], diff: &mut SchemaDiff) {
    let table = current_table.name.as_str();
    let current = current_table.primary_key.as_slice();
    let expected = expected_pk;
    let current_set: HashSet<&str> = current.iter().map(|s| s.as_str()).collect();
    let expected_set: HashSet<&str> = expected.iter().map(|s| s.as_str()).collect();

    if current != expected && current_set == expected_set {
        // A standalone DROP can commit before ADD fails on MySQL. Native
        // renderers replace the ordered key atomically; SQLite refuses it.
        diff.add_op(SchemaOperation::ReorderPrimaryKey {
            table_info: current_table.clone(),
            columns: expected.to_vec(),
        });
    } else if current_set != expected_set {
        // If current has a PK, drop it first
        if !current.is_empty() {
            diff.add_op(SchemaOperation::DropPrimaryKey {
                table: table.to_string(),
                table_info: Some(current_table.clone()),
            });
        }

        // Add the new PK if expected has one
        if !expected.is_empty() {
            diff.add_op(SchemaOperation::AddPrimaryKey {
                table: table.to_string(),
                columns: expected.to_vec(),
                table_info: Some(current_table.clone()),
            });
        }
    }
}

/// A replacement must retain every distinct key column exactly once.
pub(crate) fn valid_key_reorder(before: &[String], after: &[String]) -> bool {
    let members: HashSet<_> = before.iter().collect();
    before.len() > 1
        && before.len() == after.len()
        && members.len() == before.len()
        && members == after.iter().collect()
}

/// Catalog rows belonging to a named composite key, in constraint ordinal order.
pub(crate) fn named_composite_keys(
    keys: &[ForeignKeyInfo],
) -> std::collections::BTreeMap<&str, Vec<&ForeignKeyInfo>> {
    let mut groups = std::collections::BTreeMap::<_, Vec<_>>::new();
    for key in keys {
        if let Some(name) = key.name.as_deref() {
            groups.entry(name).or_default().push(key);
        }
    }
    groups.retain(|_, members| members.len() > 1);
    groups
}

/// A portable model cannot express PostgreSQL matching and delete-column
/// policies. Carry them through a replacement, including an inferred rename.
/// If a selected column was removed, DDL preflight rejects the stale list
/// rather than broadening SET NULL or SET DEFAULT to the complete key.
fn inherit_postgres_fk_policy(
    table: &str,
    source: &ForeignKeyInfo,
    target: &mut ForeignKeyInfo,
    operations: &[SchemaOperation],
) {
    if target.postgres.is_some() {
        return;
    }
    let Some(mut policy) = source.postgres.clone() else {
        return;
    };
    if !matches!(
        normalize_fk_action(Dialect::Postgres, target.on_delete.as_deref()).as_deref(),
        Some("SET NULL" | "SET DEFAULT")
    ) {
        policy.delete_columns.clear();
    }
    for operation in operations {
        if let SchemaOperation::RenameColumn {
            table: owner,
            from,
            to,
        } = operation
            && owner == table
        {
            for column in &mut policy.delete_columns {
                if column == from {
                    column.clone_from(to);
                }
            }
        }
    }
    target.postgres = Some(policy);
}

/// Compare foreign keys.
fn diff_foreign_keys(
    current_table: &TableInfo,
    expected: &[ForeignKeyInfo],
    dialect: Dialect,
    diff: &mut SchemaDiff,
) {
    let table = current_table.name.as_str();
    let current = current_table.foreign_keys.as_slice();
    let existing_groups = named_composite_keys(current);
    let wanted_groups = named_composite_keys(expected);
    let mut matched_groups = HashSet::new();
    for (&name, members) in &existing_groups {
        // Prefer the declared identity when several constraints reference the
        // same tuple. An unnamed SQLite group still needs a structural match.
        let matching = wanted_groups
            .iter()
            .filter(|(wanted_name, wanted)| {
                (dialect == Dialect::Sqlite || **wanted_name == name)
                    && !matched_groups.contains(**wanted_name)
                    && members.len() == wanted.len()
                    && members
                        .iter()
                        .zip(wanted.iter())
                        .all(|(a, b)| a.column == b.column && fk_matches(table, dialect, a, b))
            })
            .min_by_key(|(wanted_name, _)| **wanted_name != name);
        if let Some((&wanted_name, _)) = matching {
            matched_groups.insert(wanted_name);
            continue;
        }
        // A server exposes stable constraint names, so replace the complete
        // group in one ALTER. SQLite catalog names are snapshot-local. Only
        // pair a changed SQLite group when its local column tuple is unique
        // on both sides; otherwise drop/add the unmatched complete groups.
        let same_sources = |other: &[&ForeignKeyInfo]| {
            members
                .iter()
                .map(|fk| &fk.column)
                .eq(other.iter().map(|fk| &fk.column))
        };
        let replacement = if dialect == Dialect::Sqlite {
            let mut candidates = wanted_groups
                .iter()
                .filter(|(_, group)| same_sources(group));
            candidates.next().filter(|_| {
                candidates.next().is_none()
                    && existing_groups
                        .values()
                        .filter(|group| same_sources(group))
                        .count()
                        == 1
            })
        } else {
            wanted_groups.get_key_value(name)
        };
        if let Some((&wanted_name, wanted)) = replacement {
            matched_groups.insert(wanted_name);
            let source = members[0];
            let mut members: Vec<_> = wanted.iter().map(|fk| (**fk).clone()).collect();
            // Retain the current snapshot's group identifier on SQLite.
            for member in &mut members {
                member.name = Some(name.to_owned());
                if dialect == Dialect::Postgres {
                    inherit_postgres_fk_policy(table, source, member, &diff.operations);
                }
            }
            diff.add_op(SchemaOperation::SetCompositeForeignKey {
                replaces: Some(name.to_owned()),
                members,
                table_info: current_table.clone(),
            });
            continue;
        }
        // Retaining one member under the old group name is incomplete
        // metadata. A separately named scalar constraint can legitimately
        // replace or coexist with a removed composite relationship.
        if expected
            .iter()
            .any(|fk| fk.name.as_deref() == Some(name) && !wanted_groups.contains_key(name))
        {
            diff.add_op(SchemaOperation::UnsupportedCompositeForeignKey {
                table: table.to_owned(),
                name: name.to_owned(),
            });
            return;
        }
        diff.add_op(SchemaOperation::DropForeignKey {
            table: table.to_owned(),
            name: name.to_owned(),
            table_info: Some(current_table.clone()),
        });
    }
    let mut reserved_names: HashSet<_> = current
        .iter()
        .chain(expected)
        .map(|fk| fk_effective_name(table, fk))
        .collect();
    for (name, wanted) in &wanted_groups {
        if matched_groups.contains(*name) {
            continue;
        }
        let mut members: Vec<_> = wanted.iter().map(|fk| (**fk).clone()).collect();
        // A renamed PostgreSQL constraint is dropped and added under its new
        // name. Keep native policy only if an unmatched old tuple identifies
        // the replacement unambiguously. A new independent FK on an existing
        // tuple must not inherit a retained rule's delete action.
        if dialect == Dialect::Postgres && members[0].postgres.is_none() {
            let same_tuple = |left: &[&ForeignKeyInfo], right: &[&ForeignKeyInfo]| {
                left.len() == right.len()
                    && left.iter().zip(right).all(|(old, new)| {
                        old.column == new.column
                            && old.foreign_column == new.foreign_column
                            && foreign_target_identity(&old.foreign_table, table, dialect)
                                == foreign_target_identity(&new.foreign_table, table, dialect)
                    })
            };
            let candidates: Vec<_> = existing_groups
                .iter()
                .filter(|(old_name, old)| {
                    !wanted_groups.contains_key(**old_name) && same_tuple(old, wanted)
                })
                .map(|(_, old)| old[0])
                .collect();
            if candidates.iter().any(|fk| {
                fk.postgres
                    .as_ref()
                    .is_some_and(|policy| policy.match_full || !policy.delete_columns.is_empty())
            }) {
                let targets = wanted_groups
                    .iter()
                    .filter(|(new_name, other)| {
                        !existing_groups.contains_key(**new_name) && same_tuple(wanted, other)
                    })
                    .count();
                if candidates.len() != 1 || targets != 1 {
                    diff.add_op(SchemaOperation::UnsupportedCompositeForeignKey {
                        table: table.to_owned(),
                        name: (*name).to_owned(),
                    });
                    return;
                }
                for member in &mut members {
                    inherit_postgres_fk_policy(table, candidates[0], member, &diff.operations);
                }
            }
        }
        // Two SQLite snapshots can assign the same PRAGMA id to unrelated
        // keys. Pick a group name absent from both before copying its members.
        if dialect == Dialect::Sqlite
            && current
                .iter()
                .any(|fk| fk_effective_name(table, fk) == *name)
        {
            let mut unique = format!("{name}_new");
            while !reserved_names.insert(unique.clone()) {
                unique.push('_');
            }
            for member in &mut members {
                member.name = Some(unique.clone());
            }
        }
        diff.add_op(SchemaOperation::SetCompositeForeignKey {
            replaces: None,
            members,
            table_info: current_table.clone(),
        });
    }

    diff_scalar_foreign_keys(
        current_table,
        expected,
        dialect,
        &existing_groups,
        &wanted_groups,
        reserved_names,
        diff,
    );
}

fn diff_scalar_foreign_keys(
    table: &TableInfo,
    expected: &[ForeignKeyInfo],
    dialect: Dialect,
    existing_groups: &std::collections::BTreeMap<&str, Vec<&ForeignKeyInfo>>,
    wanted_groups: &std::collections::BTreeMap<&str, Vec<&ForeignKeyInfo>>,
    mut reserved_names: HashSet<String>,
    diff: &mut SchemaDiff,
) {
    let mut available = std::collections::BTreeMap::<&str, Vec<&ForeignKeyInfo>>::new();
    for fk in &table.foreign_keys {
        if !fk
            .name
            .as_deref()
            .is_some_and(|name| existing_groups.contains_key(name))
        {
            available.entry(&fk.column).or_default().push(fk);
        }
    }
    let mut pending: Vec<_> = expected
        .iter()
        .filter(|fk| {
            !fk.name
                .as_deref()
                .is_some_and(|name| wanted_groups.contains_key(name))
        })
        .collect();
    let mut retained_names: HashSet<String> = existing_groups
        .keys()
        .chain(wanted_groups.keys())
        .map(|name| (*name).to_owned())
        .collect();
    let named_targets: HashSet<_> = pending.iter().filter_map(|fk| fk.name.as_deref()).collect();
    // Match each constraint at most once. First keep identical names and
    // contracts, then match contracts whose catalog names differ from the
    // model. This also preserves the multiplicity of identical declarations.
    for prefer_name in [true, false] {
        pending.retain(|wanted| {
            let Some(candidates) = available.get_mut(wanted.column.as_str()) else {
                return true;
            };
            let Some(i) = candidates.iter().position(|fk| {
                // A different server constraint may still need this name.
                // SQLite catalog names carry no such identity across snapshots.
                let can_ignore_name = !prefer_name
                    && (dialect == Dialect::Sqlite
                        || !fk
                            .name
                            .as_deref()
                            .is_some_and(|name| named_targets.contains(name)));
                (fk.name == wanted.name || can_ignore_name)
                    && fk_matches(&table.name, dialect, fk, wanted)
            }) else {
                return true;
            };
            let matched = candidates.remove(i);
            retained_names.insert(fk_effective_name(&table.name, matched));
            false
        });
    }

    for fk in available.into_values().flatten() {
        diff.add_op(SchemaOperation::DropForeignKey {
            table: table.name.clone(),
            name: fk_effective_name(&table.name, fk),
            table_info: Some(table.clone()),
        });
    }
    for wanted in pending {
        let mut fk = wanted.clone();
        if dialect == Dialect::Postgres
            && let Some(source) = table.foreign_keys.iter().find(|existing| {
                existing.name == wanted.name
                    && existing.column == wanted.column
                    && !existing
                        .name
                        .as_deref()
                        .is_some_and(|name| existing_groups.contains_key(name))
            })
        {
            inherit_postgres_fk_policy(&table.name, source, &mut fk, &diff.operations);
        }
        let name = fk_effective_name(&table.name, &fk);
        // The same unnamed source may need more than one new constraint.
        // SQLite snapshot-local ids can also collide with a retained key.
        // Never generate an ADD that displaces an independent constraint.
        if (fk.name.is_none() && named_targets.contains(name.as_str()))
            || !retained_names.insert(name.clone())
        {
            let mut suffix = 2;
            loop {
                let candidate = format!("{name}_{suffix}");
                if reserved_names.insert(candidate.clone()) {
                    retained_names.insert(candidate.clone());
                    fk.name = Some(candidate);
                    break;
                }
                suffix += 1;
            }
        }
        diff.add_op(SchemaOperation::AddForeignKey {
            table: table.name.clone(),
            fk,
            table_info: Some(table.clone()),
        });
    }
}

/// Normalize a foreign-key referential action according to dialect semantics.
///
/// An omitted clause (`None`) is equivalent to `NO ACTION` on every supported
/// dialect. On MySQL and MariaDB, `RESTRICT` and `NO ACTION` are identical
/// immediate checks, and MariaDB reports omitted `ON DELETE`/`ON UPDATE`
/// clauses as `RESTRICT` in `information_schema.referential_constraints`;
/// normalizing both to `None` prevents spurious drop/add churn while keeping
/// `RESTRICT` distinct from `NO ACTION` on PostgreSQL and SQLite and keeping
/// all non-default actions (`CASCADE`, `SET NULL`, `SET DEFAULT`) strictly
/// compared across every dialect.
fn normalize_fk_action(dialect: Dialect, action: Option<&str>) -> Option<String> {
    let normalized = action?.trim().to_ascii_uppercase();
    if normalized.is_empty() || normalized == "NO ACTION" {
        return None;
    }
    if dialect == Dialect::Mysql && normalized == "RESTRICT" {
        return None;
    }
    Some(normalized)
}

/// Check if two foreign keys match under `dialect`'s referential-action semantics.
fn fk_matches(
    table: &str,
    dialect: Dialect,
    current: &ForeignKeyInfo,
    expected: &ForeignKeyInfo,
) -> bool {
    let same_target = if dialect == Dialect::Sqlite {
        current.foreign_table == expected.foreign_table
    } else {
        let target = |name: &str| {
            crate::introspect::quote_table_reference(
                &crate::introspect::resolve_table_reference(name, table, dialect),
                dialect,
            )
        };
        target(&current.foreign_table) == target(&expected.foreign_table)
    };
    same_target
        && current.foreign_column == expected.foreign_column
        && current.deferrability == expected.deferrability
        && expected.postgres.as_ref().is_none_or(|policy| {
            current.postgres.as_ref().map_or_else(
                || policy == &crate::PostgresForeignKeyInfo::default(),
                |current| current == policy,
            )
        })
        && normalize_fk_action(dialect, current.on_delete.as_deref())
            == normalize_fk_action(dialect, expected.on_delete.as_deref())
        && normalize_fk_action(dialect, current.on_update.as_deref())
            == normalize_fk_action(dialect, expected.on_update.as_deref())
}

/// Omitted SQLite metadata preserves native policy. Explicit terms compare
/// their effective collations: catalog spelling and redundant inherited
/// collations must not cause repeated replacement after introspection.
fn sqlite_unique_collations_match(
    table: &TableInfo,
    expected_table: &TableInfo,
    current: &UniqueConstraintInfo,
    expected: &UniqueConstraintInfo,
) -> bool {
    expected.sqlite_key_collations.is_empty()
        || current.columns.iter().enumerate().all(|(index, name)| {
            // A column-collation rebuild also changes inherited key terms.
            // Compare the definitions after that change, while an omitted
            // column policy still preserves the captured native declaration.
            let inherited = expected_table
                .column(name)
                .and_then(|column| column.sqlite_collation.as_deref())
                .or_else(|| table.column(name).and_then(|column| column.sqlite_collation.as_deref()))
                .unwrap_or("BINARY");
            let current = current
                .sqlite_key_collations
                .get(index)
                .and_then(Option::as_deref)
                .unwrap_or(inherited);
            let expected = expected
                .sqlite_key_collations
                .get(index)
                .and_then(Option::as_deref)
                .unwrap_or(inherited);
            current.eq_ignore_ascii_case(expected)
        })
}

/// Compare unique constraints.
fn diff_unique_constraints(
    current_table: &TableInfo,
    expected_table: &TableInfo,
    dialect: Dialect,
    diff: &mut SchemaDiff,
) {
    let table = current_table.name.as_str();
    let current = current_table.unique_constraints.as_slice();
    // Match each existing constraint at most once. Native options affect both
    // enforcement and coverage; changing one requires replacement with a full
    // snapshot for rollback. Names remain independent so model-generated names
    // and database-generated names continue to reach the same fixpoint.
    let mut matched = vec![false; current.len()];
    let mut expected: Vec<_> = expected_table.unique_constraints.iter().collect();
    if dialect == Dialect::Sqlite {
        // Match explicit native requests first, leaving omitted policies to
        // preserve the remaining constraints on the same ordered columns.
        expected.sort_by_key(|constraint| constraint.sqlite_key_collations.is_empty());
    }
    let mut reserved_names: HashSet<_> = current
        .iter()
        .chain(expected.iter().copied())
        .map(|constraint| unique_effective_name(table, constraint))
        .collect();
    for constraint in expected {
        let existing = current
            .iter()
            .enumerate()
            .filter(|&(index, candidate)| {
                !matched[index]
                    && candidate.columns == constraint.columns
                    && candidate
                        .postgres
                        .as_ref()
                        .filter(|options| !options.is_default())
                        == constraint
                            .postgres
                            .as_ref()
                            .filter(|options| !options.is_default())
                    && (dialect != Dialect::Sqlite
                        || sqlite_unique_collations_match(current_table, expected_table, candidate, constraint))
            })
            // A named omitted policy should preserve that existing constraint
            // when possible. Catalog/model name differences still converge.
            .min_by_key(|(_, candidate)| {
                dialect == Dialect::Sqlite && candidate.name != constraint.name
            })
            .map(|(index, _)| index);
        if let Some(index) = existing {
            matched[index] = true;
        } else {
            let mut constraint = constraint.clone();
            if dialect == Dialect::Sqlite
                && (!constraint.sqlite_key_collations.is_empty()
                    || constraint
                        .name
                        .as_deref()
                        .is_some_and(|name| name.starts_with("sqlite_autoindex_")))
            {
                // Inline clauses have database-owned backing names. Give each
                // addition a stable, distinct logical identity for snapshot
                // replay and rollback, including through a table rename.
                let base = unique_effective_name(table, &constraint);
                let mut ordinal = 1_usize;
                loop {
                    let name = format!("{base}__sqlmodel_{ordinal}");
                    if reserved_names.insert(name.clone()) {
                        constraint.name = Some(name);
                        break;
                    }
                    ordinal += 1;
                }
            }
            diff.add_op(SchemaOperation::AddUnique {
                table: table.to_string(),
                constraint,
                table_info: Some(current_table.clone()),
            });
        }
    }

    for (index, constraint) in current.iter().enumerate() {
        if !matched[index] {
            let name = unique_effective_name(table, constraint);
            diff.add_op(SchemaOperation::DropUnique {
                table: table.to_string(),
                name,
                table_info: Some(current_table.clone()),
            });
        }
    }
}

/// An omitted native access method means the database's ordinary B-tree.
fn index_type(index: &IndexInfo, dialect: Dialect) -> &str {
    if dialect == Dialect::Sqlite {
        ""
    } else if dialect == Dialect::Mysql {
        crate::introspect::mysql_index_type(index.index_type.as_deref().unwrap_or("btree"))
    } else {
        index.index_type.as_deref().unwrap_or("btree")
    }
}

/// Compare indexes.
///
/// `foreign_keys` are the current table's keys: MySQL creates an index for
/// every foreign key that has none, named after the column. It is not part of
/// the declared schema and cannot be dropped while the key exists, so it is
/// never reported as a difference there.
fn diff_indexes(
    table: &str,
    current: &[IndexInfo],
    expected: &[IndexInfo],
    foreign_keys: &[ForeignKeyInfo],
    dialect: Dialect,
    diff: &mut SchemaDiff,
) {
    let composite_keys = named_composite_keys(foreign_keys);
    let implicit_fk_index = |index: &IndexInfo| {
        dialect == Dialect::Mysql
            && !index.unique
            && index.native_terms.is_none()
            && index_type(index, dialect).eq_ignore_ascii_case("btree")
            && !expected.iter().any(|declared| declared.name == index.name)
            && ((index.columns.len() == 1
                && foreign_keys.iter().any(|fk| {
                    fk.column == index.columns[0]
                        && !fk
                            .name
                            .as_deref()
                            .is_some_and(|name| composite_keys.contains_key(name))
                }))
                || composite_keys.values().any(|members| {
                    members
                        .iter()
                        .map(|fk| fk.column.as_str())
                        .eq(index.columns.iter().map(String::as_str))
                }))
    };
    // Skip primary key indexes as they're handled separately
    let current_filtered: Vec<_> = current
        .iter()
        .filter(|i| !i.primary && !implicit_fk_index(i))
        .collect();
    let expected_filtered: Vec<_> = expected.iter().filter(|i| !i.primary).collect();

    // Build maps by name
    let current_map: HashMap<&str, &&IndexInfo> = current_filtered
        .iter()
        .map(|i| (i.name.as_str(), i))
        .collect();
    let expected_map: HashMap<&str, &&IndexInfo> = expected_filtered
        .iter()
        .map(|i| (i.name.as_str(), i))
        .collect();

    // New indexes
    for (name, index) in &expected_map {
        if !current_map.contains_key(name) {
            diff.add_op(SchemaOperation::CreateIndex {
                table: table.to_string(),
                index: (**index).clone(),
            });
        }
    }

    // Dropped indexes
    for (name, index) in &current_map {
        if !expected_map.contains_key(name) {
            diff.add_op(SchemaOperation::DropIndex {
                table: table.to_string(),
                name: (*name).to_string(),
                index: Some((**index).clone()),
            });
        }
    }

    // A native predicate, expression, access method or INCLUDE list is part of
    // the index contract, even when its named columns have not changed.
    for (name, expected_idx) in &expected_map {
        if let Some(current_idx) = current_map.get(name)
            && (current_idx.columns != expected_idx.columns
                || current_idx.unique != expected_idx.unique
                || !index_type(current_idx, dialect)
                    .eq_ignore_ascii_case(index_type(expected_idx, dialect))
                || current_idx.native_terms != expected_idx.native_terms
                || (dialect == Dialect::Sqlite
                    && current_idx.sqlite_terms != expected_idx.sqlite_terms))
        {
            // Drop and recreate
            diff.add_op(SchemaOperation::DropIndex {
                table: table.to_string(),
                name: (*name).to_string(),
                index: Some((**current_idx).clone()),
            });
            diff.add_op(SchemaOperation::CreateIndex {
                table: table.to_string(),
                index: (**expected_idx).clone(),
            });
        }
    }
}

// ============================================================================
// Rename Detection (Best-Effort)
// ============================================================================

fn column_signature(col: &ColumnInfo, dialect: Dialect) -> String {
    let ty = normalize_type(&col.sql_type, dialect);
    let default = default_for_comparison(col.default.as_deref(), dialect).unwrap_or_default();
    format!(
        "type={};nullable={};default={};pk={};ai={};generated={:?}",
        ty, col.nullable, default, col.primary_key, col.auto_increment, col.sqlite_generated
    )
}

fn detect_column_renames(
    removed: &[&ColumnInfo],
    added: &[&ColumnInfo],
    dialect: Dialect,
) -> Vec<(String, String)> {
    let mut removed_by_sig: HashMap<String, Vec<&ColumnInfo>> = HashMap::new();
    let mut added_by_sig: HashMap<String, Vec<&ColumnInfo>> = HashMap::new();

    for col in removed {
        removed_by_sig
            .entry(column_signature(col, dialect))
            .or_default()
            .push(*col);
    }
    for col in added {
        added_by_sig
            .entry(column_signature(col, dialect))
            .or_default()
            .push(*col);
    }

    let mut renames = Vec::new();
    for (sig, removed_cols) in removed_by_sig {
        if removed_cols.len() != 1 {
            continue;
        }
        let Some(added_cols) = added_by_sig.get(&sig) else {
            continue;
        };
        if added_cols.len() != 1 {
            continue;
        }
        renames.push((removed_cols[0].name.clone(), added_cols[0].name.clone()));
    }

    renames.sort_by(|a, b| a.0.cmp(&b.0));
    renames
}

fn table_signature(
    table: &TableInfo,
    dialect: Dialect,
    renames: &HashMap<String, String>,
) -> String {
    let mut parts = Vec::new();

    let mut cols: Vec<String> = table
        .columns
        .iter()
        .map(|c| {
            let ty = normalize_type(&c.sql_type, dialect);
            let default = default_for_comparison(c.default.as_deref(), dialect).unwrap_or_default();
            format!(
                "{}:{}:{}:{}:{}:{}",
                c.name, ty, c.nullable, default, c.primary_key, c.auto_increment
            )
        })
        .collect();
    cols.sort();
    parts.push(format!("cols={}", cols.join(",")));

    let mut pk = table.primary_key.clone();
    pk.sort();
    parts.push(format!("pk={}", pk.join(",")));

    let mut fks: Vec<String> = table
        .foreign_keys
        .iter()
        .map(|fk| {
            let on_delete = fk.on_delete.as_deref().unwrap_or("");
            let on_update = fk.on_update.as_deref().unwrap_or("");
            let source = crate::introspect::quote_table_reference(&table.name, dialect);
            let previous = foreign_target_identity(&fk.foreign_table, &table.name, dialect);
            // A self-reference moves with its owner. External names are always
            // quoted and therefore cannot collide with this marker.
            let target = if previous == source {
                "<self>".to_owned()
            } else if let Some(identity) = renames.get(&previous) {
                identity.clone()
            } else {
                previous
            };
            format!(
                "{}->{}.{}:{}:{}:{:?}",
                fk.column, target, fk.foreign_column, on_delete, on_update, fk.deferrability
            )
        })
        .collect();
    fks.sort();
    parts.push(format!("fks={}", fks.join("|")));
    // Scalar and composite references can share all individual column pairs.
    // A guessed rename must retain the grouping and the order of each key.
    let mut group_signatures: Vec<_> = named_composite_keys(&table.foreign_keys)
        .into_iter()
        .map(|(name, group)| {
            let ordinals: Vec<_> = group.iter().map(|fk| fk.column.as_str()).collect();
            let recorded_name = if dialect == Dialect::Sqlite { "" } else { name };
            format!("composite_fk={recorded_name}:{ordinals:?}")
        })
        .collect();
    group_signatures.sort();
    parts.extend(group_signatures);

    let mut uniques: Vec<String> = table
        .unique_constraints
        .iter()
        .map(|u| {
            let mut cols = u.columns.clone();
            cols.sort();
            format!(
                "{}:{:?}",
                cols.join(","),
                u.postgres.as_ref().filter(|options| !options.is_default())
            )
        })
        .collect();
    uniques.sort();
    parts.push(format!("uniques={}", uniques.join("|")));

    let mut checks: Vec<String> = table
        .check_constraints
        .iter()
        .map(|c| c.expression.trim().to_string())
        .collect();
    checks.sort();
    parts.push(format!("checks={}", checks.join("|")));

    let mut indexes: Vec<String> = table
        .indexes
        .iter()
        .map(|i| {
            let ty = index_type(i, dialect).to_ascii_lowercase();
            format!(
                "{}:{}:{}:{}:{:?}:{:?}",
                i.columns.join(","),
                i.unique,
                i.primary,
                ty,
                i.sqlite_terms,
                i.native_terms
            )
        })
        .collect();
    indexes.sort();
    parts.push(format!("indexes={}", indexes.join("|")));

    parts.join(";")
}

fn foreign_target_identity(target: &str, source: &str, dialect: Dialect) -> String {
    let resolved = crate::introspect::resolve_table_reference(target, source, dialect);
    crate::introspect::quote_table_reference(&resolved, dialect)
}

fn follow_table_renames(
    table: &mut TableInfo,
    renames: &HashMap<String, String>,
    dialect: Dialect,
) {
    for fk in &mut table.foreign_keys {
        let target = foreign_target_identity(&fk.foreign_table, &table.name, dialect);
        if let Some(name) = renames.get(&target) {
            fk.foreign_table.clone_from(name);
        }
    }
}

fn detect_table_renames(
    current: &DatabaseSchema,
    expected: &DatabaseSchema,
    dialect: Dialect,
) -> Vec<(String, String)> {
    let removed: Vec<_> = current
        .tables
        .values()
        .filter(|table| !expected.tables.contains_key(&table.name))
        .collect();
    let added: Vec<_> = expected
        .tables
        .values()
        .filter(|table| !current.tables.contains_key(&table.name))
        .collect();
    if removed.is_empty() || added.is_empty() {
        return Vec::new();
    }

    // Refine structural classes across BOTH snapshots. An FK to a stable
    // table retains its physical name. An FK within the renamed set starts
    // anonymous and acquires the class of its target on each pass. Including
    // the previous class ensures classes can only split, even on a cycle.
    let tables: Vec<_> = removed.iter().chain(&added).copied().collect();
    let names: Vec<_> = tables
        .iter()
        .map(|table| crate::introspect::quote_table_reference(&table.name, dialect))
        .collect();
    let mut classes = vec![0usize; tables.len()];
    let mut class_count = 1;
    loop {
        let mut targets = [HashMap::new(), HashMap::new()];
        for (index, name) in names.iter().enumerate() {
            let side = usize::from(index >= removed.len());
            // Physical names are always quoted and cannot equal this marker.
            targets[side].insert(name.clone(), format!("<class:{}>", classes[index]));
        }
        let mut groups = HashMap::new();
        for (index, table) in tables.iter().enumerate() {
            let side = usize::from(index >= removed.len());
            let signature = table_signature(table, dialect, &targets[side]);
            let next = groups.len();
            classes[index] = *groups.entry((classes[index], signature)).or_insert(next);
        }
        if groups.len() == class_count {
            break;
        }
        class_count = groups.len();
    }

    let mut members = vec![(Vec::new(), Vec::new()); class_count];
    for (index, &class) in classes.iter().enumerate() {
        if index < removed.len() {
            members[class].0.push(index);
        } else {
            members[class].1.push(index);
        }
    }
    let mut pairs: Vec<_> = members
        .iter()
        .filter_map(|(old, new)| match (old.as_slice(), new.as_slice()) {
            ([from], [to]) => Some((*from, *to)),
            _ => None,
        })
        .collect();

    // A singleton may depend on indistinguishable peers. Publish only a
    // closed set of pairs whose actual referenced identities agree under the
    // proposed mapping. Removing an unverified pair can invalidate its users.
    let unchanged = HashMap::new();
    loop {
        let aliases = pairs
            .iter()
            .map(|&(from, to)| (names[from].clone(), names[to].clone()))
            .collect();
        let count = pairs.len();
        pairs.retain(|&(from, to)| {
            table_signature(tables[from], dialect, &aliases)
                == table_signature(tables[to], dialect, &unchanged)
        });
        if pairs.len() == count {
            break;
        }
    }
    let mut renames: Vec<_> = pairs
        .into_iter()
        .map(|(from, to)| (tables[from].name.clone(), tables[to].name.clone()))
        .collect();
    renames.sort_unstable();
    renames
}

// ============================================================================
// Type Normalization
// ============================================================================

pub(crate) fn default_body(mut value: &str, dialect: Dialect) -> &str {
    value = value.trim();
    // Comment and backslash rules depend on SQL mode. Only peel unambiguous
    // complete parentheses; keep all bytes inside an expression significant.
    if dialect == Dialect::Mysql
        && (value.contains(['\\', '#']) || value.contains("--") || value.contains("/*"))
    {
        return value;
    }
    loop {
        let tokens: Vec<_> = crate::introspect::expression_tokens(value, dialect).collect();
        let (Some(&(first, _)), Some(&(last, token))) = (tokens.first(), tokens.last()) else {
            return value;
        };
        // PRAGMA table_info can return a final -- comment with its newline
        // removed. Do not let trailing trivia consume the next DDL clause.
        let significant = &value[first..last + token.len()];
        if tokens.first().is_none_or(|(_, token)| *token != "(")
            || tokens.last().is_none_or(|(_, token)| *token != ")")
        {
            return significant;
        }
        let mut depth = 0_i64;
        if !tokens.iter().enumerate().all(|(index, (_, token))| {
            match *token {
                "(" => depth += 1,
                ")" => depth -= 1,
                _ => {}
            }
            depth > 0 || (depth == 0 && index + 1 == tokens.len())
        }) {
            return significant;
        }
        value = value[first + 1..last].trim();
    }
}

// A catalog/default wrapper must compare the same both for in-place edits
// and for rename detection, where a missed match produces a destructive DROP.
fn default_for_comparison(
    value: Option<&str>,
    dialect: Dialect,
) -> Option<std::borrow::Cow<'_, str>> {
    use std::borrow::Cow;
    match dialect {
        Dialect::Mysql => {
            let body = default_body(value.unwrap_or("NULL"), dialect);
            if body.eq_ignore_ascii_case("NULL") {
                None
            } else {
                Some(
                    crate::introspect::mysql_current_timestamp(body)
                        .map_or(Cow::Borrowed(body), Cow::Owned),
                )
            }
        }
        Dialect::Sqlite => value.map(|sql| Cow::Borrowed(default_body(sql, dialect))),
        Dialect::Postgres => value.map(Cow::Borrowed),
    }
}

fn column_defaults_equal(current: Option<&str>, expected: Option<&str>, dialect: Dialect) -> bool {
    current == expected
        || default_for_comparison(current, dialect) == default_for_comparison(expected, dialect)
}

fn normalize_mysql_type(sql_type: &str) -> String {
    // Preserve ENUM/SET labels exactly. Uppercasing the entire definition
    // would mistake ENUM('draft') and ENUM('DRAFT') for the same type.
    let tokens: Vec<_> = crate::introspect::expression_tokens(sql_type.trim(), Dialect::Mysql)
        .map(|(_, token)| {
            if token.starts_with(['\'', '"', '`']) {
                token.to_owned()
            } else {
                token.to_ascii_uppercase()
            }
        })
        .collect();
    let Some(first) = tokens.first() else {
        return String::new();
    };
    let integer = match first.as_str() {
        "INTEGER" | "INT" => "INT",
        "BOOL" | "BOOLEAN" | "TINYINT" => "TINYINT",
        "SMALLINT" | "MEDIUMINT" | "BIGINT" => first.as_str(),
        _ => {
            let mut normalized = String::new();
            for (index, token) in tokens.iter().enumerate() {
                if index > 0
                    && !matches!(token.as_str(), "(" | ")" | ",")
                    && !matches!(tokens[index - 1].as_str(), "(" | ",")
                {
                    normalized.push(' ');
                }
                normalized.push_str(token);
            }
            return normalized;
        }
    };
    let modifiers = if tokens.get(1).is_some_and(|token| token == "(")
        && tokens
            .get(2)
            .is_some_and(|token| !token.is_empty() && token.bytes().all(|ch| ch.is_ascii_digit()))
        && tokens.get(3).is_some_and(|token| token == ")")
    {
        &tokens[4..]
    } else {
        &tokens[1..]
    };
    std::iter::once(integer)
        .chain(modifiers.iter().map(String::as_str))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Normalize a SQL type for comparison.
fn normalize_type(sql_type: &str, dialect: Dialect) -> String {
    let upper = sql_type.to_uppercase();

    match dialect {
        Dialect::Sqlite => {
            // SQLite type affinity
            if upper.contains("INT") {
                "INTEGER".to_string()
            } else if upper.contains("CHAR") || upper.contains("TEXT") || upper.contains("CLOB") {
                "TEXT".to_string()
            } else if upper.contains("REAL") || upper.contains("FLOAT") || upper.contains("DOUB") {
                "REAL".to_string()
            } else if upper.contains("BLOB") || upper.is_empty() {
                "BLOB".to_string()
            } else {
                upper
            }
        }
        Dialect::Postgres => crate::expected::normalize_postgres_type(sql_type, &upper),
        Dialect::Mysql => normalize_mysql_type(sql_type),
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
    fn native_generated_columns_are_not_removed_or_misidentified_as_renames() {
        for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
            let mut generated = make_column("doubled", "INTEGER", true);
            match dialect {
                Dialect::Postgres => {
                    generated.postgres = Some(crate::PostgresColumnInfo {
                        generated: Some(crate::PostgresGeneratedColumn {
                            expression: "qty * 2".into(),
                            stored: true,
                        }),
                        ..Default::default()
                    })
                }
                Dialect::Mysql => {
                    generated.mysql = Some(crate::MysqlColumnInfo {
                        generated: Some("GENERATED ALWAYS AS (qty * 2) STORED".into()),
                        ..Default::default()
                    })
                }
                Dialect::Sqlite => generated.sqlite_generated = Some("AS (qty * 2) STORED".into()),
            }
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(
                "items".into(),
                make_table(
                    "items",
                    vec![make_column("qty", "INTEGER", true), generated],
                ),
            );
            let mut expected = current.clone();
            expected.tables.get_mut("items").unwrap().columns.pop();
            assert!(schema_diff(&current, &expected).is_empty(), "{dialect:?}");
            expected
                .tables
                .get_mut("items")
                .unwrap()
                .columns
                .push(make_column("independent", "INTEGER", true));
            let diff = schema_diff(&current, &expected);
            assert!(
                matches!(diff.operations.as_slice(), [SchemaOperation::AddColumn { column, .. }] if column.name == "independent"),
                "{:?}",
                diff.operations
            );
        }
    }

    #[test]
    fn postgres_native_policy_changes_are_explicit_and_portable_models_preserve_them() {
        let mut column = make_column("label", "VARCHAR(12)", false);
        column.postgres = Some(crate::PostgresColumnInfo {
            collation: Some("pg_catalog.C".into()),
            ..Default::default()
        });
        let mut current = DatabaseSchema::new(Dialect::Postgres);
        current
            .tables
            .insert("items".into(), make_table("items", vec![column]));
        let mut expected = current.clone();
        expected.tables.get_mut("items").unwrap().columns[0].postgres = None;
        assert!(schema_diff(&current, &expected).is_empty());
        expected.tables.get_mut("items").unwrap().columns[0].sql_type = "TEXT".into();
        let diff = schema_diff(&current, &expected);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterColumnType { .. }]
        ));
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        assert!(ddl.generate_all(&diff.operations)[0].contains("COLLATE \"pg_catalog\".\"C\""));
        assert!(
            ddl.generate_rollback(&diff.operations)[0].contains("COLLATE \"pg_catalog\".\"C\"")
        );

        expected.tables.get_mut("items").unwrap().columns[0].postgres = Some(Default::default());
        let diff = schema_diff(&current, &expected);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::UnsupportedPostgresColumn { .. }]
        ));
        assert_eq!(
            ddl.generate_all(&diff.operations),
            [crate::ddl::UNSUPPORTED_POSTGRES_COLUMN]
        );
    }

    #[test]
    fn postgres_native_edits_fold_portable_fields_and_restore_complete_snapshots() {
        let mut column = make_column("label", "VARCHAR(12)", false);
        column.default = Some("'draft'".into());
        column.comment = Some("original".into());
        column.postgres = Some(crate::PostgresColumnInfo {
            collation: Some("pg_catalog.C".into()),
            ..Default::default()
        });
        let mut current = DatabaseSchema::new(Dialect::Postgres);
        current.tables.insert(
            "tenant.items".into(),
            make_table("tenant.items", vec![column]),
        );
        let mut expected = current.clone();
        let target = &mut expected.tables.get_mut("tenant.items").unwrap().columns[0];
        target.sql_type = "VARCHAR(40)".into();
        target.nullable = true;
        target.default = Some("'ready'".into());
        target.comment = Some("owner's label\\path".into());
        target.postgres.as_mut().unwrap().collation = Some("tenant.\"Fold.Case\"".into());
        let diff = schema_diff(&current, &expected);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterPostgresColumn { .. }]
        ));
        assert!(diff.has_destructive());
        assert!(schema_diff_with_policy(&current, &expected, DestructivePolicy::Skip).is_empty());
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        assert_eq!(
            ddl.generate_all(&diff.operations),
            [
                "ALTER TABLE \"tenant\".\"items\" ALTER COLUMN \"label\" DROP DEFAULT, ALTER COLUMN \"label\" TYPE VARCHAR(40) COLLATE \"tenant\".\"Fold.Case\", ALTER COLUMN \"label\" SET DEFAULT 'ready', ALTER COLUMN \"label\" DROP NOT NULL",
                "COMMENT ON COLUMN \"tenant\".\"items\".\"label\" IS E'owner''s label\\\\path'",
            ]
        );
        assert_eq!(
            ddl.generate_rollback(&diff.operations),
            [
                "ALTER TABLE \"tenant\".\"items\" ALTER COLUMN \"label\" DROP DEFAULT, ALTER COLUMN \"label\" TYPE VARCHAR(12) COLLATE \"pg_catalog\".\"C\", ALTER COLUMN \"label\" SET DEFAULT 'draft', ALTER COLUMN \"label\" SET NOT NULL",
                "COMMENT ON COLUMN \"tenant\".\"items\".\"label\" IS E'original'",
            ]
        );
        let mut state = current.clone();
        state.tables.insert(
            "tenant.items".into(),
            diff.operations[0].table_info_after().unwrap(),
        );
        assert!(schema_diff(&state, &expected).is_empty());
        state.tables.insert(
            "tenant.items".into(),
            diff.operations[0]
                .inverse()
                .unwrap()
                .table_info_after()
                .unwrap(),
        );
        assert!(schema_diff(&state, &current).is_empty());
    }

    #[test]
    fn postgres_comments_and_quoted_collation_aliases_preserve_omitted_native_policy() {
        let mut source = make_column("label", "TEXT", true);
        source.postgres = Some(crate::PostgresColumnInfo {
            collation: Some("pg_catalog.C".into()),
            ..Default::default()
        });
        source.comment = Some("preserved".into());
        let mut current = DatabaseSchema::new(Dialect::Postgres);
        current
            .tables
            .insert("items".into(), make_table("items", vec![source]));
        let mut expected = current.clone();
        expected.tables.get_mut("items").unwrap().columns[0]
            .postgres
            .as_mut()
            .unwrap()
            .collation = Some("\"pg_catalog\".\"C\"".into());
        assert!(schema_diff(&current, &expected).is_empty());
        let target = &mut expected.tables.get_mut("items").unwrap().columns[0];
        target.postgres = None;
        target.comment = None;
        assert!(schema_diff(&current, &expected).is_empty());
        expected.tables.get_mut("items").unwrap().columns[0].comment =
            Some("declared by model".into());
        let diff = schema_diff_with_policy(&current, &expected, DestructivePolicy::Skip);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterPostgresColumn { .. }]
        ));
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        assert_eq!(
            ddl.generate_all(&diff.operations),
            ["COMMENT ON COLUMN \"items\".\"label\" IS E'declared by model'"]
        );
        expected = current.clone();
        expected.tables.get_mut("items").unwrap().columns[0].comment = None;
        assert_eq!(
            ddl.generate_all(&schema_diff(&current, &expected).operations),
            ["COMMENT ON COLUMN \"items\".\"label\" IS NULL"]
        );
    }

    #[test]
    fn postgres_identity_definition_changes_preserve_ownership_and_have_exact_inverses() {
        let mut source = make_column("id", "BIGINT", false);
        source.auto_increment = true;
        source.postgres = Some(crate::PostgresColumnInfo {
            identity: Some(crate::PostgresIdentityInfo {
                always: true,
                start: 41,
                increment: 7,
                minimum: 3,
                maximum: 100_000,
                cache: 1,
                cycle: false,
            }),
            ..Default::default()
        });
        let mut current = DatabaseSchema::new(Dialect::Postgres);
        current
            .tables
            .insert("items".into(), make_table("items", vec![source]));
        let mut expected = current.clone();
        let target = &mut expected.tables.get_mut("items").unwrap().columns[0];
        target.sql_type = "SMALLINT".into();
        *target.postgres.as_mut().unwrap().identity.as_mut().unwrap() =
            crate::PostgresIdentityInfo {
                always: false,
                start: 60,
                increment: 5,
                minimum: 1,
                maximum: 1000,
                cache: 4,
                cycle: true,
            };
        let diff = schema_diff(&current, &expected);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterPostgresColumn { .. }]
        ));
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        let up = ddl.generate_all(&diff.operations);
        assert_eq!(up.len(), 2, "{up:?}");
        assert!(
            up[0].contains(
                "SET MINVALUE 1 SET MAXVALUE 1000 SET START WITH 60 SET CACHE 4 SET CYCLE"
            )
        );
        assert!(!up[0].contains(" TYPE "));
        assert!(up[1].contains("ALTER COLUMN \"id\" TYPE SMALLINT"));
        assert!(up[1].contains("SET GENERATED BY DEFAULT"));
        let down = ddl.generate_rollback(&diff.operations);
        assert_eq!(down.len(), 1, "{down:?}");
        assert!(down[0].contains("TYPE BIGINT"));
        assert!(down[0].contains("SET GENERATED ALWAYS SET INCREMENT BY 7 SET MINVALUE 3 SET MAXVALUE 100000 SET START WITH 41 SET CACHE 1 SET NO CYCLE"));
        for sql in up.iter().chain(&down) {
            assert!(
                !sql.contains("RESTART")
                    && !sql.contains("setval")
                    && !sql.contains("DROP IDENTITY")
                    && !sql.contains("CREATE SEQUENCE"),
                "{sql}"
            );
        }
        let mut state = current.clone();
        state.tables.insert(
            "items".into(),
            diff.operations[0].table_info_after().unwrap(),
        );
        assert!(schema_diff(&state, &expected).is_empty());
        state.tables.insert(
            "items".into(),
            diff.operations[0]
                .inverse()
                .unwrap()
                .table_info_after()
                .unwrap(),
        );
        assert!(schema_diff(&state, &current).is_empty());
        for policy in [None, Some(Default::default())] {
            let mut portable = current.clone();
            let column = &mut portable.tables.get_mut("items").unwrap().columns[0];
            column.postgres = policy;
            column.auto_increment = false;
            if column.postgres.is_none() {
                assert!(schema_diff(&current, &portable).is_empty());
            } else {
                assert!(matches!(
                    schema_diff(&current, &portable).operations.as_slice(),
                    [SchemaOperation::UnsupportedPostgresColumn { .. }]
                ));
            }
        }
    }

    #[test]
    fn postgres_native_policy_and_checks_survive_table_rename_ordering() {
        let mut column = make_column("label", "TEXT", true);
        column.postgres = Some(crate::PostgresColumnInfo {
            collation: Some("pg_catalog.C".into()),
            ..Default::default()
        });
        let mut table = make_table("tenant.before", vec![column]);
        table.check_constraints.push(CheckConstraintInfo {
            name: Some("nonempty".into()),
            expression: "label <> ''".into(),
        });
        let mut current = DatabaseSchema::new(Dialect::Postgres);
        current.tables.insert(table.name.clone(), table.clone());
        table.name = "tenant.after".into();
        table.columns[0].postgres.as_mut().unwrap().collation = Some("tenant.fold".into());
        let mut expected = DatabaseSchema::new(Dialect::Postgres);
        expected.tables.insert(table.name.clone(), table);
        let diff = schema_diff(&current, &expected);
        assert!(matches!(diff.operations.as_slice(), [
            SchemaOperation::AlterCheckConstraints { table_info: before, .. },
            SchemaOperation::AlterPostgresColumn { table_info: source, .. },
            SchemaOperation::RenameTable { .. },
            SchemaOperation::AlterCheckConstraints { table_info: after, .. },
        ] if before.name == "tenant.before" && source.name == "tenant.before" && after.name == "tenant.after"));
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        assert!(
            ddl.generate_all(&diff.operations)
                .last()
                .unwrap()
                .starts_with("ALTER TABLE \"tenant\".\"after\" ADD CONSTRAINT")
        );
        let down = ddl.generate_rollback(&diff.operations);
        assert!(
            down.first()
                .unwrap()
                .starts_with("ALTER TABLE \"tenant\".\"after\" DROP CONSTRAINT")
        );
        assert!(
            down.last()
                .unwrap()
                .starts_with("ALTER TABLE \"tenant\".\"before\" ADD CONSTRAINT")
        );
    }

    #[test]
    fn mysql_explicit_native_policy_changes_fold_portable_edits_and_reverse() {
        let mut changes = Vec::new();
        for (sql_type, native) in [
            (
                "VARCHAR(20)",
                crate::MysqlColumnInfo {
                    character_set: Some("utf8mb4".into()),
                    collation: Some("utf8mb4_bin".into()),
                    ..Default::default()
                },
            ),
            (
                "DATETIME(6)",
                crate::MysqlColumnInfo {
                    on_update: Some("CURRENT_TIMESTAMP(6)".into()),
                    ..Default::default()
                },
            ),
            (
                "INTEGER",
                crate::MysqlColumnInfo {
                    invisible: true,
                    ..Default::default()
                },
            ),
        ] {
            let mut base = make_column("amount", sql_type, false);
            base.mysql = Some(if sql_type.starts_with("VARCHAR") {
                crate::MysqlColumnInfo {
                    character_set: Some("latin1".into()),
                    collation: Some("latin1_bin".into()),
                    ..Default::default()
                }
            } else {
                Default::default()
            });
            let mut changed = base.clone();
            changed.mysql = Some(native);
            changed.nullable = true;
            changed.default = Some(if sql_type.starts_with("VARCHAR") {
                "'ready'".into()
            } else if sql_type.starts_with("DATETIME") {
                "CURRENT_TIMESTAMP(6)".into()
            } else {
                "7".into()
            });
            changed.comment = Some("owner's value".into());
            if sql_type.starts_with("VARCHAR") {
                changed.sql_type = "VARCHAR(40)".into();
            }
            changes.push((base, changed));
        }
        let base = make_column("amount", "INTEGER", false);
        let mut comment = base.clone();
        comment.mysql = Some(Default::default());
        comment.comment = Some("native contract".into());
        changes.push((base, comment));

        let ddl = crate::generator_for_dialect(Dialect::Mysql);
        for (base, changed) in changes {
            for (before, after) in [(base.clone(), changed.clone()), (changed, base.clone())] {
                let mut current = DatabaseSchema::new(Dialect::Mysql);
                let keyed = before.primary_key;
                let mut table = make_table(
                    "items",
                    vec![before, make_column("quantity", "INTEGER", true)],
                );
                if keyed {
                    table.primary_key.push("amount".into());
                }
                current.tables.insert("items".into(), table);
                let mut expected = current.clone();
                let mut target = after;
                target.mysql.get_or_insert_with(Default::default);
                expected.tables.get_mut("items").unwrap().columns[0] = target;
                let diff = schema_diff(&current, &expected);
                assert!(matches!(
                    diff.operations.as_slice(),
                    [SchemaOperation::AlterMysqlColumn { table_info, from, to }]
                        if table_info.name == "items" && from.name == "amount" && to.name == "amount"
                ));
                let up = ddl.generate_all(&diff.operations);
                let down = ddl.generate_rollback(&diff.operations);
                assert_eq!(up.len(), 1);
                assert_eq!(down.len(), 1);
                assert!(
                    up[0].starts_with("ALTER TABLE `items` MODIFY COLUMN `amount` "),
                    "{up:?}"
                );
                assert!(
                    down[0].starts_with("ALTER TABLE `items` MODIFY COLUMN `amount` "),
                    "{down:?}"
                );
                let mut simulated = current.clone();
                simulated.tables.insert(
                    "items".into(),
                    diff.operations[0].table_info_after().unwrap(),
                );
                assert!(schema_diff(&simulated, &expected).is_empty());
                let inverse = diff.operations[0].inverse().unwrap();
                simulated
                    .tables
                    .insert("items".into(), inverse.table_info_after().unwrap());
                assert!(schema_diff(&simulated, &current).is_empty());
            }
        }
    }

    #[test]
    fn mysql_policy_matching_normalizes_catalog_spelling_without_hiding_changes() {
        let mut stamp = make_column("stamp", "DATETIME", true);
        stamp.mysql = Some(crate::MysqlColumnInfo {
            on_update: Some("CURRENT_TIMESTAMP".into()),
            ..Default::default()
        });
        let mut label = make_column("label", "VARCHAR(20)", true);
        label.mysql = Some(crate::MysqlColumnInfo {
            character_set: Some("utf8mb4".into()),
            collation: Some("utf8mb4_bin".into()),
            ..Default::default()
        });
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        current
            .tables
            .insert("items".into(), make_table("items", vec![stamp, label]));
        for update in [
            "current_timestamp",
            "CURRENT_TIMESTAMP()",
            "CURRENT_TIMESTAMP(0)",
        ] {
            let mut expected = current.clone();
            let columns = &mut expected.tables.get_mut("items").unwrap().columns;
            columns[0].mysql.as_mut().unwrap().on_update = Some(update.into());
            columns[1].mysql.as_mut().unwrap().character_set = Some("UTF8MB4".into());
            columns[1].mysql.as_mut().unwrap().collation = Some("UTF8MB4_BIN".into());
            assert!(schema_diff(&current, &expected).is_empty(), "{update}");
            expected.tables.get_mut("items").unwrap().columns[1].comment =
                Some("updated comment".into());
            let diff = schema_diff(&current, &expected);
            assert!(matches!(
                diff.operations.as_slice(),
                [SchemaOperation::AlterMysqlColumn { .. }]
            ));
            assert!(
                !diff.has_destructive(),
                "identifier spelling must not request a character conversion"
            );
        }
        let mut invalid = current.clone();
        invalid.tables.get_mut("items").unwrap().columns[0]
            .mysql
            .as_mut()
            .unwrap()
            .on_update = Some("unsupported_clock()".into());
        assert!(matches!(
            schema_diff(&current, &invalid).operations.as_slice(),
            [SchemaOperation::UnsupportedMysqlColumn { .. }]
        ));
    }

    #[test]
    fn mysql_generation_allocation_and_unknown_character_resets_still_refuse_whole_scripts() {
        let mut base = make_column("amount", "INTEGER", false);
        base.mysql = Some(Default::default());
        let mut generated = base.clone();
        generated.mysql.as_mut().unwrap().generated =
            Some("GENERATED ALWAYS AS (quantity * 2) STORED".into());
        let mut allocated = base.clone();
        allocated.auto_increment = true;
        let mut text = make_column("amount", "VARCHAR(20)", true);
        text.mysql = Some(crate::MysqlColumnInfo {
            character_set: Some("utf8mb4".into()),
            collation: Some("utf8mb4_bin".into()),
            ..Default::default()
        });
        let mut unspecified_text = text.clone();
        unspecified_text.mysql = Some(Default::default());
        for (before, after) in [
            (base.clone(), generated.clone()),
            (generated, base.clone()),
            (base.clone(), allocated.clone()),
            (allocated, base),
            (text, unspecified_text),
        ] {
            let mut current = DatabaseSchema::new(Dialect::Mysql);
            current.tables.insert(
                "items".into(),
                make_table(
                    "items",
                    vec![before, make_column("quantity", "INTEGER", true)],
                ),
            );
            let mut expected = current.clone();
            expected.tables.get_mut("items").unwrap().columns[0] = after;
            let diff = schema_diff(&current, &expected);
            assert!(matches!(
                diff.operations.as_slice(),
                [SchemaOperation::UnsupportedMysqlColumn { .. }]
            ));
            let ddl = crate::generator_for_dialect(Dialect::Mysql);
            let mut ops = vec![SchemaOperation::AddColumn {
                table: "items".into(),
                column: make_column("independent", "INTEGER", true),
            }];
            ops.extend(diff.operations);
            assert_eq!(
                ddl.generate_all(&ops),
                [crate::ddl::UNSUPPORTED_MYSQL_COLUMN]
            );
            assert_eq!(ddl.generate_rollback(&ops), [crate::ddl::IRREVERSIBLE_DOWN]);
        }
    }

    #[test]
    fn mysql_portable_column_changes_preserve_native_policy_and_inverse_definitions() {
        let mut column = make_column("label", "VARCHAR(12)", false);
        column.mysql = Some(crate::MysqlColumnInfo {
            character_set: Some("utf8mb4".into()),
            collation: Some("utf8mb4_bin".into()),
            invisible: true,
            ..Default::default()
        });
        column.comment = Some("stored label".into());
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        current
            .tables
            .insert("items".into(), make_table("items", vec![column]));
        let mut expected = current.clone();
        let target = &mut expected.tables.get_mut("items").unwrap().columns[0];
        target.mysql = None;
        target.comment = None;
        assert!(schema_diff(&current, &expected).is_empty());

        expected.tables.get_mut("items").unwrap().columns[0].sql_type = "VARCHAR(40)".into();
        let diff = schema_diff(&current, &expected);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterColumnType { .. }]
        ));
        let ddl = crate::generator_for_dialect(Dialect::Mysql);
        for sql in [
            ddl.generate_all(&diff.operations),
            ddl.generate_rollback(&diff.operations),
        ] {
            assert_eq!(sql.len(), 1);
            assert!(sql[0].contains("COLLATE `utf8mb4_bin`"), "{}", sql[0]);
            assert!(sql[0].contains("INVISIBLE"), "{}", sql[0]);
            assert!(sql[0].contains("COMMENT"), "{}", sql[0]);
        }
    }

    #[test]
    fn mysql_models_requesting_new_generated_keys_cannot_report_convergence() {
        let mut key = make_column("id", "BIGINT", false);
        key.primary_key = true;
        let mut table = make_table("items", vec![key]);
        table.primary_key.push("id".into());
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        current.tables.insert("items".into(), table);
        let mut expected = current.clone();
        expected.tables.get_mut("items").unwrap().columns[0].auto_increment = true;
        for policy in [
            DestructivePolicy::Skip,
            DestructivePolicy::Warn,
            DestructivePolicy::Allow,
        ] {
            let diff = schema_diff_with_policy(&current, &expected, policy);
            assert!(matches!(
                diff.operations.as_slice(),
                [SchemaOperation::UnsupportedMysqlColumn { .. }]
            ));
            assert_eq!(
                crate::generator_for_dialect(Dialect::Mysql).generate_all(&diff.operations),
                [crate::ddl::UNSUPPORTED_MYSQL_COLUMN]
            );
        }
        // Omission in portable metadata keeps an existing native allocator.
        assert!(schema_diff(&expected, &current).is_empty());
    }

    #[test]
    fn mysql_model_comments_are_explicit_even_without_native_metadata() {
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        let mut source = make_column("label", "VARCHAR(20)", true);
        source.mysql = Some(crate::MysqlColumnInfo {
            character_set: Some("utf8mb4".into()),
            collation: Some("utf8mb4_bin".into()),
            ..Default::default()
        });
        current
            .tables
            .insert("items".into(), make_table("items", vec![source]));
        let mut expected = current.clone();
        expected.tables.get_mut("items").unwrap().columns[0].mysql = None;
        expected.tables.get_mut("items").unwrap().columns[0].comment =
            Some("declared by the model".into());
        let diff = schema_diff(&current, &expected);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterMysqlColumn { .. }]
        ));
        let ddl = crate::generator_for_dialect(Dialect::Mysql);
        let sql = ddl.generate_all(&diff.operations);
        assert_eq!(
            sql,
            [
                "ALTER TABLE `items` MODIFY COLUMN `label` VARCHAR(20) CHARACTER SET `utf8mb4` COLLATE `utf8mb4_bin` NULL COMMENT 'declared by the model'"
            ]
        );
        let mut live = current.clone();
        live.tables.insert(
            "items".into(),
            diff.operations[0].table_info_after().unwrap(),
        );
        let mut portable = current.clone();
        portable.tables.get_mut("items").unwrap().columns[0].mysql = None;
        assert!(schema_diff(&live, &portable).is_empty());

        // An empty comment and an absent comment have the same native value.
        expected.tables.get_mut("items").unwrap().columns[0].comment = Some(String::new());
        assert!(schema_diff(&current, &expected).is_empty());
        expected.tables.get_mut("items").unwrap().columns[0].mysql =
            current.tables["items"].columns[0].mysql.clone();
        assert!(schema_diff(&current, &expected).is_empty());
    }

    #[test]
    fn native_policy_changes_cannot_hide_behind_column_or_table_rename_detection() {
        for dialect in [Dialect::Mysql, Dialect::Postgres] {
            let mut column = make_column("old_name", "TEXT", true);
            match dialect {
                Dialect::Mysql => {
                    column.mysql = Some(crate::MysqlColumnInfo {
                        character_set: Some("utf8mb4".into()),
                        collation: Some("utf8mb4_bin".into()),
                        ..Default::default()
                    })
                }
                Dialect::Postgres => {
                    column.postgres = Some(crate::PostgresColumnInfo {
                        collation: Some("pg_catalog.default".into()),
                        ..Default::default()
                    })
                }
                Dialect::Sqlite => unreachable!(),
            }
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(
                "items".into(),
                make_table(
                    "items",
                    vec![column, make_column("visible", "INTEGER", true)],
                ),
            );
            for rename_table in [false, true] {
                let mut expected = current.clone();
                if rename_table {
                    let mut table = expected.tables.remove("items").unwrap();
                    table.name = "renamed_items".into();
                    expected.tables.insert(table.name.clone(), table);
                } else {
                    expected.tables.get_mut("items").unwrap().columns[0].name = "new_name".into();
                }
                let target = &mut expected.tables.values_mut().next().unwrap().columns[0];
                match dialect {
                    Dialect::Mysql => target.mysql.as_mut().unwrap().invisible = true,
                    Dialect::Postgres => {
                        target.postgres.as_mut().unwrap().collation = Some("pg_catalog.C".into())
                    }
                    Dialect::Sqlite => unreachable!(),
                }
                let diff = schema_diff(&current, &expected);
                let ddl = crate::generator_for_dialect(dialect);
                let sql = ddl.generate_all(&diff.operations);
                if dialect == Dialect::Mysql {
                    assert_eq!(sql.len(), 2, "{sql:?}");
                    assert!(
                        sql[0].starts_with("ALTER TABLE `items` MODIFY COLUMN `old_name` "),
                        "{sql:?}"
                    );
                    assert!(sql[0].contains("INVISIBLE"));
                    let down = ddl.generate_rollback(&diff.operations);
                    assert_eq!(down.len(), 2, "{down:?}");
                    assert!(
                        down[1].starts_with("ALTER TABLE `items` MODIFY COLUMN `old_name` "),
                        "{down:?}"
                    );
                    assert!(!down[1].contains("INVISIBLE"));
                } else {
                    assert_eq!(sql.len(), 2, "{sql:?}");
                    assert_eq!(
                        sql[0],
                        "ALTER TABLE \"items\" ALTER COLUMN \"old_name\" TYPE TEXT COLLATE \"pg_catalog\".\"C\""
                    );
                    let down = ddl.generate_rollback(&diff.operations);
                    assert_eq!(down.len(), 2, "{down:?}");
                    assert_eq!(
                        down[1],
                        "ALTER TABLE \"items\" ALTER COLUMN \"old_name\" TYPE TEXT COLLATE \"pg_catalog\".\"default\""
                    );
                }
                assert!(diff.operations.iter().any(|op| matches!(
                    op,
                    SchemaOperation::RenameTable { .. } | SchemaOperation::RenameColumn { .. }
                )));
            }
        }
    }

    #[test]
    fn default_postgres_catalog_attributes_do_not_disable_plain_column_renames() {
        for collation in [
            None,
            Some("pg_catalog.default".into()),
            Some("pg_catalog.C".into()),
        ] {
            let complete = collation.is_some();
            let mut column = make_column("old_name", "TEXT", true);
            column.postgres = Some(crate::PostgresColumnInfo {
                collation,
                ..Default::default()
            });
            let mut current = DatabaseSchema::new(Dialect::Postgres);
            current
                .tables
                .insert("items".into(), make_table("items", vec![column]));
            let mut expected = current.clone();
            expected.tables.get_mut("items").unwrap().columns[0].name = "new_name".into();
            expected.tables.get_mut("items").unwrap().columns[0].postgres = None;
            assert!(
                matches!(schema_diff(&current, &expected).operations.as_slice(),
                [SchemaOperation::RenameColumn { from, to, .. }] if from == "old_name" && to == "new_name")
            );

            expected.tables.get_mut("items").unwrap().columns[0].postgres =
                Some(crate::PostgresColumnInfo {
                    collation: Some("app.changed".into()),
                    ..Default::default()
                });
            let diff = schema_diff(&current, &expected);
            if complete {
                assert!(matches!(
                    diff.operations.as_slice(),
                    [
                        SchemaOperation::AlterPostgresColumn { .. },
                        SchemaOperation::RenameColumn { .. }
                    ]
                ));
                assert_eq!(
                    crate::generator_for_dialect(Dialect::Postgres)
                        .generate_all(&diff.operations)
                        .len(),
                    2
                );
            } else {
                assert!(
                    diff.operations
                        .iter()
                        .any(|op| matches!(op, SchemaOperation::UnsupportedPostgresColumn { .. }))
                );
                assert_eq!(
                    crate::generator_for_dialect(Dialect::Postgres).generate_all(&diff.operations),
                    [crate::ddl::UNSUPPORTED_POSTGRES_COLUMN]
                );
            }
        }
    }

    #[test]
    fn native_unique_changes_preserve_complete_rollback_and_constraint_multiplicity() {
        let unique = UniqueConstraintInfo {
            name: Some("tenant_email".into()),
            columns: vec!["email".into()],
            postgres: Some(crate::PostgresUniqueInfo {
                nulls_not_distinct: true,
                included_columns: vec!["payload".into()],
                deferrable: true,
                initially_deferred: true,
                storage_parameters: [("fillfactor".into(), "70".into())].into(),
            }),
            sqlite_key_collations: vec![],
        };
        let mut table = make_table(
            "accounts",
            vec![
                make_column("email", "TEXT", true),
                make_column("payload", "TEXT", true),
            ],
        );
        table.unique_constraints.push(unique);
        let mut current = DatabaseSchema::new(Dialect::Postgres);
        current.tables.insert(table.name.clone(), table);
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        for change in 0..4 {
            let mut desired = current.clone();
            let options = desired
                .tables
                .get_mut("accounts")
                .unwrap()
                .unique_constraints[0]
                .postgres
                .as_mut()
                .unwrap();
            match change {
                0 => options.nulls_not_distinct = false,
                1 => options.included_columns.clear(),
                2 => {
                    options.deferrable = false;
                    options.initially_deferred = false;
                }
                _ => {
                    options
                        .storage_parameters
                        .insert("fillfactor".into(), "80".into());
                }
            }
            let operations = schema_diff(&current, &desired).operations;
            assert!(matches!(
                operations.as_slice(),
                [
                    SchemaOperation::DropUnique { .. },
                    SchemaOperation::AddUnique { .. }
                ]
            ));
            let down = ddl.generate_rollback(&operations).join("\n");
            assert!(down.contains("NULLS NOT DISTINCT"));
            assert!(down.contains("INCLUDE"));
            assert!(down.contains("INITIALLY DEFERRED"));
            assert!(down.contains("E'70'"));
            let mut applied = current.clone();
            for operation in &operations {
                apply_op_to_table_info(applied.tables.get_mut("accounts").unwrap(), operation);
            }
            assert!(schema_diff(&applied, &desired).is_empty());
            for operation in operations.iter().rev() {
                apply_op_to_table_info(
                    applied.tables.get_mut("accounts").unwrap(),
                    &operation.inverse().unwrap(),
                );
            }
            assert!(schema_diff(&applied, &current).is_empty());
        }
        let mut ordinary = current.clone();
        ordinary
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints[0]
            .postgres = None;
        let mut defaults = ordinary.clone();
        defaults
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints[0]
            .postgres = Some(crate::PostgresUniqueInfo::default());
        assert!(schema_diff(&ordinary, &defaults).is_empty());
        let mut duplicate = current.clone();
        let constraints = &mut duplicate
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints;
        let mut second = constraints[0].clone();
        second.name = Some("second_independent_unique".into());
        constraints.push(second);
        assert_eq!(schema_diff(&current, &duplicate).operations.len(), 1);
        assert_eq!(schema_diff(&duplicate, &current).operations.len(), 1);

        let mut renamed = current.tables["accounts"].clone();
        apply_op_to_table_info(
            &mut renamed,
            &SchemaOperation::RenameColumn {
                table: "accounts".into(),
                from: "payload".into(),
                to: "body".into(),
            },
        );
        assert_eq!(
            renamed.unique_constraints[0]
                .postgres
                .as_ref()
                .unwrap()
                .included_columns,
            ["body"]
        );
        // PostgreSQL drops the backing constraint even when only an INCLUDE
        // column is removed, as it does for a unique key column.
        for column in ["email", "payload"] {
            let mut dropped = current.tables["accounts"].clone();
            apply_op_to_table_info(
                &mut dropped,
                &SchemaOperation::DropColumn {
                    table: "accounts".into(),
                    column: column.into(),
                    table_info: None,
                },
            );
            assert!(dropped.unique_constraints.is_empty());
        }
    }

    #[test]
    fn sqlite_column_collations_rebuild_and_reverse_mixed_and_renamed_migrations() {
        for case in 0..4 {
            let mut code = make_column("code", "TEXT", true);
            code.sqlite_collation = Some("NOCASE".into());
            if case == 1 {
                code.sqlite_generated = Some("AS (payload) VIRTUAL".into());
            }
            let mut table =
                make_table("accounts", vec![make_column("payload", "TEXT", true), code]);
            table.unique_constraints.push(UniqueConstraintInfo {
                name: Some("sqlite_autoindex_accounts_1".into()),
                columns: vec!["code".into()],
                postgres: None,
                sqlite_key_collations: vec![Some("BINARY".into())],
            });
            let mut current = DatabaseSchema::new(Dialect::Sqlite);
            current.tables.insert(table.name.clone(), table.clone());
            table.columns[1].sqlite_collation = Some("RTRIM".into());
            table.unique_constraints[0].sqlite_key_collations = vec![None];
            if case == 1 {
                table.columns[1].sqlite_generated = Some("AS (lower(payload)) VIRTUAL".into());
            } else if case == 2 {
                table.name = "customers".into();
            } else if case == 3 {
                table.columns[1].name = "handle".into();
                table.unique_constraints[0].columns[0] = "handle".into();
            }
            let mut expected = DatabaseSchema::new(Dialect::Sqlite);
            expected.tables.insert(table.name.clone(), table);
            let diff = schema_diff(&current, &expected);
            assert!(diff.operations.iter().any(|operation| matches!(
                operation,
                SchemaOperation::AlterSqliteColumnCollation { .. }
            )));
            if case == 2 {
                assert!(
                    diff.operations
                        .iter()
                        .any(|operation| matches!(operation, SchemaOperation::RenameTable { .. }))
                );
            } else if case == 3 {
                assert!(
                    diff.operations
                        .iter()
                        .any(|operation| matches!(operation, SchemaOperation::RenameColumn { .. }))
                );
            }
            let after = diff.operations.last().unwrap().table_info_after().unwrap();
            let mut applied = DatabaseSchema::new(Dialect::Sqlite);
            applied.tables.insert(after.name.clone(), after);
            assert!(schema_diff(&applied, &expected).is_empty(), "case {case}");
            let ddl = crate::generator_for_dialect(Dialect::Sqlite);
            let up = ddl.generate_all(&diff.operations).join(";\n");
            let down = ddl.generate_rollback(&diff.operations).join(";\n");
            assert!(up.contains("COLLATE \"RTRIM\""), "{up}");
            assert!(down.contains("COLLATE \"NOCASE\""), "{down}");
            assert!(!up.contains("__sqlmodel_unsupported"), "{up}");
            assert!(!down.contains("__sqlmodel_unsupported"), "{down}");
            assert!(!down.contains(crate::ddl::IRREVERSIBLE_DOWN), "{down}");
        }
    }

    #[test]
    fn sqlite_column_collations_preserve_omission_and_compare_future_unique_defaults() {
        let mut code = make_column("code", "TEXT", true);
        code.sqlite_collation = Some("NOCASE".into());
        let table = make_table("accounts", vec![code]);
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(table.name.clone(), table);
        for collation in [None, Some("nocase")] {
            let mut expected = current.clone();
            expected.tables.get_mut("accounts").unwrap().columns[0].sqlite_collation =
                collation.map(str::to_owned);
            assert!(schema_diff(&current, &expected).is_empty());
        }
        let mut expected = current.clone();
        expected.tables.get_mut("accounts").unwrap().columns[0].sqlite_collation =
            Some("BINARY".into());
        let diff = schema_diff(&current, &expected);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterSqliteColumnCollation { .. }]
        ));
        let inverse = diff.operations[0].inverse().unwrap();
        assert_eq!(
            inverse.table_info_after().unwrap().columns[0]
                .sqlite_collation
                .as_deref(),
            Some("NOCASE")
        );
        assert!(diff.operations[0].is_destructive());

        // Compare each key against the future column default: retaining a
        // fixed policy and explicitly requesting inheritance are distinct edits.
        for (source, target) in [
            (vec![Some("NOCASE".into())], vec![None]),
            (vec![None], vec![Some("NOCASE".into())]),
        ] {
            let mut before = current.clone();
            before
                .tables
                .get_mut("accounts")
                .unwrap()
                .unique_constraints
                .push(UniqueConstraintInfo {
                    name: Some("sqlite_autoindex_accounts_1".into()),
                    columns: vec!["code".into()],
                    postgres: None,
                    sqlite_key_collations: source,
                });
            let mut wanted = before.clone();
            let table = wanted.tables.get_mut("accounts").unwrap();
            table.columns[0].sqlite_collation = Some("BINARY".into());
            table.unique_constraints[0].sqlite_key_collations = target;
            let changes = schema_diff(&before, &wanted);
            assert!(matches!(
                changes.operations.as_slice(),
                [
                    SchemaOperation::DropUnique { .. },
                    SchemaOperation::AlterSqliteColumnCollation { .. },
                    SchemaOperation::AddUnique { .. },
                ]
            ));
            let after = changes
                .operations
                .last()
                .unwrap()
                .table_info_after()
                .unwrap();
            let mut applied = DatabaseSchema::new(Dialect::Sqlite);
            applied.tables.insert(after.name.clone(), after);
            assert!(schema_diff(&applied, &wanted).is_empty());
        }
    }

    #[test]
    fn sqlite_generated_replacement_and_unique_reset_keep_omitted_column_collation() {
        let mut code = make_column("code", "TEXT", true);
        code.sqlite_collation = Some("NOCASE".into());
        code.sqlite_generated = Some("AS (payload) VIRTUAL".into());
        let mut table = make_table("accounts", vec![make_column("payload", "TEXT", true), code]);
        table.unique_constraints.push(UniqueConstraintInfo {
            name: Some("sqlite_autoindex_accounts_1".into()),
            columns: vec!["code".into()],
            postgres: None,
            sqlite_key_collations: vec![Some("BINARY".into())],
        });
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(table.name.clone(), table);
        let mut expected = current.clone();
        let target = expected.tables.get_mut("accounts").unwrap();
        target.columns[1].sqlite_generated = Some("AS (lower(payload)) VIRTUAL".into());
        target.columns[1].sqlite_collation = None;
        target.unique_constraints[0].sqlite_key_collations = vec![None];
        let diff = schema_diff(&current, &expected);
        assert!(matches!(
            diff.operations.as_slice(),
            [
                SchemaOperation::DropUnique { .. },
                SchemaOperation::AlterSqliteGeneratedColumn { .. },
                SchemaOperation::AddUnique { .. }
            ]
        ));
        let after = diff.operations.last().unwrap().table_info_after().unwrap();
        assert_eq!(
            after.column("code").unwrap().sqlite_collation.as_deref(),
            Some("NOCASE")
        );
        assert_eq!(after.unique_constraints[0].sqlite_key_collations, [None]);
        let mut applied = current.clone();
        applied.tables.insert(after.name.clone(), after);
        assert!(schema_diff(&applied, &expected).is_empty());
    }

    #[test]
    fn sqlite_unique_collations_distinguish_omission_explicit_reset_and_equivalence() {
        let mut code = make_column("code", "TEXT", false);
        code.sqlite_collation = Some("RTRIM".into());
        let mut table = make_table(
            "accounts",
            vec![make_column("tenant", "INTEGER", false), code],
        );
        table.unique_constraints.push(UniqueConstraintInfo {
            name: Some("sqlite_autoindex_accounts_1".into()),
            columns: vec!["tenant".into(), "code".into()],
            postgres: None,
            sqlite_key_collations: vec![None, Some("BINARY".into())],
        });
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(table.name.clone(), table);
        let mut omitted = current.clone();
        omitted
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints[0]
            .sqlite_key_collations
            .clear();
        assert!(schema_diff(&current, &omitted).is_empty());

        let mut equivalent = current.clone();
        equivalent
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints[0]
            .sqlite_key_collations = vec![Some("binary".into()), Some("binary".into())];
        assert!(schema_diff(&current, &equivalent).is_empty());

        for policy in [vec![None, Some("NOCASE".into())], vec![None, None]] {
            let mut expected = current.clone();
            expected
                .tables
                .get_mut("accounts")
                .unwrap()
                .unique_constraints[0]
                .sqlite_key_collations = policy;
            let diff = schema_diff(&current, &expected);
            assert!(matches!(
                diff.operations.as_slice(),
                [
                    SchemaOperation::DropUnique { .. },
                    SchemaOperation::AddUnique { .. }
                ]
            ));
            let mut applied = current.clone();
            for operation in &diff.operations {
                apply_op_to_table_info(applied.tables.get_mut("accounts").unwrap(), operation);
            }
            assert!(schema_diff(&applied, &expected).is_empty());
            for operation in diff.operations.iter().rev() {
                apply_op_to_table_info(
                    applied.tables.get_mut("accounts").unwrap(),
                    &operation.inverse().unwrap(),
                );
            }
            assert!(schema_diff(&applied, &current).is_empty());
        }

        let mut inherited = current.clone();
        inherited
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints[0]
            .sqlite_key_collations
            .clear();
        let mut explicit = inherited.clone();
        explicit
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints[0]
            .sqlite_key_collations = vec![None, Some("rtrim".into())];
        assert!(schema_diff(&inherited, &explicit).is_empty());
    }

    #[test]
    fn sqlite_omitted_unique_policy_does_not_consume_an_explicit_native_match() {
        let mut table = make_table("accounts", vec![make_column("code", "TEXT", false)]);
        for (number, collation) in [(1, "NOCASE"), (2, "RTRIM")] {
            table.unique_constraints.push(UniqueConstraintInfo {
                name: Some(format!("sqlite_autoindex_accounts_{number}")),
                columns: vec!["code".into()],
                postgres: None,
                sqlite_key_collations: vec![Some(collation.into())],
            });
        }
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(table.name.clone(), table);
        let mut expected = current.clone();
        let constraints = &mut expected
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints;
        constraints[0].sqlite_key_collations.clear();
        constraints[1].sqlite_key_collations = vec![Some("NOCASE".into())];
        assert!(schema_diff(&current, &expected).is_empty());
    }

    #[test]
    fn sqlite_inline_unique_additions_have_distinct_reversible_snapshot_identities() {
        let unique = |name: Option<&str>, collation: &str| UniqueConstraintInfo {
            name: name.map(String::from),
            columns: vec!["code".into()],
            postgres: None,
            sqlite_key_collations: vec![Some(collation.into())],
        };
        let table = make_table("accounts", vec![make_column("code", "TEXT", false)]);
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(table.name.clone(), table);
        let mut desired = current.clone();
        desired
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints = vec![unique(None, "NOCASE"), unique(None, "RTRIM")];
        let diff = schema_diff(&current, &desired);
        assert_eq!(diff.operations.len(), 2);
        let after = diff.operations.last().unwrap().table_info_after().unwrap();
        assert_eq!(after.unique_constraints.len(), 2);
        let identities: HashSet<_> = after
            .unique_constraints
            .iter()
            .map(|constraint| constraint.name.as_ref().unwrap())
            .collect();
        assert_eq!(identities.len(), 2);
        let mut applied = current.clone();
        for operation in &diff.operations {
            apply_op_to_table_info(applied.tables.get_mut("accounts").unwrap(), operation);
        }
        assert!(schema_diff(&applied, &desired).is_empty());
        for operation in diff.operations.iter().rev() {
            apply_op_to_table_info(
                applied.tables.get_mut("accounts").unwrap(),
                &operation.inverse().unwrap(),
            );
        }
        assert!(schema_diff(&applied, &current).is_empty());

        // A new policy's requested name can also belong to a surviving
        // constraint. Omitted native policy prefers its existing named owner.
        current
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints = vec![unique(Some("a"), "NOCASE"), unique(Some("b"), "RTRIM")];
        let mut desired = current.clone();
        let constraints = &mut desired
            .tables
            .get_mut("accounts")
            .unwrap()
            .unique_constraints;
        constraints[0].sqlite_key_collations = vec![Some("BINARY".into())];
        constraints[1].sqlite_key_collations.clear();
        let diff = schema_diff(&current, &desired);
        let after = diff.operations.last().unwrap().table_info_after().unwrap();
        assert_eq!(after.unique_constraints.len(), 2);
        assert!(
            after
                .unique_constraints
                .iter()
                .any(|constraint| constraint.name.as_deref() == Some("b")
                    && constraint.sqlite_key_collations == [Some("RTRIM".into())])
        );
        assert!(
            after
                .unique_constraints
                .iter()
                .any(|constraint| constraint.name.as_deref() != Some("b")
                    && constraint.sqlite_key_collations == [Some("BINARY".into())])
        );
    }

    #[test]
    fn sqlite_native_unique_replacement_survives_table_rename_detection() {
        let mut table = make_table("accounts", vec![make_column("code", "TEXT", false)]);
        table.unique_constraints.push(UniqueConstraintInfo {
            name: Some("sqlite_autoindex_accounts_1".into()),
            columns: vec!["code".into()],
            postgres: None,
            sqlite_key_collations: Vec::new(),
        });
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(table.name.clone(), table.clone());
        table.name = "customers".into();
        table.unique_constraints[0].sqlite_key_collations = vec![Some("NOCASE".into())];
        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        expected.tables.insert(table.name.clone(), table);
        let diff = schema_diff(&current, &expected);
        assert!(matches!(diff.operations.as_slice(), [
            SchemaOperation::DropUnique { table: before, table_info: Some(source), .. },
            SchemaOperation::RenameTable { from, to },
            SchemaOperation::AddUnique { table: after, table_info: Some(target), .. }
        ] if before == "accounts" && source.name == "accounts"
            && from == "accounts" && to == "customers"
            && after == "customers" && target.name == "customers"));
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

    fn make_table(name: &str, columns: Vec<ColumnInfo>) -> TableInfo {
        TableInfo {
            name: name.to_string(),
            columns,
            primary_key: Vec::new(),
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

    fn linked_type_change_schema(dialect: Dialect) -> DatabaseSchema {
        let mut parent = make_table(
            "tenant.parents",
            vec![
                make_column("a", "INTEGER", false),
                make_column("b", "INTEGER", false),
                make_column("self_a", "INTEGER", true),
            ],
        );
        parent.primary_key = vec!["a".into(), "b".into()];
        parent.unique_constraints.push(UniqueConstraintInfo {
            name: Some("parent_a_unique".into()),
            columns: vec!["a".into()],
            postgres: None,
            sqlite_key_collations: Vec::new(),
        });
        let key = |name: &str, column: &str, foreign_column: &str| ForeignKeyInfo {
            name: Some(name.into()),
            column: column.into(),
            foreign_table: "parents".into(),
            foreign_column: foreign_column.into(),
            on_delete: Some("RESTRICT".into()),
            on_update: Some("CASCADE".into()),
            postgres: None,
            deferrability: if dialect == Dialect::Postgres {
                crate::ForeignKeyDeferrability::InitiallyDeferred
            } else {
                Default::default()
            },
        };
        parent.foreign_keys.push(key("self_fk", "self_a", "a"));
        let mut child = make_table(
            "tenant.children",
            vec![
                make_column("id", "INTEGER", false),
                make_column("x", "INTEGER", false),
                make_column("y", "INTEGER", false),
                make_column("scalar_a", "INTEGER", true),
            ],
        );
        child.primary_key = vec!["id".into()];
        child.foreign_keys = vec![
            key("pair_fk", "y", "a"),
            key("pair_fk", "x", "b"),
            key("scalar_fk", "scalar_a", "a"),
            ForeignKeyInfo {
                foreign_table: "external".into(),
                ..key("unaffected_fk", "id", "id")
            },
        ];
        let mut schema = DatabaseSchema::new(dialect);
        schema.tables.insert(parent.name.clone(), parent);
        schema.tables.insert(child.name.clone(), child);
        schema
    }

    fn widen_linked_columns(schema: &mut DatabaseSchema) {
        let sql_type = if schema.dialect == Dialect::Sqlite {
            "TEXT"
        } else {
            "BIGINT"
        };
        for (table, names) in [
            ("tenant.parents", ["a", "self_a"]),
            ("tenant.children", ["y", "scalar_a"]),
        ] {
            for column in &mut schema.tables.get_mut(table).unwrap().columns {
                if names.contains(&column.name.as_str()) {
                    column.sql_type = sql_type.into();
                    column.parsed_type = ParsedSqlType::parse(sql_type);
                }
            }
        }
    }

    fn postgres_selective_fk_schema() -> DatabaseSchema {
        let mut schema = linked_type_change_schema(Dialect::Postgres);
        let child = schema.tables.get_mut("tenant.children").unwrap();
        for fk in &mut child.foreign_keys[..2] {
            fk.on_delete = Some("SET NULL".into());
            fk.postgres = Some(crate::PostgresForeignKeyInfo {
                match_full: false,
                delete_columns: vec!["x".into()],
            });
        }
        child
            .columns
            .iter_mut()
            .find(|c| c.name == "x")
            .unwrap()
            .nullable = true;
        schema
    }

    #[test]
    fn postgres_linked_changes_and_portable_models_retain_selective_actions() {
        let source = postgres_selective_fk_schema();
        let mut target = source.clone();
        for fk in &mut target
            .tables
            .get_mut("tenant.children")
            .unwrap()
            .foreign_keys
        {
            fk.postgres = None;
        }
        assert!(schema_diff(&source, &target).is_empty());
        widen_linked_columns(&mut target);
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        let plan = schema_diff(&source, &target);
        for sql in [
            ddl.generate_all(&plan.operations),
            ddl.generate_rollback(&plan.operations),
        ] {
            let script = sql.join("\n");
            let expected = r#"FOREIGN KEY ("y", "x") REFERENCES "tenant"."parents"("a", "b") ON DELETE SET NULL ("x") ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED"#;
            assert_eq!(script.matches(expected).count(), 1, "{script}");
        }
        for fk in &mut target
            .tables
            .get_mut("tenant.children")
            .unwrap()
            .foreign_keys[..2]
        {
            fk.deferrability = crate::ForeignKeyDeferrability::InitiallyImmediate;
            fk.on_delete = Some("SET DEFAULT".into());
        }
        let plan = schema_diff(&source, &target);
        let up = ddl.generate_all(&plan.operations).join("\n");
        let down = ddl.generate_rollback(&plan.operations).join("\n");
        assert!(
            up.contains(r#"SET DEFAULT ("x") ON UPDATE CASCADE DEFERRABLE INITIALLY IMMEDIATE"#),
            "{up}"
        );
        assert!(
            down.contains(r#"SET NULL ("x") ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED"#),
            "{down}"
        );
    }

    #[test]
    fn postgres_portable_constraint_renames_preserve_only_unambiguous_native_rules() {
        let source = postgres_selective_fk_schema();
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        let mut target = source.clone();
        for fk in &mut target
            .tables
            .get_mut("tenant.children")
            .unwrap()
            .foreign_keys[..2]
        {
            fk.name = Some("renamed".into());
            fk.postgres = None;
        }
        let plan = schema_diff(&source, &target);
        let up = ddl.generate_all(&plan.operations).join("\n");
        let down = ddl.generate_rollback(&plan.operations).join("\n");
        assert!(
            up.contains(r#"ADD CONSTRAINT "renamed""#) && up.contains(r#"SET NULL ("x")"#),
            "{up}"
        );
        assert!(
            down.contains(r#"ADD CONSTRAINT "pair_fk""#) && down.contains(r#"SET NULL ("x")"#),
            "{down}"
        );

        let child = target.tables.get_mut("tenant.children").unwrap();
        let mut other = child.foreign_keys[..2].to_vec();
        for fk in &mut other {
            fk.name = Some("ambiguous".into());
        }
        child.foreign_keys.extend(other);
        let plan = schema_diff(&source, &target);
        assert_eq!(
            ddl.generate_all(&plan.operations),
            [crate::ddl::UNSUPPORTED_COMPOSITE_FK]
        );

        let mut independent = source.clone();
        independent
            .tables
            .get_mut("tenant.children")
            .unwrap()
            .foreign_keys
            .extend_from_slice(&target.tables["tenant.children"].foreign_keys[..2]);
        let up = ddl.generate_all(&schema_diff(&source, &independent).operations);
        assert_eq!(up.len(), 1);
        assert!(
            up[0].contains("ON DELETE SET NULL ON UPDATE CASCADE"),
            "{up:?}"
        );
    }

    #[test]
    fn postgres_explicit_fk_policies_replace_and_reverse_across_table_rename() {
        let source = postgres_selective_fk_schema();
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        for rename in [false, true] {
            let mut target = source.clone();
            let mut child = target.tables.remove("tenant.children").unwrap();
            if rename {
                child.name = "tenant.documents".into();
            }
            for fk in &mut child.foreign_keys[..2] {
                fk.postgres = Some(crate::PostgresForeignKeyInfo {
                    match_full: true,
                    delete_columns: vec!["x".into(), "y".into()],
                });
            }
            target.tables.insert(child.name.clone(), child);
            let plan = schema_diff(&source, &target);
            assert_eq!(
                plan.operations.len(),
                if rename { 2 } else { 1 },
                "{plan:?}"
            );
            let up = ddl.generate_all(&plan.operations);
            let down = ddl.generate_rollback(&plan.operations);
            assert!(
                up.last()
                    .unwrap()
                    .contains(r#"MATCH FULL ON DELETE SET NULL ("x", "y")"#),
                "{up:?}"
            );
            assert!(down[0].contains(r#"ON DELETE SET NULL ("x")"#), "{down:?}");
            assert!(!down[0].contains("MATCH FULL"));
            if rename {
                assert!(up[1].starts_with(r#"ALTER TABLE "tenant"."documents" DROP CONSTRAINT"#));
                assert!(down[0].starts_with(r#"ALTER TABLE "tenant"."documents" DROP CONSTRAINT"#));
            }
        }
    }

    #[test]
    fn postgres_selected_fk_columns_follow_quoted_renames_without_widening_the_action() {
        let source = postgres_selective_fk_schema();
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        let mut target = source.clone();
        let child = target.tables.get_mut("tenant.children").unwrap();
        child
            .columns
            .iter_mut()
            .find(|c| c.name == "x")
            .unwrap()
            .name = "new,\"x".into();
        for fk in &mut child.foreign_keys[..2] {
            fk.postgres = None;
            if fk.column == "x" {
                fk.column = "new,\"x".into();
            }
        }
        let plan = schema_diff(&source, &target);
        let up = ddl.generate_all(&plan.operations);
        let down = ddl.generate_rollback(&plan.operations);
        for statement in [&up[1], &down[0]] {
            assert!(
                statement.contains(r#"ON DELETE SET NULL ("new,""x")"#),
                "{statement}"
            );
        }
        assert!(down[1].contains(r#"RENAME COLUMN "new,""x" TO "x""#));
    }

    #[test]
    fn native_fk_policy_refusals_precede_all_forward_and_reverse_ddl() {
        let source = postgres_selective_fk_schema();
        let table = &source.tables["tenant.children"];
        for dialect in [Dialect::Mysql, Dialect::Sqlite, Dialect::Postgres] {
            for invalid in [
                "inconsistent",
                "wrong_action",
                "nonmember",
                "duplicate",
                "foreign_dialect",
            ] {
                if invalid == "foreign_dialect" && dialect == Dialect::Postgres {
                    continue;
                }
                let mut broken = table.clone();
                for fk in &mut broken.foreign_keys {
                    fk.deferrability = crate::ForeignKeyDeferrability::NotDeferrable;
                }
                for fk in &mut broken.foreign_keys[..2] {
                    match invalid {
                        "inconsistent" if fk.column == "y" => fk.postgres = None,
                        "wrong_action" => fk.on_delete = Some("CASCADE".into()),
                        "nonmember" => {
                            fk.postgres.as_mut().unwrap().delete_columns = vec!["id".into()]
                        }
                        "duplicate" => fk
                            .postgres
                            .as_mut()
                            .unwrap()
                            .delete_columns
                            .push("x".into()),
                        _ => {}
                    }
                }
                let ddl = crate::generator_for_dialect(dialect);
                let change = SchemaOperation::CreateTable(broken.clone());
                assert_eq!(
                    ddl.generate(&change),
                    [crate::ddl::UNSUPPORTED_COMPOSITE_FK]
                );
                assert_eq!(
                    ddl.generate_all(&[SchemaOperation::DropTable("keep".into()), change.clone()]),
                    [crate::ddl::UNSUPPORTED_COMPOSITE_FK]
                );
                assert_eq!(
                    ddl.generate_rollback(&[change]),
                    [crate::ddl::UNSUPPORTED_COMPOSITE_FK]
                );
                let mut snapshot = DatabaseSchema::new(dialect);
                snapshot.tables.insert(broken.name.clone(), broken);
                assert!(matches!(
                    schema_diff(&snapshot, &snapshot).operations.as_slice(),
                    [SchemaOperation::UnsupportedCompositeForeignKey { .. }]
                ));
            }
        }
    }

    #[test]
    fn native_type_changes_surround_complete_incoming_outgoing_and_self_keys() {
        use crate::ddl::generator_for_dialect;
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let current = linked_type_change_schema(dialect);
            let mut expected = current.clone();
            widen_linked_columns(&mut expected);
            let diff = schema_diff(&current, &expected);
            assert_eq!(
                diff.operations.len(),
                10,
                "{dialect:?}: {:?}",
                diff.operations
            );
            assert!(
                diff.operations[..3]
                    .iter()
                    .all(|op| matches!(op, SchemaOperation::DropForeignKey { .. }))
            );
            assert!(
                diff.operations[3..7]
                    .iter()
                    .all(|op| matches!(op, SchemaOperation::AlterColumnType { .. }))
            );
            assert!(diff.operations[7..].iter().all(|op| matches!(
                op,
                SchemaOperation::AddForeignKey { .. }
                    | SchemaOperation::SetCompositeForeignKey { replaces: None, .. }
            )));
            for op in &diff.operations[..3] {
                assert!(
                    !matches!(op, SchemaOperation::DropForeignKey { name, .. } if name == "unaffected_fk")
                );
            }
            let composite = diff
                .operations
                .iter()
                .find_map(|op| match op {
                    SchemaOperation::SetCompositeForeignKey {
                        members,
                        table_info,
                        ..
                    } => Some((members, table_info)),
                    _ => None,
                })
                .unwrap();
            assert_eq!(
                composite
                    .0
                    .iter()
                    .map(|fk| (fk.column.as_str(), fk.foreign_column.as_str()))
                    .collect::<Vec<_>>(),
                [("y", "a"), ("x", "b")]
            );
            assert_eq!(composite.1.column("y").unwrap().sql_type, "BIGINT");
            assert!(
                !composite
                    .1
                    .foreign_keys
                    .iter()
                    .any(|fk| fk.name.as_deref() == Some("pair_fk"))
            );

            let ddl = generator_for_dialect(dialect);
            let up = ddl.generate_all(&diff.operations).join("\n");
            assert!(!up.contains("__sqlmodel_unsupported"), "{up}");
            assert!(!up.contains("FOREIGN_KEY_CHECKS"));
            assert_eq!(up.matches("ON UPDATE CASCADE").count(), 3);
            if dialect == Dialect::Postgres {
                assert_eq!(up.matches("DEFERRABLE INITIALLY DEFERRED").count(), 3);
            }
            let down: Vec<_> = diff
                .operations
                .iter()
                .rev()
                .map(|op| op.inverse().unwrap())
                .collect();
            assert!(
                down[..3]
                    .iter()
                    .all(|op| matches!(op, SchemaOperation::DropForeignKey { .. }))
            );
            assert!(
                down[3..7]
                    .iter()
                    .all(|op| matches!(op, SchemaOperation::AlterColumnType { .. }))
            );
            assert!(
                !ddl.generate_all(&down)
                    .join("\n")
                    .contains("__sqlmodel_unsupported")
            );
            let mut state = current.clone();
            for op in &diff.operations {
                apply_op_to_table_info(state.tables.get_mut(op.table().unwrap()).unwrap(), op);
            }
            assert!(schema_diff(&state, &expected).is_empty());
            for op in &down {
                apply_op_to_table_info(state.tables.get_mut(op.table().unwrap()).unwrap(), op);
            }
            assert!(schema_diff(&state, &current).is_empty());
        }
    }

    #[test]
    fn mysql_character_policy_changes_stage_all_fk_members_and_honor_skip() {
        let mut current = linked_type_change_schema(Dialect::Mysql);
        for (table, names) in [
            ("tenant.parents", ["a", "self_a"]),
            ("tenant.children", ["y", "scalar_a"]),
        ] {
            for column in &mut current.tables.get_mut(table).unwrap().columns {
                if names.contains(&column.name.as_str()) {
                    column.sql_type = "VARCHAR(20)".into();
                    column.parsed_type = ParsedSqlType::parse(&column.sql_type);
                    column.mysql = Some(crate::MysqlColumnInfo {
                        character_set: Some("utf8mb4".into()),
                        collation: Some("utf8mb4_bin".into()),
                        ..Default::default()
                    });
                }
            }
        }
        let mut expected = current.clone();
        for table in expected.tables.values_mut() {
            for column in &mut table.columns {
                if let Some(native) = &mut column.mysql {
                    native.collation = Some("utf8mb4_general_ci".into());
                }
            }
        }
        let diff = schema_diff(&current, &expected);
        assert_eq!(diff.operations.len(), 10, "{:?}", diff.operations);
        assert!(
            diff.operations[..3]
                .iter()
                .all(|op| matches!(op, SchemaOperation::DropForeignKey { .. }))
        );
        assert!(
            diff.operations[3..7]
                .iter()
                .all(|op| matches!(op, SchemaOperation::AlterMysqlColumn { .. }))
        );
        assert!(diff.operations[7..].iter().all(|op| matches!(
            op,
            SchemaOperation::AddForeignKey { .. }
                | SchemaOperation::SetCompositeForeignKey { replaces: None, .. }
        )));
        assert!(diff.has_destructive());
        assert!(schema_diff_with_policy(&current, &expected, DestructivePolicy::Skip).is_empty());
        let ddl = crate::generator_for_dialect(Dialect::Mysql);
        for sql in [
            ddl.generate_all(&diff.operations),
            ddl.generate_rollback(&diff.operations),
        ] {
            let script = sql.join("\n");
            assert!(!script.contains("__sqlmodel_unsupported"), "{script}");
            assert_eq!(script.matches("MODIFY COLUMN").count(), 4);
            assert_eq!(script.matches("ON UPDATE CASCADE").count(), 3);
            assert!(!script.contains("FOREIGN_KEY_CHECKS"));
        }
        let mut state = current.clone();
        for op in &diff.operations {
            apply_op_to_table_info(state.tables.get_mut(op.table().unwrap()).unwrap(), op);
        }
        assert!(schema_diff(&state, &expected).is_empty());
        for op in diff.operations.iter().rev().map(|op| op.inverse().unwrap()) {
            apply_op_to_table_info(state.tables.get_mut(op.table().unwrap()).unwrap(), &op);
        }
        assert!(schema_diff(&state, &current).is_empty());

        expected = current.clone();
        expected.tables.get_mut("tenant.children").unwrap().columns[3].comment =
            Some("linked value".into());
        let comment = schema_diff_with_policy(&current, &expected, DestructivePolicy::Skip);
        assert!(matches!(
            comment.operations.as_slice(),
            [SchemaOperation::AlterMysqlColumn { .. }]
        ));
        assert!(!comment.has_destructive());
    }

    #[test]
    fn postgres_collation_changes_stage_complete_foreign_keys_and_honor_skip() {
        let mut current = linked_type_change_schema(Dialect::Postgres);
        for (table, names) in [
            ("tenant.parents", ["a", "self_a"]),
            ("tenant.children", ["y", "scalar_a"]),
        ] {
            for column in &mut current.tables.get_mut(table).unwrap().columns {
                if names.contains(&column.name.as_str()) {
                    column.sql_type = "VARCHAR(20)".into();
                    column.parsed_type = ParsedSqlType::parse(&column.sql_type);
                    column.postgres = Some(crate::PostgresColumnInfo {
                        collation: Some("pg_catalog.C".into()),
                        ..Default::default()
                    });
                }
            }
        }
        let mut expected = current.clone();
        for table in expected.tables.values_mut() {
            for column in &mut table.columns {
                if let Some(native) = &mut column.postgres {
                    native.collation = Some("pg_catalog.POSIX".into());
                }
            }
        }
        let diff = schema_diff(&current, &expected);
        assert_eq!(diff.operations.len(), 10, "{:?}", diff.operations);
        assert!(
            diff.operations[..3]
                .iter()
                .all(|op| matches!(op, SchemaOperation::DropForeignKey { .. }))
        );
        assert!(
            diff.operations[3..7]
                .iter()
                .all(|op| matches!(op, SchemaOperation::AlterPostgresColumn { .. }))
        );
        assert!(diff.operations[7..].iter().all(|op| matches!(
            op,
            SchemaOperation::AddForeignKey { .. }
                | SchemaOperation::SetCompositeForeignKey { replaces: None, .. }
        )));
        assert!(schema_diff_with_policy(&current, &expected, DestructivePolicy::Skip).is_empty());
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        for statements in [
            ddl.generate_all(&diff.operations),
            ddl.generate_rollback(&diff.operations),
        ] {
            let sql = statements.join("\n");
            assert!(!sql.contains("__sqlmodel_unsupported"), "{sql}");
            assert_eq!(sql.matches(" COLLATE ").count(), 4);
            assert_eq!(sql.matches("DEFERRABLE INITIALLY DEFERRED").count(), 3);
        }
        let mut state = current.clone();
        for op in &diff.operations {
            apply_op_to_table_info(state.tables.get_mut(op.table().unwrap()).unwrap(), op);
        }
        assert!(schema_diff(&state, &expected).is_empty());
        for op in diff.operations.iter().rev().map(|op| op.inverse().unwrap()) {
            apply_op_to_table_info(state.tables.get_mut(op.table().unwrap()).unwrap(), &op);
        }
        assert!(schema_diff(&state, &current).is_empty());
    }

    #[test]
    fn native_type_changes_preserve_explicit_key_removals_and_replacements() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let current = linked_type_change_schema(dialect);
            let mut expected = current.clone();
            widen_linked_columns(&mut expected);
            let child = expected.tables.get_mut("tenant.children").unwrap();
            child
                .foreign_keys
                .retain(|fk| fk.name.as_deref() != Some("scalar_fk"));
            for fk in &mut child.foreign_keys {
                if fk.name.as_deref() == Some("pair_fk") {
                    fk.on_delete = Some("CASCADE".into());
                }
            }
            let diff = schema_diff(&current, &expected);
            for name in ["pair_fk", "scalar_fk", "self_fk"] {
                assert_eq!(diff.operations.iter().filter(|op| matches!(op, SchemaOperation::DropForeignKey { name: actual, .. } if actual == name)).count(), 1);
            }
            assert!(!diff.operations.iter().any(|op| matches!(op, SchemaOperation::AddForeignKey { fk, .. } if fk.name.as_deref() == Some("scalar_fk"))));
            assert!(diff.operations.iter().any(|op| matches!(op, SchemaOperation::SetCompositeForeignKey { replaces: None, members, .. } if members.len() == 2 && members.iter().all(|fk| fk.on_delete.as_deref() == Some("CASCADE")))));
            let mut state = current.clone();
            for op in &diff.operations {
                apply_op_to_table_info(state.tables.get_mut(op.table().unwrap()).unwrap(), op);
            }
            assert!(schema_diff(&state, &expected).is_empty());
            for op in diff.operations.iter().rev().map(|op| op.inverse().unwrap()) {
                apply_op_to_table_info(state.tables.get_mut(op.table().unwrap()).unwrap(), &op);
            }
            assert!(schema_diff(&state, &current).is_empty());
        }
    }

    #[test]
    fn skipped_and_sqlite_type_changes_do_not_detach_foreign_keys() {
        for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
            let current = linked_type_change_schema(dialect);
            let mut expected = current.clone();
            widen_linked_columns(&mut expected);
            let diff = schema_diff_with_policy(&current, &expected, DestructivePolicy::Skip);
            assert!(
                diff.operations.is_empty(),
                "{dialect:?}: {:?}",
                diff.operations
            );
            if dialect == Dialect::Sqlite {
                let diff = schema_diff(&current, &expected);
                assert_eq!(diff.operations.len(), 4);
                assert!(
                    diff.operations
                        .iter()
                        .all(|op| matches!(op, SchemaOperation::AlterColumnType { .. }))
                );
            }
        }
    }

    #[test]
    fn type_change_does_not_restore_keys_on_a_table_being_dropped() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let current = linked_type_change_schema(dialect);
            let mut expected = current.clone();
            widen_linked_columns(&mut expected);
            expected.tables.remove("tenant.children");
            let diff = schema_diff(&current, &expected);
            assert_eq!(diff.operations.iter().filter(|op| matches!(op, SchemaOperation::DropForeignKey { table, .. } if table == "tenant.children")).count(), 2);
            assert!(!diff.operations.iter().any(|op| matches!(op, SchemaOperation::AddForeignKey { table, .. } if table == "tenant.children") || matches!(op, SchemaOperation::SetCompositeForeignKey { table_info, .. } if table_info.name == "tenant.children")));
            assert!(
                matches!(diff.operations.last(), Some(SchemaOperation::DropTable(table)) if table == "tenant.children")
            );
        }
    }

    #[test]
    fn check_changes_are_reversible_and_native_replacements_use_one_alter() {
        use crate::ddl::generator_for_dialect;
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let mut table = make_table("inventory", vec![make_column("qty", "INTEGER", false)]);
            table.check_constraints.push(CheckConstraintInfo {
                name: Some("original_qty".into()),
                expression: "qty >= 0".into(),
            });
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(table.name.clone(), table);
            let mut expected = current.clone();
            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints = vec![CheckConstraintInfo {
                name: None,
                expression: "qty >= 5".into(),
            }];
            let operations = schema_diff(&current, &expected).operations;
            let [SchemaOperation::AlterCheckConstraints { remove, add, .. }] =
                operations.as_slice()
            else {
                panic!("CHECK drift was lost: {operations:?}");
            };
            assert_eq!(remove[0].name.as_deref(), Some("original_qty"));
            assert_eq!(add[0].expression, "qty >= 5");
            if dialect != Dialect::Sqlite {
                assert!(add[0].name.as_ref().is_some_and(|name| name.len() < 63));
            }
            let ddl = generator_for_dialect(dialect);
            for (statements, expression) in [
                (ddl.generate_all(&operations), "qty >= 5"),
                (ddl.generate_rollback(&operations), "qty >= 0"),
            ] {
                assert!(
                    statements
                        .iter()
                        .any(|sql| sql.contains(&format!("CHECK ({expression})")))
                );
                if dialect != Dialect::Sqlite {
                    assert_eq!(statements.len(), 1);
                    assert!(statements[0].contains("DROP CONSTRAINT"));
                    assert!(statements[0].contains("ADD CONSTRAINT"));
                }
            }
            let actual = operations[0].table_info_after().unwrap();
            assert_eq!(actual.check_constraints.len(), 1);
            let mut migrated = current.clone();
            migrated.tables.insert("inventory".into(), actual);
            assert!(schema_diff(&migrated, &expected).is_empty());
            let original = operations[0].inverse().unwrap().table_info_after().unwrap();
            assert_eq!(
                original.check_constraints,
                current.tables["inventory"].check_constraints
            );

            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints
                .clear();
            let remove_all = schema_diff(&current, &expected).operations;
            assert!(
                remove_all[0]
                    .table_info_after()
                    .unwrap()
                    .check_constraints
                    .is_empty()
            );
            assert!(
                ddl.generate_rollback(&remove_all)
                    .iter()
                    .any(|sql| sql.contains("qty >= 0"))
            );
        }
    }

    #[test]
    fn check_matching_keeps_literal_case_grouping_and_constraint_multiplicity() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let mut table = make_table(
                "inventory",
                vec![
                    make_column("qty", "INTEGER", false),
                    make_column("label", "TEXT", false),
                ],
            );
            let quoted = if dialect == Dialect::Mysql {
                "`qty`"
            } else {
                "\"qty\""
            };
            table.check_constraints = vec![CheckConstraintInfo {
                name: Some("catalog_name".into()),
                expression: format!("(({quoted} >= 0))"),
            }];
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert("inventory".into(), table);
            let mut expected = current.clone();
            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints = vec![CheckConstraintInfo {
                name: None,
                expression: "qty>=0".into(),
            }];
            assert!(schema_diff(&current, &expected).is_empty());
            let columns = &current.tables["inventory"].columns;
            for (left, right) in [
                ("label = 'Active'", "label = 'active'"),
                ("label = 'a b'", "label = 'ab'"),
                (
                    "(qty > 0 OR qty < -10) AND label = 'x'",
                    "qty > 0 OR (qty < -10 AND label = 'x')",
                ),
                ("'qty' = 'qty'", "qty = qty"),
            ] {
                assert_ne!(
                    check_expression_signature(left, columns, dialect),
                    check_expression_signature(right, columns, dialect)
                );
            }
            let duplicate = expected.tables["inventory"].check_constraints[0].clone();
            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints
                .push(duplicate);
            let changes = schema_diff(&current, &expected);
            assert!(
                matches!(changes.operations.as_slice(), [SchemaOperation::AlterCheckConstraints { remove, add, .. }] if remove.is_empty() && add.len() == 1)
            );
        }
    }

    #[test]
    fn named_checks_keep_their_identity_among_anonymous_duplicates() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let mut table = make_table("inventory", vec![make_column("qty", "INTEGER", false)]);
            table.check_constraints = vec![
                CheckConstraintInfo {
                    name: Some("check_a".into()),
                    expression: "qty >= 0".into(),
                },
                CheckConstraintInfo {
                    name: Some("check_b".into()),
                    expression: "qty >= 0".into(),
                },
            ];
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(table.name.clone(), table);
            let mut expected = current.clone();
            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints = vec![
                CheckConstraintInfo {
                    name: None,
                    expression: "qty >= 0".into(),
                },
                CheckConstraintInfo {
                    name: Some("check_a".into()),
                    expression: "qty >= 0".into(),
                },
            ];
            if dialect == Dialect::Mysql {
                expected
                    .tables
                    .get_mut("inventory")
                    .unwrap()
                    .check_constraints[1]
                    .name = Some("CHECK_A".into());
            }
            assert!(schema_diff(&current, &expected).is_empty());

            current
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints
                .pop();
            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints[1]
                .expression = "qty >= 5".into();
            let changes = schema_diff(&current, &expected);
            assert!(matches!(
                changes.operations.as_slice(),
                [SchemaOperation::AlterCheckConstraints { remove, add, .. }]
                    if remove.len() == 1 && remove[0].name.as_deref() == Some("check_a")
                        && add.len() == 2
            ));
            let ddl = crate::ddl::generator_for_dialect(dialect).generate_all(&changes.operations);
            assert!(!ddl.iter().any(|sql| sql.contains("__sqlmodel_unsupported")));
            let after = changes.operations[0].table_info_after().unwrap();
            current.tables.insert(after.name.clone(), after);
            assert!(schema_diff(&current, &expected).is_empty());
        }
    }

    #[test]
    fn generated_check_names_avoid_other_constraint_names() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let table = make_table("inventory", vec![make_column("qty", "INTEGER", false)]);
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(table.name.clone(), table);
            let check = CheckConstraintInfo {
                name: None,
                expression: "qty >= 0".into(),
            };
            let mut expected = current.clone();
            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints
                .push(check.clone());
            let initial = schema_diff(&current, &expected);
            let SchemaOperation::AlterCheckConstraints { add, .. } = &initial.operations[0] else {
                panic!("missing check")
            };
            let reserved = add[0].name.clone().unwrap();
            current
                .tables
                .get_mut("inventory")
                .unwrap()
                .unique_constraints
                .push(UniqueConstraintInfo {
                    name: Some(reserved.clone()),
                    columns: vec!["qty".into()],
                    postgres: None,
                    sqlite_key_collations: vec![],
                });
            let mut expected = current.clone();
            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints
                .push(check);
            let changes = schema_diff(&current, &expected);
            let [SchemaOperation::AlterCheckConstraints { add, .. }] =
                changes.operations.as_slice()
            else {
                panic!("unexpected operations")
            };
            assert_ne!(add[0].name.as_deref(), Some(reserved.as_str()));
            assert!(add[0].name.as_ref().unwrap().len() <= 63);
            assert!(
                !crate::ddl::generator_for_dialect(dialect).generate_all(&changes.operations)[0]
                    .contains("__sqlmodel_unsupported")
            );
        }
    }

    #[test]
    fn check_signatures_preserve_operators_values_and_boolean_precedence() {
        let columns = vec![
            make_column("qty", "INTEGER", false),
            make_column("label", "TEXT", false),
        ];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            for (source, catalog) in [
                ("qty >= 0 AND qty <= 150", "(qty >= 0) AND (qty <= 150)"),
                (
                    "qty >= 0 AND (qty <= 150 AND label = 'x')",
                    "(qty >= 0 AND qty <= 150) AND label = 'x'",
                ),
            ] {
                assert_eq!(
                    check_expression_signature(source, &columns, dialect),
                    check_expression_signature(catalog, &columns, dialect)
                );
            }
            for (left, right) in [
                ("qty ++ 1 > 0", "qty + +1 > 0"),
                (
                    "qty > 1 OR (qty < 0 AND label = 'x')",
                    "(qty > 1 OR qty < 0) AND label = 'x'",
                ),
                ("qty * (qty + 1) > 0", "qty * qty + 1 > 0"),
            ] {
                assert_ne!(
                    check_expression_signature(left, &columns, dialect),
                    check_expression_signature(right, &columns, dialect)
                );
            }
        }
        assert_eq!(
            check_expression_signature("qty > 0 AND label = 'Active'", &columns, Dialect::Postgres),
            check_expression_signature(
                "(qty > 0) AND (label = 'Active'::text)",
                &columns,
                Dialect::Postgres
            ),
        );
        let columns = vec![
            make_column("true", "BOOLEAN", false),
            make_column("current_role", "TEXT", false),
        ];
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            for name in ["true", "current_role"] {
                let quoted = format!("{} IS NOT NULL", dialect.quote_identifier(name));
                let literal = format!("{name} IS NOT NULL");
                assert_ne!(
                    check_expression_signature(&quoted, &columns, dialect),
                    check_expression_signature(&literal, &columns, dialect)
                );
            }
        }
        assert_eq!(
            check_expression_signature("true IS NOT NULL", &columns, Dialect::Sqlite),
            check_expression_signature("\"true\" IS NOT NULL", &columns, Dialect::Sqlite),
        );
    }

    #[test]
    fn postgres_text_check_catalog_casts_and_in_arrays_reach_a_fixpoint() {
        let columns = vec![make_column("label", "TEXT", false)];
        for (source, catalog) in [
            ("label = 'Active'", "(\"label\" = 'Active'::text)"),
            ("label <> 'Inactive'", "label <> 'Inactive'::text"),
            (
                "label IN ('Active','Inactive')",
                "label = ANY (ARRAY['Active'::text, 'Inactive'::text])",
            ),
        ] {
            assert_eq!(
                check_expression_signature(source, &columns, Dialect::Postgres),
                check_expression_signature(catalog, &columns, Dialect::Postgres),
            );
        }
        assert_ne!(
            check_expression_signature("label = 'AB'", &columns, Dialect::Postgres),
            check_expression_signature("label = 'AB'::varchar(1)", &columns, Dialect::Postgres),
        );
        let columns = vec![make_column("label", "CHAR(5)", false)];
        assert_ne!(
            check_expression_signature("label = 'A'", &columns, Dialect::Postgres),
            check_expression_signature("label = 'A'::text", &columns, Dialect::Postgres),
        );
    }

    #[test]
    fn postgres_varchar_check_casts_and_literal_arrays_do_not_repeat_migrations() {
        let columns = vec![make_column("label", "VARCHAR(40)", true)];
        for (source, catalog) in [
            ("label = 'Active'", "((label)::text = 'Active'::text)"),
            ("label != 'Inactive'", "((label)::text <> 'Inactive'::text)"),
            ("'Active' = label", "('Active'::text = (label)::text)"),
            (
                "label IN ('Active', 'Inactive')",
                "((label)::text = ANY ((ARRAY['Active'::character varying, 'Inactive'::character varying])::text[]))",
            ),
            (
                "label IN ('A,B', 'O''Reilly')",
                "(label)::text = ANY (ARRAY['A,B'::character varying::text, 'O''Reilly'::character varying::text])",
            ),
            (
                "label NOT IN ('Active', 'Inactive')",
                "((label)::text <> ALL ((ARRAY['Active'::character varying, 'Inactive'::character varying])::text[]))",
            ),
            ("label IN ('Active')", "(label)::text = 'Active'::text"),
            ("label NOT IN ('Active')", "(label)::text <> 'Active'::text"),
            (
                "label IN ('Active', NULL)",
                "(label)::text = ANY ((ARRAY['Active'::varchar, NULL::varchar])::text[])",
            ),
            ("label IS NULL", "((label) IS NULL)"),
            ("label IS NOT NULL", "((label)::text IS NOT NULL)"),
        ] {
            let mut table = make_table("inventory", columns.clone());
            table.check_constraints = vec![CheckConstraintInfo {
                name: Some("valid_label".into()),
                expression: catalog.into(),
            }];
            let mut current = DatabaseSchema::new(Dialect::Postgres);
            current.tables.insert(table.name.clone(), table);
            let mut expected = current.clone();
            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints[0]
                .expression = source.into();
            let changes = schema_diff(&current, &expected);
            assert!(
                changes.is_empty(),
                "{source} must match {catalog}: {:?}",
                changes.operations,
            );
        }
    }

    #[test]
    fn postgres_compound_checks_preserve_boolean_precedence_and_column_references() {
        let columns = vec![
            make_column("qty", "INTEGER", false),
            make_column("label", "VARCHAR(40)", true),
            make_column("active", "BOOLEAN", false),
        ];
        for (source, catalog) in [
            ("qty >= 0 AND qty <= 100", "((qty >= 0) AND (qty <= 100))"),
            (
                "(qty >= 0 AND qty <= 100) AND label = 'Active'",
                "((qty >= 0) AND ((qty <= 100) AND ((label)::text = 'Active'::text)))",
            ),
            (
                "qty >= 0 AND qty <= 100 AND label = 'Active'",
                "((qty >= 0) AND ((qty <= 100) AND ((label)::text = 'Active'::text)))",
            ),
            (
                "(qty < 0 OR qty > 100) OR label = 'Active'",
                "((qty < 0) OR ((qty > 100) OR ((label)::text = 'Active'::text)))",
            ),
            (
                "qty < 0 OR qty > 100 OR label = 'Active'",
                "((qty < 0) OR ((qty > 100) OR ((label)::text = 'Active'::text)))",
            ),
            (
                "NOT ((qty >= 0 AND qty <= 100) AND label = 'Active')",
                "(NOT ((qty >= 0) AND ((qty <= 100) AND ((label)::text = 'Active'::text))))",
            ),
            (
                "qty >= 0 AND (label = 'Active' OR label = 'Archived')",
                "((qty >= 0) AND (((label)::text = 'Active'::text) OR ((label)::text = 'Archived'::text)))",
            ),
            (
                "qty >= 0 AND label = 'Active' OR qty > 100 AND label = 'Overflow'",
                "(((qty >= 0) AND ((label)::text = 'Active'::text)) OR ((qty > 100) AND ((label)::text = 'Overflow'::text)))",
            ),
            (
                "NOT (qty > 0 OR label = 'Reserved')",
                "(NOT ((qty > 0) OR ((label)::text = 'Reserved'::text)))",
            ),
            (
                "NOT label = 'Reserved' AND qty >= 0",
                "((NOT ((label)::text = 'Reserved'::text)) AND (qty >= 0))",
            ),
            (
                "qty >= 0 AND (label IN ('Active', 'Archived') OR label IS NULL) AND NOT (label = 'Archived' AND qty > 10)",
                "((qty >= 0) AND (((label)::text = ANY ((ARRAY['Active'::character varying, 'Archived'::character varying])::text[])) OR (label IS NULL)) AND (NOT (((label)::text = 'Archived'::text) AND (qty > 10))))",
            ),
            (
                "active AND NOT (label = 'Reserved' OR qty > 10)",
                "((active) AND (NOT (((label)::text = 'Reserved'::text) OR (qty > 10))))",
            ),
        ] {
            let source_signature = check_expression_signature(source, &columns, Dialect::Postgres);
            assert_eq!(
                source_signature,
                check_expression_signature(catalog, &columns, Dialect::Postgres),
                "{source} must match {catalog}",
            );
            assert!(
                source_signature.contains(&"column:qty".to_owned()),
                "checked-column migration suspension must retain references: {source}",
            );
        }
    }

    #[test]
    fn postgres_check_normalization_does_not_hide_meaningful_changes() {
        let columns = vec![
            make_column("qty", "INTEGER", false),
            make_column("label", "VARCHAR(40)", true),
            make_column("padded", "CHAR(5)", true),
            make_column("tags", "TEXT[]", true),
            make_column("active", "BOOLEAN", false),
        ];
        for (before, after) in [
            (
                "(qty > 0 OR qty < 10) AND label = 'Active'",
                "qty > 0 OR (qty < 10 AND label = 'Active')",
            ),
            (
                "qty > 0 AND (qty < 10 OR label = 'Active')",
                "(qty > 0 AND qty < 10) OR label = 'Active'",
            ),
            (
                "NOT (qty > 0 AND label = 'Active')",
                "NOT qty > 0 AND label = 'Active'",
            ),
            (
                "active AND label = 'Active'",
                "NOT active AND label = 'Active'",
            ),
            (
                "label IN ('Active', 'Archived')",
                "label IN ('active', 'Archived')",
            ),
            (
                "label IN ('Active', 'Archived')",
                "label NOT IN ('Active', 'Archived')",
            ),
            (
                "label IN ('Active', 'Archived')",
                "label = ALL (ARRAY['Active'::text, 'Archived'::text])",
            ),
            (
                "label IN ('Active', 'Archived')",
                "label <> ANY (ARRAY['Active'::text, 'Archived'::text])",
            ),
            ("label IN ('Active', NULL)", "label IN ('Active', 'NULL')"),
            ("label = 'AB'", "label = 'AB'::varchar(1)"),
            ("label = 'A'", "label::varchar(1) = 'A'"),
            (
                "label IN ('AB', 'CD')",
                "(label)::text = ANY ((ARRAY['AB', 'CD'])::varchar(1)[])",
            ),
            ("padded = 'A '", "padded::text = 'A '::text"),
            ("padded = 'A '", "padded = 'A '::text"),
            ("tags = '{A,B}'", "tags::text = '{A,B}'::text"),
            ("label = 'Active'", "label COLLATE \"C\" = 'Active'"),
            ("label = 'Active'", "lower(label) = 'Active'"),
            ("qty + 1 * 2 > 0", "(qty + 1) * 2 > 0"),
            ("qty BETWEEN 0 AND 10", "qty BETWEEN 0 AND 11"),
        ] {
            let mut table = make_table("inventory", columns.clone());
            table.check_constraints = vec![CheckConstraintInfo {
                name: Some("valid_inventory".into()),
                expression: before.into(),
            }];
            let mut current = DatabaseSchema::new(Dialect::Postgres);
            current.tables.insert(table.name.clone(), table);
            let mut expected = current.clone();
            expected
                .tables
                .get_mut("inventory")
                .unwrap()
                .check_constraints[0]
                .expression = after.into();
            let changes = schema_diff(&current, &expected);
            assert!(
                matches!(
                    changes.operations.as_slice(),
                    [SchemaOperation::AlterCheckConstraints { remove, add, .. }]
                        if remove.len() == 1 && add.len() == 1
                ),
                "{before} must remain distinct from {after}: {:?}",
                changes.operations,
            );
        }
    }

    #[test]
    fn check_changes_surround_column_renames_and_refresh_sqlite_snapshots() {
        let mut table = make_table("inventory", vec![make_column("qty", "INTEGER", false)]);
        table.check_constraints.push(CheckConstraintInfo {
            name: None,
            expression: "qty >= 0".into(),
        });
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(table.name.clone(), table);
        let mut expected = current.clone();
        let next = expected.tables.get_mut("inventory").unwrap();
        next.columns[0].name = "quantity".into();
        next.check_constraints[0].expression = "quantity >= 0".into();
        let changes = schema_diff(&current, &expected);
        assert!(matches!(changes.operations.as_slice(), [
            SchemaOperation::AlterCheckConstraints { add, .. },
            SchemaOperation::RenameColumn { .. },
            SchemaOperation::AlterCheckConstraints { remove, .. },
        ] if add.is_empty() && remove.is_empty()));
        let last = changes
            .operations
            .last()
            .unwrap()
            .table_info_after()
            .unwrap();
        assert_eq!(last.columns[0].name, "quantity");
        assert_eq!(last.check_constraints[0].expression, "quantity >= 0");
        let ddl = crate::ddl::generator_for_dialect(Dialect::Sqlite);
        let down = ddl.generate_rollback(&changes.operations).join("\n");
        assert!(down.contains("CHECK (qty >= 0)"));
        assert!(!down.contains("unsupported"));
    }

    #[test]
    fn mysql_checked_column_changes_preserve_validations_in_one_alter() {
        use crate::ddl::{UNSUPPORTED_CHECK_CONSTRAINTS, generator_for_dialect};
        let mut table = make_table(
            "inventory",
            vec![
                make_column("qty", "INTEGER", false),
                make_column("label", "TEXT", true),
            ],
        );
        table.check_constraints.push(CheckConstraintInfo {
            name: Some("valid_qty".into()),
            expression: "qty >= 0".into(),
        });
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        current.tables.insert("inventory".into(), table);
        let mut expected = current.clone();
        expected.tables.get_mut("inventory").unwrap().columns[1].nullable = false;
        let unchanged_checks = schema_diff(&current, &expected);
        let ddl = generator_for_dialect(Dialect::Mysql);
        let statements = ddl.generate_all(&unchanged_checks.operations);
        assert_eq!(statements.len(), 1);
        assert!(statements[0].contains("MODIFY COLUMN `label` TEXT NOT NULL"));
        assert!(!statements[0].contains("DROP CONSTRAINT"));

        expected
            .tables
            .get_mut("inventory")
            .unwrap()
            .check_constraints[0]
            .expression = "qty >= 5".into();
        let changes = schema_diff(&current, &expected);
        let statements = ddl.generate_all(&changes.operations);
        assert_eq!(statements.len(), 1);
        assert!(statements[0].contains("DROP CONSTRAINT `valid_qty`"));
        assert!(statements[0].contains("MODIFY COLUMN `label` TEXT NOT NULL"));
        assert!(statements[0].contains("ADD CONSTRAINT `valid_qty` CHECK (qty >= 5)"));
        let down = ddl.generate_rollback(&changes.operations);
        assert_eq!(down.len(), 1);
        assert!(down[0].contains("CHECK (qty >= 0)"));

        // An unrelated destructive operation must not run when the complete
        // batch cannot be represented by the supported atomic ALTER shape.
        let mut mixed = vec![SchemaOperation::DropTable("keep_me".into())];
        mixed.extend(changes.operations);
        assert_eq!(ddl.generate_all(&mixed), [UNSUPPORTED_CHECK_CONSTRAINTS]);
    }

    #[test]
    fn mysql_checked_column_type_nullability_and_default_share_one_complete_definition() {
        let mut table = make_table("inventory", vec![make_column("qty", "INTEGER", false)]);
        table.check_constraints.push(CheckConstraintInfo {
            name: Some("valid_qty".into()),
            expression: "qty >= 0".into(),
        });
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        current.tables.insert("inventory".into(), table);
        let mut expected = current.clone();
        let column = &mut expected.tables.get_mut("inventory").unwrap().columns[0];
        column.sql_type = "BIGINT".into();
        column.parsed_type = ParsedSqlType::parse("BIGINT");
        column.nullable = true;
        column.default = Some("8".into());
        let changes = schema_diff(&current, &expected);
        let ddl = crate::ddl::generator_for_dialect(Dialect::Mysql);
        let up = ddl.generate_all(&changes.operations);
        assert_eq!(up.len(), 1);
        assert_eq!(up[0].matches("MODIFY COLUMN `qty`").count(), 1);
        assert!(up[0].contains("MODIFY COLUMN `qty` BIGINT NULL DEFAULT 8"));
        let down = ddl.generate_rollback(&changes.operations);
        assert_eq!(down.len(), 1);
        assert_eq!(down[0].matches("MODIFY COLUMN `qty`").count(), 1);
        assert!(down[0].contains("MODIFY COLUMN `qty` INTEGER NOT NULL"));
        assert!(!down[0].contains("DEFAULT 8"));
    }

    #[test]
    fn mysql_checked_native_policy_change_uses_one_final_definition() {
        let mut column = make_column("label", "VARCHAR(20)", false);
        column.mysql = Some(crate::MysqlColumnInfo {
            character_set: Some("utf8mb4".into()),
            collation: Some("utf8mb4_bin".into()),
            ..Default::default()
        });
        column.default = Some("'draft'".into());
        column.comment = Some("original".into());
        let mut table = make_table(
            "inventory",
            vec![column, make_column("id", "INTEGER", false)],
        );
        table.check_constraints.push(CheckConstraintInfo {
            name: Some("valid_label".into()),
            expression: "length(label) > 0".into(),
        });
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        current.tables.insert(table.name.clone(), table);
        let mut expected = current.clone();
        let target = &mut expected.tables.get_mut("inventory").unwrap().columns[0];
        target.sql_type = "VARCHAR(40)".into();
        target.nullable = true;
        target.default = Some("'ready'".into());
        target.comment = Some("owner's label".into());
        let native = target.mysql.as_mut().unwrap();
        native.collation = Some("utf8mb4_general_ci".into());
        native.invisible = true;
        let diff = schema_diff(&current, &expected);
        assert!(matches!(
            diff.operations.as_slice(),
            [
                SchemaOperation::AlterCheckConstraints { .. },
                SchemaOperation::AlterMysqlColumn { .. },
                SchemaOperation::AlterCheckConstraints { .. },
            ]
        ));
        let ddl = crate::generator_for_dialect(Dialect::Mysql);
        let up = ddl.generate_all(&diff.operations);
        assert_eq!(up.len(), 1);
        assert_eq!(up[0].matches("MODIFY COLUMN").count(), 1);
        assert!(up[0].contains("MODIFY COLUMN `label` VARCHAR(40) CHARACTER SET `utf8mb4` COLLATE `utf8mb4_general_ci` NULL DEFAULT 'ready' INVISIBLE COMMENT 'owner''s label'"), "{up:?}");
        assert!(up[0].contains("DROP CONSTRAINT `valid_label`"));
        assert!(up[0].contains("ADD CONSTRAINT `valid_label` CHECK (length(label) > 0)"));
        let down = ddl.generate_rollback(&diff.operations);
        assert_eq!(down.len(), 1);
        assert_eq!(down[0].matches("MODIFY COLUMN").count(), 1);
        assert!(down[0].contains("VARCHAR(20) CHARACTER SET `utf8mb4` COLLATE `utf8mb4_bin` NOT NULL DEFAULT 'draft' COMMENT 'original'"));
        assert!(!down[0].contains("INVISIBLE"));
    }

    #[test]
    fn mysql_sequential_column_changes_and_rollback_keep_complete_definitions() {
        let mut column = make_column("qty", "INT", false);
        column.default = Some("7".into());
        column.comment = Some("retained comment".into());
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        current
            .tables
            .insert("inventory".into(), make_table("inventory", vec![column]));
        let mut expected = current.clone();
        let next = &mut expected.tables.get_mut("inventory").unwrap().columns[0];
        next.sql_type = "BIGINT".into();
        next.parsed_type = ParsedSqlType::parse("BIGINT");
        next.nullable = true;
        next.default = Some("9".into());
        let changes = schema_diff(&current, &expected);
        assert!(matches!(
            changes.operations.as_slice(),
            [
                SchemaOperation::AlterColumnType { .. },
                SchemaOperation::AlterColumnNullable { .. },
                SchemaOperation::AlterColumnDefault { .. },
            ]
        ));
        let ddl = crate::ddl::generator_for_dialect(Dialect::Mysql);
        assert_eq!(
            ddl.generate_all(&changes.operations),
            [
                "ALTER TABLE `inventory` MODIFY COLUMN `qty` BIGINT NOT NULL DEFAULT 7 COMMENT 'retained comment'",
                "ALTER TABLE `inventory` MODIFY COLUMN `qty` BIGINT NULL DEFAULT 7 COMMENT 'retained comment'",
                "ALTER TABLE `inventory` ALTER COLUMN `qty` SET DEFAULT 9",
            ]
        );
        assert_eq!(
            ddl.generate_rollback(&changes.operations),
            [
                "ALTER TABLE `inventory` ALTER COLUMN `qty` SET DEFAULT 7",
                "ALTER TABLE `inventory` MODIFY COLUMN `qty` BIGINT NOT NULL DEFAULT 7 COMMENT 'retained comment'",
                "ALTER TABLE `inventory` MODIFY COLUMN `qty` INT NOT NULL DEFAULT 7 COMMENT 'retained comment'",
            ]
        );
    }

    #[test]
    fn mysql_type_comparison_preserves_unsigned_and_enum_label_semantics() {
        for (left, right) in [
            ("int(11) unsigned", "INT UNSIGNED"),
            ("bigint(20)", "BIGINT"),
            ("integer(8)", "INT"),
            ("enum('draft', 'paid')", "ENUM('draft','paid')"),
        ] {
            assert_eq!(normalize_mysql_type(left), normalize_mysql_type(right));
        }
        for (left, right) in [
            ("int(11) unsigned", "INT"),
            ("INT UNSIGNED", "INT"),
            ("BIGINT(20) UNSIGNED ZEROFILL", "BIGINT"),
            ("ENUM('draft')", "ENUM('DRAFT')"),
            ("SET('paid','new')", "SET('new','paid')"),
        ] {
            let mut current = DatabaseSchema::new(Dialect::Mysql);
            current.tables.insert(
                "inventory".into(),
                make_table("inventory", vec![make_column("qty", left, false)]),
            );
            let mut expected = current.clone();
            expected.tables.get_mut("inventory").unwrap().columns[0].sql_type = right.into();
            assert!(
                matches!(
                    schema_diff(&current, &expected).operations.as_slice(),
                    [SchemaOperation::AlterColumnType { .. }]
                ),
                "{left} must differ from {right}"
            );
        }
    }

    #[test]
    fn sqlite_generated_additions_resolve_new_inputs_and_preserve_native_adds() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "lines".into(),
            make_table("lines", vec![make_column("qty", "INT", true)]),
        );
        for (expression, rebuild) in [
            ("AS ([net] + 2) VIRTUAL", true),
            ("AS (units + 2) stored /* catalog comment */", true),
            ("AS (length('net') + fee) VIRTUAL", false),
        ] {
            let mut expected = current.clone();
            let columns = &mut expected.tables.get_mut("lines").unwrap().columns;
            columns[0].name = "units".into();
            let mut gross = make_column("gross", "INT", true);
            gross.sqlite_generated = Some(expression.into());
            let mut net = make_column("net", "INT", true);
            net.sqlite_generated = Some("AS (units * 2)".into());
            let mut fee = make_column("fee", "INT", false);
            fee.default = Some("3".into());
            columns.extend([gross, net, fee]);
            let diff = schema_diff(&current, &expected);
            if rebuild {
                assert!(matches!(diff.operations.as_slice(), [
                    SchemaOperation::RenameColumn { .. },
                    SchemaOperation::AddSqliteColumns { table_info, columns },
                ] if table_info.column("units").is_some() && columns.len() == 3));
                let op = &diff.operations[1];
                assert!(
                    matches!(op.inverse(), Some(SchemaOperation::DropSqliteColumns { table_info, columns })
                    if table_info.columns.len() == 4 && columns == ["gross", "net", "fee"])
                );
                assert!(op.inverse_with_dialect(Dialect::Postgres).is_none());
            } else {
                assert!(matches!(diff.operations.as_slice(), [
                    SchemaOperation::AddColumn { column: input, .. },
                    SchemaOperation::RenameColumn { .. },
                    SchemaOperation::AddColumn { column: first, .. },
                    SchemaOperation::AddColumn { column: second, .. },
                ] if input.name == "fee" && first.name == "gross" && second.name == "net"));
            }
        }
    }

    #[test]
    fn mysql_default_comparison_only_removes_complete_outer_grouping() {
        for (left, right) in [
            (Some("current_timestamp()"), Some("CURRENT_TIMESTAMP")),
            (Some("((7 + 2))"), Some("(7 + 2)")),
            (Some("NULL"), None),
            (Some("('NULL')"), Some("'NULL'")),
        ] {
            assert!(column_defaults_equal(left, right, Dialect::Mysql));
        }
        for (left, right) in [
            (Some("'NULL'"), None),
            (Some("(7) + (2)"), Some("7 + 2")),
            (Some("CURRENT_TIMESTAMP(6)"), Some("CURRENT_TIMESTAMP")),
            (Some("'Draft'"), Some("'draft'")),
        ] {
            assert!(!column_defaults_equal(left, right, Dialect::Mysql));
        }
    }

    #[test]
    fn incomplete_check_operations_refuse_the_entire_script() {
        use crate::ddl::{UNSUPPORTED_CHECK_CONSTRAINTS, generator_for_dialect};
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let table = make_table("inventory", vec![make_column("qty", "INTEGER", false)]);
            let missing = CheckConstraintInfo {
                name: Some("absent".into()),
                expression: "qty > 0".into(),
            };
            let operation = SchemaOperation::AlterCheckConstraints {
                table_info: table,
                remove: vec![missing],
                add: Vec::new(),
            };
            let ddl = generator_for_dialect(dialect);
            assert_eq!(
                ddl.generate_all(&[SchemaOperation::DropTable("keep_me".into()), operation]),
                [UNSUPPORTED_CHECK_CONSTRAINTS]
            );
        }
    }

    #[test]
    fn postgres_key_reorder_resolves_the_same_schema_as_introspection() {
        for (name, schema_lookup) in [
            (r#""tenant.one"."pairs.v2""#, r#""tenant.one"."pairs.v2""#),
            ("pairs", "current_schema()"),
        ] {
            let mut table = make_table(
                name,
                vec![
                    make_column("a", "INTEGER", false),
                    make_column("b", "INTEGER", false),
                ],
            );
            table.primary_key = vec!["a".into(), "b".into()];
            let op = SchemaOperation::ReorderPrimaryKey {
                table_info: table,
                columns: vec!["b".into(), "a".into()],
            };
            let ddl = crate::ddl::generator_for_dialect(Dialect::Postgres);
            for statements in [
                ddl.generate(&op),
                ddl.generate_rollback(std::slice::from_ref(&op)),
            ] {
                assert!(statements[0].contains(schema_lookup), "{statements:?}");
            }
        }
    }

    #[test]
    fn a_rename_with_reordered_key_keeps_the_table_and_uses_its_new_name() {
        let mut before = DatabaseSchema::new(Dialect::Postgres);
        let mut table = make_table(
            "old_pairs",
            vec![
                make_column("a", "INTEGER", false),
                make_column("b", "INTEGER", false),
            ],
        );
        table.primary_key = vec!["a".into(), "b".into()];
        before.tables.insert(table.name.clone(), table.clone());
        table.name = "new_pairs".into();
        table.primary_key.reverse();
        let mut after = DatabaseSchema::new(Dialect::Postgres);
        after.tables.insert(table.name.clone(), table);
        assert!(
            matches!(schema_diff(&before, &after).operations.as_slice(), [
            SchemaOperation::RenameTable { .. },
            SchemaOperation::ReorderPrimaryKey { table_info, .. }
        ] if table_info.name == "new_pairs")
        );
    }

    #[test]
    fn direct_native_key_reorders_reject_membership_changes() {
        let mut table = make_table(
            "pairs",
            vec![
                make_column("a", "INTEGER", false),
                make_column("b", "INTEGER", false),
            ],
        );
        table.primary_key = vec!["a".into(), "b".into()];
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let ddl = crate::ddl::generator_for_dialect(dialect);
            for columns in [
                vec!["a".into()],
                vec!["b".into(), "b".into()],
                vec!["b".into(), "c".into()],
            ] {
                let op = SchemaOperation::ReorderPrimaryKey {
                    table_info: table.clone(),
                    columns,
                };
                assert_eq!(
                    ddl.generate_all(std::slice::from_ref(&op)),
                    [crate::ddl::UNSUPPORTED_PK_REORDER]
                );
                assert_eq!(
                    ddl.generate_rollback(&[op]),
                    [crate::ddl::UNSUPPORTED_PK_REORDER]
                );
            }
        }
    }

    #[test]
    fn sqlite_and_mysql_refuse_the_whole_batch_for_an_order_change_in_either_direction() {
        let mut table = make_table(
            "pairs",
            vec![
                make_column("a", "INTEGER", false),
                make_column("b", "INTEGER", false),
            ],
        );
        table.primary_key = vec!["a".into(), "b".into()];
        let ops = [
            SchemaOperation::RenameTable {
                from: "old".into(),
                to: "new".into(),
            },
            SchemaOperation::ReorderPrimaryKey {
                table_info: table,
                columns: vec!["b".into(), "a".into()],
            },
        ];
        for dialect in [Dialect::Sqlite, Dialect::Mysql] {
            let ddl = crate::ddl::generator_for_dialect(dialect);
            assert_eq!(ddl.generate_all(&ops), [crate::ddl::UNSUPPORTED_PK_REORDER]);
            assert_eq!(
                ddl.generate_rollback(&ops),
                [crate::ddl::UNSUPPORTED_PK_REORDER]
            );
        }
    }

    #[test]
    fn scalar_foreign_keys_on_one_column_match_with_multiplicity() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let mut table = make_table("links", vec![make_column("ref", "INTEGER", false)]);
            let key = |name: &str, target: &str| ForeignKeyInfo {
                postgres: None,
                deferrability: Default::default(),
                name: Some(name.to_owned()),
                column: "ref".into(),
                foreign_table: target.into(),
                foreign_column: "id".into(),
                on_delete: None,
                on_update: None,
            };
            table.foreign_keys = vec![key("a", "first"), key("b", "second"), key("c", "first")];
            let mut original = DatabaseSchema::new(dialect);
            original.tables.insert(table.name.clone(), table);
            let mut target = original.clone();
            let keys = &mut target.tables.get_mut("links").unwrap().foreign_keys;
            keys.reverse();
            assert!(schema_diff(&original, &target).is_empty());
            let keys = &mut target.tables.get_mut("links").unwrap().foreign_keys;
            keys.remove(2);
            keys.push(key("d", "third"));
            let diff = schema_diff(&original, &target);
            assert!(
                matches!(diff.operations.as_slice(), [
                SchemaOperation::DropForeignKey { name, .. },
                SchemaOperation::AddForeignKey { fk, .. }
            ] if name == "a" && fk.foreign_table == "third"),
                "{dialect:?}: {:?}",
                diff.operations
            );
            let ddl = crate::ddl::generator_for_dialect(dialect);
            assert!(
                !ddl.generate_rollback(&diff.operations)
                    .iter()
                    .any(|sql| sql == crate::ddl::IRREVERSIBLE_DOWN
                        || sql == crate::ddl::UNSUPPORTED_COMPOSITE_FK)
            );
        }
    }

    #[test]
    fn unnamed_sqlite_constraints_in_older_snapshots_get_distinct_rollback_names() {
        let mut table = make_table("links", vec![make_column("ref", "INTEGER", false)]);
        for parent in ["first", "second", "third"] {
            table.foreign_keys.push(ForeignKeyInfo {
                name: None,
                postgres: None,
                deferrability: Default::default(),
                column: "ref".into(),
                foreign_table: parent.into(),
                foreign_column: "id".into(),
                on_delete: None,
                on_update: None,
            });
        }
        let mut original = DatabaseSchema::new(Dialect::Sqlite);
        original.tables.insert(table.name.clone(), table);
        let mut target = original.clone();
        target.tables.get_mut("links").unwrap().foreign_keys.clear();
        let removed = schema_diff(&original, &target);
        let names: HashSet<_> = removed
            .operations
            .iter()
            .map(|op| {
                assert!(matches!(
                    op.inverse(),
                    Some(SchemaOperation::AddForeignKey { .. })
                ));
                let SchemaOperation::DropForeignKey { name, .. } = op else {
                    panic!("{op:?}");
                };
                name
            })
            .collect();
        assert_eq!(names.len(), 3);
        let added = schema_diff(&target, &original);
        assert_eq!(added.operations.len(), 3);
        let mut state = target.tables["links"].clone();
        for op in &added.operations {
            apply_op_to_table_info(&mut state, op);
        }
        assert_eq!(state.foreign_keys.len(), 3);
    }

    #[test]
    fn named_composite_foreign_keys_are_created_and_dropped_as_one_constraint() {
        use crate::ddl::{UNSUPPORTED_COMPOSITE_FK, generator_for_dialect};
        for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
            let mut children = make_table(
                "children",
                vec![
                    make_column("x", "INTEGER", false),
                    make_column("y", "INTEGER", false),
                ],
            );
            for (column, target) in [("y", "k1"), ("x", "k2")] {
                children.foreign_keys.push(ForeignKeyInfo {
                    postgres: None,
                    deferrability: Default::default(),
                    name: Some("pair_fk".into()),
                    column: column.into(),
                    foreign_table: "parents".into(),
                    foreign_column: target.into(),
                    on_delete: Some("CASCADE".into()),
                    on_update: None,
                });
            }
            let ddl = generator_for_dialect(dialect);
            let create = ddl
                .generate(&SchemaOperation::CreateTable(children.clone()))
                .join(" ");
            let quote = |s: &str| {
                if dialect == Dialect::Mysql {
                    format!("`{s}`")
                } else {
                    format!("\"{s}\"")
                }
            };
            assert!(
                create.contains(&format!(
                    "CONSTRAINT {} FOREIGN KEY ({}, {}) REFERENCES {}({}, {}) ON DELETE CASCADE",
                    quote("pair_fk"),
                    quote("y"),
                    quote("x"),
                    quote("parents"),
                    quote("k1"),
                    quote("k2")
                )),
                "{create}"
            );
            assert_eq!(create.matches("FOREIGN KEY").count(), 1);
            if dialect == Dialect::Sqlite {
                let drop_member = SchemaOperation::DropColumn {
                    table: children.name.clone(),
                    column: "x".into(),
                    table_info: Some(children.clone()),
                };
                let replace_member = SchemaOperation::AddForeignKey {
                    table: children.name.clone(),
                    fk: children.foreign_keys[0].clone(),
                    table_info: Some(children.clone()),
                };
                for op in [drop_member, replace_member] {
                    assert_eq!(ddl.generate(&op), [UNSUPPORTED_COMPOSITE_FK]);
                }
            }
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert("children".into(), children.clone());
            assert!(schema_diff(&current, &current).is_empty());
            if dialect == Dialect::Mysql {
                let model = current.clone();
                current
                    .tables
                    .get_mut("children")
                    .unwrap()
                    .indexes
                    .push(IndexInfo {
                        sqlite_key_collations: Vec::new(),
                        name: "pair_fk".into(),
                        native_terms: None,
                        sqlite_terms: None,
                        columns: vec!["y".into(), "x".into()],
                        unique: false,
                        primary: false,
                        index_type: Some("BTREE".into()),
                    });
                assert!(
                    schema_diff(&current, &model).is_empty(),
                    "keep MySQL's FK supporting index"
                );
            }

            let mut expected = current.clone();
            expected
                .tables
                .get_mut("children")
                .unwrap()
                .foreign_keys
                .clear();
            let diff = schema_diff(&current, &expected);
            assert!(
                matches!(diff.operations.as_slice(), [SchemaOperation::DropForeignKey { name, .. }] if name == "pair_fk")
            );
            let mut changed = children.clone();
            changed.foreign_keys[1].foreign_column = "other".into();
            let mut installed = expected.clone();
            installed.tables.insert("children".into(), children.clone());
            let added = schema_diff(&expected, &installed);
            let add = ddl.generate_all(&added.operations).join(" ");
            assert!(
                add.contains(&format!("FOREIGN KEY ({}, {})", quote("y"), quote("x"))),
                "{add}"
            );
            assert_eq!(add.matches("FOREIGN KEY (").count(), 1, "{add}");
            assert!(
                ddl.generate_rollback(&diff.operations)
                    .join(" ")
                    .contains(&format!(
                        "REFERENCES {}({}, {})",
                        quote("parents"),
                        quote("k1"),
                        quote("k2")
                    ))
            );
            expected.tables.insert("children".into(), changed.clone());
            let replaced = schema_diff(&current, &expected);
            assert!(
                matches!(replaced.operations.as_slice(), [SchemaOperation::SetCompositeForeignKey { replaces: Some(previous), .. }] if previous == "pair_fk")
            );
            for (sql, target) in [
                (ddl.generate_all(&replaced.operations), "other"),
                (ddl.generate_rollback(&replaced.operations), "k2"),
            ] {
                if dialect != Dialect::Sqlite {
                    assert_eq!(sql.len(), 1);
                }
                assert!(sql.join(" ").contains(&format!(
                    "REFERENCES {}({}, {}) ON DELETE CASCADE",
                    quote("parents"),
                    quote("k1"),
                    quote(target)
                )));
            }
            let mut partial = children.clone();
            partial.foreign_keys.pop();
            // A malformed group and a transition that would leave just one
            // member both fail before any earlier operation can be emitted.
            changed.foreign_keys[1].foreign_table = "different_parent".into();
            for t in [changed, partial] {
                expected.tables.insert("children".into(), t);
                let mut diff = schema_diff(&current, &expected);
                diff.operations
                    .insert(0, SchemaOperation::DropTable("must_survive".into()));
                assert_eq!(
                    ddl.generate_all(&diff.operations),
                    [UNSUPPORTED_COMPOSITE_FK]
                );
            }
        }
    }

    #[test]
    fn composite_foreign_key_drop_restores_both_members_in_order() {
        let mut table = make_table("lines", vec![]);
        for column in ["order_id", "line_no"] {
            table.foreign_keys.push(ForeignKeyInfo {
                name: Some("line_fk".into()),
                postgres: None,
                deferrability: Default::default(),
                column: column.into(),
                foreign_table: "items".into(),
                foreign_column: column.into(),
                on_delete: None,
                on_update: None,
            });
        }
        let drop = SchemaOperation::DropForeignKey {
            table: table.name.clone(),
            name: "line_fk".into(),
            table_info: Some(table),
        };
        let Some(SchemaOperation::SetCompositeForeignKey {
            members,
            replaces: None,
            ..
        }) = drop.inverse()
        else {
            panic!("missing composite inverse");
        };
        assert_eq!(
            members
                .iter()
                .map(|fk| fk.column.as_str())
                .collect::<Vec<_>>(),
            ["order_id", "line_no"]
        );
    }

    #[test]
    fn composite_additions_preserve_overlapping_constraints_and_inverse_snapshots() {
        use crate::ddl::{UNSUPPORTED_COMPOSITE_FK, generator_for_dialect};
        for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
            let mut table = make_table(
                "lines",
                ["tenant", "first", "second"]
                    .map(|column| make_column(column, "INTEGER", false))
                    .to_vec(),
            );
            table.foreign_keys.push(ForeignKeyInfo {
                name: Some("tenant_fk".into()),
                postgres: None,
                deferrability: Default::default(),
                column: "tenant".into(),
                foreign_table: "tenants".into(),
                foreign_column: "id".into(),
                on_delete: None,
                on_update: None,
            });
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(table.name.clone(), table.clone());
            let mut expected = current.clone();
            for (name, source) in [("first_fk", "first"), ("second_fk", "second")] {
                for (column, target) in [(source, "id"), ("tenant", "tenant")] {
                    expected
                        .tables
                        .get_mut("lines")
                        .unwrap()
                        .foreign_keys
                        .push(ForeignKeyInfo {
                            postgres: None,
                            deferrability: Default::default(),
                            name: Some(name.into()),
                            column: column.into(),
                            foreign_table: "targets".into(),
                            foreign_column: target.into(),
                            on_delete: Some("CASCADE".into()),
                            on_update: Some("CASCADE".into()),
                        });
                }
            }
            let diff = schema_diff(&current, &expected);
            assert_eq!(diff.operations.len(), 2, "{:#?}", diff.operations);
            assert!(diff.operations.iter().all(|op| matches!(op, SchemaOperation::SetCompositeForeignKey { replaces: None, members, .. } if members.len() == 2)));
            let ddl = generator_for_dialect(dialect);
            assert!(
                !ddl.generate_all(&diff.operations)
                    .iter()
                    .any(|sql| sql == UNSUPPORTED_COMPOSITE_FK)
            );
            if dialect == Dialect::Sqlite {
                let after = diff.operations[1].table_info_after().unwrap();
                assert_eq!(after.foreign_keys.len(), 5);
                assert_eq!(named_composite_keys(&after.foreign_keys).len(), 2);
                assert_eq!(
                    ddl.generate(&diff.operations[1])
                        .join(" ")
                        .matches("FOREIGN KEY")
                        .count(),
                    3
                );
                let restored = diff.operations[0]
                    .inverse()
                    .unwrap()
                    .table_info_after()
                    .unwrap();
                assert_eq!(restored.foreign_keys.len(), 1);
                assert_eq!(restored.foreign_keys[0].name.as_deref(), Some("tenant_fk"));
            }
            assert!(
                !ddl.generate_rollback(&diff.operations)
                    .iter()
                    .any(|sql| sql.starts_with("SELECT __sqlmodel_"))
            );
            let reverse = schema_diff(&expected, &current);
            assert_eq!(
                reverse.operations.len(),
                2,
                "removing composite keys must retain the overlapping scalar: {:#?}",
                reverse.operations
            );
            assert!(
                reverse
                    .operations
                    .iter()
                    .all(|op| matches!(op, SchemaOperation::DropForeignKey { .. }))
            );
        }
    }

    #[test]
    fn distinct_scalar_and_composite_constraints_can_replace_each_other() {
        use crate::ddl::{UNSUPPORTED_COMPOSITE_FK, generator_for_dialect};
        for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
            let mut table = make_table(
                "children",
                ["parent", "tenant"]
                    .map(|column| make_column(column, "INTEGER", false))
                    .to_vec(),
            );
            table.foreign_keys.push(ForeignKeyInfo {
                name: Some("parent_scalar_fk".into()),
                postgres: None,
                deferrability: Default::default(),
                column: "parent".into(),
                foreign_table: "parents".into(),
                foreign_column: "id".into(),
                on_delete: None,
                on_update: None,
            });
            let mut scalar = DatabaseSchema::new(dialect);
            scalar.tables.insert(table.name.clone(), table);
            let mut composite = scalar.clone();
            let keys = &mut composite.tables.get_mut("children").unwrap().foreign_keys;
            keys[0].name = Some("parent_tuple_fk".into());
            keys.push(ForeignKeyInfo {
                postgres: None,
                deferrability: Default::default(),
                name: Some("parent_tuple_fk".into()),
                column: "tenant".into(),
                foreign_table: "parents".into(),
                foreign_column: "tenant".into(),
                on_delete: None,
                on_update: None,
            });
            let ddl = generator_for_dialect(dialect);
            for (before, after) in [(&scalar, &composite), (&composite, &scalar)] {
                let diff = schema_diff(before, after);
                assert_eq!(diff.operations.len(), 2, "{:#?}", diff.operations);
                assert!(matches!(
                    diff.operations[0],
                    SchemaOperation::DropForeignKey { .. }
                ));
                assert!(
                    !ddl.generate_all(&diff.operations)
                        .iter()
                        .any(|sql| sql == UNSUPPORTED_COMPOSITE_FK)
                );
                let down = ddl.generate_rollback(&diff.operations).join(" ");
                assert!(!down.contains("SELECT __sqlmodel_"), "{down}");
                if dialect == Dialect::Sqlite {
                    let final_table = diff.operations[1].table_info_after().unwrap();
                    assert_eq!(
                        final_table.foreign_keys.len(),
                        after.tables["children"].foreign_keys.len()
                    );
                }
            }
        }
    }

    #[test]
    fn sqlite_composite_snapshot_names_never_merge_independent_constraints() {
        use crate::ddl::{DdlGenerator, SqliteDdlGenerator};
        let mut table = make_table(
            "children",
            ["a", "b", "c", "tenant"]
                .map(|column| make_column(column, "INTEGER", false))
                .to_vec(),
        );
        for (column, target) in [("a", "id"), ("tenant", "tenant")] {
            table.foreign_keys.push(ForeignKeyInfo {
                name: Some("sqlmodel_sqlite_fk_0".into()),
                postgres: None,
                deferrability: Default::default(),
                column: column.into(),
                foreign_table: "targets".into(),
                foreign_column: target.into(),
                on_delete: None,
                on_update: None,
            });
        }
        table.foreign_keys.push(ForeignKeyInfo {
            name: None,
            postgres: None,
            deferrability: Default::default(),
            column: "tenant".into(),
            foreign_table: "tenants".into(),
            foreign_column: "id".into(),
            on_delete: None,
            on_update: None,
        });
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(table.name.clone(), table);
        let mut expected = current.clone();
        let wanted = expected.tables.get_mut("children").unwrap();
        for fk in &mut wanted.foreign_keys[..2] {
            fk.name = Some("declared_first".into());
        }
        for (name, source) in [("sqlmodel_sqlite_fk_0", "b"), ("fk_children_tenant", "c")] {
            for (column, target) in [(source, "id"), ("tenant", "tenant")] {
                wanted.foreign_keys.push(ForeignKeyInfo {
                    postgres: None,
                    deferrability: Default::default(),
                    name: Some(name.into()),
                    column: column.into(),
                    foreign_table: "targets".into(),
                    foreign_column: target.into(),
                    on_delete: None,
                    on_update: None,
                });
            }
        }
        let diff = schema_diff(&current, &expected);
        assert_eq!(diff.operations.len(), 2, "{:#?}", diff.operations);
        let after = diff.operations[1].table_info_after().unwrap();
        assert_eq!(named_composite_keys(&after.foreign_keys).len(), 3);
        assert_eq!(after.foreign_keys.len(), 7);
        let mut actual = current.clone();
        actual.tables.insert("children".into(), after.clone());
        assert!(schema_diff(&actual, &expected).is_empty());
        let sql = SqliteDdlGenerator.generate(&diff.operations[1]).join(" ");
        assert_eq!(sql.matches("FOREIGN KEY").count(), 4, "{sql}");
        let scalar = SchemaOperation::AddForeignKey {
            table: after.name.clone(),
            fk: ForeignKeyInfo {
                name: Some("independent_tenant_fk".into()),
                postgres: None,
                deferrability: Default::default(),
                column: "tenant".into(),
                foreign_table: "tenants".into(),
                foreign_column: "id".into(),
                on_delete: None,
                on_update: None,
            },
            table_info: Some(after),
        };
        let sql = SqliteDdlGenerator.generate(&scalar).join(" ");
        assert_eq!(sql.matches("FOREIGN KEY").count(), 5, "{sql}");
    }

    #[test]
    fn malformed_composite_constraints_fail_before_any_forward_or_rollback_ddl() {
        use crate::ddl::{UNSUPPORTED_COMPOSITE_FK, generator_for_dialect};
        let members: Vec<_> = ["b", "a"]
            .map(|column| ForeignKeyInfo {
                name: Some("pair\"`fk".into()),
                postgres: None,
                deferrability: Default::default(),
                column: column.into(),
                foreign_table: "target\"`table".into(),
                foreign_column: column.into(),
                on_delete: Some("CASCADE".into()),
                on_update: None,
            })
            .to_vec();
        for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
            let table = make_table(
                "children",
                ["a", "b"]
                    .map(|column| make_column(column, "INTEGER", true))
                    .to_vec(),
            );
            let ddl = generator_for_dialect(dialect);
            for case in 0..6 {
                let mut invalid = members.clone();
                match case {
                    0 => invalid.clear(),
                    1 => {
                        invalid.pop();
                    }
                    2 => invalid[1].name = Some("another_fk".into()),
                    3 => invalid[1].foreign_table = "other_targets".into(),
                    4 => invalid[1].on_delete = Some("SET NULL".into()),
                    _ => invalid[1].foreign_column = ForeignKeyInfo::IMPLICIT_PRIMARY_KEY.into(),
                }
                let operation = SchemaOperation::SetCompositeForeignKey {
                    replaces: None,
                    members: invalid.clone(),
                    table_info: table.clone(),
                };
                assert_eq!(
                    ddl.generate_all(&[
                        SchemaOperation::DropTable("must_survive".into()),
                        operation
                    ]),
                    [UNSUPPORTED_COMPOSITE_FK]
                );
                if case >= 3 {
                    let mut before = table.clone();
                    before.foreign_keys = invalid;
                    let drop = SchemaOperation::DropForeignKey {
                        table: before.name.clone(),
                        name: "pair\"`fk".into(),
                        table_info: Some(before),
                    };
                    assert_eq!(
                        ddl.generate_rollback(&[drop, SchemaOperation::CreateTable(table.clone())]),
                        [UNSUPPORTED_COMPOSITE_FK]
                    );
                }
            }
            let operation = SchemaOperation::SetCompositeForeignKey {
                replaces: None,
                members: members.clone(),
                table_info: table,
            };
            let generated = ddl.generate(&operation).join(" ");
            let q = |name: &str| dialect.quote_identifier(name);
            assert!(
                generated.contains(&format!(
                    "CONSTRAINT {} FOREIGN KEY ({}, {}) REFERENCES {}({}, {}) ON DELETE CASCADE",
                    q("pair\"`fk"),
                    q("b"),
                    q("a"),
                    q("target\"`table"),
                    q("b"),
                    q("a")
                )),
                "{generated}"
            );
        }
    }

    #[test]
    fn foreign_key_timing_changes_are_reversible_for_scalar_and_composite_keys() {
        use crate::ForeignKeyDeferrability::{
            InitiallyDeferred, InitiallyImmediate, NotDeferrable,
        };
        use crate::ddl::generator_for_dialect;

        for dialect in [Dialect::Sqlite, Dialect::Postgres] {
            for width in [1, 2] {
                for before in [NotDeferrable, InitiallyImmediate, InitiallyDeferred] {
                    for after in [NotDeferrable, InitiallyImmediate, InitiallyDeferred] {
                        let mut table = make_table(
                            "children",
                            vec![
                                make_column("a", "INTEGER", true),
                                make_column("b", "INTEGER", true),
                            ],
                        );
                        table.foreign_keys = ["a", "b"]
                            .into_iter()
                            .take(width)
                            .map(|column| ForeignKeyInfo {
                                name: Some("child_fk".into()),
                                column: column.into(),
                                foreign_table: "parents".into(),
                                foreign_column: column.into(),
                                on_delete: None,
                                on_update: None,
                                postgres: None,
                                deferrability: before,
                            })
                            .collect();
                        let mut original = DatabaseSchema::new(dialect);
                        original.tables.insert(table.name.clone(), table.clone());
                        let mut target = original.clone();
                        for key in &mut target.tables.get_mut("children").unwrap().foreign_keys {
                            key.deferrability = after;
                        }
                        let diff = schema_diff(&original, &target);
                        if before == after {
                            assert!(diff.is_empty());
                            continue;
                        }
                        assert_eq!(
                            diff.operations.len(),
                            if width == 1 { 2 } else { 1 },
                            "{:#?}",
                            diff.operations
                        );
                        let ddl = generator_for_dialect(dialect);
                        let up = ddl.generate_all(&diff.operations).join("; ");
                        let down = ddl.generate_rollback(&diff.operations).join("; ");
                        let clause = |policy| match policy {
                            NotDeferrable => None,
                            InitiallyImmediate => Some("DEFERRABLE INITIALLY IMMEDIATE"),
                            InitiallyDeferred => Some("DEFERRABLE INITIALLY DEFERRED"),
                        };
                        for (sql, policy) in [(&up, after), (&down, before)] {
                            if let Some(expected) = clause(policy) {
                                assert!(sql.contains(expected), "{dialect:?}: {sql}");
                            } else {
                                assert!(!sql.contains("DEFERRABLE"), "{dialect:?}: {sql}");
                            }
                            assert!(!sql.contains("__sqlmodel_unsupported"), "{sql}");
                        }
                        let create = ddl
                            .generate(&SchemaOperation::CreateTable(table))
                            .join("; ");
                        assert!(
                            create.contains("CONSTRAINT \"child_fk\" FOREIGN KEY"),
                            "{create}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn inconsistent_composite_timing_refuses_the_complete_plan() {
        use crate::ddl::{UNSUPPORTED_COMPOSITE_FK, generator_for_dialect};
        let mut table = make_table(
            "children",
            vec![
                make_column("a", "INTEGER", true),
                make_column("b", "INTEGER", true),
            ],
        );
        table.foreign_keys = ["a", "b"]
            .map(|column| ForeignKeyInfo {
                name: Some("pair_fk".into()),
                column: column.into(),
                foreign_table: "parents".into(),
                foreign_column: column.into(),
                on_delete: None,
                on_update: None,
                postgres: None,
                deferrability: crate::ForeignKeyDeferrability::InitiallyDeferred,
            })
            .to_vec();
        table.foreign_keys[1].deferrability = crate::ForeignKeyDeferrability::NotDeferrable;
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            let ddl = generator_for_dialect(dialect);
            assert_eq!(
                ddl.generate_all(&[
                    SchemaOperation::DropTable("protected".into()),
                    SchemaOperation::CreateTable(table.clone()),
                ]),
                [UNSUPPORTED_COMPOSITE_FK]
            );
            let remove = SchemaOperation::DropForeignKey {
                table: table.name.clone(),
                name: "pair_fk".into(),
                table_info: Some(table.clone()),
            };
            assert_eq!(ddl.generate_rollback(&[remove]), [UNSUPPORTED_COMPOSITE_FK]);
        }
    }

    #[test]
    fn sqlite_composite_implicit_primary_key_targets_survive_add_and_rollback() {
        use crate::ddl::{DdlGenerator, SqliteDdlGenerator};
        let table = make_table(
            "children",
            ["b", "a"]
                .map(|column| make_column(column, "INTEGER", false))
                .to_vec(),
        );
        let members = ["b", "a"]
            .map(|column| ForeignKeyInfo {
                name: Some("implicit_fk".into()),
                postgres: None,
                deferrability: Default::default(),
                column: column.into(),
                foreign_table: "parents".into(),
                foreign_column: ForeignKeyInfo::IMPLICIT_PRIMARY_KEY.into(),
                on_delete: None,
                on_update: Some("CASCADE".into()),
            })
            .to_vec();
        let operation = SchemaOperation::SetCompositeForeignKey {
            replaces: None,
            members,
            table_info: table,
        };
        let sql = SqliteDdlGenerator.generate(&operation).join(" ");
        assert!(
            sql.contains("FOREIGN KEY (\"b\", \"a\") REFERENCES \"parents\" ON UPDATE CASCADE"),
            "{sql}"
        );
        assert!(!sql.contains(ForeignKeyInfo::IMPLICIT_PRIMARY_KEY));
        let drop = operation.inverse().unwrap();
        let restore = drop.inverse().unwrap();
        assert!(
            restore
                .table_info_after()
                .unwrap()
                .foreign_keys
                .iter()
                .all(ForeignKeyInfo::references_implicit_primary_key)
        );
    }

    #[test]
    fn postgres_keeps_serial_defaults_for_generated_keys() {
        let mut id = make_column("id", "BIGINT", false);
        id.auto_increment = true;
        id.default = Some("nextval('heroes_id_seq'::regclass)".into());
        let current = make_table("heroes", vec![id.clone()]);
        id.default = None;
        let mut diff = SchemaDiff::default();
        diff_column_details(
            &current,
            &current.columns[0],
            &id,
            Dialect::Postgres,
            &mut diff,
        );
        assert!(diff.is_empty());
        id.auto_increment = false;
        id.sql_type = "SERIAL8".into();
        diff_column_details(
            &current,
            &current.columns[0],
            &id,
            Dialect::Postgres,
            &mut diff,
        );
        assert!(diff.is_empty());
        id.sql_type = "BIGINT".into();
        diff_column_details(
            &current,
            &current.columns[0],
            &id,
            Dialect::Postgres,
            &mut diff,
        );
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterColumnDefault {
                to_default: None,
                ..
            }]
        ));
    }

    /// The inverse of a recreate-based operation carries the table as it is
    /// after the forward operation, so SQLite can rebuild it on rollback
    /// instead of emitting a placeholder error statement.
    #[test]
    fn sqlite_rollback_of_a_recreate_operation_is_runnable() {
        use crate::ddl::{DdlGenerator, SqliteDdlGenerator};

        let before = make_table(
            "players",
            vec![
                make_column("id", "INTEGER", false),
                make_column("name", "TEXT", false),
            ],
        );
        let mut relaxed = before.columns[1].clone();
        relaxed.nullable = true;
        let forward = SchemaOperation::AlterColumnNullable {
            table: "players".to_string(),
            column: relaxed,
            from_nullable: false,
            to_nullable: true,
            table_info: Some(before),
        };

        let inverse = forward.inverse().expect("reversible");
        match &inverse {
            SchemaOperation::AlterColumnNullable {
                from_nullable,
                to_nullable,
                table_info: Some(snapshot),
                ..
            } => {
                assert!(*from_nullable && !*to_nullable);
                let name = snapshot.columns.iter().find(|c| c.name == "name").unwrap();
                assert!(name.nullable, "snapshot reflects the forward change");
            }
            other => panic!("unexpected inverse: {other:?}"),
        }

        let down = SqliteDdlGenerator.generate_rollback(&[forward]).join(";\n");
        assert!(
            !down.contains("__sqlmodel_error__"),
            "rollback must be runnable SQL:\n{down}"
        );
        assert!(
            down.contains("CREATE TABLE"),
            "rollback recreates the table:\n{down}"
        );
        assert!(down.contains("\"name\" TEXT NOT NULL"), "{down}");
    }

    /// MySQL reports `BOOLEAN` back as `tinyint(1)` and keeps display widths
    /// on integers; none of that is a type change.
    #[test]
    fn mysql_type_normalization_ignores_display_widths() {
        for (reported, declared) in [
            ("tinyint(1)", "BOOLEAN"),
            ("tinyint(1)", "BOOL"),
            ("int(11)", "INTEGER"),
            ("int", "INT"),
            ("bigint(20)", "BIGINT"),
            ("smallint(6)", "SMALLINT"),
        ] {
            assert_eq!(
                normalize_type(reported, Dialect::Mysql),
                normalize_type(declared, Dialect::Mysql),
                "{reported} vs {declared}"
            );
        }
        // Parameters that matter are kept.
        assert_eq!(
            normalize_type("varchar(255)", Dialect::Mysql),
            "VARCHAR(255)"
        );
        assert_eq!(
            normalize_type("decimal(10,2)", Dialect::Mysql),
            "DECIMAL(10,2)"
        );
        assert_ne!(
            normalize_type("varchar(255)", Dialect::Mysql),
            normalize_type("varchar(64)", Dialect::Mysql)
        );
    }

    /// The index MySQL creates for a foreign key is not a difference; on other
    /// dialects an undeclared index still is.
    #[test]
    fn mysql_implicit_foreign_key_index_is_not_a_difference() {
        let fk_index = IndexInfo {
            sqlite_key_collations: Vec::new(),
            name: "team_id".to_string(),
            native_terms: None,
            sqlite_terms: None,
            columns: vec!["team_id".to_string()],
            unique: false,
            index_type: None,
            primary: false,
        };
        let fk = ForeignKeyInfo {
            name: Some("players_ibfk_1".to_string()),
            postgres: None,
            deferrability: Default::default(),
            column: "team_id".to_string(),
            foreign_table: "teams".to_string(),
            foreign_column: "id".to_string(),
            on_delete: None,
            on_update: None,
        };
        let mut current = make_table("players", vec![make_column("team_id", "BIGINT", false)]);
        current.foreign_keys = vec![fk.clone()];
        current.indexes = vec![fk_index];
        let mut expected = make_table("players", vec![make_column("team_id", "BIGINT", false)]);
        expected.foreign_keys = vec![fk];

        for (dialect, expect_drop) in [(Dialect::Mysql, false), (Dialect::Postgres, true)] {
            let mut cur = DatabaseSchema::new(dialect);
            cur.tables.insert("players".into(), current.clone());
            let mut exp = DatabaseSchema::new(dialect);
            exp.tables.insert("players".into(), expected.clone());
            let diff = schema_diff(&cur, &exp);
            let drops = diff
                .operations
                .iter()
                .filter(|op| matches!(op, SchemaOperation::DropIndex { .. }))
                .count();
            assert_eq!(
                drops,
                usize::from(expect_drop),
                "{dialect:?}: {:?}",
                diff.operations
            );
        }
    }

    #[test]
    fn mysql_fulltext_index_on_fk_columns_is_not_an_implicit_support_index() {
        let fk = ForeignKeyInfo {
            name: Some("player_team_code".into()),
            postgres: None,
            deferrability: Default::default(),
            column: "team_code".into(),
            foreign_table: "teams".into(),
            foreign_column: "code".into(),
            on_delete: None,
            on_update: None,
        };
        let support = IndexInfo {
            name: "team_code".into(),
            columns: vec!["team_code".into()],
            native_terms: None,
            sqlite_terms: None,
            sqlite_key_collations: vec![],
            unique: false,
            primary: false,
            index_type: Some("BTREE".into()),
        };
        let mut fulltext = support.clone();
        fulltext.name = "team_code_words".into();
        fulltext.index_type = Some("FULLTEXT".into());
        let mut table = make_table(
            "players",
            vec![make_column("team_code", "VARCHAR(64)", false)],
        );
        table.foreign_keys.push(fk);
        table.indexes = vec![support, fulltext];
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        current.tables.insert(table.name.clone(), table);
        let mut expected = current.clone();
        expected.tables.get_mut("players").unwrap().indexes.clear();
        let operations = schema_diff(&current, &expected).operations;
        assert!(
            matches!(operations.as_slice(), [SchemaOperation::DropIndex {
            name, index: Some(index), ..
        }] if name == "team_code_words" && index.index_type.as_deref() == Some("FULLTEXT"))
        );
    }

    /// Found by the e2e schema fixpoint scenario on MySQL: tables were created
    /// in hash-map order, so a referencing table could come before the table
    /// it references.
    #[test]
    fn new_tables_are_created_in_foreign_key_order_and_dropped_in_reverse() {
        let fk = |table: &str| ForeignKeyInfo {
            postgres: None,
            deferrability: Default::default(),
            name: None,
            column: format!("{table}_id"),
            foreign_table: table.to_string(),
            foreign_column: "id".to_string(),
            on_delete: None,
            on_update: None,
        };
        let mut teams = make_table("teams", vec![make_column("id", "INTEGER", false)]);
        teams.primary_key = vec!["id".into()];
        let mut players = make_table("players", vec![make_column("id", "INTEGER", false)]);
        players.foreign_keys = vec![fk("teams")];
        let mut awards = make_table("awards", vec![make_column("id", "INTEGER", false)]);
        awards.foreign_keys = vec![fk("players")];
        // "awards" < "players" < "teams" alphabetically, the opposite of the
        // dependency order, so name order alone would be wrong.
        let mut expected = DatabaseSchema::new(Dialect::Mysql);
        for t in [&awards, &players, &teams] {
            expected.tables.insert(t.name.clone(), t.clone());
        }

        let diff = schema_diff(&DatabaseSchema::new(Dialect::Mysql), &expected);
        let created: Vec<&str> = diff
            .operations
            .iter()
            .filter_map(|op| match op {
                SchemaOperation::CreateTable(t) => Some(t.name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(created, ["teams", "players", "awards"]);

        let diff = schema_diff(&expected, &DatabaseSchema::new(Dialect::Mysql));
        let dropped: Vec<&str> = diff
            .operations
            .iter()
            .filter_map(|op| match op {
                SchemaOperation::DropTable(name) => Some(name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(dropped, ["awards", "players", "teams"]);
    }

    #[test]
    fn cyclic_foreign_keys_are_installed_after_creation_and_removed_before_drop() {
        let mut a = make_table(
            "cycle_a",
            vec![
                make_column("id", "INTEGER", false),
                make_column("b_id", "INTEGER", true),
                make_column("parent_id", "INTEGER", true),
            ],
        );
        a.primary_key = vec!["id".into()];
        a.foreign_keys = vec![
            ForeignKeyInfo {
                name: None,
                column: "b_id".into(),
                foreign_table: "cycle_b".into(),
                foreign_column: "id".into(),
                on_delete: Some("SET NULL".into()),
                on_update: Some("CASCADE".into()),
                postgres: None,
                deferrability: Default::default(),
            },
            ForeignKeyInfo {
                name: Some("fk_a_self".into()),
                column: "parent_id".into(),
                foreign_table: "cycle_a".into(),
                foreign_column: "id".into(),
                on_delete: None,
                on_update: None,
                postgres: None,
                deferrability: Default::default(),
            },
        ];
        let mut b = make_table(
            "cycle_b",
            vec![
                make_column("id", "INTEGER", false),
                make_column("a_id", "INTEGER", true),
            ],
        );
        b.primary_key = vec!["id".into()];
        b.foreign_keys = vec![ForeignKeyInfo {
            name: Some("fk_b_a".into()),
            column: "a_id".into(),
            foreign_table: "cycle_a".into(),
            foreign_column: "id".into(),
            on_delete: None,
            on_update: None,
            postgres: None,
            deferrability: Default::default(),
        }];
        for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
            let empty = DatabaseSchema::new(dialect);
            let mut expected = empty.clone();
            for table in [&a, &b] {
                expected.tables.insert(table.name.clone(), table.clone());
            }
            let create = schema_diff(&empty, &expected);
            if dialect == Dialect::Sqlite {
                assert!(matches!(create.operations.as_slice(), [
                    SchemaOperation::CreateTable(first), SchemaOperation::CreateTable(second)
                ] if first.foreign_keys.len() == 2 && second.foreign_keys.len() == 1));
                continue;
            }
            let [
                SchemaOperation::CreateTable(first),
                SchemaOperation::CreateTable(second),
                SchemaOperation::AddForeignKey {
                    table,
                    fk,
                    table_info: Some(before),
                },
            ] = create.operations.as_slice()
            else {
                panic!("unexpected cyclic creation: {:?}", create.operations);
            };
            assert_eq!(
                (first.name.as_str(), second.name.as_str()),
                ("cycle_a", "cycle_b")
            );
            assert_eq!(first.foreign_keys.len(), 1);
            assert_eq!(first.foreign_keys[0].name.as_deref(), Some("fk_a_self"));
            assert_eq!(second.foreign_keys[0].name.as_deref(), Some("fk_b_a"));
            assert_eq!(table, "cycle_a");
            assert_eq!(fk.column, "b_id");
            assert_eq!(fk.on_delete.as_deref(), Some("SET NULL"));
            assert_eq!(fk.on_update.as_deref(), Some("CASCADE"));
            assert_eq!(before.foreign_keys.len(), 1);
            let ddl = crate::ddl::generator_for_dialect(dialect);
            let up = ddl.generate_all(&create.operations);
            assert_eq!(up.len(), 3);
            assert!(up[2].starts_with("ALTER TABLE "));
            assert!(up[2].contains("ON DELETE SET NULL ON UPDATE CASCADE"));
            let down = ddl.generate_rollback(&create.operations);
            assert_eq!(down.len(), 3);
            assert!(down[0].starts_with("ALTER TABLE "));
            assert!(down[0].contains("fk_cycle_a_b_id"));
            assert_eq!(
                down[1],
                format!(
                    "DROP TABLE IF EXISTS {}",
                    dialect.quote_identifier("cycle_b")
                )
            );
            assert_eq!(
                down[2],
                format!(
                    "DROP TABLE IF EXISTS {}",
                    dialect.quote_identifier("cycle_a")
                )
            );
            let drop = schema_diff(&expected, &empty);
            assert!(matches!(drop.operations.as_slice(), [
                SchemaOperation::DropForeignKey { table, name, table_info: Some(before) },
                SchemaOperation::DropTable(second), SchemaOperation::DropTable(first)
            ] if table == "cycle_a" && name == "fk_cycle_a_b_id"
                && before.foreign_keys.len() == 2 && second == "cycle_b" && first == "cycle_a"));
            let skip = schema_diff_with_policy(&expected, &empty, DestructivePolicy::Skip);
            assert!(skip.is_empty(), "skipping DROP must retain every FK");
            assert_eq!(skip.warnings.len(), 2);
        }
    }

    #[test]
    fn cyclic_composite_foreign_keys_keep_namespace_member_order_and_preflight() {
        let mut a = make_table(
            "tenant.cycle_a",
            ["tenant", "id", "remote_tenant", "remote_id"]
                .into_iter()
                .map(|column| make_column(column, "INTEGER", false))
                .collect(),
        );
        a.primary_key = vec!["tenant".into(), "id".into()];
        let mut b = a.clone();
        b.name = "tenant.cycle_b".into();
        b.primary_key = vec!["id".into(), "tenant".into()];
        for (local, remote) in [("remote_id", "id"), ("remote_tenant", "tenant")] {
            a.foreign_keys.push(ForeignKeyInfo {
                name: Some("fk_a_pair".into()),
                column: local.into(),
                foreign_table: "cycle_b".into(),
                foreign_column: remote.into(),
                on_delete: Some("CASCADE".into()),
                on_update: Some("CASCADE".into()),
                postgres: None,
                deferrability: Default::default(),
            });
        }
        for (local, remote) in [("remote_tenant", "tenant"), ("remote_id", "id")] {
            b.foreign_keys.push(ForeignKeyInfo {
                name: Some("fk_b_pair".into()),
                column: local.into(),
                foreign_table: "tenant.cycle_a".into(),
                foreign_column: remote.into(),
                on_delete: Some("CASCADE".into()),
                on_update: Some("CASCADE".into()),
                postgres: None,
                deferrability: Default::default(),
            });
        }
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let empty = DatabaseSchema::new(dialect);
            let mut expected = empty.clone();
            for table in [&a, &b] {
                expected.tables.insert(table.name.clone(), table.clone());
            }
            if dialect == Dialect::Postgres {
                for fk in &mut expected
                    .tables
                    .get_mut("tenant.cycle_a")
                    .unwrap()
                    .foreign_keys
                {
                    fk.deferrability = crate::ForeignKeyDeferrability::InitiallyDeferred;
                }
            }
            let diff = schema_diff(&empty, &expected);
            let [
                SchemaOperation::CreateTable(first),
                SchemaOperation::CreateTable(second),
                SchemaOperation::SetCompositeForeignKey {
                    replaces: None,
                    members,
                    table_info,
                },
            ] = diff.operations.as_slice()
            else {
                panic!("unexpected composite cycle: {:?}", diff.operations);
            };
            assert!(first.foreign_keys.is_empty());
            assert_eq!(second.foreign_keys.len(), 2);
            assert_eq!(table_info.name, "tenant.cycle_a");
            assert!(table_info.foreign_keys.is_empty());
            assert_eq!(
                members
                    .iter()
                    .map(|fk| fk.column.as_str())
                    .collect::<Vec<_>>(),
                ["remote_id", "remote_tenant"]
            );
            assert!(
                members
                    .iter()
                    .all(|fk| fk.foreign_table == "tenant.cycle_b")
            );
            let ddl = crate::ddl::generator_for_dialect(dialect);
            let up = ddl.generate_all(&diff.operations);
            assert_eq!(up.len(), 3);
            let key = if dialect == Dialect::Postgres {
                "FOREIGN KEY (\"remote_id\", \"remote_tenant\") REFERENCES \"tenant\".\"cycle_b\"(\"id\", \"tenant\")"
            } else {
                "FOREIGN KEY (`remote_id`, `remote_tenant`) REFERENCES `tenant`.`cycle_b`(`id`, `tenant`)"
            };
            assert!(up[2].contains(key), "{}", up[2]);
            if dialect == Dialect::Postgres {
                assert!(members.iter().all(
                    |fk| fk.deferrability == crate::ForeignKeyDeferrability::InitiallyDeferred
                ));
                assert!(up[2].contains("DEFERRABLE INITIALLY DEFERRED"), "{}", up[2]);
            }
            let down = ddl.generate_rollback(&diff.operations);
            assert_eq!(down.len(), 3);
            assert!(down[0].contains("fk_a_pair"));
            let drop = schema_diff(&expected, &empty);
            assert_eq!(drop.operations.len(), 3);
            assert!(
                matches!(&drop.operations[0], SchemaOperation::DropForeignKey { name, .. } if name == "fk_a_pair")
            );
            expected
                .tables
                .get_mut("tenant.cycle_a")
                .unwrap()
                .foreign_keys[1]
                .foreign_table = "tenant.other".into();
            let malformed = schema_diff(&empty, &expected);
            assert_eq!(
                ddl.generate_all(&malformed.operations),
                [crate::ddl::UNSUPPORTED_COMPOSITE_FK]
            );
        }
    }

    #[test]
    fn reserved_history_is_removed_before_rename_and_scoped_to_its_namespace() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let mut current = DatabaseSchema::new(dialect);
            current.default_namespace = Some("tenant".into());
            let mut ledger = make_table(
                "_sqlmodel_migrations",
                vec![
                    make_column("id", "VARCHAR(255)", false),
                    make_column("description", "TEXT", false),
                    make_column("applied_at", "BIGINT", false),
                    make_column("checksum", "VARCHAR(64)", false),
                ],
            );
            ledger.primary_key = vec!["id".into()];
            current.tables.insert(ledger.name.clone(), ledger.clone());
            let expected = current.clone();
            assert!(schema_diff(&current, &expected).is_empty());
            let mut desired = DatabaseSchema::new(dialect);
            let mut archive = ledger.clone();
            archive.name = "archive".into();
            desired.tables.insert(archive.name.clone(), archive);
            assert!(matches!(
                schema_diff(&current, &desired).operations.as_slice(),
                [SchemaOperation::CreateTable(table)] if table.name == "tenant.archive"
            ));
            let other = make_table(
                "logs._sqlmodel_migrations",
                vec![make_column("note", "TEXT", false)],
            );
            current.tables.insert(other.name.clone(), other);
            let empty = DatabaseSchema::new(dialect);
            assert!(matches!(
                schema_diff(&current, &empty).operations.as_slice(),
                [SchemaOperation::DropTable(name)] if name == "logs._sqlmodel_migrations"
            ));
            desired.tables.insert(
                ledger.name.clone(),
                make_table(&ledger.name, vec![make_column("price", "INT", false)]),
            );
            assert!(matches!(
                schema_diff(&current, &desired).operations.as_slice(),
                [SchemaOperation::UnsupportedTableIdentity { .. }]
            ));
        }
    }

    #[test]
    fn test_schema_diff_new_table() {
        let current = DatabaseSchema::new(Dialect::Sqlite);
        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        expected.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("id", "INTEGER", false)]),
        );

        let diff = schema_diff(&current, &expected);
        assert_eq!(diff.len(), 1);
        assert!(
            matches!(&diff.operations[0], SchemaOperation::CreateTable(t) if t.name == "heroes")
        );
    }

    #[test]
    fn sqlite_renames_preserve_columns_with_parenthesized_model_defaults() {
        let mut column = make_column("name", "TEXT", false);
        column.default = Some("lower('READY')".into());
        let source = make_table("events", vec![column]);
        let mut before = DatabaseSchema::new(Dialect::Sqlite);
        before.tables.insert(source.name.clone(), source.clone());

        for rename_table in [true, false] {
            let mut target = source.clone();
            target.columns[0].default = Some("((lower('READY')))".into());
            if rename_table {
                target.name = "activity".into();
            } else {
                target.columns[0].name = "label".into();
            }
            let mut after = DatabaseSchema::new(Dialect::Sqlite);
            after.tables.insert(target.name.clone(), target.clone());
            let changes = schema_diff(&before, &after);
            assert!(matches!(
                (rename_table, changes.operations.as_slice()),
                (true, [SchemaOperation::RenameTable { .. }])
                    | (false, [SchemaOperation::RenameColumn { .. }])
            ));
            // The bytes inside a quoted literal still distinguish different
            // columns. A cosmetically similar default cannot authorize a rename.
            target.columns[0].default = Some("((lower('OTHER')))".into());
            after.tables.insert(target.name.clone(), target);
            assert!(!schema_diff(&before, &after).operations.iter().any(|op| {
                matches!(
                    op,
                    SchemaOperation::RenameTable { .. } | SchemaOperation::RenameColumn { .. }
                )
            }));
        }
    }

    #[test]
    fn mysql_renames_use_the_same_default_equivalence_as_in_place_changes() {
        let cases = [
            (None, Some("((null))"), true),
            (
                Some("CURRENT_TIMESTAMP"),
                Some("current_timestamp(0)"),
                true,
            ),
            (
                Some("current_timestamp(6)"),
                Some("((CURRENT_TIMESTAMP(6)))"),
                true,
            ),
            (Some("(1 + 2)"), Some("((1 + 2))"), true),
            (
                Some("CURRENT_TIMESTAMP(3)"),
                Some("CURRENT_TIMESTAMP(6)"),
                false,
            ),
            (Some("'NULL'"), None, false),
            (
                Some("'CURRENT_TIMESTAMP'"),
                Some("CURRENT_TIMESTAMP"),
                false,
            ),
            (Some("'a'"), Some("'A'"), false),
        ];
        for (stored, desired, equivalent) in cases {
            let mut column = make_column("original", "TIMESTAMP", true);
            column.default = stored.map(str::to_owned);
            let source = make_table("events", vec![column]);
            let mut before = DatabaseSchema::new(Dialect::Mysql);
            before.tables.insert(source.name.clone(), source.clone());
            for table_rename in [false, true] {
                let mut target = source.clone();
                target.columns[0].default = desired.map(str::to_owned);
                if table_rename {
                    target.name = "archived_events".into();
                } else {
                    target.columns[0].name = "renamed".into();
                }
                let mut after = DatabaseSchema::new(Dialect::Mysql);
                after.tables.insert(target.name.clone(), target);
                let changes = schema_diff(&before, &after);
                let rename_only = matches!(
                    (table_rename, changes.operations.as_slice()),
                    (true, [SchemaOperation::RenameTable { .. }])
                        | (false, [SchemaOperation::RenameColumn { .. }])
                );
                assert_eq!(
                    rename_only, equivalent,
                    "{stored:?} -> {desired:?}: {:?}",
                    changes.operations
                );
            }
        }
    }

    #[test]
    fn self_references_match_only_their_owner_and_unique_candidates() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let table = |name: &str, target: &str| {
                let mut table = make_table(name, vec![make_column("parent", "INTEGER", true)]);
                table.foreign_keys.push(ForeignKeyInfo {
                    name: None,
                    column: "parent".into(),
                    foreign_table: target.into(),
                    foreign_column: "parent".into(),
                    on_delete: None,
                    on_update: None,
                    postgres: None,
                    deferrability: Default::default(),
                });
                table
            };
            let mut before = DatabaseSchema::new(dialect);
            let mut after = DatabaseSchema::new(dialect);
            before.tables.insert("old".into(), table("old", "old"));
            after.tables.insert("new".into(), table("new", "new"));
            assert_eq!(
                detect_table_renames(&before, &after, dialect),
                [("old".to_owned(), "new".to_owned())]
            );
            before.tables.insert("peer".into(), table("peer", "peer"));
            assert!(detect_table_renames(&before, &after, dialect).is_empty());
            before.tables.remove("peer");
            after.tables.insert("new".into(), table("new", "<self>"));
            assert!(detect_table_renames(&before, &after, dialect).is_empty());
        }
    }

    #[test]
    fn cyclic_table_renames_require_unambiguous_matching_foreign_targets() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let graph = |prefix: &str, edges: &[(&str, &str, &str)]| {
                let mut schema = DatabaseSchema::new(dialect);
                for &(name, column, target) in edges {
                    let physical = format!("{prefix}{name}");
                    let mut table = make_table(
                        &physical,
                        vec![
                            make_column("id", "INTEGER", false),
                            make_column(column, "INTEGER", true),
                        ],
                    );
                    table.foreign_keys.push(ForeignKeyInfo {
                        name: None,
                        column: column.into(),
                        foreign_table: format!("{prefix}{target}"),
                        foreign_column: "id".into(),
                        on_delete: None,
                        on_update: None,
                        postgres: None,
                        deferrability: Default::default(),
                    });
                    schema.tables.insert(physical, table);
                }
                schema
            };
            // Two roles start structurally identical and become distinguishable
            // only after their target classes are refined around the cycle.
            let cycle = [("a", "next", "b"), ("b", "next", "c"), ("c", "root", "a")];
            let before = graph("old_", &cycle);
            let after = graph("new_", &cycle);
            let renames = detect_table_renames(&before, &after, dialect);
            assert_eq!(
                renames,
                ["a", "b", "c"].map(|n| (format!("old_{n}"), format!("new_{n}")))
            );

            // A uniquely shaped dependent cannot authorize a guess between
            // interchangeable targets. Its own dependents must be pruned too.
            let ambiguous = [
                ("a", "next", "b"),
                ("b", "next", "a"),
                ("r", "anchor", "a"),
                ("leaf", "parent", "r"),
            ];
            assert!(
                detect_table_renames(
                    &graph("old_", &ambiguous),
                    &graph("new_", &ambiguous),
                    dialect
                )
                .is_empty()
            );
            let rewired = [("a", "next", "c"), ("b", "next", "c"), ("c", "root", "a")];
            assert!(detect_table_renames(&before, &graph("new_", &rewired), dialect).is_empty());
        }
    }

    #[test]
    fn test_schema_diff_rename_table() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes_old".to_string(),
            make_table("heroes_old", vec![make_column("id", "INTEGER", false)]),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        expected.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("id", "INTEGER", false)]),
        );

        let diff = schema_diff(&current, &expected);
        assert!(diff.operations.iter().any(|op| {
            matches!(op, SchemaOperation::RenameTable { from, to } if from == "heroes_old" && to == "heroes")
        }));
        assert!(!diff.operations.iter().any(|op| matches!(
            op,
            SchemaOperation::CreateTable(_) | SchemaOperation::DropTable(_)
        )));
    }

    #[test]
    fn test_schema_diff_drop_table() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("id", "INTEGER", false)]),
        );
        let expected = DatabaseSchema::new(Dialect::Sqlite);

        let diff = schema_diff(&current, &expected);
        assert_eq!(diff.len(), 1);
        assert!(
            matches!(&diff.operations[0], SchemaOperation::DropTable(name) if name == "heroes")
        );
        assert!(diff.has_destructive());
        assert!(diff.requires_confirmation());
        assert_eq!(diff.warnings.len(), 1);
        assert_eq!(diff.warnings[0].severity, WarningSeverity::DataLoss);
    }

    #[test]
    fn test_schema_diff_drop_table_allow_policy() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("id", "INTEGER", false)]),
        );
        let expected = DatabaseSchema::new(Dialect::Sqlite);

        let diff = schema_diff_with_policy(&current, &expected, DestructivePolicy::Allow);
        assert_eq!(diff.len(), 1);
        assert!(diff.has_destructive());
        assert!(!diff.requires_confirmation());
        assert!(diff.warnings.is_empty());
    }

    #[test]
    fn test_schema_diff_drop_table_skip_policy() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("id", "INTEGER", false)]),
        );
        let expected = DatabaseSchema::new(Dialect::Sqlite);

        let diff = schema_diff_with_policy(&current, &expected, DestructivePolicy::Skip);
        assert!(diff.operations.is_empty());
        assert!(!diff.has_destructive());
        assert!(!diff.requires_confirmation());
        assert!(
            diff.warnings
                .iter()
                .any(|w| w.message.contains("Skipped destructive operation"))
        );
    }

    #[test]
    fn test_schema_diff_add_column() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("id", "INTEGER", false)]),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        expected.tables.insert(
            "heroes".to_string(),
            make_table(
                "heroes",
                vec![
                    make_column("id", "INTEGER", false),
                    make_column("name", "TEXT", false),
                ],
            ),
        );

        let diff = schema_diff(&current, &expected);
        assert!(diff
            .operations
            .iter()
            .any(|op| matches!(op, SchemaOperation::AddColumn { table, column } if table == "heroes" && column.name == "name")));
    }

    #[test]
    fn test_schema_diff_drop_column() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table(
                "heroes",
                vec![
                    make_column("id", "INTEGER", false),
                    make_column("old_field", "TEXT", true),
                ],
            ),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        expected.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("id", "INTEGER", false)]),
        );

        let diff = schema_diff(&current, &expected);
        assert!(diff.has_destructive());
        assert!(diff.operations.iter().any(
            |op| matches!(op, SchemaOperation::DropColumn { table, column, table_info: Some(_), .. } if table == "heroes" && column == "old_field")
        ));
    }

    #[test]
    fn test_sqlite_refreshes_table_info_for_multiple_recreate_ops_on_same_table() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table(
                "heroes",
                vec![
                    make_column("id", "INTEGER", false),
                    make_column("old_field", "TEXT", true),
                    make_column("name", "TEXT", false),
                ],
            ),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        let mut name = make_column("name", "TEXT", false);
        name.default = Some("'anon'".to_string());
        expected.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("id", "INTEGER", false), name]),
        );

        let diff = schema_diff(&current, &expected);

        // We should have both a DROP COLUMN and an ALTER DEFAULT (both require SQLite recreate).
        assert!(
            diff.operations.iter().any(|op| matches!(
                op,
                SchemaOperation::DropColumn { table, column, .. } if table == "heroes" && column == "old_field"
            )),
            "Expected DropColumn(old_field) op"
        );

        let alter_default_table_info = diff.operations.iter().find_map(|op| match op {
            SchemaOperation::AlterColumnDefault {
                table,
                column,
                to_default,
                table_info,
                ..
            } if table == "heroes"
                && column == "name"
                && to_default.as_deref() == Some("'anon'") =>
            {
                table_info.as_ref()
            }
            _ => None,
        });
        let table_info =
            alter_default_table_info.expect("Expected AlterColumnDefault(name) op with table_info");

        // The ALTER op's table_info should reflect the DROP op having already removed old_field.
        assert!(
            table_info.column("old_field").is_none(),
            "Expected stale column to be absent from refreshed table_info"
        );
    }

    #[test]
    fn test_schema_diff_rename_column() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("old_name", "TEXT", false)]),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        expected.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("name", "TEXT", false)]),
        );

        let diff = schema_diff(&current, &expected);
        assert!(diff.operations.iter().any(|op| {
            matches!(op, SchemaOperation::RenameColumn { table, from, to } if table == "heroes" && from == "old_name" && to == "name")
        }));
        assert!(!diff.operations.iter().any(|op| matches!(
            op,
            SchemaOperation::AddColumn { .. } | SchemaOperation::DropColumn { .. }
        )));
        assert!(!diff.has_destructive());
    }

    #[test]
    fn test_schema_diff_alter_column_type() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("age", "INTEGER", false)]),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        expected.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("age", "REAL", false)]),
        );

        let diff = schema_diff(&current, &expected);
        assert!(diff.operations.iter().any(
            |op| matches!(op, SchemaOperation::AlterColumnType { table, column, .. } if table == "heroes" && column == "age")
        ));
    }

    #[test]
    fn test_schema_diff_alter_nullable() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("name", "TEXT", true)]),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        expected.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("name", "TEXT", false)]),
        );

        let diff = schema_diff(&current, &expected);
        assert!(diff.operations.iter().any(
            |op| matches!(op, SchemaOperation::AlterColumnNullable { table, column, to_nullable: false, .. } if table == "heroes" && column.name == "name")
        ));
    }

    #[test]
    fn test_schema_diff_empty() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("id", "INTEGER", false)]),
        );

        let expected = current.clone();

        let diff = schema_diff(&current, &expected);
        assert!(diff.is_empty());
    }

    #[test]
    fn test_schema_diff_foreign_key_add() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("team_id", "INTEGER", true)]),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        let mut heroes = make_table("heroes", vec![make_column("team_id", "INTEGER", true)]);
        heroes.foreign_keys.push(ForeignKeyInfo {
            postgres: None,
            deferrability: Default::default(),
            name: Some("fk_heroes_team".to_string()),
            column: "team_id".to_string(),
            foreign_table: "teams".to_string(),
            foreign_column: "id".to_string(),
            on_delete: Some("CASCADE".to_string()),
            on_update: None,
        });
        expected.tables.insert("heroes".to_string(), heroes);

        let diff = schema_diff(&current, &expected);
        let op = diff.operations.iter().find_map(|op| match op {
            SchemaOperation::AddForeignKey {
                table,
                fk,
                table_info,
            } if table == "heroes" && fk.column == "team_id" => Some(table_info),
            _ => None,
        });
        assert!(op.is_some(), "Expected AddForeignKey op for heroes.team_id");
        assert!(
            op.unwrap().is_some(),
            "Expected table_info on AddForeignKey op"
        );
    }

    #[test]
    fn test_schema_diff_primary_key_add_attaches_table_info() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        let mut current_table = make_table("heroes", vec![make_column("id", "INTEGER", false)]);
        current_table.primary_key.clear();
        current.tables.insert("heroes".to_string(), current_table);

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        let mut expected_table = make_table("heroes", vec![make_column("id", "INTEGER", false)]);
        expected_table.primary_key = vec!["id".to_string()];
        expected.tables.insert("heroes".to_string(), expected_table);

        let diff = schema_diff(&current, &expected);
        let op = diff.operations.iter().find_map(|op| match op {
            SchemaOperation::AddPrimaryKey {
                table,
                columns,
                table_info,
            } if table == "heroes" && columns == &vec!["id".to_string()] => Some(table_info),
            _ => None,
        });
        assert!(op.is_some(), "Expected AddPrimaryKey op for heroes(id)");
        assert!(
            op.unwrap().is_some(),
            "Expected table_info on AddPrimaryKey op"
        );
    }

    #[test]
    fn drop_primary_key_inverts_to_the_previous_key_with_the_post_drop_snapshot() {
        let mut heroes = make_table(
            "heroes",
            vec![
                make_column("id", "INTEGER", false),
                make_column("team_id", "INTEGER", false),
            ],
        );
        heroes.primary_key = vec!["id".to_string()];
        heroes.columns[0].primary_key = true;
        let drop = SchemaOperation::DropPrimaryKey {
            table: "heroes".to_string(),
            table_info: Some(heroes),
        };
        let Some(SchemaOperation::AddPrimaryKey {
            table,
            columns,
            table_info,
        }) = drop.inverse()
        else {
            panic!("dropping a primary key must be reversible");
        };
        assert_eq!(table, "heroes");
        assert_eq!(columns, vec!["id".to_string()]);
        let after = table_info.expect("post-forward snapshot for the SQLite recreation");
        assert!(after.primary_key.is_empty(), "snapshot reflects the drop");
        assert!(after.columns.iter().all(|c| !c.primary_key));

        // Without a snapshot there is nothing to restore.
        let blind = SchemaOperation::DropPrimaryKey {
            table: "heroes".to_string(),
            table_info: None,
        };
        assert!(blind.inverse().is_none());
    }

    #[test]
    fn test_schema_diff_unique_add_attaches_table_info() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("name", "TEXT", false)]),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        let mut expected_table = make_table("heroes", vec![make_column("name", "TEXT", false)]);
        expected_table
            .unique_constraints
            .push(UniqueConstraintInfo {
                postgres: None,
                sqlite_key_collations: Vec::new(),
                name: Some("uk_heroes_name".to_string()),
                columns: vec!["name".to_string()],
            });
        expected.tables.insert("heroes".to_string(), expected_table);

        let diff = schema_diff(&current, &expected);
        let op = diff.operations.iter().find_map(|op| match op {
            SchemaOperation::AddUnique {
                table,
                constraint,
                table_info,
            } if table == "heroes" && constraint.columns == vec!["name".to_string()] => {
                Some(table_info)
            }
            _ => None,
        });
        assert!(op.is_some(), "Expected AddUnique op for heroes(name)");
        assert!(op.unwrap().is_some(), "Expected table_info on AddUnique op");
    }

    #[test]
    fn test_schema_diff_index_add() {
        let mut current = DatabaseSchema::new(Dialect::Sqlite);
        current.tables.insert(
            "heroes".to_string(),
            make_table("heroes", vec![make_column("name", "TEXT", false)]),
        );

        let mut expected = DatabaseSchema::new(Dialect::Sqlite);
        let mut heroes = make_table("heroes", vec![make_column("name", "TEXT", false)]);
        heroes.indexes.push(IndexInfo {
            sqlite_key_collations: Vec::new(),
            name: "idx_heroes_name".to_string(),
            native_terms: None,
            sqlite_terms: None,
            columns: vec!["name".to_string()],
            unique: false,
            index_type: None,
            primary: false,
        });
        expected.tables.insert("heroes".to_string(), heroes);

        let diff = schema_diff(&current, &expected);
        assert!(diff.operations.iter().any(
            |op| matches!(op, SchemaOperation::CreateIndex { table, index } if table == "heroes" && index.name == "idx_heroes_name")
        ));
    }

    #[test]
    fn native_index_changes_retain_complete_definitions_for_rollback() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let mut table = make_table("items", vec![make_column("name", "TEXT", false)]);
            let (before, after) = match dialect {
                Dialect::Sqlite | Dialect::Postgres => (
                    "(lower(name)) WHERE name <> 'Archived'",
                    "(lower(name)) WHERE name <> 'archived'",
                ),
                Dialect::Mysql => ("(`name`(8) DESC)", "(`name`(12) DESC)"),
            };
            table.indexes.push(IndexInfo {
                name: "by_name".into(),
                columns: vec!["name".into()],
                native_terms: (dialect != Dialect::Sqlite).then(|| crate::NativeIndexTerms {
                    dialect,
                    sql: before.into(),
                }),
                sqlite_terms: (dialect == Dialect::Sqlite).then(|| before.into()),
                sqlite_key_collations: vec![],
                unique: true,
                primary: false,
                index_type: None,
            });
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(table.name.clone(), table);
            let mut expected = current.clone();
            let replacement = &mut expected.tables.get_mut("items").unwrap().indexes[0];
            if dialect == Dialect::Sqlite {
                replacement.sqlite_terms = Some(after.into());
            } else {
                replacement.native_terms.as_mut().unwrap().sql = after.into();
            }
            let operations = schema_diff(&current, &expected).operations;
            assert!(matches!(
                operations.as_slice(),
                [
                    SchemaOperation::DropIndex { index: Some(_), .. },
                    SchemaOperation::CreateIndex { .. }
                ]
            ));
            let ddl = crate::generator_for_dialect(dialect);
            let up = ddl.generate_all(&operations);
            assert!(up.iter().any(|sql| sql.contains(after)), "{up:?}");
            let down = ddl.generate_rollback(&operations);
            assert!(down.iter().any(|sql| sql.contains(before)), "{down:?}");
            assert_eq!(down.len(), if dialect == Dialect::Mysql { 1 } else { 2 });
            if dialect == Dialect::Mysql {
                assert!(up[0].starts_with("ALTER TABLE"));
                assert!(down[0].contains("DROP INDEX `by_name`, ADD UNIQUE INDEX `by_name`"));
            }

            let mut applied = current.clone();
            for operation in &operations {
                apply_op_to_table_info(applied.tables.get_mut("items").unwrap(), operation);
            }
            assert!(schema_diff(&applied, &expected).is_empty());
            for operation in operations.iter().rev() {
                apply_op_to_table_info(
                    applied.tables.get_mut("items").unwrap(),
                    &operation.inverse().unwrap(),
                );
            }
            assert!(schema_diff(&applied, &current).is_empty());

            let mut removed = current.clone();
            removed.tables.get_mut("items").unwrap().indexes.clear();
            let drop = schema_diff(&current, &removed);
            assert_eq!(drop.operations.len(), 1);
            assert!(
                ddl.generate_rollback(&drop.operations)
                    .iter()
                    .any(|sql| sql.contains(before))
            );
        }
    }

    #[test]
    fn native_index_access_methods_compare_defaults_and_detect_real_changes() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let mut table = make_table("items", vec![make_column("id", "INTEGER", false)]);
            table.indexes.push(IndexInfo {
                name: "lookup".into(),
                columns: vec!["id".into()],
                native_terms: None,
                sqlite_terms: None,
                sqlite_key_collations: vec![],
                unique: false,
                primary: false,
                index_type: Some("BTREE".into()),
            });
            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(table.name.clone(), table);
            let mut expected = current.clone();
            expected.tables.get_mut("items").unwrap().indexes[0].index_type = None;
            assert!(schema_diff(&current, &expected).is_empty());
            expected.tables.get_mut("items").unwrap().indexes[0].index_type = Some("HASH".into());
            let changes = schema_diff(&current, &expected);
            assert_eq!(changes.operations.len(), 2);
            let ddl = crate::generator_for_dialect(dialect);
            assert!(
                ddl.generate_all(&changes.operations)
                    .join("\n")
                    .contains("USING HASH")
            );
        }
    }

    #[test]
    fn mysql_spatial_catalog_and_declared_kind_aliases_reach_the_same_fixpoint() {
        let mut table = make_table("places", vec![make_column("location", "POINT", false)]);
        table.indexes.push(IndexInfo {
            name: "area".into(),
            columns: vec!["location".into()],
            native_terms: None,
            sqlite_terms: None,
            sqlite_key_collations: vec![],
            unique: false,
            primary: false,
            index_type: Some("RTREE".into()),
        });
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        current.tables.insert(table.name.clone(), table);
        let mut expected = current.clone();
        expected.tables.get_mut("places").unwrap().indexes[0].index_type = Some("SPATIAL".into());
        assert!(schema_diff(&current, &expected).is_empty());
        assert_eq!(
            table_signature(&current.tables["places"], Dialect::Mysql, &HashMap::new()),
            table_signature(&expected.tables["places"], Dialect::Mysql, &HashMap::new())
        );
        let ddl = crate::generator_for_dialect(Dialect::Mysql);
        let sql = ddl.generate(&SchemaOperation::CreateIndex {
            table: "places".into(),
            index: expected.tables["places"].indexes[0].clone(),
        });
        assert_eq!(sql, ["CREATE SPATIAL INDEX `area` ON `places`(`location`)"]);
    }

    #[test]
    fn index_drop_without_matching_metadata_keeps_rollback_refusal() {
        let unknown = SchemaOperation::DropIndex {
            table: "items".into(),
            name: "lookup".into(),
            index: None,
        };
        assert!(unknown.inverse().is_none());
        let wrong = SchemaOperation::DropIndex {
            table: "items".into(),
            name: "lookup".into(),
            index: Some(IndexInfo {
                name: "other".into(),
                columns: vec!["id".into()],
                native_terms: None,
                sqlite_terms: None,
                sqlite_key_collations: vec![],
                unique: false,
                primary: false,
                index_type: None,
            }),
        };
        assert!(wrong.inverse().is_none());
        let ddl = crate::generator_for_dialect(Dialect::Postgres);
        assert_eq!(
            ddl.generate_rollback(&[unknown, wrong]),
            [crate::ddl::IRREVERSIBLE_DOWN]
        );
    }

    #[test]
    fn test_operation_ordering() {
        let mut diff = SchemaDiff::new(DestructivePolicy::Warn);

        // Add in wrong order
        diff.add_op(SchemaOperation::AddForeignKey {
            table: "heroes".to_string(),
            fk: ForeignKeyInfo {
                name: None,
                postgres: None,
                deferrability: Default::default(),
                column: "team_id".to_string(),
                foreign_table: "teams".to_string(),
                foreign_column: "id".to_string(),
                on_delete: None,
                on_update: None,
            },
            table_info: None,
        });
        diff.add_op(SchemaOperation::DropForeignKey {
            table: "old".to_string(),
            name: "fk_old".to_string(),
            table_info: None,
        });
        diff.add_op(SchemaOperation::AddColumn {
            table: "heroes".to_string(),
            column: make_column("age", "INTEGER", true),
        });

        diff.order_operations();

        // DropForeignKey should come first
        assert!(matches!(
            &diff.operations[0],
            SchemaOperation::DropForeignKey { .. }
        ));
        // AddColumn should come before AddForeignKey
        assert!(matches!(
            &diff.operations[1],
            SchemaOperation::AddColumn { .. }
        ));
        assert!(matches!(
            &diff.operations[2],
            SchemaOperation::AddForeignKey { .. }
        ));
    }

    #[test]
    fn test_type_normalization_sqlite() {
        assert_eq!(normalize_type("INT", Dialect::Sqlite), "INTEGER");
        assert_eq!(normalize_type("BIGINT", Dialect::Sqlite), "INTEGER");
        assert_eq!(normalize_type("VARCHAR(100)", Dialect::Sqlite), "TEXT");
        assert_eq!(normalize_type("FLOAT", Dialect::Sqlite), "REAL");
    }

    #[test]
    fn test_type_normalization_postgres() {
        assert_eq!(normalize_type("INT", Dialect::Postgres), "INTEGER");
        assert_eq!(normalize_type("INT4", Dialect::Postgres), "INTEGER");
        assert_eq!(normalize_type("INT8", Dialect::Postgres), "BIGINT");
        assert_eq!(normalize_type("SERIAL", Dialect::Postgres), "INTEGER");
        // information_schema spellings versus the aliases models declare.
        assert_eq!(
            normalize_type("character varying(40)", Dialect::Postgres),
            "VARCHAR(40)"
        );
        assert_eq!(normalize_type("CHARACTER(3)", Dialect::Postgres), "CHAR(3)");
        assert_eq!(
            normalize_type("timestamp without time zone", Dialect::Postgres),
            "TIMESTAMP"
        );
        assert_eq!(
            normalize_type("timestamp with time zone", Dialect::Postgres),
            "TIMESTAMPTZ"
        );
        assert_eq!(
            normalize_type("FLOAT8", Dialect::Postgres),
            "DOUBLE PRECISION"
        );
        assert_eq!(
            normalize_type("DECIMAL(10,2)", Dialect::Postgres),
            "NUMERIC(10,2)"
        );
        assert_eq!(
            normalize_type("VARCHAR(40)", Dialect::Postgres),
            "VARCHAR(40)"
        );
    }

    #[test]
    fn postgres_array_schema_diffs_compare_element_type_and_modifiers() {
        let table = make_table("samples", vec![]);
        let changes = |reported: &str, declared: &str| {
            let mut diff = SchemaDiff::new(DestructivePolicy::Warn);
            diff_column_details(
                &table,
                &make_column("values", reported, true),
                &make_column("values", declared, true),
                Dialect::Postgres,
                &mut diff,
            );
            diff.operations
        };
        for (reported, declared) in [
            ("int4[]", "INTEGER[]"),
            ("integer[]", "INT[2][4]"),
            ("bool[]", "BOOLEAN[]"),
            ("double precision[]", "FLOAT8[]"),
            ("character varying(7)[]", "VARCHAR(7)[]"),
            ("character(1)[]", "CHAR[]"),
            ("character(3)[]", "bpchar(3)[]"),
            ("numeric(12,3)[]", "DECIMAL(12, 3)[]"),
            ("numeric(12,0)[]", "NUMERIC(12)[]"),
            ("timestamp(3) with time zone[]", "TIMESTAMPTZ(3)[]"),
            ("time(2) without time zone[]", "TIME(2)[]"),
        ] {
            assert!(
                changes(reported, declared).is_empty(),
                "{reported} vs {declared}"
            );
        }
        for (reported, declared) in [
            ("int4[]", "INT8[]"),
            ("integer[]", "INTEGER"),
            ("character varying(7)[]", "VARCHAR(8)[]"),
            ("numeric(12,3)[]", "NUMERIC(12,2)[]"),
            ("timestamp(3) with time zone[]", "TIMESTAMP(3)[]"),
            ("timestamp(3) with time zone[]", "TIMESTAMPTZ(4)[]"),
            (r#""Mood"[]"#, r#""MOOD"[]"#),
        ] {
            assert!(
                matches!(
                    changes(reported, declared).as_slice(),
                    [SchemaOperation::AlterColumnType { .. }]
                ),
                "{reported} vs {declared}"
            );
        }
    }

    #[test]
    fn test_type_normalization_mysql() {
        assert_eq!(normalize_type("INTEGER", Dialect::Mysql), "INT");
        assert_eq!(normalize_type("BOOLEAN", Dialect::Mysql), "TINYINT");
    }

    #[test]
    fn test_schema_operation_is_destructive() {
        assert!(SchemaOperation::DropTable("heroes".to_string()).is_destructive());
        assert!(
            SchemaOperation::DropColumn {
                table: "heroes".to_string(),
                column: "age".to_string(),
                table_info: None,
            }
            .is_destructive()
        );
        assert!(
            SchemaOperation::AlterColumnType {
                table: "heroes".to_string(),
                column: "age".to_string(),
                from_type: "TEXT".to_string(),
                to_type: "INTEGER".to_string(),
                table_info: None,
            }
            .is_destructive()
        );
        assert!(
            !SchemaOperation::AddColumn {
                table: "heroes".to_string(),
                column: make_column("name", "TEXT", false),
            }
            .is_destructive()
        );
    }

    #[test]
    fn test_schema_operation_inverse() {
        let table = make_table("heroes", vec![make_column("id", "INTEGER", false)]);
        let op = SchemaOperation::CreateTable(table);
        assert!(matches!(op.inverse(), Some(SchemaOperation::DropTable(name)) if name == "heroes"));

        let op = SchemaOperation::AlterColumnType {
            table: "heroes".to_string(),
            column: "age".to_string(),
            from_type: "TEXT".to_string(),
            to_type: "INTEGER".to_string(),
            table_info: None,
        };
        assert!(
            matches!(op.inverse(), Some(SchemaOperation::AlterColumnType { from_type, to_type, .. }) if from_type == "INTEGER" && to_type == "TEXT")
        );
    }

    #[test]
    fn test_fk_default_action_normalization_mysql_mariadb() {
        let fk_matches = |dialect, current: &ForeignKeyInfo, expected: &ForeignKeyInfo| {
            super::fk_matches("memberships", dialect, current, expected)
        };
        let make_fk = |on_delete: Option<&str>, on_update: Option<&str>| ForeignKeyInfo {
            postgres: None,
            deferrability: Default::default(),
            name: Some("fk_memberships_team_id".to_string()),
            column: "team_id".to_string(),
            foreign_table: "teams".to_string(),
            foreign_column: "id".to_string(),
            on_delete: on_delete.map(str::to_string),
            on_update: on_update.map(str::to_string),
        };

        // MariaDB reports omitted ON UPDATE as RESTRICT while the model stores None.
        let mariadb_introspected = make_fk(Some("CASCADE"), Some("RESTRICT"));
        let model_expected = make_fk(Some("CASCADE"), None);
        assert!(fk_matches(
            Dialect::Mysql,
            &mariadb_introspected,
            &model_expected
        ));

        // Explicit NO ACTION and RESTRICT are also equivalent on MySQL/MariaDB.
        assert!(fk_matches(
            Dialect::Mysql,
            &make_fk(Some("RESTRICT"), Some("NO ACTION")),
            &make_fk(Some("NO ACTION"), Some("RESTRICT")),
        ));

        // Non-default actions remain strictly compared on MySQL/MariaDB.
        assert!(!fk_matches(
            Dialect::Mysql,
            &make_fk(Some("CASCADE"), Some("RESTRICT")),
            &make_fk(Some("SET NULL"), None),
        ));
        assert!(!fk_matches(
            Dialect::Mysql,
            &make_fk(Some("CASCADE"), Some("RESTRICT")),
            &make_fk(Some("CASCADE"), Some("CASCADE")),
        ));

        // PostgreSQL and SQLite preserve the RESTRICT vs NO ACTION distinction.
        assert!(!fk_matches(
            Dialect::Postgres,
            &mariadb_introspected,
            &model_expected,
        ));
        assert!(!fk_matches(
            Dialect::Sqlite,
            &mariadb_introspected,
            &model_expected,
        ));
        assert!(fk_matches(
            Dialect::Postgres,
            &make_fk(Some("CASCADE"), Some("NO ACTION")),
            &model_expected,
        ));
        assert!(fk_matches(
            Dialect::Sqlite,
            &make_fk(Some("CASCADE"), Some("NO ACTION")),
            &model_expected,
        ));

        // End-to-end schema_diff fixpoint check for MariaDB-shaped introspection.
        let mut current = DatabaseSchema::new(Dialect::Mysql);
        let mut expected = DatabaseSchema::new(Dialect::Mysql);
        let mut cur_table =
            make_table("memberships", vec![make_column("team_id", "BIGINT", false)]);
        cur_table.foreign_keys.push(mariadb_introspected);
        let mut exp_table =
            make_table("memberships", vec![make_column("team_id", "BIGINT", false)]);
        exp_table.foreign_keys.push(model_expected);
        current.tables.insert("memberships".to_string(), cur_table);
        expected.tables.insert("memberships".to_string(), exp_table);

        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "MariaDB default RESTRICT on omitted ON UPDATE must reach fixpoint, got {:?}",
            diff.operations
        );
    }

    #[test]
    fn namespace_qualification_preserves_table_dependency_order() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            for target in [
                "z_parent".to_owned(),
                format!(
                    "{}.{}",
                    dialect.quote_identifier("tenant"),
                    dialect.quote_identifier("z_parent")
                ),
            ] {
                let mut parent =
                    make_table("tenant.z_parent", vec![make_column("id", "INTEGER", false)]);
                parent.primary_key = vec!["id".into()];
                let mut child = make_table(
                    "tenant.a_child",
                    vec![make_column("parent_id", "INTEGER", false)],
                );
                child.foreign_keys.push(ForeignKeyInfo {
                    postgres: None,
                    deferrability: Default::default(),
                    name: Some("fk_parent".into()),
                    column: "parent_id".into(),
                    foreign_table: target,
                    foreign_column: "id".into(),
                    on_delete: None,
                    on_update: None,
                });
                let empty = DatabaseSchema::new(dialect);
                let mut populated = DatabaseSchema::new(dialect);
                populated.tables.insert(parent.name.clone(), parent);
                populated.tables.insert(child.name.clone(), child);
                let up = schema_diff(&empty, &populated);
                assert!(
                    matches!(up.operations.as_slice(), [SchemaOperation::CreateTable(parent), SchemaOperation::CreateTable(child)] if parent.name == "tenant.z_parent" && child.name == "tenant.a_child")
                );
                let down = schema_diff(&populated, &empty);
                assert!(
                    matches!(down.operations.as_slice(), [SchemaOperation::DropTable(child), SchemaOperation::DropTable(parent)] if child == "tenant.a_child" && parent == "tenant.z_parent")
                );
            }
        }
    }

    #[test]
    fn equivalent_native_table_spellings_never_create_or_drop_the_same_table() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            for known_namespace in [false, true] {
                let source = if known_namespace {
                    "child"
                } else {
                    "tenant.child"
                };
                let mut current = DatabaseSchema::new(dialect);
                current.default_namespace = known_namespace.then(|| "tenant".to_owned());
                let table = make_table(source, vec![make_column("id", "INTEGER", false)]);
                current.tables.insert(source.into(), table.clone());
                let mut expected = DatabaseSchema::new(dialect);
                let mut table = table;
                table.name = format!(
                    "{}.{}",
                    dialect.quote_identifier("tenant"),
                    dialect.quote_identifier("child")
                );
                table.columns.push(make_column("extra", "INTEGER", true));
                expected.tables.insert(table.name.clone(), table);
                let changes = schema_diff(&current, &expected);
                assert!(
                    matches!(changes.operations.as_slice(), [SchemaOperation::AddColumn { table, column }] if table == "tenant.child" && column.name == "extra"),
                    "{changes:?}"
                );
                if known_namespace {
                    current.default_namespace = None;
                    assert!(matches!(
                        schema_diff(&current, &expected).operations.as_slice(),
                        [SchemaOperation::UnsupportedTableIdentity { .. }]
                    ));
                }
            }
        }
    }

    #[test]
    fn duplicate_native_aliases_and_namespace_changing_fk_signatures_are_not_guessed() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let mut current = DatabaseSchema::new(dialect);
            let mut source = make_table(
                "tenant.old",
                vec![make_column("parent_id", "INTEGER", false)],
            );
            source.foreign_keys.push(ForeignKeyInfo {
                postgres: None,
                deferrability: Default::default(),
                name: Some("fk_parent".into()),
                column: "parent_id".into(),
                foreign_table: "parent".into(),
                foreign_column: "id".into(),
                on_delete: None,
                on_update: None,
            });
            current.tables.insert(source.name.clone(), source.clone());
            let mut expected = DatabaseSchema::new(dialect);
            let mut target = source.clone();
            target.name = "archive.new".into();
            expected.tables.insert(target.name.clone(), target);
            let changes = schema_diff(&current, &expected);
            assert!(
                changes
                    .operations
                    .iter()
                    .all(|operation| !matches!(operation, SchemaOperation::RenameTable { .. })),
                "moving would retain tenant.parent, not archive.parent"
            );
            source.name = format!(
                "{}.{}",
                dialect.quote_identifier("tenant"),
                dialect.quote_identifier("old")
            );
            current.tables.insert(source.name.clone(), source);
            assert!(matches!(
                schema_diff(&current, &expected).operations.as_slice(),
                [SchemaOperation::UnsupportedTableIdentity { .. }]
            ));
        }
    }
}
