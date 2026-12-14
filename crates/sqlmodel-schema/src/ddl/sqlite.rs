//! SQLite DDL generator.
//!
//! SQLite has limited ALTER TABLE support, requiring table recreation for some operations.

use super::{
    DdlGenerator, generate_add_column, generate_create_index, generate_create_table,
    generate_drop_index, generate_drop_table, generate_rename_column, generate_rename_table,
    quote_identifier,
};
use crate::diff::SchemaOperation;
use crate::introspect::{Dialect, ForeignKeyInfo, TableInfo, UniqueConstraintInfo};

/// DDL generator for SQLite.
pub struct SqliteDdlGenerator;

pub(crate) fn sqlite_default_needs_rebuild(default: &str) -> bool {
    let body = crate::diff::default_body(default, Dialect::Sqlite);
    body.eq_ignore_ascii_case("CURRENT_TIMESTAMP")
        || body.eq_ignore_ascii_case("CURRENT_DATE")
        || body.eq_ignore_ascii_case("CURRENT_TIME")
        || !is_default_atom(body)
}

/// Forms SQLite accepts after DEFAULT without expression parentheses:
/// a single token (including a quoted string or CURRENT_TIMESTAMP), a
/// signed number, or the two adjacent tokens of a blob literal.
pub(super) fn is_default_atom(body: &str) -> bool {
    let mut tokens = crate::introspect::sqlite_tokens(body);
    let Some((_, first)) = tokens.next() else {
        return false;
    };
    let Some((offset, second)) = tokens.next() else {
        return true;
    };
    if first.eq_ignore_ascii_case("X")
        && offset == 1
        && second.starts_with('\'')
        && tokens.next().is_none()
    {
        return true;
    }
    let number = body.strip_prefix(['-', '+']).unwrap_or(body).trim_start();
    number.parse::<f64>().is_ok()
        || number
            .strip_prefix("0x")
            .or_else(|| number.strip_prefix("0X"))
            .is_some_and(|digits| {
                !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
}

impl DdlGenerator for SqliteDdlGenerator {
    fn dialect(&self) -> &'static str {
        "sqlite"
    }

    fn generate(&self, op: &SchemaOperation) -> Vec<String> {
        tracing::debug!(dialect = "sqlite", op = ?op, "Generating DDL");
        if !super::postgres_fk_operation_is_supported(op, Dialect::Sqlite) {
            return vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()];
        }
        if !super::unique_operation_is_supported(op, Dialect::Sqlite) {
            return vec![super::UNSUPPORTED_UNIQUE_DEFINITION.to_owned()];
        }

        let statements = match op {
            SchemaOperation::AlterCheckConstraints {
                table_info,
                remove,
                add,
            } => {
                let Some(checks) = crate::diff::check_constraints_after(table_info, remove, add)
                else {
                    return vec![super::UNSUPPORTED_CHECK_CONSTRAINTS.to_owned()];
                };
                if remove.is_empty() && add.is_empty() {
                    return Vec::new();
                }
                let mut updated = table_info.clone();
                updated.check_constraints = checks;
                let replacement = format!(
                    "__sqlmodel_new_{}_checks",
                    sanitize_temp_ident(&updated.name)
                );
                sqlite_recreate_with_cast(table_info, &updated, &replacement, None)
            }
            SchemaOperation::UnsupportedSqliteGeneratedKey { .. } => {
                vec![super::UNSUPPORTED_SQLITE_GENERATED_KEY.to_owned()]
            }
            SchemaOperation::UnsupportedSqliteColumn { .. } => {
                vec![super::UNSUPPORTED_SQLITE_COLUMN.to_owned()]
            }
            SchemaOperation::UnsupportedPostgresColumn { .. }
            | SchemaOperation::AlterPostgresColumn { .. } => {
                vec![super::UNSUPPORTED_POSTGRES_COLUMN.to_owned()]
            }
            SchemaOperation::UnsupportedMysqlColumn { .. }
            | SchemaOperation::AlterMysqlColumn { .. } => {
                vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()]
            }
            SchemaOperation::UnsupportedTableIdentity { .. } => {
                vec![super::UNSUPPORTED_TABLE_IDENTITY.to_owned()]
            }
            SchemaOperation::SetCompositeForeignKey {
                replaces,
                members,
                table_info,
            } => {
                let parts: Vec<_> = members.iter().collect();
                if super::composite_fk_clause(&table_info.name, &parts, Dialect::Sqlite).is_none()
                    || replaces.as_ref().is_some_and(|name| {
                        !crate::diff::named_composite_keys(&table_info.foreign_keys)
                            .contains_key(name.as_str())
                    })
                {
                    return vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()];
                }
                let name = members[0]
                    .name
                    .as_deref()
                    .expect("validated composite constraint");
                if table_info.foreign_keys.iter().any(|fk| {
                    let existing = sqlite_fk_effective_name(&table_info.name, fk);
                    existing == name && replaces.as_deref() != Some(existing.as_str())
                }) {
                    return vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()];
                }
                let updated = op
                    .table_info_after()
                    .expect("composite key carries a snapshot");
                let replacement = format!(
                    "__sqlmodel_new_{}_composite_fk",
                    sanitize_temp_ident(&updated.name)
                );
                sqlite_recreate_with_cast(table_info, &updated, &replacement, None)
            }
            SchemaOperation::UnsupportedUniqueDefinition { .. } => {
                vec![super::UNSUPPORTED_UNIQUE_DEFINITION.to_owned()]
            }
            SchemaOperation::UnsupportedCompositeForeignKey { .. } => {
                vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()]
            }
            SchemaOperation::AlterSqliteColumnCollation {
                column,
                from_collation,
                to_collation,
                table_info,
            } => {
                let valid_collation = |value: &Option<String>| {
                    value.as_ref().is_none_or(|name| {
                        !name.trim().is_empty() && !name.contains('\0')
                    })
                };
                let source_matches = table_info.column(column).is_some_and(|source| {
                    source.sqlite_collation.as_deref().unwrap_or("BINARY")
                        .eq_ignore_ascii_case(from_collation.as_deref().unwrap_or("BINARY"))
                });
                if !source_matches
                    || !valid_collation(from_collation)
                    || !valid_collation(to_collation)
                {
                    return vec![super::UNSUPPORTED_SQLITE_COLUMN.to_owned()];
                }
                let updated = op.table_info_after().expect("collation change carries its snapshot");
                let replacement = format!(
                    "__sqlmodel_new_{}_collation_{}",
                    sanitize_temp_ident(&updated.name),
                    sanitize_temp_ident(column)
                );
                sqlite_recreate_with_cast(table_info, &updated, &replacement, None)
            }
            SchemaOperation::AlterSqliteGeneratedColumn {
                from,
                to,
                table_info,
            } => {
                let source_matches = table_info.column(&from.name).is_some_and(|c| {
                    crate::introspect::sqlite_generation_matches(
                        c.sqlite_generated.as_deref(),
                        from.sqlite_generated.as_deref(),
                    )
                });
                if !source_matches || from.name != to.name {
                    return vec!["SELECT __sqlmodel_error__('SQLite generated column does not match its source definition')".to_owned()];
                }
                let updated = op
                    .table_info_after()
                    .expect("generated column change carries its snapshot");
                let replacement = format!(
                    "__sqlmodel_new_{}_generated_{}",
                    sanitize_temp_ident(&updated.name),
                    sanitize_temp_ident(&to.name)
                );
                let cast = (!from.sql_type.eq_ignore_ascii_case(&to.sql_type)
                    && !to.sql_type.trim().is_empty())
                .then_some((to.name.as_str(), to.sql_type.as_str()));
                sqlite_recreate_with_cast(table_info, &updated, &replacement, cast)
            }
            // Tables
            SchemaOperation::CreateTable(table) => {
                // For SQLite, implement UNIQUE constraints via named UNIQUE indexes so they can
                // be dropped later without requiring table recreation.
                let mut base = table.clone();
                keep_inline_uniques(&mut base);

                let mut stmts = vec![generate_create_table(&base, Dialect::Sqlite)];

                for uk in table
                    .unique_constraints
                    .iter()
                    .filter(|uk| !is_inline_unique(uk))
                {
                    let cols = super::format_key_columns(
                        &uk.columns,
                        &uk.sqlite_key_collations,
                        Dialect::Sqlite,
                    );
                    let name = uk
                        .name
                        .clone()
                        .unwrap_or_else(|| format!("uk_{}_{}", table.name, uk.columns.join("_")));
                    stmts.push(format!(
                        "CREATE UNIQUE INDEX main.{} ON {}({})",
                        quote_identifier(&name, Dialect::Sqlite),
                        quote_identifier(&table.name, Dialect::Sqlite),
                        cols
                    ));
                }

                for idx in &table.indexes {
                    if idx.primary {
                        continue;
                    }
                    stmts.push(generate_create_index(&table.name, idx, Dialect::Sqlite));
                }

                stmts
            }
            SchemaOperation::DropTable(name) => {
                vec![generate_drop_table(name, Dialect::Sqlite)]
            }
            SchemaOperation::RenameTable { from, to } => {
                vec![generate_rename_table(from, to, Dialect::Sqlite)]
            }

            // Columns
            SchemaOperation::AddSqliteColumns { table_info, .. }
            | SchemaOperation::DropSqliteColumns { table_info, .. } => {
                let updated = op
                    .table_info_after()
                    .expect("SQLite column set carries a snapshot");
                let replacement = format!(
                    "__sqlmodel_new_{}_columns",
                    sanitize_temp_ident(&table_info.name)
                );
                // Copy only surviving inputs. SQLite computes both defaults
                // and generated expressions against the complete new row.
                let columns: Vec<_> = writable_columns(table_info)
                    .filter(|col| updated.column(&col.name).is_some())
                    .map(|col| quote_identifier(&col.name, Dialect::Sqlite))
                    .collect();
                sqlite_recreate_table(table_info, &updated, &replacement, &columns, &columns)
            }
            SchemaOperation::AddSqliteDefaultColumn { table_info, column } => {
                let updated = op
                    .table_info_after()
                    .expect("SQLite column addition carries a snapshot");
                let replacement = format!(
                    "__sqlmodel_new_{}_add_{}",
                    sanitize_temp_ident(&table_info.name),
                    sanitize_temp_ident(&column.name)
                );
                // Omit the new column from the copy. SQLite evaluates its
                // DEFAULT for every surviving row, including volatile defaults.
                let columns: Vec<_> = writable_columns(table_info)
                    .map(|col| quote_identifier(&col.name, Dialect::Sqlite))
                    .collect();
                sqlite_recreate_table(table_info, &updated, &replacement, &columns, &columns)
            }
            SchemaOperation::AddColumn { table, column } => {
                vec![generate_add_column(table, column, Dialect::Sqlite)]
            }
            SchemaOperation::DropColumn {
                table,
                column,
                table_info,
            } => {
                if let Some(table_info) = table_info {
                    sqlite_drop_column_recreate(table_info, column)
                } else {
                    vec![
                        "-- SQLite: DROP COLUMN without table_info; using ALTER TABLE DROP COLUMN (requires SQLite >= 3.35.0)".to_string(),
                        format!(
                            "ALTER TABLE main.{} DROP COLUMN {}",
                            quote_identifier(table, Dialect::Sqlite),
                            quote_identifier(column, Dialect::Sqlite)
                        ),
                    ]
                }
            }
            SchemaOperation::AlterColumnType {
                table,
                column,
                to_type,
                table_info,
                ..
            } => {
                if let Some(table_info) = table_info {
                    sqlite_alter_column_type_recreate(table_info, column, to_type)
                } else {
                    vec![format!(
                        "SELECT __sqlmodel_error__('SQLite ALTER COLUMN TYPE requires table_info: {}.{} -> {}')",
                        sanitize_temp_ident(table),
                        sanitize_temp_ident(column),
                        sanitize_temp_ident(to_type)
                    )]
                }
            }
            SchemaOperation::AlterColumnNullable {
                table,
                column,
                to_nullable,
                table_info,
                ..
            } => {
                if let Some(table_info) = table_info {
                    sqlite_alter_column_nullable_recreate(table_info, &column.name, *to_nullable)
                } else {
                    vec![format!(
                        "SELECT __sqlmodel_error__('SQLite ALTER COLUMN NULLABILITY requires table_info: {}.{}')",
                        sanitize_temp_ident(table),
                        sanitize_temp_ident(&column.name)
                    )]
                }
            }
            SchemaOperation::AlterColumnDefault {
                table,
                column,
                to_default,
                table_info,
                ..
            } => {
                if let Some(table_info) = table_info {
                    sqlite_alter_column_default_recreate(table_info, column, to_default.as_deref())
                } else {
                    vec![format!(
                        "SELECT __sqlmodel_error__('SQLite ALTER COLUMN DEFAULT requires table_info: {}.{}')",
                        sanitize_temp_ident(table),
                        sanitize_temp_ident(column)
                    )]
                }
            }
            SchemaOperation::RenameColumn { table, from, to } => {
                vec![generate_rename_column(table, from, to, Dialect::Sqlite)]
            }

            // Primary Keys
            // Rebuilding from TableInfo can discard declaration-only behavior.
            // Reordering can also relink valid incoming implicit foreign keys.
            SchemaOperation::ReorderPrimaryKey { .. } => {
                vec![super::UNSUPPORTED_PK_REORDER.to_owned()]
            }
            SchemaOperation::AddPrimaryKey {
                table,
                columns,
                table_info,
            } => {
                if let Some(table_info) = table_info {
                    sqlite_add_primary_key_recreate(table_info, columns)
                } else {
                    vec![format!(
                        "SELECT __sqlmodel_error__('SQLite ADD PRIMARY KEY requires table_info: {}')",
                        sanitize_temp_ident(table)
                    )]
                }
            }
            SchemaOperation::DropPrimaryKey { table, table_info } => {
                if let Some(table_info) = table_info {
                    sqlite_drop_primary_key_recreate(table_info)
                } else {
                    vec![format!(
                        "SELECT __sqlmodel_error__('SQLite DROP PRIMARY KEY requires table_info: {}')",
                        sanitize_temp_ident(table)
                    )]
                }
            }

            // Foreign Keys
            SchemaOperation::AddForeignKey {
                table,
                fk,
                table_info,
            } => {
                if let Some(table_info) = table_info {
                    sqlite_add_foreign_key_recreate(table_info, fk)
                } else {
                    vec![format!(
                        "SELECT __sqlmodel_error__('SQLite ADD FOREIGN KEY requires table_info: {}.{}')",
                        sanitize_temp_ident(table),
                        sanitize_temp_ident(&fk.column)
                    )]
                }
            }
            SchemaOperation::DropForeignKey {
                table,
                name,
                table_info,
            } => {
                if let Some(table_info) = table_info {
                    sqlite_drop_foreign_key_recreate(table_info, name)
                } else {
                    vec![format!(
                        "SELECT __sqlmodel_error__('SQLite DROP FOREIGN KEY requires table_info: {}.{}')",
                        sanitize_temp_ident(table),
                        sanitize_temp_ident(name)
                    )]
                }
            }

            // Unique Constraints
            SchemaOperation::AddUnique {
                table,
                constraint,
                table_info,
            } if is_inline_unique(constraint) => {
                // SQLite owns sqlite_autoindex_* names. Restoring this kind
                // of UNIQUE requires an inline clause on a rebuilt table.
                // Explicit collation policy also stays inline so introspection
                // retains it as a UNIQUE constraint, not opaque index SQL.
                if let Some(snapshot) = table_info {
                    let mut restored = snapshot.clone();
                    restored.unique_constraints.push(constraint.clone());
                    let cols: Vec<_> = writable_columns(&restored)
                        .map(|col| quote_identifier(&col.name, Dialect::Sqlite))
                        .collect();
                    let replacement =
                        format!("__sqlmodel_new_{}_add_unique", sanitize_temp_ident(table));
                    sqlite_recreate_table(snapshot, &restored, &replacement, &cols, &cols)
                } else {
                    vec![super::UNSUPPORTED_UNIQUE_DEFINITION.to_owned()]
                }
            }
            SchemaOperation::AddUnique {
                table,
                constraint,
                table_info,
            } => {
                // With no snapshot SQLite must check the key names. Its
                // legacy double-quoted string fallback can silently index a
                // constant for an unknown name; backticks are identifiers only.
                let cols = if table_info.is_none() {
                    constraint
                        .columns
                        .iter()
                        .map(|name| format!("`{}`", name.replace('`', "``")))
                        .collect::<Vec<_>>()
                        .join(", ")
                } else {
                    super::format_key_columns(&constraint.columns, &[], Dialect::Sqlite)
                };
                let name = constraint
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("uk_{}_{}", table, constraint.columns.join("_")));
                vec![format!(
                    "CREATE UNIQUE INDEX main.{} ON {}({})",
                    quote_identifier(&name, Dialect::Sqlite),
                    quote_identifier(table, Dialect::Sqlite),
                    cols
                )]
            }
            SchemaOperation::DropUnique {
                table,
                name,
                table_info,
            } => {
                // If this is a SQLite autoindex (constraint-backed), DROP INDEX will fail.
                // In that case we must recreate the table without the unique constraint.
                if name.starts_with("sqlite_autoindex_")
                    || table_info.as_ref().is_some_and(|snapshot| {
                        snapshot.unique_constraints.iter().any(|constraint| {
                            sqlite_unique_effective_name(table, constraint) == *name
                                && is_inline_unique(constraint)
                        })
                    })
                {
                    if let Some(table_info) = table_info {
                        sqlite_drop_unique_recreate(table_info, name)
                    } else {
                        vec![super::UNSUPPORTED_UNIQUE_DEFINITION.to_owned()]
                    }
                } else {
                    vec![generate_drop_index(table, name, Dialect::Sqlite)]
                }
            }

            // Indexes
            SchemaOperation::CreateIndex { table, index } => {
                vec![generate_create_index(table, index, Dialect::Sqlite)]
            }
            SchemaOperation::DropIndex { table, name, .. } => {
                vec![generate_drop_index(table, name, Dialect::Sqlite)]
            }
        };

        for stmt in &statements {
            tracing::trace!(sql = %stmt, "Generated SQLite DDL statement");
        }

        super::preflight_index_statements(statements)
    }
}

fn sanitize_temp_ident(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            out.push(c);
        } else {
            out.push('_');
        }
    }
    if out.is_empty() {
        out.push_str("tmp");
    }
    out
}

pub(super) fn is_inline_unique(constraint: &UniqueConstraintInfo) -> bool {
    !constraint.sqlite_key_collations.is_empty()
        || constraint
            .name
            .as_deref()
            .is_some_and(|name| name.starts_with("sqlite_autoindex_"))
}

fn keep_inline_uniques(table: &mut TableInfo) {
    table.unique_constraints.retain(is_inline_unique);
    // SQLite numbers catalog autoindexes in declaration order. Preserve
    // that order when conflicts with different actions compete for a row.
    table.unique_constraints.sort_by_key(|key| {
        key.name
            .as_deref()
            .and_then(|name| name.rsplit_once('_'))
            .and_then(|(_, suffix)| suffix.parse::<usize>().ok())
            .unwrap_or(usize::MAX)
    });
    for constraint in &mut table.unique_constraints {
        // The autoindex name identifies the backing index, not the SQL constraint.
        constraint.name = None;
    }
}

fn sqlite_recreate_table(
    old_table: &TableInfo,
    new_table: &TableInfo,
    replacement_name: &str,
    insert_cols: &[String],
    select_exprs: &[String],
) -> Vec<String> {
    let table_name = new_table.name.as_str();

    // Rebuild constraint-backed autoindexes inline. Independently named
    // indexes are created after the old table relinquishes their names.
    let mut create_table = new_table.clone();
    create_table.name = replacement_name.to_string();
    keep_inline_uniques(&mut create_table);

    // Never rename the original table out of the way. Since SQLite 3.26,
    // RENAME rewrites incoming foreign keys even with foreign_keys=OFF,
    // leaving other tables referring to the temporary table after it is
    // dropped. Build the replacement alongside the original instead, then
    // drop the original and give the replacement its final name.
    let old_name = table_name.replace('\'', "''");
    let new_name = replacement_name.replace('\'', "''");
    let mut stmts = vec![
        "PRAGMA foreign_keys=OFF".to_string(),
        super::SQLITE_REBUILD_BEGIN.to_string(),
        // A replacement belongs to main. Refuse an attached-only source or a
        // TEMP table/view that would take precedence over either physical name.
        // SQLite requires an integer LIMIT: zero succeeds without returning a
        // row; the diagnostic text fails even with ignore_check_constraints=ON.
        format!(
            "SELECT 1 LIMIT CASE WHEN \
             EXISTS (SELECT 1 FROM main.sqlite_master WHERE type = 'table' \
                     AND name = '{old_name}' COLLATE NOCASE) \
             AND NOT EXISTS (SELECT 1 FROM sqlite_temp_master WHERE type IN ('table','view') \
                             AND name COLLATE NOCASE IN ('{old_name}', '{new_name}')) \
             THEN 0 ELSE 'SQLite rebuild requires an unshadowed main table' END"
        ),
        super::generate_create_table_with_if_not_exists(&create_table, Dialect::Sqlite, false),
    ];

    let mut targets = insert_cols.join(", ");
    let mut sources = select_exprs.join(", ");
    // INSERT ... SELECT of the declared columns alone renumbers negative
    // and sparse rowids. A real INTEGER PRIMARY KEY is already copied as a
    // column. Otherwise include the rowid explicitly, accounting for a user
    // column shadowing any of SQLite's three names (even across a drop).
    if !new_table.sqlite_without_rowid && new_table.sqlite_rowid_alias().is_none() {
        // Leave built-in names unquoted. SQLite's DQS compatibility could
        // turn a missing quoted identifier into a string literal.
        let old_rowid = old_table
            .sqlite_rowid_alias()
            .map(|name| quote_identifier(name, Dialect::Sqlite))
            .or_else(|| sqlite_hidden_rowid(old_table).map(str::to_owned));
        let Some((source, target)) = old_rowid.zip(sqlite_hidden_rowid(new_table)) else {
            return vec![format!(
                "SELECT __sqlmodel_error__('cannot preserve inaccessible SQLite rowid for {}')",
                sanitize_temp_ident(table_name)
            )];
        };
        targets = format!("{target}, {targets}");
        sources = format!("{source}, {sources}");
    }
    stmts.push(format!(
        "INSERT OR ABORT INTO main.{} ({}) SELECT {} FROM main.{}",
        quote_identifier(replacement_name, Dialect::Sqlite),
        targets,
        sources,
        quote_identifier(table_name, Dialect::Sqlite)
    ));

    if new_table.has_sqlite_autoincrement() {
        // Copying surviving rows alone forgets IDs that were already issued
        // and then deleted. Preserve the allocator's high-water mark before
        // DROP removes the original sqlite_sequence row. RENAME will move
        // the replacement's sequence entry to the public table name.
        stmts.push(format!(
            "UPDATE main.sqlite_sequence SET seq = MAX(seq, \
             COALESCE((SELECT seq FROM main.sqlite_sequence WHERE name = '{old_name}'), 0)) \
             WHERE name = '{new_name}'"
        ));
        // An empty table may not have a replacement sequence row yet.
        stmts.push(format!(
            "INSERT INTO main.sqlite_sequence (name, seq) \
             SELECT '{new_name}', seq FROM main.sqlite_sequence \
             WHERE name = '{old_name}' AND NOT EXISTS \
             (SELECT 1 FROM main.sqlite_sequence WHERE name = '{new_name}')"
        ));
    }

    let source = quote_identifier(table_name, Dialect::Sqlite);
    let replacement = quote_identifier(replacement_name, Dialect::Sqlite);
    stmts.push(format!("DROP TABLE main.{source}"));
    stmts.push(format!("ALTER TABLE main.{replacement} RENAME TO {source}"));

    for uk in new_table
        .unique_constraints
        .iter()
        .filter(|uk| !is_inline_unique(uk))
    {
        let cols =
            super::format_key_columns(&uk.columns, &uk.sqlite_key_collations, Dialect::Sqlite);
        let name = uk
            .name
            .clone()
            .unwrap_or_else(|| format!("uk_{}_{}", table_name, uk.columns.join("_")));
        stmts.push(format!(
            "CREATE UNIQUE INDEX main.{} ON {}({})",
            quote_identifier(&name, Dialect::Sqlite),
            quote_identifier(table_name, Dialect::Sqlite),
            cols
        ));
    }

    for idx in &new_table.indexes {
        if idx.primary {
            continue;
        }
        stmts.push(generate_create_index(table_name, idx, Dialect::Sqlite));
    }

    stmts.push("COMMIT".to_string());
    stmts.push("PRAGMA foreign_keys=ON".to_string());
    stmts
}

fn sqlite_hidden_rowid(table: &TableInfo) -> Option<&'static str> {
    ["rowid", "_rowid_", "oid"].into_iter().find(|name| {
        !table
            .columns
            .iter()
            .any(|column| column.name.eq_ignore_ascii_case(name))
    })
}

// Generated columns retain their position in CREATE TABLE but SQLite
// computes them itself. Supplying even a NULL value on INSERT is invalid.
fn writable_columns(table: &TableInfo) -> impl Iterator<Item = &crate::introspect::ColumnInfo> {
    table
        .columns
        .iter()
        .filter(|column| column.sqlite_generated.is_none())
}

fn sqlite_fk_effective_name(table: &str, fk: &ForeignKeyInfo) -> String {
    fk.name
        .clone()
        .unwrap_or_else(|| format!("fk_{}_{}", table, fk.column))
}

fn sqlite_unique_effective_name(table: &str, uk: &UniqueConstraintInfo) -> String {
    uk.name
        .clone()
        .unwrap_or_else(|| format!("uk_{}_{}", table, uk.columns.join("_")))
}

fn sqlite_add_primary_key_recreate(table: &TableInfo, pk_columns: &[String]) -> Vec<String> {
    let table_name = table.name.as_str();
    let replacement_name = format!("__sqlmodel_new_{}_add_pk", sanitize_temp_ident(table_name));

    let mut new_table = table.clone();
    new_table.primary_key = pk_columns.to_vec();
    for col in &mut new_table.columns {
        col.primary_key = pk_columns.iter().any(|c| c == &col.name);
    }

    let cols: Vec<String> = writable_columns(&new_table)
        .map(|c| quote_identifier(&c.name, Dialect::Sqlite))
        .collect();

    sqlite_recreate_table(table, &new_table, &replacement_name, &cols, &cols)
}

fn sqlite_drop_primary_key_recreate(table: &TableInfo) -> Vec<String> {
    let table_name = table.name.as_str();
    let replacement_name = format!("__sqlmodel_new_{}_drop_pk", sanitize_temp_ident(table_name));

    let mut new_table = table.clone();
    new_table.primary_key.clear();
    for col in &mut new_table.columns {
        col.primary_key = false;
    }

    let cols: Vec<String> = writable_columns(&new_table)
        .map(|c| quote_identifier(&c.name, Dialect::Sqlite))
        .collect();

    sqlite_recreate_table(table, &new_table, &replacement_name, &cols, &cols)
}

/// Low-level scalar operations can also be invoked without the differ.
fn touches_composite_key(table: &TableInfo, column: &str, name: Option<&str>) -> bool {
    crate::diff::named_composite_keys(&table.foreign_keys)
        .into_iter()
        .any(|(group, members)| Some(group) == name || members.iter().any(|fk| fk.column == column))
}

fn sqlite_add_foreign_key_recreate(table: &TableInfo, fk: &ForeignKeyInfo) -> Vec<String> {
    let table_name = table.name.as_str();
    let replacement_name = format!(
        "__sqlmodel_new_{}_add_fk_{}",
        sanitize_temp_ident(table_name),
        sanitize_temp_ident(&fk.column)
    );

    let name = sqlite_fk_effective_name(table_name, fk);
    if crate::diff::named_composite_keys(&table.foreign_keys).contains_key(name.as_str()) {
        return vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()];
    }
    let mut new_table = table.clone();
    // A column can participate in independent scalar and composite keys.
    // Replace only this constraint, never every key using the same column.
    new_table
        .foreign_keys
        .retain(|existing| sqlite_fk_effective_name(table_name, existing) != name);
    new_table.foreign_keys.push(fk.clone());

    let cols: Vec<String> = writable_columns(&new_table)
        .map(|c| quote_identifier(&c.name, Dialect::Sqlite))
        .collect();

    sqlite_recreate_table(table, &new_table, &replacement_name, &cols, &cols)
}

fn sqlite_drop_foreign_key_recreate(table: &TableInfo, name: &str) -> Vec<String> {
    let table_name = table.name.as_str();
    let replacement_name = format!(
        "__sqlmodel_new_{}_drop_fk_{}",
        sanitize_temp_ident(table_name),
        sanitize_temp_ident(name)
    );

    let mut new_table = table.clone();
    new_table
        .foreign_keys
        .retain(|fk| sqlite_fk_effective_name(table_name, fk) != name);

    let cols: Vec<String> = writable_columns(&new_table)
        .map(|c| quote_identifier(&c.name, Dialect::Sqlite))
        .collect();

    sqlite_recreate_table(table, &new_table, &replacement_name, &cols, &cols)
}

fn sqlite_drop_unique_recreate(table: &TableInfo, name: &str) -> Vec<String> {
    let table_name = table.name.as_str();
    let replacement_name = format!(
        "__sqlmodel_new_{}_drop_uk_{}",
        sanitize_temp_ident(table_name),
        sanitize_temp_ident(name)
    );

    let mut new_table = table.clone();
    new_table
        .unique_constraints
        .retain(|uk| sqlite_unique_effective_name(table_name, uk) != name);

    let cols: Vec<String> = writable_columns(&new_table)
        .map(|c| quote_identifier(&c.name, Dialect::Sqlite))
        .collect();

    sqlite_recreate_table(table, &new_table, &replacement_name, &cols, &cols)
}

fn sqlite_drop_column_recreate(table: &TableInfo, drop_column: &str) -> Vec<String> {
    let table_name = table.name.as_str();
    let drop_column = drop_column.to_string();

    if !table.columns.iter().any(|c| c.name == drop_column) {
        return vec![format!(
            "-- SQLite: column '{}' not found on table '{}' (noop)",
            drop_column, table_name
        )];
    }

    if touches_composite_key(table, &drop_column, None) {
        return vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()];
    }
    let mut new_table = table.clone();
    new_table.columns.retain(|c| c.name != drop_column);
    new_table.primary_key.retain(|c| c != &drop_column);
    new_table.foreign_keys.retain(|fk| fk.column != drop_column);
    new_table
        .unique_constraints
        .retain(|u| !u.columns.iter().any(|c| c == &drop_column));
    new_table
        .indexes
        .retain(|idx| !idx.columns.iter().any(|c| c == &drop_column));

    if new_table.columns.is_empty() {
        return vec![format!(
            "SELECT __sqlmodel_error__('cannot drop last column {}.{}')",
            sanitize_temp_ident(table_name),
            sanitize_temp_ident(&drop_column)
        )];
    }

    let replacement_name = format!(
        "__sqlmodel_new_{}_drop_{}",
        sanitize_temp_ident(table_name),
        sanitize_temp_ident(&drop_column)
    );

    let cols: Vec<String> = writable_columns(&new_table)
        .map(|c| quote_identifier(&c.name, Dialect::Sqlite))
        .collect();
    sqlite_recreate_table(table, &new_table, &replacement_name, &cols, &cols)
}

fn sqlite_alter_column_type_recreate(
    table: &TableInfo,
    column: &str,
    to_type: &str,
) -> Vec<String> {
    let table_name = table.name.as_str();
    let replacement_name = format!(
        "__sqlmodel_new_{}_type_{}",
        sanitize_temp_ident(table_name),
        sanitize_temp_ident(column)
    );

    let mut new_table = table.clone();
    for col in &mut new_table.columns {
        if col.name == column {
            col.sql_type = to_type.to_string();
            col.parsed_type = crate::introspect::ParsedSqlType::parse(to_type);
        }
    }

    sqlite_recreate_with_cast(
        table,
        &new_table,
        &replacement_name,
        Some((column, to_type)),
    )
}

fn sqlite_recreate_with_cast(
    table: &TableInfo,
    updated: &TableInfo,
    replacement: &str,
    cast: Option<(&str, &str)>,
) -> Vec<String> {
    let mut targets = Vec::new();
    let mut sources = Vec::new();
    for column in writable_columns(updated) {
        let name = quote_identifier(&column.name, Dialect::Sqlite);
        let source = match cast {
            // A STRICT destination already applies SQLite's lossless write
            // conversion. CAST would truncate invalid values before that check,
            // and CAST AS ANY applies numeric affinity to otherwise opaque data.
            Some((target, ty)) if target == column.name && !updated.sqlite_strict => {
                format!("CAST({name} AS {ty})")
            }
            _ => name.clone(),
        };
        targets.push(name);
        sources.push(source);
    }
    sqlite_recreate_table(table, updated, replacement, &targets, &sources)
}

fn sqlite_alter_column_nullable_recreate(
    table: &TableInfo,
    column: &str,
    to_nullable: bool,
) -> Vec<String> {
    let table_name = table.name.as_str();
    let replacement_name = format!(
        "__sqlmodel_new_{}_nullable_{}",
        sanitize_temp_ident(table_name),
        sanitize_temp_ident(column)
    );

    let mut new_table = table.clone();
    for col in &mut new_table.columns {
        if col.name == column {
            col.nullable = to_nullable;
        }
    }

    let cols: Vec<String> = writable_columns(&new_table)
        .map(|c| quote_identifier(&c.name, Dialect::Sqlite))
        .collect();

    sqlite_recreate_table(table, &new_table, &replacement_name, &cols, &cols)
}

fn sqlite_alter_column_default_recreate(
    table: &TableInfo,
    column: &str,
    to_default: Option<&str>,
) -> Vec<String> {
    let table_name = table.name.as_str();
    let replacement_name = format!(
        "__sqlmodel_new_{}_default_{}",
        sanitize_temp_ident(table_name),
        sanitize_temp_ident(column)
    );

    let mut new_table = table.clone();
    for col in &mut new_table.columns {
        if col.name == column {
            col.default = to_default.map(|s| s.to_string());
        }
    }

    let cols: Vec<String> = writable_columns(&new_table)
        .map(|c| quote_identifier(&c.name, Dialect::Sqlite))
        .collect();

    sqlite_recreate_table(table, &new_table, &replacement_name, &cols, &cols)
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diff::SchemaOperation;
    use crate::introspect::{
        ColumnInfo, ForeignKeyInfo, IndexInfo, ParsedSqlType, TableInfo, UniqueConstraintInfo,
    };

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
    fn collation_rebuild_requires_current_metadata_and_quotes_custom_names() {
        let mut column = make_column("code", "TEXT", true);
        column.sqlite_collation = Some("NOCASE".into());
        let table = make_table("accounts", vec![column], vec![]);
        let change = SchemaOperation::AlterSqliteColumnCollation {
            column: "code".into(),
            from_collation: Some("nocase".into()),
            to_collation: Some("custom\"comparison".into()),
            table_info: table.clone(),
        };
        let up = SqliteDdlGenerator.generate(&change).join(";\n");
        assert!(up.contains("COLLATE \"custom\"\"comparison\""), "{up}");
        assert!(up.contains("INSERT OR ABORT INTO"), "{up}");
        assert!(!up.contains("CAST("), "{up}");
        let inverse = change.inverse().unwrap();
        let down = SqliteDdlGenerator.generate(&inverse).join(";\n");
        assert!(down.contains("COLLATE \"nocase\""), "{down}");

        for (column, from, to) in [
            ("missing", Some("NOCASE"), Some("BINARY")),
            ("code", None, Some("BINARY")),
            ("code", Some("NOCASE"), Some("")),
            ("code", Some("NOCASE"), Some("bad\0collation")),
        ] {
            let invalid = SchemaOperation::AlterSqliteColumnCollation {
                column: column.into(),
                from_collation: from.map(str::to_owned),
                to_collation: to.map(str::to_owned),
                table_info: table.clone(),
            };
            assert_eq!(
                SqliteDdlGenerator.generate_all(&[
                    SchemaOperation::CreateTable(make_table(
                        "earlier",
                        vec![make_column("id", "INTEGER", false)],
                        vec![]
                    )),
                    invalid,
                ]),
                [super::super::UNSUPPORTED_SQLITE_COLUMN]
            );
        }
        for generator in [
            crate::generator_for_dialect(Dialect::Mysql),
            crate::generator_for_dialect(Dialect::Postgres),
        ] {
            assert_eq!(
                generator.generate(&change),
                [super::super::SQLITE_COLUMN_REBUILD_ONLY]
            );
        }
    }

    #[test]
    fn defaults_round_trip_catalog_expressions_and_literal_spelling() {
        for (catalog, ddl) in [
            ("lower('READY')", "(lower('READY'))"),
            ("(1) + (2)", "((1) + (2))"),
            ("'a)  b'", "'a)  b'"),
            ("CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP"),
            ("x'00FF'", "x'00FF'"),
            ("-3.5e-2", "-3.5e-2"),
            ("lower('X') -- last comment", "(lower('X'))"),
        ] {
            assert_eq!(super::super::format_default(catalog, Dialect::Sqlite), ddl);
            assert_eq!(
                crate::diff::default_body(ddl, Dialect::Sqlite),
                crate::diff::default_body(catalog, Dialect::Sqlite),
            );
        }
    }

    #[test]
    fn test_create_table() {
        let ddl = SqliteDdlGenerator;
        let table = make_table(
            "heroes",
            vec![
                make_column("id", "INTEGER", false),
                make_column("name", "TEXT", false),
            ],
            vec!["id"],
        );
        let op = SchemaOperation::CreateTable(table);
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("CREATE TABLE IF NOT EXISTS"));
        assert!(stmts[0].contains("\"heroes\""));
    }

    #[test]
    fn test_create_table_emits_indexes() {
        let ddl = SqliteDdlGenerator;
        let mut table = make_table(
            "heroes",
            vec![
                make_column("id", "INTEGER", false),
                make_column("name", "TEXT", false),
            ],
            vec!["id"],
        );
        table.indexes.push(IndexInfo {
            native_terms: None,
            sqlite_key_collations: Vec::new(),
            name: "idx_heroes_name".to_string(),
            sqlite_terms: None,
            columns: vec!["name".to_string()],
            unique: false,
            index_type: None,
            primary: false,
        });
        let op = SchemaOperation::CreateTable(table);
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].contains("CREATE TABLE IF NOT EXISTS"));
        assert!(stmts[1].contains("CREATE INDEX"));
        assert!(stmts[1].contains("\"idx_heroes_name\""));
    }

    #[test]
    fn test_drop_table() {
        let ddl = SqliteDdlGenerator;
        let op = SchemaOperation::DropTable("heroes".to_string());
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert_eq!(stmts[0], "DROP TABLE IF EXISTS main.\"heroes\"");
    }

    #[test]
    fn test_rename_table() {
        let ddl = SqliteDdlGenerator;
        let op = SchemaOperation::RenameTable {
            from: "old_heroes".to_string(),
            to: "heroes".to_string(),
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ALTER TABLE"));
        assert!(stmts[0].contains("RENAME TO"));
    }

    #[test]
    fn test_add_column() {
        let ddl = SqliteDdlGenerator;
        let op = SchemaOperation::AddColumn {
            table: "heroes".to_string(),
            column: make_column("age", "INTEGER", true),
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ALTER TABLE"));
        assert!(stmts[0].contains("ADD COLUMN"));
        assert!(stmts[0].contains("\"age\""));
    }

    #[test]
    fn test_drop_column() {
        let ddl = SqliteDdlGenerator;
        let mut table = make_table(
            "heroes",
            vec![
                make_column("id", "INTEGER", false),
                make_column("name", "TEXT", false),
                make_column("old_field", "TEXT", true),
            ],
            vec!["id"],
        );
        table.indexes = vec![
            IndexInfo {
                native_terms: None,
                sqlite_key_collations: Vec::new(),
                name: "idx_name".to_string(),
                sqlite_terms: None,
                columns: vec!["name".to_string()],
                unique: false,
                index_type: None,
                primary: false,
            },
            IndexInfo {
                sqlite_key_collations: Vec::new(),
                name: "idx_old_field".to_string(),
                native_terms: None,
                sqlite_terms: None,
                columns: vec!["old_field".to_string()],
                unique: false,
                index_type: None,
                primary: false,
            },
        ];
        let op = SchemaOperation::DropColumn {
            table: "heroes".to_string(),
            column: "old_field".to_string(),
            table_info: Some(table),
        };
        let stmts = ddl.generate(&op);

        // Table recreation path emits multiple statements.
        assert!(stmts.len() >= 6);
        assert!(
            stmts
                .iter()
                .any(|s| s.contains("ALTER TABLE") && s.contains("RENAME TO"))
        );
        assert!(
            stmts
                .iter()
                .any(|s| s.contains("CREATE TABLE \"__sqlmodel_new_heroes_drop_old_field\""))
        );
        assert!(
            stmts
                .iter()
                .any(|s| s.contains("INSERT OR ABORT INTO") && s.contains("SELECT"))
        );
        // Index on dropped column should be omitted; remaining index should be recreated.
        assert!(
            stmts
                .iter()
                .any(|s| s.contains("CREATE INDEX") && s.contains("idx_name"))
        );
        assert!(
            !stmts
                .iter()
                .any(|s| s.contains("CREATE INDEX") && s.contains("idx_old_field"))
        );
    }

    #[test]
    fn test_alter_column_type_via_recreate() {
        let ddl = SqliteDdlGenerator;
        let table = make_table(
            "heroes",
            vec![
                make_column("id", "INTEGER", false),
                make_column("age", "INTEGER", false),
            ],
            vec!["id"],
        );
        let op = SchemaOperation::AlterColumnType {
            table: "heroes".to_string(),
            column: "age".to_string(),
            from_type: "INTEGER".to_string(),
            to_type: "TEXT".to_string(),
            table_info: Some(table),
        };
        let stmts = ddl.generate(&op);

        assert!(
            stmts
                .iter()
                .any(|s| s.contains("CREATE TABLE \"__sqlmodel_new_heroes_type_age\""))
        );
        assert!(!stmts.iter().any(|s| s.contains("IF NOT EXISTS")));
        assert!(
            stmts
                .iter()
                .any(|s| s.contains("INSERT OR ABORT INTO") && s.contains("CAST"))
        );
    }

    #[test]
    fn test_rename_column() {
        let ddl = SqliteDdlGenerator;
        let op = SchemaOperation::RenameColumn {
            table: "heroes".to_string(),
            from: "old_name".to_string(),
            to: "name".to_string(),
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("RENAME COLUMN"));
    }

    #[test]
    fn rebuild_preserves_only_explicit_autoincrement_and_escapes_sequence_names() {
        let mut table = make_table(
            "owner's_records",
            vec![
                make_column("id", "INTEGER", false),
                make_column("name", "TEXT", false),
            ],
            vec!["id"],
        );
        table.columns[0].auto_increment = true;
        for explicit in [false, true] {
            table.sqlite_autoincrement = explicit;
            let stmts = sqlite_alter_column_nullable_recreate(&table, "name", true);
            let create = stmts
                .iter()
                .find(|sql| sql.starts_with("CREATE TABLE"))
                .unwrap();
            assert_eq!(create.contains("AUTOINCREMENT"), explicit);
            let sequence: Vec<_> = stmts
                .iter()
                .enumerate()
                .filter(|(_, sql)| sql.contains("sqlite_sequence"))
                .collect();
            assert_eq!(sequence.len(), if explicit { 2 } else { 0 });
            let drop = stmts
                .iter()
                .position(|sql| sql.starts_with("DROP TABLE"))
                .unwrap();
            for (index, sql) in sequence {
                assert!(index < drop, "sequence must be copied before DROP: {sql}");
                assert!(sql.contains("name = 'owner''s_records'"), "{sql}");
            }
            if explicit {
                assert_eq!(create.matches("PRIMARY KEY").count(), 1);
                assert!(create.contains("\"id\" INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT"));
            }
        }
    }

    #[test]
    fn test_create_index() {
        let ddl = SqliteDdlGenerator;
        let op = SchemaOperation::CreateIndex {
            table: "heroes".to_string(),
            index: IndexInfo {
                native_terms: None,
                sqlite_key_collations: Vec::new(),
                name: "idx_heroes_name".to_string(),
                sqlite_terms: None,
                columns: vec!["name".to_string()],
                unique: false,
                index_type: None,
                primary: false,
            },
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("CREATE INDEX"));
        assert!(stmts[0].contains("\"idx_heroes_name\""));
    }

    #[test]
    fn test_create_unique_index() {
        let ddl = SqliteDdlGenerator;
        let op = SchemaOperation::CreateIndex {
            table: "heroes".to_string(),
            index: IndexInfo {
                native_terms: None,
                sqlite_key_collations: Vec::new(),
                name: "idx_heroes_name_unique".to_string(),
                sqlite_terms: None,
                columns: vec!["name".to_string()],
                unique: true,
                index_type: None,
                primary: false,
            },
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("CREATE UNIQUE INDEX"));
    }

    #[test]
    fn test_drop_index() {
        let ddl = SqliteDdlGenerator;
        let op = SchemaOperation::DropIndex {
            table: "heroes".to_string(),
            name: "idx_heroes_name".to_string(),
            index: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP INDEX IF EXISTS"));
    }

    #[test]
    fn test_add_unique_creates_index() {
        let ddl = SqliteDdlGenerator;
        let op = SchemaOperation::AddUnique {
            table: "heroes".to_string(),
            constraint: UniqueConstraintInfo {
                postgres: None,
                sqlite_key_collations: Vec::new(),
                name: Some("uk_heroes_name".to_string()),
                columns: vec!["name".to_string()],
            },
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("CREATE UNIQUE INDEX"));
    }

    #[test]
    fn test_add_fk_requires_table_info() {
        let ddl = SqliteDdlGenerator;
        let op = SchemaOperation::AddForeignKey {
            table: "heroes".to_string(),
            fk: ForeignKeyInfo {
                postgres: None,
                deferrability: Default::default(),
                name: Some("fk_heroes_team".to_string()),
                column: "team_id".to_string(),
                foreign_table: "teams".to_string(),
                foreign_column: "id".to_string(),
                on_delete: None,
                on_update: None,
            },
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("__sqlmodel_error__"));
        assert!(stmts[0].contains("requires table_info"));
    }

    #[test]
    fn test_dialect() {
        let ddl = SqliteDdlGenerator;
        assert_eq!(ddl.dialect(), "sqlite");
    }

    #[test]
    fn test_generate_all() {
        let ddl = SqliteDdlGenerator;
        let ops = vec![
            SchemaOperation::CreateTable(make_table(
                "heroes",
                vec![make_column("id", "INTEGER", false)],
                vec!["id"],
            )),
            SchemaOperation::CreateIndex {
                table: "heroes".to_string(),
                index: IndexInfo {
                    native_terms: None,
                    sqlite_key_collations: Vec::new(),
                    name: "idx_heroes_name".to_string(),
                    sqlite_terms: None,
                    columns: vec!["name".to_string()],
                    unique: false,
                    index_type: None,
                    primary: false,
                },
            },
        ];

        let stmts = ddl.generate_all(&ops);
        assert_eq!(stmts.len(), 2);
    }

    #[test]
    fn rollback_restores_foreign_keys_and_constraint_backed_uniqueness() {
        let mut table = make_table(
            "children",
            vec![
                make_column("id", "INTEGER", false),
                make_column("parent", "INTEGER", false),
            ],
            vec!["id"],
        );
        table.foreign_keys.push(ForeignKeyInfo {
            postgres: None,
            deferrability: Default::default(),
            name: None,
            column: "parent".into(),
            foreign_table: "parents".into(),
            foreign_column: "id".into(),
            on_delete: Some("CASCADE".into()),
            on_update: None,
        });
        table.unique_constraints.push(UniqueConstraintInfo {
            postgres: None,
            sqlite_key_collations: Vec::new(),
            name: Some("sqlite_autoindex_children_1".into()),
            columns: vec!["parent".into()],
        });
        let fk_drop = SchemaOperation::DropForeignKey {
            table: table.name.clone(),
            name: "fk_children_parent".into(),
            table_info: Some(table),
        };
        let Some(SchemaOperation::AddForeignKey {
            fk,
            table_info: Some(after_fk),
            ..
        }) = fk_drop.inverse()
        else {
            panic!("missing FK inverse");
        };
        assert!(after_fk.foreign_keys.is_empty());
        assert_eq!(fk.on_delete.as_deref(), Some("CASCADE"));
        let unique_drop = SchemaOperation::DropUnique {
            table: after_fk.name.clone(),
            name: "sqlite_autoindex_children_1".into(),
            table_info: Some(after_fk),
        };
        let ddl = SqliteDdlGenerator;
        let down = ddl.generate_rollback(&[fk_drop, unique_drop]).join(";\n");
        assert!(down.contains("UNIQUE (\"parent\")"), "{down}");
        assert!(
            down.contains("REFERENCES \"parents\"(\"id\") ON DELETE CASCADE"),
            "{down}"
        );
        assert!(
            !down.contains("CREATE UNIQUE INDEX main.\"sqlite_autoindex_"),
            "{down}"
        );
    }

    #[test]
    fn missing_inverse_never_emits_a_partial_rollback() {
        let rename = SchemaOperation::RenameTable {
            from: "old".into(),
            to: "new".into(),
        };
        let drop = SchemaOperation::DropTable("removed".into());
        for ops in [[drop.clone(), rename.clone()], [rename, drop]] {
            assert_eq!(
                SqliteDdlGenerator.generate_rollback(&ops),
                [super::super::IRREVERSIBLE_DOWN]
            );
        }
    }

    #[test]
    fn test_generate_rollback() {
        let ddl = SqliteDdlGenerator;
        let ops = vec![
            SchemaOperation::CreateTable(make_table(
                "heroes",
                vec![make_column("id", "INTEGER", false)],
                vec!["id"],
            )),
            SchemaOperation::AddColumn {
                table: "heroes".to_string(),
                column: make_column("name", "TEXT", false),
            },
        ];

        let rollback = ddl.generate_rollback(&ops);
        // Should have DROP COLUMN first (reverse of AddColumn), then DROP TABLE.
        // For rollback-generated DropColumn we don't have table_info, so SQLite emits a comment + ALTER.
        assert_eq!(rollback.len(), 3);
        assert!(rollback[0].contains("DROP COLUMN") || rollback[1].contains("DROP COLUMN"));
        assert!(rollback.iter().any(|s| s.contains("DROP TABLE")));
    }
}
