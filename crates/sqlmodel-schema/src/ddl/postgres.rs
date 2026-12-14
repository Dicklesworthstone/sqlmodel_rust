//! PostgreSQL DDL generator.
//!
//! PostgreSQL has excellent ALTER TABLE support with fine-grained control over schema changes.

use super::{
    DdlGenerator, format_fk_constraint, generate_add_column, generate_create_index,
    generate_create_table, generate_drop_index, generate_drop_table, generate_rename_column,
    quote_identifier, quote_table_reference,
};
use crate::diff::SchemaOperation;
use crate::introspect::Dialect;

/// DDL generator for PostgreSQL.
pub struct PostgresDdlGenerator;

fn generate_rename_table(from: &str, to: &str) -> Vec<String> {
    let dialect = Dialect::Postgres;
    let (Some((from_schema, from_name)), Some((to_schema, to_name))) = (
        crate::introspect::native_table_parts(from, dialect),
        crate::introspect::native_table_parts(to, dialect),
    ) else {
        return vec![super::UNSUPPORTED_TABLE_IDENTITY.to_owned()];
    };
    let mut table = quote_table_reference(from, dialect);
    let mut statements = Vec::new();
    if let Some(namespace) = to_schema
        && from_schema.as_deref() != Some(namespace.as_str())
    {
        statements.push(format!(
            "ALTER TABLE {table} SET SCHEMA {}",
            quote_identifier(&namespace, dialect)
        ));
        table = format!(
            "{}.{}",
            quote_identifier(&namespace, dialect),
            quote_identifier(&from_name, dialect)
        );
    }
    if from_name != to_name {
        statements.push(format!(
            "ALTER TABLE {table} RENAME TO {}",
            quote_identifier(&to_name, dialect)
        ));
    }
    statements
}

fn identity_options(column: &str, identity: &crate::PostgresIdentityInfo) -> String {
    let generation = if identity.always {
        "ALWAYS"
    } else {
        "BY DEFAULT"
    };
    let cycle = if identity.cycle { "CYCLE" } else { "NO CYCLE" };
    // SET START changes the restart default, never the live counter. Keep
    // ownership and state: do not emit RESTART, setval, or sequence replacement.
    format!(
        "ALTER COLUMN {column} SET GENERATED {generation} SET INCREMENT BY {} SET MINVALUE {} SET MAXVALUE {} SET START WITH {} SET CACHE {} SET {cycle}",
        identity.increment, identity.minimum, identity.maximum, identity.start, identity.cache
    )
}

fn alter_native_column(
    table: &str,
    from: &crate::ColumnInfo,
    to: &crate::ColumnInfo,
) -> Vec<String> {
    let table = quote_table_reference(table, Dialect::Postgres);
    let column = quote_identifier(&from.name, Dialect::Postgres);
    let before = from.postgres.clone().unwrap_or_default();
    let after = to.postgres.clone().unwrap_or_default();
    let conversion = crate::diff::postgres_column_conversion(from, to);
    let mut statements = Vec::new();
    // Narrowing an identity type may need tighter bounds before TYPE. Server
    // validation checks the live value; MigrationRunner rolls back these
    // options too if a later type conversion or constraint validation fails.
    if from.sql_type != to.sql_type
        && let Some(identity) = &after.identity
        && super::postgres_identity_type_range(&from.sql_type).is_some_and(|(minimum, maximum)| {
            identity.minimum >= minimum && identity.maximum <= maximum
        })
    {
        statements.push(format!(
            "ALTER TABLE {table} {}",
            identity_options(&column, identity)
        ));
    }
    let mut clauses = Vec::new();
    if conversion && from.default.is_some() {
        clauses.push(format!("ALTER COLUMN {column} DROP DEFAULT"));
    }
    if conversion {
        let collation = after.collation.as_ref().map_or_else(String::new, |name| {
            format!(
                " COLLATE {}",
                quote_table_reference(name, Dialect::Postgres)
            )
        });
        // Preserve PostgreSQL's assignment-cast validation. Arbitrary USING
        // expressions are application decisions and are never inferred.
        clauses.push(format!(
            "ALTER COLUMN {column} TYPE {}{collation}",
            to.sql_type
        ));
    }
    if from.default != to.default || conversion && from.default.is_some() {
        if let Some(default) = &to.default {
            clauses.push(format!("ALTER COLUMN {column} SET DEFAULT {default}"));
        } else if !conversion && from.default.is_some() {
            clauses.push(format!("ALTER COLUMN {column} DROP DEFAULT"));
        }
    }
    if from.nullable != to.nullable {
        let action = if to.nullable { "DROP" } else { "SET" };
        clauses.push(format!("ALTER COLUMN {column} {action} NOT NULL"));
    }
    if (before.identity != after.identity || conversion)
        && let Some(identity) = &after.identity
    {
        // TYPE can adjust implicit sequence bounds; restore the complete
        // requested definition instead of silently accepting that drift.
        clauses.push(identity_options(&column, identity));
    }
    if !clauses.is_empty() {
        statements.push(format!("ALTER TABLE {table} {}", clauses.join(", ")));
    }
    if from.comment.as_deref().unwrap_or_default() != to.comment.as_deref().unwrap_or_default() {
        let comment = to
            .comment
            .as_deref()
            .filter(|comment| !comment.is_empty())
            .map_or_else(
                || "NULL".to_owned(),
                |comment| {
                    // Explicit E strings retain backslashes with either setting
                    // of standard_conforming_strings.
                    format!("E'{}'", comment.replace('\\', "\\\\").replace('\'', "''"))
                },
            );
        statements.push(format!("COMMENT ON COLUMN {table}.{column} IS {comment}"));
    }
    statements
}

impl DdlGenerator for PostgresDdlGenerator {
    fn dialect(&self) -> &'static str {
        "postgres"
    }

    fn generate(&self, op: &SchemaOperation) -> Vec<String> {
        tracing::debug!(dialect = "postgres", op = ?op, "Generating DDL");
        if !super::postgres_fk_operation_is_supported(op, Dialect::Postgres) {
            return vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()];
        }
        if !super::postgres_column_operation_is_supported(op) {
            return vec![super::UNSUPPORTED_POSTGRES_COLUMN.to_owned()];
        }
        if !super::unique_operation_is_supported(op, Dialect::Postgres) {
            return vec![super::UNSUPPORTED_UNIQUE_DEFINITION.to_owned()];
        }

        let statements = match op {
            SchemaOperation::AlterCheckConstraints {
                table_info,
                remove,
                add,
            } => super::alter_check_constraints(table_info, remove, add, Dialect::Postgres),
            SchemaOperation::UnsupportedSqliteGeneratedKey { .. } => {
                vec![super::UNSUPPORTED_SQLITE_GENERATED_KEY.to_owned()]
            }
            SchemaOperation::UnsupportedSqliteColumn { .. } => {
                vec![super::UNSUPPORTED_SQLITE_COLUMN.to_owned()]
            }
            SchemaOperation::UnsupportedPostgresColumn { .. } => {
                vec![super::UNSUPPORTED_POSTGRES_COLUMN.to_owned()]
            }
            SchemaOperation::AlterPostgresColumn {
                from,
                to,
                table_info,
            } => alter_native_column(&table_info.name, from, to),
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
            } => super::alter_composite_fk(
                &table_info.name,
                replaces.as_deref(),
                members,
                Dialect::Postgres,
            ),
            SchemaOperation::UnsupportedUniqueDefinition { .. } => {
                vec![super::UNSUPPORTED_UNIQUE_DEFINITION.to_owned()]
            }
            SchemaOperation::UnsupportedCompositeForeignKey { .. } => {
                vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()]
            }
            SchemaOperation::AddSqliteDefaultColumn { .. }
            | SchemaOperation::AddSqliteColumns { .. }
            | SchemaOperation::AlterSqliteColumnCollation { .. }
            | SchemaOperation::DropSqliteColumns { .. } => {
                vec![super::SQLITE_COLUMN_REBUILD_ONLY.to_owned()]
            }
            SchemaOperation::AlterSqliteGeneratedColumn { .. } => {
                vec!["SELECT __sqlmodel_sqlite_generated_column_requires_sqlite__()".to_owned()]
            }
            // Tables
            SchemaOperation::CreateTable(table) => {
                let mut stmts = vec![generate_create_table(table, Dialect::Postgres)];
                for idx in &table.indexes {
                    if idx.primary {
                        continue;
                    }
                    stmts.push(generate_create_index(&table.name, idx, Dialect::Postgres));
                }
                stmts
            }
            SchemaOperation::DropTable(name) => {
                vec![generate_drop_table(name, Dialect::Postgres)]
            }
            SchemaOperation::RenameTable { from, to } => generate_rename_table(from, to),

            // Columns
            SchemaOperation::AddColumn { table, column } => {
                vec![generate_add_column(table, column, Dialect::Postgres)]
            }
            SchemaOperation::DropColumn { table, column, .. } => {
                vec![format!(
                    "ALTER TABLE {} DROP COLUMN {}",
                    quote_table_reference(table, Dialect::Postgres),
                    quote_identifier(column, Dialect::Postgres)
                )]
            }
            SchemaOperation::AlterColumnType {
                table,
                column,
                to_type,
                table_info,
                ..
            } => {
                // PostgreSQL uses ALTER COLUMN ... TYPE
                // USING clause may be needed for type conversion
                // Omitting COLLATE resets a column override to the new type's
                // default. Retain it in both the forward and inverse operation.
                let collation = table_info
                    .as_ref()
                    .and_then(|table| table.column(column))
                    .and_then(|column| column.postgres.as_ref())
                    .and_then(|native| native.collation.as_ref())
                    .map_or_else(String::new, |name| {
                        format!(
                            " COLLATE {}",
                            quote_table_reference(name, Dialect::Postgres)
                        )
                    });
                vec![format!(
                    "ALTER TABLE {} ALTER COLUMN {} TYPE {}{}",
                    quote_table_reference(table, Dialect::Postgres),
                    quote_identifier(column, Dialect::Postgres),
                    to_type,
                    collation
                )]
            }
            SchemaOperation::AlterColumnNullable {
                table,
                column,
                to_nullable,
                ..
            } => {
                // PostgreSQL uses SET NOT NULL / DROP NOT NULL
                let action = if *to_nullable {
                    "DROP NOT NULL"
                } else {
                    "SET NOT NULL"
                };
                vec![format!(
                    "ALTER TABLE {} ALTER COLUMN {} {}",
                    quote_table_reference(table, Dialect::Postgres),
                    quote_identifier(&column.name, Dialect::Postgres),
                    action
                )]
            }
            SchemaOperation::AlterColumnDefault {
                table,
                column,
                to_default,
                ..
            } => {
                // PostgreSQL uses SET DEFAULT / DROP DEFAULT
                if let Some(default) = to_default {
                    vec![format!(
                        "ALTER TABLE {} ALTER COLUMN {} SET DEFAULT {}",
                        quote_table_reference(table, Dialect::Postgres),
                        quote_identifier(column, Dialect::Postgres),
                        default
                    )]
                } else {
                    vec![format!(
                        "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT",
                        quote_table_reference(table, Dialect::Postgres),
                        quote_identifier(column, Dialect::Postgres)
                    )]
                }
            }
            SchemaOperation::RenameColumn { table, from, to } => {
                vec![generate_rename_column(table, from, to, Dialect::Postgres)]
            }

            // Primary Keys
            SchemaOperation::ReorderPrimaryKey {
                table_info,
                columns,
            } => {
                vec![reorder_primary_key(
                    &table_info.name,
                    &table_info.primary_key,
                    columns,
                )]
            }
            SchemaOperation::AddPrimaryKey { table, columns, .. } => {
                let cols: Vec<String> = columns
                    .iter()
                    .map(|c| quote_identifier(c, Dialect::Postgres))
                    .collect();
                // PostgreSQL auto-generates constraint name as {table}_pkey
                vec![format!(
                    "ALTER TABLE {} ADD PRIMARY KEY ({})",
                    quote_table_reference(table, Dialect::Postgres),
                    cols.join(", ")
                )]
            }
            SchemaOperation::DropPrimaryKey { table, .. } => {
                // PostgreSQL requires the constraint name, which is typically {table}_pkey
                let local_table = crate::introspect::native_table_parts(table, Dialect::Postgres)
                    .map_or_else(|| table.clone(), |(_, name)| name);
                let constraint_name = format!("{local_table}_pkey");
                vec![format!(
                    "ALTER TABLE {} DROP CONSTRAINT {}",
                    quote_table_reference(table, Dialect::Postgres),
                    quote_identifier(&constraint_name, Dialect::Postgres)
                )]
            }

            // Foreign Keys
            SchemaOperation::AddForeignKey { table, fk, .. } => {
                let constraint_name = fk
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("fk_{}_{}", table, fk.column));
                vec![format!(
                    "ALTER TABLE {} ADD CONSTRAINT {} {}",
                    quote_table_reference(table, Dialect::Postgres),
                    quote_identifier(&constraint_name, Dialect::Postgres),
                    format_fk_constraint(table, fk, Dialect::Postgres)
                )]
            }
            SchemaOperation::DropForeignKey { table, name, .. } => {
                vec![format!(
                    "ALTER TABLE {} DROP CONSTRAINT {}",
                    quote_table_reference(table, Dialect::Postgres),
                    quote_identifier(name, Dialect::Postgres)
                )]
            }

            // Unique Constraints
            SchemaOperation::AddUnique {
                table, constraint, ..
            } => {
                let mut named = constraint.clone();
                named.name.get_or_insert_with(|| {
                    format!("uk_{}_{}", table, constraint.columns.join("_"))
                });
                vec![format!(
                    "ALTER TABLE {} ADD {}",
                    quote_table_reference(table, Dialect::Postgres),
                    super::format_unique_constraint(&named, Dialect::Postgres)
                )]
            }
            SchemaOperation::DropUnique { table, name, .. } => {
                vec![format!(
                    "ALTER TABLE {} DROP CONSTRAINT {}",
                    quote_table_reference(table, Dialect::Postgres),
                    quote_identifier(name, Dialect::Postgres)
                )]
            }

            // Indexes
            SchemaOperation::CreateIndex { table, index } => {
                vec![generate_create_index(table, index, Dialect::Postgres)]
            }
            SchemaOperation::DropIndex { table, name, .. } => {
                vec![generate_drop_index(table, name, Dialect::Postgres)]
            }
        };

        for stmt in &statements {
            tracing::trace!(sql = %stmt, "Generated PostgreSQL DDL statement");
        }

        super::preflight_index_statements(statements)
    }
}

// ============================================================================
// Unit Tests
// ============================================================================

/// PostgreSQL requires the actual constraint name, which can differ from the
/// conventional table_pkey. Resolve it at execution so exported scripts and
/// rollbacks also work for hand-named keys. RESTRICT protects dependent keys.
fn reorder_primary_key(table: &str, before: &[String], columns: &[String]) -> String {
    fn literal(text: &str) -> String {
        let mut tag = String::from("$sqlmodel$");
        while text.contains(&tag) {
            tag.insert(tag.len() - 1, '_');
        }
        format!("{tag}{text}{tag}")
    }

    if !crate::diff::valid_key_reorder(before, columns) {
        return super::UNSUPPORTED_PK_REORDER.to_owned();
    }
    let Some((schema, name)) = crate::introspect::native_table_parts(table, Dialect::Postgres)
    else {
        return super::UNSUPPORTED_TABLE_IDENTITY.to_owned();
    };
    // The introspector resolves unqualified tables in current_schema(). An
    // unqualified regclass would consult pg_temp first and could target a
    // different table from the one recorded in the migration.
    let relation = if schema.is_some() {
        literal(&quote_table_reference(table, Dialect::Postgres))
    } else {
        format!("format('%I.%I', current_schema(), {})", literal(&name))
    };
    let columns = columns
        .iter()
        .map(|column| quote_identifier(column, Dialect::Postgres))
        .collect::<Vec<_>>()
        .join(", ");
    let columns = literal(&columns);
    let original = before
        .iter()
        .map(|name| literal(name))
        .collect::<Vec<_>>()
        .join(", ");
    let block = format!(
        "DECLARE
            parent regclass := {relation}::regclass;
            pk record;
        BEGIN
            EXECUTE format('LOCK TABLE %s IN ACCESS EXCLUSIVE MODE', parent);
            SELECT c.conname AS name, c.condeferrable, c.condeferred,
                   ARRAY(SELECT attr.attname::text
                         FROM unnest(c.conkey) WITH ORDINALITY AS member(attnum, ordinal)
                         JOIN pg_catalog.pg_attribute attr
                           ON attr.attrelid = c.conrelid AND attr.attnum = member.attnum
                         ORDER BY member.ordinal) AS key_columns,
                   obj_description(c.oid, 'pg_constraint') AS comment,
                   obj_description(c.conindid, 'pg_class') AS index_comment,
                   i.indnatts <> i.indnkeyatts OR i.indisreplident OR i.indisclustered
                       OR idx.reloptions IS NOT NULL OR idx.reltablespace <> 0
                       OR idx.relkind <> 'i' OR am.amname <> 'btree' AS special_index
            INTO STRICT pk
            FROM pg_catalog.pg_constraint c
            JOIN pg_catalog.pg_index i ON i.indexrelid = c.conindid
            JOIN pg_catalog.pg_class idx ON idx.oid = c.conindid
            JOIN pg_catalog.pg_am am ON am.oid = idx.relam
            WHERE c.conrelid = parent AND c.contype = 'p';
            IF pk.key_columns IS DISTINCT FROM ARRAY[{original}]::text[] THEN
                RAISE EXCEPTION 'live primary key columns differ from the migration snapshot';
            END IF;
            IF pk.special_index THEN
                RAISE EXCEPTION 'cannot automatically reorder a primary key with customized index properties';
            END IF;
            EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I, ADD CONSTRAINT %I PRIMARY KEY (%s)%s',
                parent, pk.name, pk.name, {columns},
                CASE WHEN pk.condeferred THEN ' DEFERRABLE INITIALLY DEFERRED'
                     WHEN pk.condeferrable THEN ' DEFERRABLE INITIALLY IMMEDIATE' ELSE '' END);
            IF pk.comment IS NOT NULL THEN
                EXECUTE format('COMMENT ON CONSTRAINT %I ON %s IS %L', pk.name, parent, pk.comment);
            END IF;
            IF pk.index_comment IS NOT NULL THEN
                EXECUTE format('COMMENT ON INDEX %s IS %L',
                    (SELECT conindid::regclass FROM pg_catalog.pg_constraint
                     WHERE conrelid = parent AND contype = 'p'), pk.index_comment);
            END IF;
        END;"
    );
    format!("DO {}", literal(&block))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diff::SchemaOperation;
    use crate::introspect::{
        ColumnInfo, ForeignKeyInfo, IndexInfo, ParsedSqlType, PostgresColumnInfo,
        PostgresGeneratedColumn, PostgresIdentityInfo, TableInfo, UniqueConstraintInfo,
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

    fn generated_column(stored: bool) -> ColumnInfo {
        let mut column = make_column("normalized_name", "TEXT", false);
        column.postgres = Some(PostgresColumnInfo {
            collation: Some(r#"app."Case.Sensitive""#.to_owned()),
            generated: Some(PostgresGeneratedColumn {
                expression: r#"lower("display_name")"#.to_owned(),
                stored,
            }),
            identity: None,
            generation_only: false,
        });
        column
    }

    fn identity_column(always: bool, descending: bool) -> ColumnInfo {
        let mut column = make_column("number", "BIGINT", false);
        column.auto_increment = true;
        column.postgres = Some(PostgresColumnInfo {
            identity: Some(PostgresIdentityInfo {
                always,
                start: if descending { -12 } else { 12 },
                increment: if descending { -3 } else { 3 },
                minimum: if descending { -900 } else { -90 },
                maximum: if descending { -3 } else { 900 },
                cache: 17,
                cycle: !descending,
            }),
            ..PostgresColumnInfo::default()
        });
        column
    }

    fn assert_column_plan_refused(label: &str, operation: SchemaOperation) {
        let ddl = PostgresDdlGenerator;
        let refusal = vec![crate::ddl::UNSUPPORTED_POSTGRES_COLUMN.to_owned()];
        assert_eq!(ddl.generate(&operation), refusal, "{label}");
        let earlier = SchemaOperation::CreateTable(make_table(
            "must_not_run",
            vec![make_column("id", "INTEGER", false)],
            vec!["id"],
        ));
        assert_eq!(
            ddl.generate_all(&[earlier, operation]),
            refusal,
            "{label}: no earlier DDL may escape a refused plan"
        );
    }

    #[test]
    fn generated_column_create_and_add_preserve_expression_storage_and_collation() {
        let ddl = PostgresDdlGenerator;
        for stored in [true, false] {
            let column = generated_column(stored);
            let mode = if stored { "STORED" } else { "VIRTUAL" };
            let expected = format!(
                r#""normalized_name" TEXT COLLATE "app"."Case.Sensitive" GENERATED ALWAYS AS (lower("display_name")) {mode} NOT NULL"#
            );
            let table = make_table(
                "app.records",
                vec![make_column("display_name", "TEXT", false), column.clone()],
                vec![],
            );
            let created = ddl.generate(&SchemaOperation::CreateTable(table));
            assert_eq!(created.len(), 1);
            assert!(
                created[0].contains(&expected),
                "generated {mode} definition: {}",
                created[0]
            );
            assert_eq!(
                ddl.generate(&SchemaOperation::AddColumn {
                    table: "app.records".to_owned(),
                    column,
                }),
                vec![format!(
                    r#"ALTER TABLE "app"."records" ADD COLUMN {expected}"#
                )]
            );
        }
    }

    #[test]
    fn identity_create_and_add_preserve_policy_and_every_sequence_option() {
        let ddl = PostgresDdlGenerator;
        for always in [true, false] {
            for descending in [true, false] {
                let column = identity_column(always, descending);
                let policy = if always { "ALWAYS" } else { "BY DEFAULT" };
                let options = if descending {
                    "START WITH -12 INCREMENT BY -3 MINVALUE -900 MAXVALUE -3 CACHE 17 NO CYCLE"
                } else {
                    "START WITH 12 INCREMENT BY 3 MINVALUE -90 MAXVALUE 900 CACHE 17 CYCLE"
                };
                let expected = format!(
                    r#""number" BIGINT NOT NULL GENERATED {policy} AS IDENTITY ({options})"#
                );
                let created = ddl.generate(&SchemaOperation::CreateTable(make_table(
                    "app.records",
                    vec![column.clone()],
                    vec!["number"],
                )));
                assert_eq!(created.len(), 1);
                assert!(
                    created[0].contains(&expected),
                    "identity definition: {}",
                    created[0]
                );
                assert_eq!(
                    ddl.generate(&SchemaOperation::AddColumn {
                        table: "app.records".to_owned(),
                        column,
                    }),
                    vec![format!(
                        r#"ALTER TABLE "app"."records" ADD COLUMN {expected}"#
                    )]
                );
            }
        }
    }

    #[test]
    fn contradictory_generated_and_identity_definitions_refuse_the_complete_plan() {
        let generated = generated_column(true);
        let identity = identity_column(true, false);
        let sequence = identity
            .postgres
            .as_ref()
            .unwrap()
            .identity
            .as_ref()
            .unwrap()
            .clone();
        let mut invalid = Vec::new();

        let mut column = generated.clone();
        column.default = Some("'override'".to_owned());
        invalid.push(("generated column with ordinary default", column));
        let mut column = generated.clone();
        column.auto_increment = true;
        invalid.push(("generated column with auto increment", column));
        let mut column = generated.clone();
        column.postgres.as_mut().unwrap().identity = Some(sequence.clone());
        invalid.push(("generated column with identity", column));
        for expression in ["", "  ", "lower(\0)"] {
            let mut column = generated.clone();
            column
                .postgres
                .as_mut()
                .unwrap()
                .generated
                .as_mut()
                .unwrap()
                .expression = expression.to_owned();
            invalid.push(("invalid generated expression", column));
        }
        let mut column = identity.clone();
        column.default = Some("99".to_owned());
        invalid.push(("identity column with ordinary default", column));
        let mut column = identity.clone();
        column.nullable = true;
        invalid.push(("nullable identity column", column));
        let mut column = identity.clone();
        column.auto_increment = false;
        invalid.push(("identity missing auto increment metadata", column));
        let mut column = identity.clone();
        column.sql_type = "BIGSERIAL".to_owned();
        column.parsed_type = ParsedSqlType::parse(&column.sql_type);
        invalid.push(("serial pseudo type with identity", column));

        for (label, invalid_sequence) in [
            (
                "zero increment",
                PostgresIdentityInfo {
                    increment: 0,
                    ..sequence.clone()
                },
            ),
            (
                "zero cache",
                PostgresIdentityInfo {
                    cache: 0,
                    ..sequence.clone()
                },
            ),
            (
                "negative cache",
                PostgresIdentityInfo {
                    cache: -1,
                    ..sequence.clone()
                },
            ),
            (
                "equal bounds",
                PostgresIdentityInfo {
                    minimum: 12,
                    maximum: 12,
                    ..sequence.clone()
                },
            ),
            (
                "inverted bounds",
                PostgresIdentityInfo {
                    minimum: 13,
                    maximum: 12,
                    ..sequence.clone()
                },
            ),
            (
                "start below minimum",
                PostgresIdentityInfo {
                    start: -91,
                    ..sequence.clone()
                },
            ),
            (
                "start above maximum",
                PostgresIdentityInfo {
                    start: 901,
                    ..sequence.clone()
                },
            ),
        ] {
            let mut column = identity.clone();
            column.postgres.as_mut().unwrap().identity = Some(invalid_sequence);
            invalid.push((label, column));
        }

        for (label, column) in invalid {
            assert_column_plan_refused(
                label,
                SchemaOperation::CreateTable(make_table(
                    "app.records",
                    vec![column.clone()],
                    vec![],
                )),
            );
            assert_column_plan_refused(
                label,
                SchemaOperation::AddColumn {
                    table: "app.records".to_owned(),
                    column,
                },
            );
        }
    }

    #[test]
    fn native_generation_rejects_ordinary_default_changes_and_nullable_identity() {
        for column in [
            generated_column(true),
            generated_column(false),
            identity_column(true, false),
        ] {
            for to_default in [Some("1".to_owned()), None] {
                assert_column_plan_refused(
                    "ordinary SET/DROP DEFAULT on a generated or identity column",
                    SchemaOperation::AlterColumnDefault {
                        table: "app.records".to_owned(),
                        column: column.name.clone(),
                        from_default: None,
                        to_default,
                        table_info: Some(make_table("app.records", vec![column.clone()], vec![])),
                    },
                );
            }
        }
        let identity = identity_column(false, true);
        assert_column_plan_refused(
            "identity cannot drop NOT NULL",
            SchemaOperation::AlterColumnNullable {
                table: "app.records".to_owned(),
                column: identity,
                from_nullable: false,
                to_nullable: true,
                table_info: None,
            },
        );
    }

    #[test]
    fn type_change_and_rollback_keep_the_explicit_native_collation() {
        let ddl = PostgresDdlGenerator;
        let mut column = make_column("display_name", "TEXT", false);
        column.postgres = Some(PostgresColumnInfo {
            collation: Some(r#"app."Case.Sensitive""#.to_owned()),
            ..PostgresColumnInfo::default()
        });
        let operation = SchemaOperation::AlterColumnType {
            table: "app.records".to_owned(),
            column: column.name.clone(),
            from_type: "TEXT".to_owned(),
            to_type: "VARCHAR(120)".to_owned(),
            table_info: Some(make_table("app.records", vec![column], vec![])),
        };
        assert_eq!(
            ddl.generate(&operation),
            vec![
                r#"ALTER TABLE "app"."records" ALTER COLUMN "display_name" TYPE VARCHAR(120) COLLATE "app"."Case.Sensitive""#
            ]
        );
        assert_eq!(
            ddl.generate_rollback(&[operation]),
            vec![
                r#"ALTER TABLE "app"."records" ALTER COLUMN "display_name" TYPE TEXT COLLATE "app"."Case.Sensitive""#
            ]
        );
    }

    #[test]
    fn native_column_edits_require_complete_reversible_source_and_target_definitions() {
        let mut source = make_column("label", "TEXT", true);
        source.postgres = Some(PostgresColumnInfo {
            collation: Some("pg_catalog.C".into()),
            ..Default::default()
        });
        source.comment = Some("original".into());
        let mut target = source.clone();
        target.comment = None;
        let operation = SchemaOperation::AlterPostgresColumn {
            from: Box::new(source.clone()),
            to: Box::new(target),
            table_info: make_table("tenant.items", vec![source], vec![]),
        };
        assert_eq!(
            PostgresDdlGenerator.generate(&operation),
            ["COMMENT ON COLUMN \"tenant\".\"items\".\"label\" IS NULL"]
        );
        for case in [
            "stale_source",
            "default_drift",
            "unknown_collation",
            "unqualified_collation",
            "generated",
            "allocator",
            "rename",
            "comment_nul",
        ] {
            let mut invalid = operation.clone();
            let SchemaOperation::AlterPostgresColumn {
                from,
                to,
                table_info,
            } = &mut invalid
            else {
                unreachable!()
            };
            match case {
                "stale_source" => table_info.columns[0].comment = Some("changed".into()),
                "default_drift" => from.default = Some("'absent'".into()),
                "unknown_collation" => to.postgres.as_mut().unwrap().collation = None,
                "unqualified_collation" => {
                    to.postgres.as_mut().unwrap().collation = Some("POSIX".into())
                }
                "generated" => {
                    to.postgres.as_mut().unwrap().generated = Some(PostgresGeneratedColumn {
                        expression: "'generated'".into(),
                        stored: true,
                    })
                }
                "allocator" => to.auto_increment = true,
                "rename" => to.name = "renamed".into(),
                "comment_nul" => to.comment = Some("a\0b".into()),
                _ => unreachable!(),
            }
            assert_column_plan_refused(case, invalid);
        }
        for dialect in [Dialect::Mysql, Dialect::Sqlite] {
            assert_eq!(
                super::super::generator_for_dialect(dialect)
                    .generate_all(std::slice::from_ref(&operation)),
                [crate::ddl::UNSUPPORTED_POSTGRES_COLUMN]
            );
        }
        for remove in [false, true] {
            let source = identity_column(true, false);
            let mut target = source.clone();
            target.postgres.as_mut().unwrap().identity = None;
            target.auto_increment = false;
            let (source, target) = if remove {
                (source, target)
            } else {
                (target, source)
            };
            assert_column_plan_refused(
                "identity ownership transition",
                SchemaOperation::AlterPostgresColumn {
                    from: Box::new(source.clone()),
                    to: Box::new(target),
                    table_info: make_table("items", vec![source], vec![]),
                },
            );
        }
    }

    #[test]
    fn identity_type_and_sequence_bounds_are_preflighted_for_create_add_and_alter() {
        let identity = identity_column(true, false);
        let mut invalid = Vec::new();
        for sql_type in ["TEXT", "NUMERIC(20,0)", "BIGINT[]"] {
            let mut column = identity.clone();
            column.sql_type = sql_type.to_owned();
            column.parsed_type = ParsedSqlType::parse(sql_type);
            invalid.push(column);
        }
        for (sql_type, minimum, maximum) in [
            ("SMALLINT", i64::from(i16::MIN) - 1, 100),
            ("SMALLINT", -100, i64::from(i16::MAX) + 1),
            ("INTEGER", i64::from(i32::MIN) - 1, 100),
            ("INTEGER", -100, i64::from(i32::MAX) + 1),
        ] {
            let mut column = identity.clone();
            column.sql_type = sql_type.to_owned();
            column.parsed_type = ParsedSqlType::parse(sql_type);
            let sequence = column.postgres.as_mut().unwrap().identity.as_mut().unwrap();
            sequence.minimum = minimum;
            sequence.maximum = maximum;
            invalid.push(column);
        }
        for column in invalid {
            assert_column_plan_refused(
                "identity type or sequence bounds cannot be represented",
                SchemaOperation::CreateTable(make_table(
                    "app.records",
                    vec![column.clone()],
                    vec![],
                )),
            );
            assert_column_plan_refused(
                "identity type or sequence bounds cannot be represented",
                SchemaOperation::AddColumn {
                    table: "app.records".to_owned(),
                    column,
                },
            );
        }

        let mut column = identity;
        column
            .postgres
            .as_mut()
            .unwrap()
            .identity
            .as_mut()
            .unwrap()
            .maximum = i64::from(i32::MAX) + 1;
        for to_type in ["TEXT", "SMALLINT", "INTEGER"] {
            assert_column_plan_refused(
                "identity type changes validate the destination type and retained sequence bounds",
                SchemaOperation::AlterColumnType {
                    table: "app.records".to_owned(),
                    column: column.name.clone(),
                    from_type: "BIGINT".to_owned(),
                    to_type: to_type.to_owned(),
                    table_info: Some(make_table("app.records", vec![column.clone()], vec![])),
                },
            );
        }
    }

    #[test]
    fn test_create_table() {
        let ddl = PostgresDdlGenerator;
        let table = make_table(
            "heroes",
            vec![
                make_column("id", "SERIAL", false),
                make_column("name", "VARCHAR(100)", false),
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
        let ddl = PostgresDdlGenerator;
        let mut table = make_table(
            "heroes",
            vec![
                make_column("id", "SERIAL", false),
                make_column("name", "VARCHAR(100)", false),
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
            index_type: Some("btree".to_string()),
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
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::DropTable("heroes".to_string());
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert_eq!(stmts[0], "DROP TABLE IF EXISTS \"heroes\"");
    }

    #[test]
    fn test_rename_table() {
        let ddl = PostgresDdlGenerator;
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
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::AddColumn {
            table: "heroes".to_string(),
            column: make_column("age", "INTEGER", true),
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ALTER TABLE"));
        assert!(stmts[0].contains("ADD COLUMN"));
    }

    #[test]
    fn test_drop_column() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::DropColumn {
            table: "heroes".to_string(),
            column: "old_field".to_string(),
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ALTER TABLE"));
        assert!(stmts[0].contains("DROP COLUMN"));
    }

    #[test]
    fn test_alter_column_type() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::AlterColumnType {
            table: "heroes".to_string(),
            column: "age".to_string(),
            from_type: "INTEGER".to_string(),
            to_type: "BIGINT".to_string(),
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ALTER COLUMN"));
        assert!(stmts[0].contains("TYPE BIGINT"));
    }

    #[test]
    fn test_alter_column_set_not_null() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::AlterColumnNullable {
            table: "heroes".to_string(),
            column: make_column("name", "TEXT", false),
            from_nullable: true,
            to_nullable: false,
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("SET NOT NULL"));
    }

    #[test]
    fn test_alter_column_drop_not_null() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::AlterColumnNullable {
            table: "heroes".to_string(),
            column: make_column("name", "TEXT", true),
            from_nullable: false,
            to_nullable: true,
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP NOT NULL"));
    }

    #[test]
    fn test_alter_column_set_default() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::AlterColumnDefault {
            table: "heroes".to_string(),
            column: "status".to_string(),
            from_default: None,
            to_default: Some("'active'".to_string()),
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("SET DEFAULT"));
        assert!(stmts[0].contains("'active'"));
    }

    #[test]
    fn test_alter_column_drop_default() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::AlterColumnDefault {
            table: "heroes".to_string(),
            column: "status".to_string(),
            from_default: Some("'active'".to_string()),
            to_default: None,
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP DEFAULT"));
    }

    #[test]
    fn test_rename_column() {
        let ddl = PostgresDdlGenerator;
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
    fn test_add_primary_key() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::AddPrimaryKey {
            table: "heroes".to_string(),
            columns: vec!["id".to_string()],
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ADD PRIMARY KEY"));
    }

    #[test]
    fn test_drop_primary_key() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::DropPrimaryKey {
            table: "heroes".to_string(),
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP CONSTRAINT"));
        assert!(stmts[0].contains("\"heroes_pkey\""));
    }

    #[test]
    fn test_add_foreign_key() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::AddForeignKey {
            table: "heroes".to_string(),
            fk: ForeignKeyInfo {
                postgres: None,
                deferrability: Default::default(),
                name: Some("fk_heroes_team".to_string()),
                column: "team_id".to_string(),
                foreign_table: "teams".to_string(),
                foreign_column: "id".to_string(),
                on_delete: Some("CASCADE".to_string()),
                on_update: None,
            },
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ADD CONSTRAINT"));
        assert!(stmts[0].contains("FOREIGN KEY"));
        assert!(stmts[0].contains("ON DELETE CASCADE"));
    }

    #[test]
    fn test_drop_foreign_key() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::DropForeignKey {
            table: "heroes".to_string(),
            name: "fk_heroes_team".to_string(),
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP CONSTRAINT"));
        assert!(stmts[0].contains("\"fk_heroes_team\""));
    }

    #[test]
    fn test_add_unique() {
        let ddl = PostgresDdlGenerator;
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
        assert!(stmts[0].contains("ADD CONSTRAINT"));
        assert!(stmts[0].contains("UNIQUE"));
    }

    #[test]
    fn test_drop_unique() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::DropUnique {
            table: "heroes".to_string(),
            name: "uk_heroes_name".to_string(),
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP CONSTRAINT"));
    }

    #[test]
    fn test_create_index() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::CreateIndex {
            table: "heroes".to_string(),
            index: IndexInfo {
                native_terms: None,
                sqlite_key_collations: Vec::new(),
                name: "idx_heroes_name".to_string(),
                sqlite_terms: None,
                columns: vec!["name".to_string()],
                unique: false,
                index_type: Some("btree".to_string()),
                primary: false,
            },
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("CREATE INDEX"));
        assert!(stmts[0].contains("USING btree"));
    }

    #[test]
    fn test_create_gin_index() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::CreateIndex {
            table: "heroes".to_string(),
            index: IndexInfo {
                native_terms: None,
                sqlite_key_collations: Vec::new(),
                name: "idx_heroes_tags".to_string(),
                sqlite_terms: None,
                columns: vec!["tags".to_string()],
                unique: false,
                index_type: Some("gin".to_string()),
                primary: false,
            },
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("USING gin"));
    }

    #[test]
    fn test_drop_index() {
        let ddl = PostgresDdlGenerator;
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
    fn test_dialect() {
        let ddl = PostgresDdlGenerator;
        assert_eq!(ddl.dialect(), "postgres");
    }

    #[test]
    fn test_composite_primary_key() {
        let ddl = PostgresDdlGenerator;
        let op = SchemaOperation::AddPrimaryKey {
            table: "hero_team".to_string(),
            columns: vec!["hero_id".to_string(), "team_id".to_string()],
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ADD PRIMARY KEY"));
        assert!(stmts[0].contains("\"hero_id\""));
        assert!(stmts[0].contains("\"team_id\""));
    }
}
