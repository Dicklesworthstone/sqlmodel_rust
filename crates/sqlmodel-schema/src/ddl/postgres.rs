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

impl DdlGenerator for PostgresDdlGenerator {
    fn dialect(&self) -> &'static str {
        "postgres"
    }

    fn generate(&self, op: &SchemaOperation) -> Vec<String> {
        tracing::debug!(dialect = "postgres", op = ?op, "Generating DDL");

        let statements = match op {
            SchemaOperation::AlterCheckConstraints {
                table_info,
                remove,
                add,
            } => super::alter_check_constraints(table_info, remove, add, Dialect::Postgres),
            SchemaOperation::UnsupportedSqliteGeneratedKey { .. } => {
                vec![super::UNSUPPORTED_SQLITE_GENERATED_KEY.to_owned()]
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
            SchemaOperation::UnsupportedCompositeForeignKey { .. } => {
                vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()]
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
                ..
            } => {
                // PostgreSQL uses ALTER COLUMN ... TYPE
                // USING clause may be needed for type conversion
                vec![format!(
                    "ALTER TABLE {} ALTER COLUMN {} TYPE {}",
                    quote_table_reference(table, Dialect::Postgres),
                    quote_identifier(column, Dialect::Postgres),
                    to_type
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
                let cols: Vec<String> = constraint
                    .columns
                    .iter()
                    .map(|c| quote_identifier(c, Dialect::Postgres))
                    .collect();
                let name = constraint
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("uk_{}_{}", table, constraint.columns.join("_")));
                vec![format!(
                    "ALTER TABLE {} ADD CONSTRAINT {} UNIQUE ({})",
                    quote_table_reference(table, Dialect::Postgres),
                    quote_identifier(&name, Dialect::Postgres),
                    cols.join(", ")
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
