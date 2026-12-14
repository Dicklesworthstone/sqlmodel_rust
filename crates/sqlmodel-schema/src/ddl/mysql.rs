//! MySQL DDL generator.
//!
//! MySQL has comprehensive ALTER TABLE support for most schema operations.

use super::{
    DdlGenerator, format_column_def, format_fk_constraint, generate_add_column,
    generate_create_index, generate_create_table, generate_drop_index, generate_drop_table,
    generate_rename_column, generate_rename_table, quote_identifier, quote_table_reference,
};
use crate::diff::SchemaOperation;
use crate::introspect::Dialect;

/// DDL generator for MySQL.
pub struct MysqlDdlGenerator;

impl DdlGenerator for MysqlDdlGenerator {
    fn dialect(&self) -> &'static str {
        "mysql"
    }

    fn generate(&self, op: &SchemaOperation) -> Vec<String> {
        tracing::debug!(dialect = "mysql", op = ?op, "Generating DDL");
        if !super::postgres_fk_operation_is_supported(op, Dialect::Mysql) {
            return vec![super::UNSUPPORTED_COMPOSITE_FK.to_owned()];
        }
        if !super::foreign_key_operation_is_supported(op, Dialect::Mysql) {
            return vec![super::UNSUPPORTED_FK_DEFERRABILITY.to_owned()];
        }
        if !super::unique_operation_is_supported(op, Dialect::Mysql) {
            return vec![super::UNSUPPORTED_UNIQUE_DEFINITION.to_owned()];
        }

        let statements =
            match op {
                SchemaOperation::AlterCheckConstraints {
                    table_info,
                    remove,
                    add,
                } => super::alter_check_constraints(table_info, remove, add, Dialect::Mysql),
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
                SchemaOperation::UnsupportedMysqlColumn { .. } => {
                    vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()]
                }
                SchemaOperation::AlterMysqlColumn { to, table_info, .. } => {
                    if !super::mysql_column_operation_is_supported(op) {
                        return vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()];
                    }
                    vec![format!(
                        "ALTER TABLE {} MODIFY COLUMN {}",
                        quote_table_reference(&table_info.name, Dialect::Mysql),
                        format_column_def(to, Dialect::Mysql)
                    )]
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
                    Dialect::Mysql,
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
                    if !table.columns.iter().all(super::mysql_column_is_supported) {
                        return vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()];
                    }
                    let mut stmts = vec![generate_create_table(table, Dialect::Mysql)];
                    for idx in &table.indexes {
                        if idx.primary {
                            continue;
                        }
                        stmts.push(generate_create_index(&table.name, idx, Dialect::Mysql));
                    }
                    stmts
                }
                SchemaOperation::DropTable(name) => {
                    vec![generate_drop_table(name, Dialect::Mysql)]
                }
                SchemaOperation::RenameTable { from, to } => {
                    vec![generate_rename_table(from, to, Dialect::Mysql)]
                }

                // Columns
                SchemaOperation::AddColumn { table, column } => {
                    if !super::mysql_column_is_supported(column) {
                        return vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()];
                    }
                    vec![generate_add_column(table, column, Dialect::Mysql)]
                }
                SchemaOperation::DropColumn { table, column, .. } => {
                    vec![format!(
                        "ALTER TABLE {} DROP COLUMN {}",
                        quote_table_reference(table, Dialect::Mysql),
                        quote_identifier(column, Dialect::Mysql)
                    )]
                }
                SchemaOperation::AlterColumnType {
                    table,
                    column,
                    from_type,
                    to_type,
                    table_info,
                } => {
                    // MODIFY replaces the entire definition. Omitting attributes
                    // silently removes defaults, NOT NULL and AUTO_INCREMENT.
                    let Some(before) = table_info
                        .as_ref()
                        .filter(|info| info.name == *table)
                        .and_then(|info| info.column(column))
                    else {
                        return vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()];
                    };
                    if before.sql_type != *from_type || !super::mysql_column_is_supported(before) {
                        return vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()];
                    }
                    let mut after = before.clone();
                    after.sql_type.clone_from(to_type);
                    if !super::mysql_column_is_supported(&after) {
                        return vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()];
                    }
                    vec![format!(
                        "ALTER TABLE {} MODIFY COLUMN {}",
                        quote_table_reference(table, Dialect::Mysql),
                        format_column_def(&after, Dialect::Mysql)
                    )]
                }
                SchemaOperation::AlterColumnNullable {
                    table,
                    column,
                    from_nullable,
                    to_nullable,
                    table_info,
                } => {
                    // MySQL uses MODIFY COLUMN and requires a full column definition.
                    // We carry `ColumnInfo` on this operation so we can generate a correct statement.
                    let mut col = if let Some(info) = table_info {
                        let Some(before) = info.column(&column.name).filter(|before| {
                            info.name == *table && before.nullable == *from_nullable
                        }) else {
                            return vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()];
                        };
                        before.clone()
                    } else {
                        column.clone()
                    };
                    col.nullable = *to_nullable;
                    if !super::mysql_column_is_supported(&col) {
                        return vec![super::UNSUPPORTED_MYSQL_COLUMN.to_owned()];
                    }
                    vec![format!(
                        "ALTER TABLE {} MODIFY COLUMN {}",
                        quote_table_reference(table, Dialect::Mysql),
                        format_column_def(&col, Dialect::Mysql)
                    )]
                }
                SchemaOperation::AlterColumnDefault {
                    table,
                    column,
                    to_default,
                    ..
                } => {
                    // MySQL supports ALTER COLUMN ... SET DEFAULT / DROP DEFAULT
                    if let Some(default) = to_default {
                        vec![format!(
                            "ALTER TABLE {} ALTER COLUMN {} SET DEFAULT {}",
                            quote_table_reference(table, Dialect::Mysql),
                            quote_identifier(column, Dialect::Mysql),
                            default
                        )]
                    } else {
                        vec![format!(
                            "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT",
                            quote_table_reference(table, Dialect::Mysql),
                            quote_identifier(column, Dialect::Mysql)
                        )]
                    }
                }
                SchemaOperation::RenameColumn { table, from, to } => {
                    vec![generate_rename_column(table, from, to, Dialect::Mysql)]
                }

                // Primary Keys
                // MariaDB can accept an index reorder while orphaning rows in a
                // referencing table. A qualified name can also target a temporary
                // table invisible to information_schema.
                SchemaOperation::ReorderPrimaryKey { .. } => {
                    vec![super::UNSUPPORTED_PK_REORDER.to_owned()]
                }
                SchemaOperation::AddPrimaryKey { table, columns, .. } => {
                    let cols: Vec<String> = columns
                        .iter()
                        .map(|c| quote_identifier(c, Dialect::Mysql))
                        .collect();
                    vec![format!(
                        "ALTER TABLE {} ADD PRIMARY KEY ({})",
                        quote_table_reference(table, Dialect::Mysql),
                        cols.join(", ")
                    )]
                }
                SchemaOperation::DropPrimaryKey { table, .. } => {
                    vec![format!(
                        "ALTER TABLE {} DROP PRIMARY KEY",
                        quote_table_reference(table, Dialect::Mysql)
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
                        quote_table_reference(table, Dialect::Mysql),
                        quote_identifier(&constraint_name, Dialect::Mysql),
                        format_fk_constraint(table, fk, Dialect::Mysql)
                    )]
                }
                SchemaOperation::DropForeignKey { table, name, .. } => {
                    vec![format!(
                        "ALTER TABLE {} DROP FOREIGN KEY {}",
                        quote_table_reference(table, Dialect::Mysql),
                        quote_identifier(name, Dialect::Mysql)
                    )]
                }

                // Unique Constraints
                SchemaOperation::AddUnique {
                    table, constraint, ..
                } => {
                    let cols: Vec<String> = constraint
                        .columns
                        .iter()
                        .map(|c| quote_identifier(c, Dialect::Mysql))
                        .collect();
                    let name = constraint.name.clone().unwrap_or_else(|| {
                        format!("uk_{}_{}", table, constraint.columns.join("_"))
                    });
                    vec![format!(
                        "ALTER TABLE {} ADD CONSTRAINT {} UNIQUE ({})",
                        quote_table_reference(table, Dialect::Mysql),
                        quote_identifier(&name, Dialect::Mysql),
                        cols.join(", ")
                    )]
                }
                SchemaOperation::DropUnique { table, name, .. } => {
                    // MySQL drops unique constraints via DROP INDEX
                    vec![format!(
                        "ALTER TABLE {} DROP INDEX {}",
                        quote_table_reference(table, Dialect::Mysql),
                        quote_identifier(name, Dialect::Mysql)
                    )]
                }

                // Indexes
                SchemaOperation::CreateIndex { table, index } => {
                    vec![generate_create_index(table, index, Dialect::Mysql)]
                }
                SchemaOperation::DropIndex { table, name, .. } => {
                    vec![generate_drop_index(table, name, Dialect::Mysql)]
                }
            };

        for stmt in &statements {
            tracing::trace!(sql = %stmt, "Generated MySQL DDL statement");
        }

        super::preflight_index_statements(statements)
    }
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
    fn test_create_table() {
        let ddl = MysqlDdlGenerator;
        let table = make_table(
            "heroes",
            vec![
                make_column("id", "INT", false),
                make_column("name", "VARCHAR(100)", false),
            ],
            vec!["id"],
        );
        let op = SchemaOperation::CreateTable(table);
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("CREATE TABLE IF NOT EXISTS"));
        assert!(stmts[0].contains("`heroes`"));
    }

    #[test]
    fn test_create_table_emits_indexes() {
        let ddl = MysqlDdlGenerator;
        let mut table = make_table(
            "heroes",
            vec![
                make_column("id", "INT", false),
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
            index_type: None,
            primary: false,
        });

        let op = SchemaOperation::CreateTable(table);
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].contains("CREATE TABLE IF NOT EXISTS"));
        assert!(stmts[1].contains("CREATE INDEX"));
        assert!(stmts[1].contains("`idx_heroes_name`"));
    }

    #[test]
    fn test_drop_table() {
        let ddl = MysqlDdlGenerator;
        let op = SchemaOperation::DropTable("heroes".to_string());
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert_eq!(stmts[0], "DROP TABLE IF EXISTS `heroes`");
    }

    #[test]
    fn test_rename_table() {
        let ddl = MysqlDdlGenerator;
        let op = SchemaOperation::RenameTable {
            from: "old_heroes".to_string(),
            to: "heroes".to_string(),
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("RENAME TABLE"));
    }

    #[test]
    fn test_add_column() {
        let ddl = MysqlDdlGenerator;
        let op = SchemaOperation::AddColumn {
            table: "heroes".to_string(),
            column: make_column("age", "INT", true),
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("ALTER TABLE"));
        assert!(stmts[0].contains("ADD COLUMN"));
    }

    #[test]
    fn test_drop_column() {
        let ddl = MysqlDdlGenerator;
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
        let ddl = MysqlDdlGenerator;
        let mut column = make_column("age", "INT", false);
        column.default = Some("7".into());
        column.comment = Some("owner's age".into());
        let op = SchemaOperation::AlterColumnType {
            table: "heroes".to_string(),
            column: "age".to_string(),
            from_type: "INT".to_string(),
            to_type: "BIGINT".to_string(),
            table_info: Some(make_table("heroes", vec![column], vec![])),
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert_eq!(
            stmts[0],
            "ALTER TABLE `heroes` MODIFY COLUMN `age` BIGINT NOT NULL DEFAULT 7 COMMENT 'owner''s age'"
        );
    }

    #[test]
    fn incomplete_mysql_type_changes_refuse_the_complete_script() {
        let ddl = MysqlDdlGenerator;
        let mut op = SchemaOperation::AlterColumnType {
            table: "heroes".into(),
            column: "age".into(),
            from_type: "INT".into(),
            to_type: "BIGINT".into(),
            table_info: None,
        };
        assert_eq!(ddl.generate(&op), [super::super::UNSUPPORTED_MYSQL_COLUMN]);
        if let SchemaOperation::AlterColumnType { table_info, .. } = &mut op {
            *table_info = Some(make_table(
                "heroes",
                vec![make_column("age", "SMALLINT", false)],
                vec![],
            ));
        }
        assert_eq!(ddl.generate(&op), [super::super::UNSUPPORTED_MYSQL_COLUMN]);
        assert_eq!(
            ddl.generate_all(&[SchemaOperation::DropTable("keep_me".into()), op.clone()]),
            [super::super::UNSUPPORTED_MYSQL_COLUMN],
        );
        let SchemaOperation::AlterColumnType { table_info, .. } = &mut op else {
            unreachable!()
        };
        *table_info = None;
        assert_eq!(
            ddl.generate_rollback(&[op]),
            [super::super::UNSUPPORTED_MYSQL_COLUMN]
        );
    }

    #[test]
    fn spatial_columns_without_srid_metadata_refuse_before_any_ddl() {
        let ddl = MysqlDdlGenerator;
        for (from_type, to_type) in [
            ("POINT", "BLOB"),
            ("BLOB", "POINT"),
            ("GEOMETRY", "GEOMETRYCOLLECTION"),
        ] {
            let op = SchemaOperation::AlterColumnType {
                table: "places".into(),
                column: "location".into(),
                from_type: from_type.into(),
                to_type: to_type.into(),
                table_info: Some(make_table(
                    "places",
                    vec![make_column("location", from_type, true)],
                    vec![],
                )),
            };
            assert_eq!(
                ddl.generate_all(&[SchemaOperation::DropTable("keep_me".into()), op]),
                [super::super::UNSUPPORTED_MYSQL_COLUMN],
                "{from_type} -> {to_type} must not lose an unrepresented SRID"
            );
        }
    }

    #[test]
    fn combined_check_changes_refuse_unrepresented_source_srid() {
        let ddl = MysqlDdlGenerator;
        let mut source = make_table(
            "places",
            vec![make_column("location", "POINT", true)],
            vec![],
        );
        source
            .check_constraints
            .push(crate::introspect::CheckConstraintInfo {
                name: Some("location_present".into()),
                expression: "location IS NOT NULL".into(),
            });
        let changes = [
            SchemaOperation::AlterCheckConstraints {
                table_info: source.clone(),
                remove: source.check_constraints.clone(),
                add: vec![],
            },
            SchemaOperation::AlterColumnType {
                table: "places".into(),
                column: "location".into(),
                from_type: "POINT".into(),
                to_type: "BLOB".into(),
                table_info: Some(source),
            },
        ];
        assert_eq!(
            ddl.generate_all(&changes),
            [super::super::UNSUPPORTED_MYSQL_COLUMN],
            "combining CHECK edits must still validate the original spatial definition"
        );
    }

    #[test]
    fn mysql_type_changes_keep_native_collation_generated_ids_and_comments() {
        use crate::introspect::MysqlColumnInfo;
        let ddl = MysqlDdlGenerator;
        let mut code = make_column("code", "VARCHAR(24)", false);
        code.default = Some("'draft'".into());
        code.comment = Some("owner's code".into());
        code.mysql = Some(MysqlColumnInfo {
            character_set: Some("utf8mb4".into()),
            collation: Some("utf8mb4_bin".into()),
            invisible: true,
            ..MysqlColumnInfo::default()
        });
        let op = SchemaOperation::AlterColumnType {
            table: "heroes".into(),
            column: "code".into(),
            from_type: "VARCHAR(24)".into(),
            to_type: "VARCHAR(48)".into(),
            table_info: Some(make_table("heroes", vec![code], vec![])),
        };
        let sql = ddl.generate(&op).join(" ");
        assert!(sql.contains("VARCHAR(48) CHARACTER SET `utf8mb4` COLLATE `utf8mb4_bin` NOT NULL DEFAULT 'draft' INVISIBLE COMMENT 'owner''s code'"));

        let mut id = make_column("id", "INT UNSIGNED", false);
        id.auto_increment = true;
        id.primary_key = true;
        let op = SchemaOperation::AlterColumnType {
            table: "heroes".into(),
            column: "id".into(),
            from_type: "INT UNSIGNED".into(),
            to_type: "BIGINT UNSIGNED".into(),
            table_info: Some(make_table("heroes", vec![id], vec!["id"])),
        };
        assert_eq!(
            ddl.generate(&op),
            ["ALTER TABLE `heroes` MODIFY COLUMN `id` BIGINT UNSIGNED NOT NULL AUTO_INCREMENT"]
        );
        assert_eq!(
            ddl.generate_rollback(&[op]),
            ["ALTER TABLE `heroes` MODIFY COLUMN `id` INT UNSIGNED NOT NULL AUTO_INCREMENT"]
        );
    }

    #[test]
    fn mysql_nullability_retains_current_type_default_and_update_expression() {
        use crate::introspect::MysqlColumnInfo;
        let mut source = make_column("stamp", "TIMESTAMP(6)", false);
        source.default = Some("CURRENT_TIMESTAMP(6)".into());
        source.mysql = Some(MysqlColumnInfo {
            on_update: Some("CURRENT_TIMESTAMP(6)".into()),
            ..MysqlColumnInfo::default()
        });
        let op = SchemaOperation::AlterColumnNullable {
            table: "heroes".into(),
            // A model snapshot intentionally omits the database's default and
            // ON UPDATE attributes. The live pre-operation snapshot owns them.
            column: make_column("stamp", "TIMESTAMP", true),
            from_nullable: false,
            to_nullable: true,
            table_info: Some(make_table("heroes", vec![source], vec![])),
        };
        let ddl = MysqlDdlGenerator;
        assert_eq!(
            ddl.generate(&op),
            [
                "ALTER TABLE `heroes` MODIFY COLUMN `stamp` TIMESTAMP(6) NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"
            ]
        );
        assert_eq!(
            ddl.generate_rollback(&[op]),
            [
                "ALTER TABLE `heroes` MODIFY COLUMN `stamp` TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"
            ]
        );
    }

    #[test]
    fn complete_native_changes_validate_both_definitions_before_any_sql() {
        let mut source = make_column("label", "VARCHAR(20)", true);
        source.mysql = Some(crate::MysqlColumnInfo {
            character_set: Some("utf8mb4".into()),
            collation: Some("utf8mb4_bin".into()),
            ..Default::default()
        });
        source.default = Some("'draft'".into());
        let mut target = source.clone();
        target.comment = Some("owner's label".into());
        let operation = SchemaOperation::AlterMysqlColumn {
            from: Box::new(source.clone()),
            to: Box::new(target),
            table_info: make_table("tenant.items", vec![source], vec![]),
        };
        let ddl = MysqlDdlGenerator;
        assert_eq!(
            ddl.generate(&operation),
            [
                "ALTER TABLE `tenant`.`items` MODIFY COLUMN `label` VARCHAR(20) CHARACTER SET `utf8mb4` COLLATE `utf8mb4_bin` NULL DEFAULT 'draft' COMMENT 'owner''s label'"
            ]
        );
        for case in [
            "stale_source",
            "charset_reset",
            "comment_escape",
            "default_escape",
            "generation",
            "allocator",
            "rename",
            "only_invisible",
        ] {
            let mut invalid = operation.clone();
            let SchemaOperation::AlterMysqlColumn {
                from,
                to,
                table_info,
            } = &mut invalid
            else {
                unreachable!()
            };
            match case {
                "stale_source" => table_info.columns[0].default = Some("'changed'".into()),
                "charset_reset" => to.mysql = Some(Default::default()),
                "comment_escape" => to.comment = Some(r"owner\label".into()),
                "default_escape" => to.default = Some(r"'a\b'".into()),
                "generation" => {
                    to.mysql.as_mut().unwrap().generated =
                        Some("GENERATED ALWAYS AS ('fixed') STORED".into())
                }
                "allocator" => to.auto_increment = !from.auto_increment,
                "rename" => to.name = "renamed".into(),
                "only_invisible" => to.mysql.as_mut().unwrap().invisible = true,
                _ => unreachable!(),
            }
            let ops = vec![
                SchemaOperation::AddColumn {
                    table: "tenant.items".into(),
                    column: make_column("independent", "INT", true),
                },
                invalid,
            ];
            assert_eq!(
                ddl.generate_all(&ops),
                [super::super::UNSUPPORTED_MYSQL_COLUMN],
                "{case}"
            );
        }
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            assert_eq!(
                super::super::generator_for_dialect(dialect)
                    .generate_all(std::slice::from_ref(&operation)),
                [super::super::UNSUPPORTED_MYSQL_COLUMN]
            );
        }

        let mut timestamp = make_column("stamp", "TIMESTAMP(6)", false);
        timestamp.mysql = Some(Default::default());
        let mut changed = timestamp.clone();
        changed.comment = Some("requires explicit timestamp defaults".into());
        let ambiguous_timestamp = SchemaOperation::AlterMysqlColumn {
            from: Box::new(timestamp.clone()),
            to: Box::new(changed),
            table_info: make_table("items", vec![timestamp], vec![]),
        };
        assert_eq!(
            ddl.generate(&ambiguous_timestamp),
            [super::super::UNSUPPORTED_MYSQL_COLUMN]
        );
    }

    #[test]
    fn test_alter_column_default_set() {
        let ddl = MysqlDdlGenerator;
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
    fn test_alter_column_default_drop() {
        let ddl = MysqlDdlGenerator;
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
        let ddl = MysqlDdlGenerator;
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
        let ddl = MysqlDdlGenerator;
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
        let ddl = MysqlDdlGenerator;
        let op = SchemaOperation::DropPrimaryKey {
            table: "heroes".to_string(),
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP PRIMARY KEY"));
    }

    #[test]
    fn test_add_foreign_key() {
        let ddl = MysqlDdlGenerator;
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
        let ddl = MysqlDdlGenerator;
        let op = SchemaOperation::DropForeignKey {
            table: "heroes".to_string(),
            name: "fk_heroes_team".to_string(),
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP FOREIGN KEY"));
    }

    #[test]
    fn test_add_unique() {
        let ddl = MysqlDdlGenerator;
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
        let ddl = MysqlDdlGenerator;
        let op = SchemaOperation::DropUnique {
            table: "heroes".to_string(),
            name: "uk_heroes_name".to_string(),
            table_info: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP INDEX"));
    }

    #[test]
    fn test_create_index() {
        let ddl = MysqlDdlGenerator;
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
    }

    #[test]
    fn test_drop_index() {
        let ddl = MysqlDdlGenerator;
        let op = SchemaOperation::DropIndex {
            table: "heroes".to_string(),
            name: "idx_heroes_name".to_string(),
            index: None,
        };
        let stmts = ddl.generate(&op);

        assert_eq!(stmts.len(), 1);
        assert!(stmts[0].contains("DROP INDEX"));
        assert!(stmts[0].contains("ON `heroes`"));
    }

    #[test]
    fn test_dialect() {
        let ddl = MysqlDdlGenerator;
        assert_eq!(ddl.dialect(), "mysql");
    }
}
