//! `MigrationRunner` against every driver.
//!
//! Writing this test found two defects that made the runner unusable on MySQL
//! (a `TEXT PRIMARY KEY` tracking column and hard-coded `$n` placeholders);
//! both are fixed in `sqlmodel-schema`. Running it against a live PostgreSQL
//! found a third, in the driver: after a failed statement the connection was
//! left desynchronized (the `ReadyForQuery` behind an `ErrorResponse` was never
//! read), so the next query returned nothing and the runner re-applied every
//! migration. The tracking rows are asserted with raw SQL so the runner cannot
//! vouch for itself.

use asupersync::Cx;
use sqlmodel::prelude::*;
use sqlmodel_e2e::{
    ConnectionPair, DriverUnderTest, Scenario, expect_outcome, open_connection_pair,
    run_on_drivers, run_on_every_driver, unique_table,
};
use sqlmodel_schema::diff::SchemaOperation;
use sqlmodel_schema::{
    ForeignKeyInfo, Introspector, MigrationStatus, TableInfo, generator_for_dialect,
};

struct Migrations;

impl Scenario for Migrations {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let q = |name: &str| driver.dialect().quote_identifier(name);
        check_native_migration_lexing(cx, conn, driver).await;
        if driver.dialect() == Dialect::Mysql {
            check_mysql_clock_default_rename(cx, conn).await;
        }
        if driver.dialect() == Dialect::Sqlite {
            check_sqlite_composite_rebuild(cx, conn).await;
        } else {
            check_native_cyclic_foreign_keys(cx, conn, driver).await;
            check_native_linked_type_changes(cx, conn, driver).await;
            check_composite_catalog(cx, conn, driver.dialect()).await;
        }
        let widgets = unique_table("e2e_mig_widgets");
        let gadgets = unique_table("e2e_mig_gadgets");
        let tracking = unique_table("e2e_mig_history");

        let runner =
            MigrationRunner::new(runner_migrations(&widgets, &gadgets, &q)).table_name(&tracking);

        // init + everything pending
        expect_outcome(runner.init(cx, conn).await, &format!("{d}: init"));
        let status = expect_outcome(runner.status(cx, conn).await, &format!("{d}: status"));
        assert!(
            status.iter().all(|(_, s)| *s == MigrationStatus::Pending),
            "{d}: {status:?}"
        );

        // migrate applies in order and records each id (checked with raw SQL)
        let applied = expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: migrate"));
        assert_eq!(
            applied,
            vec!["0001_widgets", "0002_seed", "0003_gadgets"],
            "{d}"
        );
        let ids = recorded_ids(cx, conn, &tracking).await;
        assert_eq!(
            ids,
            vec!["0001_widgets", "0002_seed", "0003_gadgets"],
            "{d}: tracking rows"
        );
        let seeded = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT name FROM {} WHERE id = 1", q(&widgets)),
                &[],
            )
            .await,
            &format!("{d}: read seed"),
        );
        assert_eq!(seeded[0].get_as::<String>(0).unwrap(), "gear", "{d}");

        // idempotent
        let again = expect_outcome(
            runner.migrate(cx, conn).await,
            &format!("{d}: migrate again"),
        );
        assert!(again.is_empty(), "{d}: second run applied {again:?}");
        assert_eq!(recorded_ids(cx, conn, &tracking).await.len(), 3, "{d}");

        // rollback removes the last migration and its record; earlier ones stay
        let rolled = expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback"));
        assert_eq!(rolled.as_deref(), Some("0003_gadgets"), "{d}");
        assert_eq!(
            recorded_ids(cx, conn, &tracking).await,
            vec!["0001_widgets", "0002_seed"],
            "{d}"
        );
        assert!(
            matches!(
                conn.query(cx, &format!("SELECT 1 FROM {}", q(&gadgets)), &[])
                    .await,
                Outcome::Err(_)
            ),
            "{d}: gadgets table must be gone after rollback"
        );

        // re-apply only the rolled back one
        let reapplied = expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: re-apply"));
        assert_eq!(reapplied, vec!["0003_gadgets"], "{d}");

        // the recorded checksum is the migration's own fingerprint
        let recorded = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT checksum FROM {tracking} WHERE id = '0002_seed'"),
                &[],
            )
            .await,
            &format!("{d}: read checksum"),
        );
        let seed = &runner_migrations(&widgets, &gadgets, &q)[1];
        assert_eq!(
            recorded[0].get_as::<String>(0).unwrap(),
            seed.checksum(),
            "{d}: checksum recorded on apply"
        );

        // drift: editing an applied migration's SQL is reported and blocks the runner
        let drifted_runner = MigrationRunner::new({
            let mut all = runner_migrations(&widgets, &gadgets, &q);
            all[1].up.push_str(" -- edited after it was applied");
            all
        })
        .table_name(&tracking);
        let status = expect_outcome(
            drifted_runner.status(cx, conn).await,
            &format!("{d}: status with drift"),
        );
        assert!(
            matches!(&status[1], (id, MigrationStatus::Drifted { .. }) if id == "0002_seed"),
            "{d}: {status:?}"
        );
        assert!(
            matches!(&status[0], (_, MigrationStatus::Applied { .. })),
            "{d}: unedited migrations stay Applied: {status:?}"
        );
        match drifted_runner.migrate(cx, conn).await {
            Outcome::Err(e) => assert!(
                e.to_string().contains("0002_seed"),
                "{d}: drift error must name the migration: {e}"
            ),
            other => panic!("{d}: migrate must refuse on drift, got {other:?}"),
        }
        assert_eq!(
            recorded_ids(cx, conn, &tracking).await.len(),
            3,
            "{d}: drift changed nothing"
        );

        // Partial failure: two statements succeed, the third fails. The error
        // names the migration and the statement; no tracking row is written.
        // With transactional DDL (PostgreSQL, SQLite) the database is
        // unchanged; on MySQL the DDL has already committed (documented).
        let half = unique_table("e2e_mig_half");
        let broken = Migration::new(
            "0004_partial",
            "two good statements, then a missing table",
            format!(
                "CREATE TABLE IF NOT EXISTS {half_q} (id INTEGER PRIMARY KEY);\n\
                 INSERT INTO {half_q} (id) VALUES (1);\n\
                 INSERT INTO {} (id) VALUES (1)",
                q(&unique_table("e2e_mig_missing")),
                half_q = q(&half),
            ),
            format!("DROP TABLE IF EXISTS {}", q(&half)),
        );
        let runner_broken = MigrationRunner::new({
            let mut all = runner_migrations(&widgets, &gadgets, &q);
            all.push(broken);
            all
        })
        .table_name(&tracking);
        match runner_broken.migrate(cx, conn).await {
            Outcome::Err(e) => {
                let text = e.to_string();
                assert!(
                    text.contains("0004_partial") && text.contains("statement 3"),
                    "{d}: error must name the migration and the statement: {text}"
                );
            }
            other => panic!("{d}: failing up-migration must surface, got {other:?}"),
        }
        assert_eq!(
            recorded_ids(cx, conn, &tracking).await.len(),
            3,
            "{d}: partial migration not recorded"
        );
        let half_exists = matches!(
            conn.query(cx, &format!("SELECT COUNT(*) FROM {}", q(&half)), &[])
                .await,
            Outcome::Ok(_)
        );
        if driver.dialect().supports_transactional_ddl() {
            assert!(
                !half_exists,
                "{d}: transactional DDL must roll the whole migration back"
            );
        } else {
            assert!(
                half_exists,
                "{d}: MySQL DDL commits implicitly; the documented outcome is a leftover table"
            );
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {}", q(&half)), &[])
                    .await,
                &format!("{d}: drop leftover"),
            );
        }

        // A generated migration that drops data cannot undo only its rename
        // and then erase the history of both operations.
        let obsolete = unique_table("e2e_mig_obsolete");
        let renamed = unique_table("e2e_mig_renamed");
        expect_outcome(
            conn.execute(
                cx,
                &format!("CREATE TABLE {} (id INTEGER)", q(&obsolete)),
                &[],
            )
            .await,
            "create obsolete table",
        );
        let mut irreversible = Migration::from_operations(
            &[
                SchemaOperation::DropTable(obsolete),
                SchemaOperation::RenameTable {
                    from: gadgets.clone(),
                    to: renamed.clone(),
                },
            ],
            &*generator_for_dialect(driver.dialect()),
            "remove obsolete table and rename gadgets",
        );
        irreversible.id = "0004_irreversible".into();
        let mut migrations = runner_migrations(&widgets, &gadgets, &q);
        migrations.push(irreversible);
        let runner = MigrationRunner::new(migrations).table_name(&tracking);
        expect_outcome(
            runner.migrate(cx, conn).await,
            "apply irreversible migration",
        );
        match runner.rollback(cx, conn).await {
            Outcome::Err(error) => {
                assert!(error.to_string().contains("has no inverse"), "{d}: {error}")
            }
            other => panic!("{d}: expected irreversible migration error, got {other:?}"),
        }
        assert_eq!(
            recorded_ids(cx, conn, &tracking)
                .await
                .last()
                .map(String::as_str),
            Some("0004_irreversible")
        );
        expect_outcome(
            conn.query(cx, &format!("SELECT id FROM {}", q(&renamed)), &[])
                .await,
            "the reversible portion of a refused rollback must not run",
        );

        // cleanup
        for t in [&renamed, &widgets, &tracking] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {}", q(t)), &[]).await,
                &format!("{d}: drop {t}"),
            );
        }
    }
}

/// Executable comment bodies must run before their history records are written.
/// Native servers also establish the lexical meaning of comments and escapes.
async fn check_native_migration_lexing<C: Connection>(cx: &Cx, conn: &C, driver: &DriverUnderTest) {
    let dialect = driver.dialect();
    if dialect == Dialect::Sqlite {
        return;
    }
    let guards = match driver {
        DriverUnderTest::MariaDb(_) => vec!["/*!40101", "/*M!100100"],
        DriverUnderTest::MySql(_) => vec!["/*!40101"],
        _ => vec![""],
    };
    let d = driver.name();
    for guard in guards {
        let table = dialect.quote_identifier(&unique_table("e2e_lexical_rows"));
        let history = unique_table("e2e_lexical_history");
        let wrap = |statement: String| {
            if guard.is_empty() {
                statement
            } else {
                format!("{guard} {statement} */")
            }
        };
        let create = Migration::new(
            "0001_lexical_schema",
            "native executable migration syntax",
            format!(
                "{};",
                wrap(format!(
                    "CREATE TABLE {table} (id INTEGER PRIMARY KEY, payload VARCHAR(80) NOT NULL)"
                ))
            ),
            format!("{};", wrap(format!("DROP TABLE {table}"))),
        );
        let up = if dialect == Dialect::Mysql {
            format!(
                "INSERT INTO {table} VALUES (1, 'preserved') # ignored ; UPDATE {table} SET payload='wrong';\n\
                 ; UPDATE {table} SET id=id--1 WHERE id=1;\n\
                 INSERT INTO {table} VALUES (3, '/*! literal ; */');"
            )
        } else {
            format!(
                "INSERT INTO {table} VALUES (1, E'quote\\';still literal');\n\
                 INSERT INTO {table} VALUES (2, E'first' -- separator ; ignored\n\
                 'quote\\';continued');"
            )
        };
        let seed = Migration::new(
            "0002_lexical_seed",
            "native comment and escape rules",
            up,
            format!("{};", wrap(format!("DELETE FROM {table}"))),
        );
        let runner = MigrationRunner::new(vec![create.clone(), seed.clone()]).table_name(&history);
        assert_eq!(
            expect_outcome(runner.migrate(cx, conn).await, d),
            ["0001_lexical_schema", "0002_lexical_seed"]
        );
        let rows = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT id, payload FROM {table} ORDER BY id"),
                &[],
            )
            .await,
            &format!("{d}: executed migration bodies, {guard}"),
        );
        let actual: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row.get_named::<i64>("id").unwrap(),
                    row.get_named::<String>("payload").unwrap(),
                )
            })
            .collect();
        let expected = if dialect == Dialect::Mysql {
            vec![
                (2, "preserved".to_string()),
                (3, "/*! literal ; */".to_string()),
            ]
        } else {
            vec![
                (1, "quote';still literal".to_string()),
                (2, "firstquote';continued".to_string()),
            ]
        };
        assert_eq!(actual, expected, "{d}: {guard}");

        if dialect == Dialect::Mysql {
            let missing = dialect.quote_identifier(&unique_table("e2e_lexical_missing"));
            let broken = Migration::new(
                "0003_lexical_failure",
                "executable comment failures must not become applied history",
                format!(
                    "{};",
                    wrap(format!("INSERT INTO {missing} (id) VALUES (1)"))
                ),
                "",
            );
            let failing = MigrationRunner::new(vec![create, seed, broken]).table_name(&history);
            match failing.migrate(cx, conn).await {
                Outcome::Err(error) => {
                    let message = error.to_string();
                    assert!(
                        message.contains("0003_lexical_failure") && message.contains("statement 1"),
                        "{d}: {message}"
                    );
                }
                other => panic!("{d}: an executable failing statement was skipped: {other:?}"),
            }
            assert_eq!(
                recorded_ids(cx, conn, &history).await,
                ["0001_lexical_schema", "0002_lexical_seed"],
                "{d}: failed executable SQL must have no history record"
            );
        }
        assert_eq!(
            expect_outcome(runner.rollback(cx, conn).await, d).as_deref(),
            Some("0002_lexical_seed")
        );
        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT id FROM {table}"), &[])
                .await,
            d,
        );
        assert!(rows.is_empty(), "{d}: executable rollback body ran");
        assert_eq!(
            expect_outcome(runner.rollback(cx, conn).await, d).as_deref(),
            Some("0001_lexical_schema")
        );
        assert!(recorded_ids(cx, conn, &history).await.is_empty(), "{d}");
        expect_outcome(
            conn.execute(
                cx,
                &format!("DROP TABLE {}", dialect.quote_identifier(&history)),
                &[],
            )
            .await,
            d,
        );
    }
}

/// Create, enforce, roll back and drop a populated native composite FK cycle.
/// Neither applying the schema nor its inverse may disable FK enforcement.
async fn check_native_cyclic_foreign_keys<C: Connection>(
    cx: &Cx,
    conn: &C,
    driver: &DriverUnderTest,
) {
    use sqlmodel_core::{FieldInfo, SqlType};
    use sqlmodel_schema::diff::schema_diff;
    use sqlmodel_schema::{DatabaseSchema, table_schema_from_fields};

    let dialect = driver.dialect();
    let d = driver.name();
    let a_name = unique_table("e2e_cycle_a");
    let b_name = unique_table("e2e_cycle_b");
    let history = unique_table("e2e_cycle_history");
    let a_sql = dialect.quote_identifier(&a_name);
    let b_sql = dialect.quote_identifier(&b_name);
    let fields = [
        FieldInfo::new("tenant", "tenant", SqlType::Integer).primary_key(true),
        FieldInfo::new("id", "id", SqlType::Integer).primary_key(true),
        FieldInfo::new("other_tenant", "other_tenant", SqlType::Integer).nullable(true),
        FieldInfo::new("other_id", "other_id", SqlType::Integer).nullable(true),
    ];
    let mut a = table_schema_from_fields(dialect, &a_name, &fields, &["tenant", "id"]);
    let mut b = table_schema_from_fields(dialect, &b_name, &fields, &["id", "tenant"]);
    let a_fk = unique_table("e2e_cycle_a_fk");
    let b_fk = unique_table("e2e_cycle_b_fk");
    for (local, remote) in [("other_id", "id"), ("other_tenant", "tenant")] {
        a.foreign_keys.push(ForeignKeyInfo {
            postgres: None,
            name: Some(a_fk.clone()),
            column: local.into(),
            foreign_table: b_name.clone(),
            foreign_column: remote.into(),
            on_delete: Some("RESTRICT".into()),
            on_update: Some("CASCADE".into()),
            deferrability: Default::default(),
        });
    }
    for (local, remote) in [("other_tenant", "tenant"), ("other_id", "id")] {
        b.foreign_keys.push(ForeignKeyInfo {
            postgres: None,
            name: Some(b_fk.clone()),
            column: local.into(),
            foreign_table: a_name.clone(),
            foreign_column: remote.into(),
            on_delete: Some("RESTRICT".into()),
            on_update: Some("CASCADE".into()),
            deferrability: Default::default(),
        });
    }
    let empty = DatabaseSchema::new(dialect);
    let mut expected = empty.clone();
    expected.tables.insert(a_name.clone(), a);
    expected.tables.insert(b_name.clone(), b);
    let planned = schema_diff(&empty, &expected);
    assert!(
        matches!(planned.operations.as_slice(), [
        SchemaOperation::CreateTable(_), SchemaOperation::CreateTable(_),
        SchemaOperation::SetCompositeForeignKey { replaces: None, members, .. }
    ] if members.len() == 2),
        "{d}: {:?}",
        planned.operations
    );
    let ddl = generator_for_dialect(dialect);
    let mut migration = Migration::from_operations(&planned.operations, &*ddl, "create FK cycle");
    migration.id = "0001_cyclic_schema".into();
    let runner = MigrationRunner::new(vec![migration.clone()]).table_name(&history);
    let inspector = Introspector::new(dialect);
    for pass in 0..2 {
        assert_eq!(
            expect_outcome(runner.migrate(cx, conn).await, d),
            ["0001_cyclic_schema"],
            "{d}: cyclic schema applies"
        );
        let mut actual = DatabaseSchema::new(dialect);
        for name in [&a_name, &b_name] {
            let table = expect_outcome(inspector.table_info(cx, conn, name).await, d);
            assert_eq!(table.foreign_keys.len(), 2, "{d}: complete composite key");
            actual.tables.insert(name.clone(), table);
        }
        let remaining = schema_diff(&actual, &expected);
        assert!(
            remaining.is_empty(),
            "{d}: cyclic schema fixpoint: {:?}",
            remaining.operations
        );
        for sql in [
            format!("INSERT INTO {a_sql} (tenant, id) VALUES (1, 7)"),
            format!(
                "INSERT INTO {b_sql} (tenant, id, other_tenant, other_id) VALUES (2, 9, 1, 7), (3, 10, NULL, NULL)"
            ),
            format!("UPDATE {a_sql} SET other_id=9, other_tenant=2 WHERE tenant=1 AND id=7"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        // Both remote scalar values exist, but this complete tuple does not.
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!("UPDATE {a_sql} SET other_tenant=3 WHERE tenant=1 AND id=7"),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: the deferred key must enforce the complete pair"
        );
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!("DELETE FROM {a_sql} WHERE tenant=1 AND id=7"),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: the reverse key remains enforced"
        );
        if pass == 0 {
            assert_eq!(
                expect_outcome(runner.rollback(cx, conn).await, d).as_deref(),
                Some("0001_cyclic_schema")
            );
            assert!(recorded_ids(cx, conn, &history).await.is_empty(), "{d}");
        } else {
            // Dropping an existing cycle must remove its forward edge first.
            // As with every DROP TABLE migration, its data has no inverse.
            let drop = schema_diff(&actual, &empty);
            assert!(
                matches!(
                    drop.operations.as_slice(),
                    [
                        SchemaOperation::DropForeignKey { .. },
                        SchemaOperation::DropTable(_),
                        SchemaOperation::DropTable(_)
                    ]
                ),
                "{d}: {:?}",
                drop.operations
            );
            let mut remove = Migration::from_operations(&drop.operations, &*ddl, "drop FK cycle");
            remove.id = "0002_drop_cycle".into();
            let dropper =
                MigrationRunner::new(vec![migration.clone(), remove]).table_name(&history);
            assert_eq!(
                expect_outcome(dropper.migrate(cx, conn).await, d),
                ["0002_drop_cycle"]
            );
            assert!(
                matches!(dropper.rollback(cx, conn).await, Outcome::Err(error)
                if error.to_string().contains("has no inverse")),
                "{d}: DROP remains irreversible"
            );
            assert_eq!(
                recorded_ids(cx, conn, &history).await,
                ["0001_cyclic_schema", "0002_drop_cycle"]
            );
        }
        let names = expect_outcome(inspector.table_names(cx, conn).await, d);
        assert!(
            !names.contains(&a_name) && !names.contains(&b_name),
            "{d}: both cycle tables removed"
        );
    }
    expect_outcome(
        conn.execute(
            cx,
            &format!("DROP TABLE {}", dialect.quote_identifier(&history)),
            &[],
        )
        .await,
        d,
    );
}

async fn check_mysql_clock_default_rename<C: Connection>(cx: &Cx, conn: &C) {
    use sqlmodel_schema::{DatabaseSchema, diff::schema_diff};

    let name = unique_table("e2e_clock_rename");
    let table = Dialect::Mysql.quote_identifier(&name);
    let history = unique_table("e2e_clock_history");
    for sql in [
        format!(
            "CREATE TABLE {table} (recorded DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6))"
        ),
        format!("INSERT INTO {table} VALUES ('2001-02-03 04:05:06.123456')"),
    ] {
        expect_outcome(conn.execute(cx, &sql, &[]).await, "seed clock rename");
    }

    let inspector = Introspector::new(Dialect::Mysql);
    let source = expect_outcome(
        inspector.table_info(cx, conn, &name).await,
        "read native default",
    );
    let mut before = DatabaseSchema::new(Dialect::Mysql);
    before.tables.insert(name.clone(), source);
    let mut after = before.clone();
    let column = &mut after.tables.get_mut(&name).unwrap().columns[0];
    column.name = "created".into();
    column.default = Some("((current_timestamp(6)))".into());

    let changes = schema_diff(&before, &after);
    assert!(matches!(
        changes.operations.as_slice(),
        [SchemaOperation::RenameColumn { .. }]
    ));
    let ddl = generator_for_dialect(Dialect::Mysql);
    let migration =
        Migration::from_operations(&changes.operations, &*ddl, "rename event timestamp");
    let runner = MigrationRunner::new(vec![migration]).table_name(&history);
    expect_outcome(runner.migrate(cx, conn).await, "rename populated column");
    for col in ["created", "recorded"] {
        if col == "recorded" {
            expect_outcome(runner.rollback(cx, conn).await, "restore original column");
        }
        let sql =
            format!("SELECT COUNT(*) FROM {table} WHERE {col} = '2001-02-03 04:05:06.123456'");
        let rows = expect_outcome(conn.query(cx, &sql, &[]).await, "retain original value");
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
    }
    for table in [name, history] {
        let sql = format!("DROP TABLE {}", Dialect::Mysql.quote_identifier(&table));
        expect_outcome(conn.execute(cx, &sql, &[]).await, "clean up clock rename");
    }
}

async fn check_native_linked_type_changes<C: Connection>(
    cx: &Cx,
    conn: &C,
    driver: &DriverUnderTest,
) {
    use sqlmodel_schema::diff::schema_diff;
    use sqlmodel_schema::{DatabaseSchema, ParsedSqlType};

    let dialect = driver.dialect();
    let d = driver.name();
    let parent = unique_table("e2e_type_parent");
    let child = unique_table("e2e_type_child");
    let history = unique_table("e2e_type_history");
    let p = dialect.quote_identifier(&parent);
    let c = dialect.quote_identifier(&child);
    let pair = dialect.quote_identifier(&unique_table("e2e_type_pair"));
    let scalar = dialect.quote_identifier(&unique_table("e2e_type_scalar"));
    let self_key = dialect.quote_identifier(&unique_table("e2e_type_self"));
    let deferred = if dialect == Dialect::Postgres {
        " DEFERRABLE INITIALLY DEFERRED"
    } else {
        ""
    };
    for sql in [
        format!(
            "CREATE TABLE {p} (a INTEGER NOT NULL, b INTEGER NOT NULL, self_a INTEGER, PRIMARY KEY(a,b), UNIQUE(a), CONSTRAINT {self_key} FOREIGN KEY(self_a) REFERENCES {p}(a) ON UPDATE CASCADE{deferred})"
        ),
        format!(
            "CREATE TABLE {c} (id INTEGER PRIMARY KEY, x INTEGER NOT NULL, y INTEGER NOT NULL, scalar_a INTEGER, CONSTRAINT {pair} FOREIGN KEY(y,x) REFERENCES {p}(a,b) ON UPDATE CASCADE{deferred}, CONSTRAINT {scalar} FOREIGN KEY(scalar_a) REFERENCES {p}(a) ON UPDATE CASCADE{deferred})"
        ),
        format!("INSERT INTO {p} (a,b,self_a) VALUES (1,7,NULL),(2,8,1)"),
        format!("INSERT INTO {c} (id,x,y,scalar_a) VALUES (1,7,1,1)"),
    ] {
        expect_outcome(conn.execute(cx, &sql, &[]).await, d);
    }
    let inspector = Introspector::new(dialect);
    let mut current = DatabaseSchema::new(dialect);
    for name in [&parent, &child] {
        current.tables.insert(
            name.clone(),
            expect_outcome(inspector.table_info(cx, conn, name).await, d),
        );
    }
    let mut expected = current.clone();
    for (name, columns) in [(&parent, ["a", "self_a"]), (&child, ["y", "scalar_a"])] {
        for column in &mut expected.tables.get_mut(name).unwrap().columns {
            if columns.contains(&column.name.as_str()) {
                column.sql_type = "BIGINT".into();
                column.parsed_type = ParsedSqlType::parse("BIGINT");
            }
        }
    }
    let planned = schema_diff(&current, &expected);
    assert_eq!(
        planned.operations.len(),
        10,
        "{d}: {:?}",
        planned.operations
    );
    let ddl = generator_for_dialect(dialect);
    let migration = Migration::from_operations(&planned.operations, &*ddl, "widen linked keys");
    let runner = MigrationRunner::new(vec![migration]).table_name(&history);
    expect_outcome(runner.migrate(cx, conn).await, d);
    for restored in [false, true] {
        if restored {
            expect_outcome(runner.rollback(cx, conn).await, d);
            assert!(recorded_ids(cx, conn, &history).await.is_empty(), "{d}");
        }
        let wanted = if restored { &current } else { &expected };
        let mut actual = DatabaseSchema::new(dialect);
        for name in [&parent, &child] {
            actual.tables.insert(
                name.clone(),
                expect_outcome(inspector.table_info(cx, conn, name).await, d),
            );
        }
        let remaining = schema_diff(&actual, wanted);
        assert!(remaining.is_empty(), "{d}: {:?}", remaining.operations);
        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT x,y,scalar_a FROM {c} WHERE id=1"), &[])
                .await,
            d,
        );
        assert_eq!(rows.len(), 1, "{d}: retained child");
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 7);
        assert_eq!(rows[0].get_as::<i64>(1).unwrap(), 1);
        assert_eq!(rows[0].get_as::<i64>(2).unwrap(), 1);
        for sql in [
            format!("INSERT INTO {c} (id,x,y,scalar_a) VALUES (2,8,1,1)"),
            format!("UPDATE {c} SET scalar_a=999 WHERE id=1"),
            format!("UPDATE {p} SET self_a=999 WHERE a=2"),
        ] {
            assert!(
                matches!(conn.execute(cx, &sql, &[]).await, Outcome::Err(_)),
                "{d}: restored constraint must reject {sql}"
            );
        }
        // InnoDB treats recursive self-table update cascades as RESTRICT.
        // Clear that reference while exercising the two child cascades,
        // then restore the valid self-reference and original row values.
        expect_outcome(
            conn.execute(cx, &format!("UPDATE {p} SET self_a=NULL WHERE a=2"), &[])
                .await,
            d,
        );
        for (from, to) in [(1, 3), (3, 1)] {
            expect_outcome(
                conn.execute(cx, &format!("UPDATE {p} SET a={to} WHERE a={from}"), &[])
                    .await,
                d,
            );
            let rows = expect_outcome(
                conn.query(cx, &format!("SELECT y,scalar_a FROM {c} WHERE id=1"), &[])
                    .await,
                d,
            );
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), to);
            assert_eq!(rows[0].get_as::<i64>(1).unwrap(), to);
        }
        expect_outcome(
            conn.execute(cx, &format!("UPDATE {p} SET self_a=1 WHERE a=2"), &[])
                .await,
            d,
        );
    }
    for table in [&child, &parent, &history] {
        expect_outcome(
            conn.execute(
                cx,
                &format!("DROP TABLE {}", dialect.quote_identifier(table)),
                &[],
            )
            .await,
            d,
        );
    }
}

// An unrelated column change reconstructs the child from a live snapshot.
async fn check_sqlite_composite_rebuild<C: Connection>(cx: &Cx, conn: &C) {
    let parent = unique_table("e2e_pair_parent");
    let child = unique_table("e2e_pair_child");
    let history = unique_table("e2e_pair_history");
    for sql in [
        "PRAGMA foreign_keys=ON".to_owned(),
        format!(
            "CREATE TABLE {parent} (k1 INTEGER, k2 INTEGER, PRIMARY KEY (k1,k2), UNIQUE (k2,k1))"
        ),
        format!(
            "CREATE TABLE {child} (x INTEGER, y INTEGER, a INTEGER, b INTEGER, label TEXT NOT NULL,
            CONSTRAINT implicit_pair FOREIGN KEY (y,x) REFERENCES {parent} ON DELETE CASCADE,
            CONSTRAINT explicit_pair FOREIGN KEY (b,a) REFERENCES {parent}(k2,k1))"
        ),
        format!("INSERT INTO {parent} VALUES (1,2), (2,1)"),
        format!("INSERT INTO {child} VALUES (2,1,1,2,'kept')"),
    ] {
        expect_outcome(
            conn.execute(cx, &sql, &[]).await,
            "set up compound SQLite references",
        );
    }
    let inspector = Introspector::new(Dialect::Sqlite);
    let before = expect_outcome(
        inspector.table_info(cx, conn, &child).await,
        "introspect compound foreign keys",
    );
    let mut model = before.clone();
    for fk in &mut model.foreign_keys {
        fk.name = Some(
            if fk.column == "x" || fk.column == "y" {
                "implicit_pair"
            } else {
                "explicit_pair"
            }
            .into(),
        );
    }
    let change = SchemaOperation::AlterColumnNullable {
        table: child.clone(),
        column: before.column("label").unwrap().clone(),
        from_nullable: false,
        to_nullable: true,
        table_info: Some(before),
    };
    let ddl = generator_for_dialect(Dialect::Sqlite);
    let migration = Migration::from_operations(&[change], &*ddl, "relax label");
    let runner = MigrationRunner::new(vec![migration]).table_name(&history);
    expect_outcome(
        runner.migrate(cx, conn).await,
        "rebuild with composite keys",
    );
    for rolled_back in [false, true] {
        if rolled_back {
            expect_outcome(
                runner.rollback(cx, conn).await,
                "roll back rebuild with composite keys",
            );
        }
        let after = expect_outcome(
            inspector.table_info(cx, conn, &child).await,
            "reread rebuilt keys",
        );
        assert_eq!(after.foreign_keys.len(), 4);
        let mut actual = sqlmodel_schema::DatabaseSchema::new(Dialect::Sqlite);
        actual.tables.insert(child.clone(), after);
        let mut wanted = actual.clone();
        wanted
            .tables
            .get_mut(&child)
            .unwrap()
            .foreign_keys
            .clone_from(&model.foreign_keys);
        assert!(
            sqlmodel_schema::diff::schema_diff(&actual, &wanted).is_empty(),
            "PRAGMA ids may change across rebuilds"
        );
        let raw = expect_outcome(
            conn.query(cx, &format!("PRAGMA foreign_key_list({child})"), &[])
                .await,
            "raw member targets",
        );
        let targets: Vec<_> = raw
            .iter()
            .map(|row| {
                (
                    row.get_named::<String>("from").unwrap(),
                    row.get_named::<Option<String>>("to").unwrap(),
                )
            })
            .collect();
        for pair in [
            ("y", None),
            ("x", None),
            ("b", Some("k2")),
            ("a", Some("k1")),
        ] {
            assert!(
                targets.contains(&(pair.0.to_owned(), pair.1.map(str::to_owned))),
                "{targets:?}"
            );
        }
        for invalid in ["x = 1", "a = 2"] {
            assert!(matches!(
                conn.execute(cx, &format!("UPDATE {child} SET {invalid}"), &[])
                    .await,
                Outcome::Err(_)
            ));
        }
        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT label FROM {child}"), &[])
                .await,
            "read retained child",
        );
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "kept");
    }
    let mut current = sqlmodel_schema::DatabaseSchema::new(Dialect::Sqlite);
    let inspected = expect_outcome(
        inspector.table_info(cx, conn, &child).await,
        "inspect compound constraints",
    );
    current.tables.insert(child.clone(), inspected);
    let mut expected = current.clone();
    expected
        .tables
        .get_mut(&child)
        .unwrap()
        .foreign_keys
        .retain(|fk| fk.column == "x" || fk.column == "y");
    let diff = sqlmodel_schema::diff::schema_diff(&current, &expected);
    assert!(matches!(
        diff.operations.as_slice(),
        [SchemaOperation::DropForeignKey { .. }]
    ));
    let migration = Migration::from_operations(&diff.operations, &*ddl, "remove explicit pair");
    let pair_runner = MigrationRunner::new(vec![migration]).table_name(&history);
    expect_outcome(pair_runner.migrate(cx, conn).await, "remove explicit pair");
    let orphan = format!("UPDATE {child} SET a=2");
    expect_outcome(
        conn.execute(cx, &orphan, &[]).await,
        "removed pair permits orphan",
    );
    let invalid = format!("UPDATE {child} SET x=1");
    assert!(matches!(
        conn.execute(cx, &invalid, &[]).await,
        Outcome::Err(_)
    ));
    assert!(matches!(
        pair_runner.rollback(cx, conn).await,
        Outcome::Err(_)
    ));
    let repair = format!("UPDATE {child} SET a=1");
    expect_outcome(
        conn.execute(cx, &repair, &[]).await,
        "repair existing orphan",
    );
    expect_outcome(
        pair_runner.rollback(cx, conn).await,
        "restore both foreign key members",
    );
    assert!(matches!(
        conn.execute(cx, &orphan, &[]).await,
        Outcome::Err(_)
    ));
    let actual = expect_outcome(
        inspector.table_info(cx, conn, &child).await,
        "inspect restored pair",
    );
    let mut restored = current.clone();
    restored.tables.insert(child.clone(), actual);
    assert!(sqlmodel_schema::diff::schema_diff(&restored, &current).is_empty());
    for table in [child, parent, history] {
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
            "clean up SQLite composite keys",
        );
    }
}

// The source declaration deliberately uses the opposite order to the child
// table's physical columns. A name-based join of the two catalogs produces
// four combinations instead of the two actual pairs.
async fn check_composite_catalog<C: Connection>(cx: &Cx, conn: &C, dialect: Dialect) {
    use sqlmodel_schema::ForeignKeyDeferrability;
    let parent = unique_table("e2e_fk_parent");
    let child = unique_table("e2e_fk_child");
    let key = unique_table("e2e_pair_fk");
    let scalar_key = unique_table("e2e_scalar_fk");
    let (unique, scalar, deferral) = if dialect == Dialect::Postgres {
        (
            ", UNIQUE (k1)",
            format!(
                ", z INTEGER, CONSTRAINT {scalar_key} FOREIGN KEY (z) REFERENCES {parent}(k1) DEFERRABLE INITIALLY IMMEDIATE"
            ),
            " DEFERRABLE INITIALLY DEFERRED",
        )
    } else {
        ("", String::new(), "")
    };
    for sql in [
        format!(
            "CREATE TABLE {parent} (k1 INTEGER NOT NULL, k2 INTEGER NOT NULL, PRIMARY KEY (k1, k2){unique})"
        ),
        format!(
            "CREATE TABLE {child} (x INTEGER, y INTEGER{scalar}, CONSTRAINT {key} FOREIGN KEY (y, x) REFERENCES {parent}(k1, k2) ON DELETE CASCADE{deferral})"
        ),
    ] {
        expect_outcome(conn.execute(cx, &sql, &[]).await, "create composite key");
    }
    let info = expect_outcome(
        Introspector::new(dialect)
            .table_info(cx, conn, &child)
            .await,
        "read composite key",
    );
    let pairs: Vec<_> = info
        .foreign_keys
        .iter()
        .filter(|fk| fk.name.as_deref() == Some(key.as_str()))
        .map(|fk| {
            assert_eq!(fk.name.as_deref(), Some(key.as_str()));
            assert_eq!(fk.on_delete.as_deref(), Some("CASCADE"));
            assert_eq!(
                fk.deferrability,
                if dialect == Dialect::Postgres {
                    ForeignKeyDeferrability::InitiallyDeferred
                } else {
                    ForeignKeyDeferrability::NotDeferrable
                }
            );
            (fk.column.as_str(), fk.foreign_column.as_str())
        })
        .collect();
    assert_eq!(pairs, [("y", "k1"), ("x", "k2")]);

    if dialect == Dialect::Postgres {
        let scalar = info
            .foreign_keys
            .iter()
            .find(|fk| fk.name.as_deref() == Some(scalar_key.as_str()))
            .unwrap();
        assert_eq!(
            scalar.deferrability,
            ForeignKeyDeferrability::InitiallyImmediate
        );
        let mut original = sqlmodel_schema::DatabaseSchema::new(dialect);
        original.tables.insert(child.clone(), info.clone());
        let mut immediate = original.clone();
        for fk in &mut immediate.tables.get_mut(&child).unwrap().foreign_keys {
            fk.deferrability = ForeignKeyDeferrability::NotDeferrable;
        }
        let timing = sqlmodel_schema::diff::schema_diff(&original, &immediate);
        let history = unique_table("e2e_fk_timing_history");
        let ddl = generator_for_dialect(dialect);
        let runner = MigrationRunner::new(vec![Migration::from_operations(
            &timing.operations,
            &*ddl,
            "change FK checking time",
        )])
        .table_name(&history);

        // SET CONSTRAINTS must address the retained scalar name. The composite
        // is initially deferred without a per-transaction override.
        for restored in [false, true] {
            if restored {
                expect_outcome(runner.migrate(cx, conn).await, "make native FKs immediate");
                for columns in ["x, y", "z"] {
                    let tx = expect_outcome(conn.begin(cx).await, "begin immediate FK check");
                    let values = if columns == "z" { "999" } else { "999, 999" };
                    assert!(matches!(
                        tx.execute(
                            cx,
                            &format!("INSERT INTO {child} ({columns}) VALUES ({values})"),
                            &[]
                        )
                        .await,
                        Outcome::Err(_)
                    ));
                    expect_outcome(tx.rollback(cx).await, "recover rejected immediate FK");
                }
                expect_outcome(
                    runner.rollback(cx, conn).await,
                    "restore native FK deferral",
                );
            }
            let value = if restored { 20 } else { 10 };
            let tx = expect_outcome(conn.begin(cx).await, "begin deferred FK check");
            expect_outcome(
                tx.execute(cx, &format!("SET CONSTRAINTS {scalar_key} DEFERRED"), &[])
                    .await,
                "defer named scalar FK",
            );
            expect_outcome(
                tx.execute(
                    cx,
                    &format!("INSERT INTO {child} (x,y,z) VALUES ({value},{value},{value})"),
                    &[],
                )
                .await,
                "write child before parents",
            );
            expect_outcome(
                tx.execute(
                    cx,
                    &format!("INSERT INTO {parent} VALUES ({value},{value})"),
                    &[],
                )
                .await,
                "resolve deferred references",
            );
            expect_outcome(tx.commit(cx).await, "commit repaired deferred references");
        }
        let restored = expect_outcome(
            Introspector::new(dialect)
                .table_info(cx, conn, &child)
                .await,
            "reread restored native deferral",
        );
        let mut actual = sqlmodel_schema::DatabaseSchema::new(dialect);
        actual.tables.insert(child.clone(), restored);
        assert!(sqlmodel_schema::diff::schema_diff(&actual, &original).is_empty());
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {history}"), &[])
                .await,
            "clean up FK timing history",
        );
    }

    let mut current = sqlmodel_schema::DatabaseSchema::new(dialect);
    current.tables.insert(child.clone(), info);
    let mut expected = current.clone();
    expected
        .tables
        .get_mut(&child)
        .unwrap()
        .foreign_keys
        .retain(|fk| fk.name.as_deref() != Some(key.as_str()));
    let diff = sqlmodel_schema::diff::schema_diff(&current, &expected);
    assert!(
        matches!(diff.operations.as_slice(), [SchemaOperation::DropForeignKey { name, .. }] if name == &key)
    );
    for sql in generator_for_dialect(dialect).generate_all(&diff.operations) {
        expect_outcome(conn.execute(cx, &sql, &[]).await, "drop composite key");
    }
    expect_outcome(
        conn.execute(
            cx,
            &format!("INSERT INTO {child} (x, y) VALUES (1, 2)"),
            &[],
        )
        .await,
        "drop permits unmatched pair",
    );
    for table in [child, parent] {
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
            "clean up composite key",
        );
    }
}

fn runner_migrations(widgets: &str, gadgets: &str, q: &dyn Fn(&str) -> String) -> Vec<Migration> {
    vec![
        Migration::new(
            "0001_widgets",
            "create widgets",
            format!(
                "CREATE TABLE {} (id INTEGER PRIMARY KEY, name VARCHAR(64) NOT NULL)",
                q(widgets)
            ),
            format!("DROP TABLE {}", q(widgets)),
        ),
        Migration::new(
            "0002_seed",
            "seed a widget",
            format!("INSERT INTO {} (id, name) VALUES (1, 'gear')", q(widgets)),
            format!("DELETE FROM {} WHERE id = 1", q(widgets)),
        ),
        // Two statements, the shape `Migration::from_operations` produces: the
        // runner must split them, since neither PostgreSQL's extended protocol
        // nor MySQL accepts two statements in one execute.
        Migration::new(
            "0003_gadgets",
            "create gadgets and index it",
            format!(
                "CREATE TABLE {} (id INTEGER PRIMARY KEY, widget_id INTEGER NOT NULL);\n\n\
                 CREATE INDEX {} ON {} (widget_id);",
                q(gadgets),
                q(&format!("{gadgets}_widget_idx")),
                q(gadgets)
            ),
            format!("DROP TABLE {}", q(gadgets)),
        ),
    ]
}

async fn recorded_ids<C: Connection>(cx: &Cx, conn: &C, tracking: &str) -> Vec<String> {
    let rows = expect_outcome(
        conn.query(cx, &format!("SELECT id FROM {tracking} ORDER BY id"), &[])
            .await,
        "read tracking table",
    );
    rows.iter()
        .map(|r| r.get_as::<String>(0).unwrap())
        .collect()
}

async fn sqlite_foreign_keys<C: Connection>(cx: &Cx, conn: &C) -> i64 {
    let rows = expect_outcome(
        conn.query(cx, "PRAGMA foreign_keys", &[]).await,
        "read foreign_keys setting",
    );
    rows[0]
        .get_as::<i64>(0)
        .expect("foreign_keys is an integer")
}

/// Compare the database's schema, rows, history, and connection setting after
/// failed migrations. This also detects replacement tables that leaked out of
/// the guard, instead of merely asking the runner whether it recorded an id.
async fn sqlite_rebuild_snapshot<C: Connection>(cx: &Cx, conn: &C, tables: &[&str]) -> Vec<String> {
    let mut snapshot = vec![format!(
        "foreign_keys={}",
        sqlite_foreign_keys(cx, conn).await
    )];
    let schema = expect_outcome(
        conn.query(
            cx,
            "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name",
            &[],
        )
        .await,
        "snapshot complete schema",
    );
    for row in schema {
        snapshot.push(format!("schema: {:?}", row.iter().collect::<Vec<_>>()));
    }
    for table in tables {
        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT * FROM {table} ORDER BY id"), &[])
                .await,
            "snapshot table rows",
        );
        for row in rows {
            snapshot.push(format!("{table}: {:?}", row.iter().collect::<Vec<_>>()));
        }
    }
    snapshot
}

fn default_rebuild(table: TableInfo) -> SchemaOperation {
    SchemaOperation::AlterColumnDefault {
        table: table.name.clone(),
        column: "name".into(),
        from_default: None,
        to_default: Some("'new default'".into()),
        table_info: Some(table),
    }
}

#[derive(Debug, Clone, Copy)]
enum RebuildFailure {
    Copy,
    LaterStatement,
    History,
    HistoryForeignKey,
    ForeignKeyCheck,
}

struct RebuildFailures;

impl Scenario for RebuildFailures {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        for enabled in [false, true] {
            for failure in [
                RebuildFailure::Copy,
                RebuildFailure::LaterStatement,
                RebuildFailure::History,
                RebuildFailure::HistoryForeignKey,
                RebuildFailure::ForeignKeyCheck,
            ] {
                let context = format!("{d}: foreign_keys={enabled}: {failure:?}");
                let parents = unique_table("e2e_atomic_parents");
                let items = unique_table("e2e_atomic_items");
                let history = unique_table("e2e_atomic_history");
                let parent_id = if matches!(failure, RebuildFailure::ForeignKeyCheck) {
                    999
                } else {
                    1
                };
                for sql in [
                    format!("PRAGMA foreign_keys={}", if enabled { "ON" } else { "OFF" }),
                    format!("CREATE TABLE {parents} (id INTEGER PRIMARY KEY)"),
                    format!(
                        "CREATE TABLE {items} (id INTEGER PRIMARY KEY, name TEXT, parent_id INTEGER)"
                    ),
                    format!("INSERT INTO {parents} VALUES (1)"),
                    format!("INSERT INTO {items} VALUES (1, 'kept', {parent_id}), (2, NULL, 1)"),
                ] {
                    expect_outcome(conn.execute(cx, &sql, &[]).await, &context);
                }
                let table = expect_outcome(
                    Introspector::new(Dialect::Sqlite)
                        .table_info(cx, conn, &items)
                        .await,
                    &context,
                );
                let operation = match failure {
                    RebuildFailure::Copy => SchemaOperation::AlterColumnNullable {
                        table: items.clone(),
                        column: table.column("name").expect("name column").clone(),
                        from_nullable: true,
                        to_nullable: false,
                        table_info: Some(table),
                    },
                    RebuildFailure::ForeignKeyCheck => SchemaOperation::AddForeignKey {
                        table: items.clone(),
                        fk: ForeignKeyInfo {
                            postgres: None,
                            deferrability: Default::default(),
                            name: None,
                            column: "parent_id".into(),
                            foreign_table: parents.clone(),
                            foreign_column: "id".into(),
                            on_delete: None,
                            on_update: None,
                        },
                        table_info: Some(table),
                    },
                    _ => default_rebuild(table),
                };
                let ddl = generator_for_dialect(Dialect::Sqlite);
                let mut migration =
                    Migration::from_operations(&[operation], &*ddl, "atomic rebuild failure");
                migration.id = "0001_rebuild".into();
                if matches!(failure, RebuildFailure::LaterStatement) {
                    migration.up.push_str(&format!(
                        "\nINSERT INTO {} (id) VALUES (1);",
                        unique_table("e2e_atomic_missing")
                    ));
                }
                if matches!(
                    failure,
                    RebuildFailure::History | RebuildFailure::HistoryForeignKey
                ) {
                    // The body can finish, but recording its id cannot. DDL
                    // must still roll back together with all copied rows.
                    // FK validation must include the history write itself.
                    let constraint = if matches!(failure, RebuildFailure::History) {
                        "CHECK (id <> '0001_rebuild')".to_string()
                    } else {
                        format!("REFERENCES {parents}(id)")
                    };
                    expect_outcome(
                        conn.execute(
                            cx,
                            &format!(
                                "CREATE TABLE {history} (id VARCHAR(255) PRIMARY KEY \
                                 {constraint}, description TEXT NOT NULL, \
                                 applied_at BIGINT NOT NULL, checksum VARCHAR(64) NOT NULL DEFAULT '')"
                            ),
                            &[],
                        )
                        .await,
                        &context,
                    );
                }
                let runner = MigrationRunner::new(vec![migration]).table_name(&history);
                expect_outcome(runner.init(cx, conn).await, &context);
                let before = sqlite_rebuild_snapshot(cx, conn, &[&parents, &items, &history]).await;
                match runner.migrate(cx, conn).await {
                    Outcome::Err(error) => {
                        if matches!(
                            failure,
                            RebuildFailure::ForeignKeyCheck | RebuildFailure::HistoryForeignKey
                        ) {
                            assert!(
                                error.to_string().contains("foreign_key_check"),
                                "{context}: validation error must identify foreign_key_check: {error}"
                            );
                        }
                    }
                    other => panic!("{context}: expected migration failure, got {other:?}"),
                }
                assert_eq!(
                    sqlite_rebuild_snapshot(cx, conn, &[&parents, &items, &history]).await,
                    before,
                    "{context}: failed rebuild must restore schema, data, history, and FK setting"
                );
                let tx = expect_outcome(conn.begin(cx).await, &context);
                expect_outcome(tx.rollback(cx).await, &context);
                for table in [&items, &parents, &history] {
                    expect_outcome(
                        conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                        &context,
                    );
                }
            }
        }
    }
}

struct MultipleRebuilds;

impl Scenario for MultipleRebuilds {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        for enabled in [false, true] {
            let first = unique_table("e2e_multi_first");
            let second = unique_table("e2e_multi_second");
            let audit = unique_table("e2e_multi_audit");
            let history = unique_table("e2e_multi_history");
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("PRAGMA foreign_keys={}", if enabled { "ON" } else { "OFF" }),
                    &[],
                )
                .await,
                d,
            );
            let mut operations = Vec::new();
            for table in [&first, &second] {
                expect_outcome(
                    conn.execute(
                        cx,
                        &format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY, name TEXT)"),
                        &[],
                    )
                    .await,
                    d,
                );
                expect_outcome(
                    conn.execute(cx, &format!("INSERT INTO {table} VALUES (1, 'kept')"), &[])
                        .await,
                    d,
                );
                operations.push(default_rebuild(expect_outcome(
                    Introspector::new(Dialect::Sqlite)
                        .table_info(cx, conn, table)
                        .await,
                    d,
                )));
            }
            let ddl = generator_for_dialect(Dialect::Sqlite);
            let mut migration = Migration::from_operations(&operations, &*ddl, "two rebuilds");
            migration.id = "0001_multi".into();
            migration.up.push_str(&format!(
                "\nCREATE TABLE {audit} (id INTEGER PRIMARY KEY);\nINSERT INTO {audit} VALUES (1);"
            ));
            migration.down.push_str(&format!("\nDROP TABLE {audit};"));
            let runner = MigrationRunner::new(vec![migration]).table_name(&history);
            assert_eq!(
                expect_outcome(runner.migrate(cx, conn).await, d),
                vec!["0001_multi"]
            );
            assert_eq!(
                sqlite_foreign_keys(cx, conn).await,
                i64::from(enabled),
                "{d}"
            );
            assert_eq!(recorded_ids(cx, conn, &history).await, vec!["0001_multi"]);
            for table in [&first, &second] {
                let info = expect_outcome(
                    Introspector::new(Dialect::Sqlite)
                        .table_info(cx, conn, table)
                        .await,
                    d,
                );
                assert_eq!(
                    info.column("name").unwrap().default.as_deref(),
                    Some("'new default'"),
                    "{d}"
                );
                let rows = expect_outcome(
                    conn.query(cx, &format!("SELECT name FROM {table}"), &[])
                        .await,
                    d,
                );
                assert_eq!(rows[0].get_as::<String>(0).unwrap(), "kept", "{d}");
            }
            assert!(
                expect_outcome(runner.migrate(cx, conn).await, d).is_empty(),
                "{d}: idempotent rerun"
            );
            assert_eq!(
                sqlite_foreign_keys(cx, conn).await,
                i64::from(enabled),
                "{d}: rerun setting"
            );
            assert_eq!(
                expect_outcome(runner.rollback(cx, conn).await, d).as_deref(),
                Some("0001_multi")
            );
            assert_eq!(
                sqlite_foreign_keys(cx, conn).await,
                i64::from(enabled),
                "{d}: rollback setting"
            );
            assert!(recorded_ids(cx, conn, &history).await.is_empty(), "{d}");
            for table in [&first, &second] {
                let info = expect_outcome(
                    Introspector::new(Dialect::Sqlite)
                        .table_info(cx, conn, table)
                        .await,
                    d,
                );
                assert!(
                    info.column("name").unwrap().default.is_none(),
                    "{d}: rollback default"
                );
            }
            let audit_rows = expect_outcome(
                conn.query(
                    cx,
                    "SELECT name FROM sqlite_master WHERE name = ?",
                    &[Value::Text(audit)],
                )
                .await,
                d,
            );
            assert!(audit_rows.is_empty(), "{d}: rollback ordinary statement");
            for table in [&first, &second, &history] {
                expect_outcome(
                    conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                    d,
                );
            }
        }

        // Explicit custom boundaries retain their semantics, including a
        // commit before a later failure. The leading comment must not cause
        // the runner to mistakenly nest another transaction around this SQL.
        let custom = unique_table("e2e_custom_committed");
        let history = unique_table("e2e_custom_history");
        let runner = MigrationRunner::new(vec![Migration::new(
            "0001_custom",
            "explicit transaction boundaries",
            format!(
                "-- deliberately self-managed\nBEGIN; CREATE TABLE {custom} (id INTEGER PRIMARY KEY); \
                 COMMIT; INSERT INTO {} (id) VALUES (1);",
                unique_table("e2e_custom_missing")
            ),
            "",
        )]).table_name(&history);
        assert!(
            matches!(runner.migrate(cx, conn).await, Outcome::Err(_)),
            "{d}"
        );
        expect_outcome(
            conn.query(cx, &format!("SELECT id FROM {custom}"), &[])
                .await,
            d,
        );
        assert!(recorded_ids(cx, conn, &history).await.is_empty(), "{d}");
        for table in [&custom, &history] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                d,
            );
        }
    }
}

#[test]
fn sqlite_rebuild_failures_restore_schema_data_history_and_foreign_keys() {
    let cx = Cx::for_testing();
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Sqlite)
        .collect();
    let ran = run_on_drivers(&cx, &drivers, &RebuildFailures);
    assert_eq!(ran.len(), 3, "{ran:?}");
}

#[test]
fn sqlite_generated_rebuilds_apply_and_rollback_as_one_migration() {
    let cx = Cx::for_testing();
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Sqlite)
        .collect();
    let ran = run_on_drivers(&cx, &drivers, &MultipleRebuilds);
    assert_eq!(ran.len(), 3, "{ran:?}");
}

/// Two runners on two connections race to apply the same migrations. Exactly
/// one applies each migration. On PostgreSQL and MySQL the loser waits on the
/// runner's server-side lock and then reports nothing to apply; on SQLite it
/// may fail on the file lock or the tracking key instead, and a re-run then
/// finds nothing to apply.
fn race_two_runners<C: Connection + 'static>(first: &C, second: &C, driver: &DriverUnderTest) {
    let driver_name = driver.name();
    let dialect = driver.dialect();
    let quote = |name: &str| dialect.quote_identifier(name);
    let widgets = unique_table("e2e_race_widgets");
    let gadgets = unique_table("e2e_race_gadgets");
    let tracking = unique_table("e2e_race_history");
    let runner =
        MigrationRunner::new(runner_migrations(&widgets, &gadgets, &quote)).table_name(&tracking);
    let namespace = if dialect == Dialect::Sqlite {
        "main".to_owned()
    } else {
        let runtime = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let sql = if dialect == Dialect::Postgres {
                "SELECT current_schema()"
            } else {
                "SELECT DATABASE()"
            };
            expect_outcome(
                second.query(&Cx::for_testing(), sql, &[]).await,
                "race namespace",
            )[0]
            .get_as::<String>(0)
            .unwrap()
        })
    };
    let qualified_runner = MigrationRunner::new(runner_migrations(&widgets, &gadgets, &quote))
        .table_name(format!("{}.{}", quote(&namespace), quote(&tracking)));

    let run = |conn: &C, runner: &MigrationRunner, who: &str| {
        let rt = asupersync::runtime::RuntimeBuilder::current_thread()
            .build()
            .expect("runtime");
        let cx = Cx::for_testing();
        let mut applied = Vec::new();
        let mut first_error = None;
        // Documented: no server lock on SQLite, so a runner may lose the file
        // lock or the tracking key to the other one and has to run again; it
        // never applies a migration twice. Elsewhere the first call must
        // succeed because the runner holds the server-side lock.
        for attempt in 1..=50 {
            match rt.block_on(runner.migrate(&cx, conn)) {
                Outcome::Ok(ids) => {
                    applied.extend(ids);
                    break;
                }
                Outcome::Err(e) if dialect == Dialect::Sqlite => {
                    first_error.get_or_insert_with(|| e.to_string());
                    assert!(attempt < 50, "{driver_name}: {who} never got through: {e}");
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                other => panic!("{driver_name}: runner {who} failed: {other:?}"),
            }
        }
        (who.to_string(), applied, first_error)
    };
    let (result_first, result_second) = std::thread::scope(|scope| {
        let thread_first = scope.spawn(|| run(first, &runner, "a"));
        let thread_second = scope.spawn(|| run(second, &qualified_runner, "b"));
        (
            thread_first.join().expect("runner a"),
            thread_second.join().expect("runner b"),
        )
    });
    eprintln!("{driver_name}: race results: {result_first:?} {result_second:?}");
    let mut applied: Vec<String> = result_first
        .1
        .iter()
        .chain(result_second.1.iter())
        .cloned()
        .collect();
    applied.sort();
    assert_eq!(
        applied,
        vec!["0001_widgets", "0002_seed", "0003_gadgets"],
        "{driver_name}: each migration applied exactly once across both runners"
    );
    if dialect != Dialect::Sqlite {
        assert!(
            result_first.2.is_none() && result_second.2.is_none(),
            "{driver_name}: with the server lock neither runner may error"
        );
    }

    let rt = asupersync::runtime::RuntimeBuilder::current_thread()
        .build()
        .expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        assert_eq!(
            recorded_ids(&cx, first, &tracking).await.len(),
            3,
            "{driver_name}: three tracking rows"
        );
        let seeded = expect_outcome(
            first
                .query(
                    &cx,
                    &format!("SELECT COUNT(*) FROM {}", quote(&widgets)),
                    &[],
                )
                .await,
            &format!("{driver_name}: count seed"),
        );
        assert_eq!(
            seeded[0].get_as::<i64>(0).unwrap(),
            1,
            "{driver_name}: seed applied once"
        );
        for table in [&gadgets, &widgets, &tracking] {
            expect_outcome(
                first
                    .execute(&cx, &format!("DROP TABLE {}", quote(table)), &[])
                    .await,
                &format!("{driver_name}: drop {table}"),
            );
        }
    });
}

#[test]
fn two_runners_apply_each_migration_exactly_once() {
    let cx = Cx::for_testing();
    let rt = asupersync::runtime::RuntimeBuilder::current_thread()
        .build()
        .expect("runtime");
    let mut ran = Vec::new();
    for driver in DriverUnderTest::available_multi_connection() {
        let Some(pair) = open_connection_pair(&cx, &rt, &driver) else {
            continue;
        };
        match pair {
            ConnectionPair::CSqlite(a, b) => race_two_runners(&a, &b, &driver),
            ConnectionPair::Franken(a, b) => race_two_runners(&a, &b, &driver),
            ConnectionPair::Postgres(a, b) => race_two_runners(&a, &b, &driver),
            ConnectionPair::MySql(a, b) => race_two_runners(&a, &b, &driver),
        }
        ran.push(driver.name());
    }
    eprintln!("sqlmodel-e2e: runner race ran on {}", ran.join(", "));
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(file)"), "{ran:?}");
}

#[derive(Clone, Copy)]
enum LockInterruption {
    AcquireAcknowledged,
    ReleaseAcknowledged,
    FalseRelease,
    NullRelease,
    MissingRelease,
}

/// Suspend only after the real driver has consumed a complete lock reply.
/// Its exchange guard is already gone, so cleanup must belong to the runner.
struct InterruptLockReply<C> {
    inner: C,
    interruption: LockInterruption,
    reached: std::sync::atomic::AtomicBool,
}

impl<C: Connection> Connection for InterruptLockReply<C> {
    type Tx<'conn>
        = C::Tx<'conn>
    where
        Self: 'conn;

    fn dialect(&self) -> Dialect {
        self.inner.dialect()
    }

    async fn acquire_migration_lease(
        &self,
        cx: &Cx,
    ) -> Outcome<sqlmodel_core::MigrationLease, Error> {
        self.inner.acquire_migration_lease(cx).await
    }

    async fn query(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<Vec<Row>, Error> {
        let result = self.inner.query(cx, sql, params).await;
        let acquire = sql.contains("pg_try_advisory_lock") || sql.contains("GET_LOCK(");
        let release = sql.contains("pg_advisory_unlock") || sql.contains("RELEASE_LOCK(");
        if result.is_ok() {
            match self.interruption {
                LockInterruption::AcquireAcknowledged if acquire => {
                    self.reached
                        .store(true, std::sync::atomic::Ordering::Release);
                    return std::future::pending().await;
                }
                LockInterruption::ReleaseAcknowledged if release => {
                    self.reached
                        .store(true, std::sync::atomic::Ordering::Release);
                    return std::future::pending().await;
                }
                LockInterruption::FalseRelease if release => {
                    let value = if self.dialect() == Dialect::Postgres {
                        Value::Bool(false)
                    } else {
                        Value::BigInt(0)
                    };
                    return Outcome::Ok(vec![Row::new(vec!["released".into()], vec![value])]);
                }
                LockInterruption::NullRelease if release => {
                    return Outcome::Ok(vec![Row::new(vec!["released".into()], vec![Value::Null])]);
                }
                LockInterruption::MissingRelease if release => return Outcome::Ok(vec![]),
                _ => {}
            }
        }
        result
    }

    async fn query_one(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<Option<Row>, Error> {
        self.query(cx, sql, params)
            .await
            .map(|rows| rows.into_iter().next())
    }
    async fn execute(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<u64, Error> {
        self.inner.execute(cx, sql, params).await
    }
    async fn insert(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<i64, Error> {
        self.inner.insert(cx, sql, params).await
    }
    async fn batch(
        &self,
        cx: &Cx,
        statements: &[(String, Vec<Value>)],
    ) -> Outcome<Vec<u64>, Error> {
        self.inner.batch(cx, statements).await
    }
    async fn begin(&self, cx: &Cx) -> Outcome<Self::Tx<'_>, Error> {
        self.inner.begin(cx).await
    }
    async fn begin_with(
        &self,
        cx: &Cx,
        isolation: sqlmodel_core::IsolationLevel,
    ) -> Outcome<Self::Tx<'_>, Error> {
        self.inner.begin_with(cx, isolation).await
    }
    async fn begin_schema_change(&self, cx: &Cx) -> Outcome<Self::Tx<'_>, Error> {
        self.inner.begin_schema_change(cx).await
    }
    async fn prepare(
        &self,
        cx: &Cx,
        sql: &str,
    ) -> Outcome<sqlmodel_core::PreparedStatement, Error> {
        self.inner.prepare(cx, sql).await
    }
    async fn query_prepared(
        &self,
        cx: &Cx,
        statement: &sqlmodel_core::PreparedStatement,
        params: &[Value],
    ) -> Outcome<Vec<Row>, Error> {
        self.inner.query_prepared(cx, statement, params).await
    }
    async fn execute_prepared(
        &self,
        cx: &Cx,
        statement: &sqlmodel_core::PreparedStatement,
        params: &[Value],
    ) -> Outcome<u64, Error> {
        self.inner.execute_prepared(cx, statement, params).await
    }
    async fn ping(&self, cx: &Cx) -> Outcome<(), Error> {
        self.inner.ping(cx).await
    }
    async fn close(self, cx: &Cx) -> sqlmodel_core::Result<()> {
        self.inner.close(cx).await
    }
}

async fn interrupted_native_migration<C: Connection + Clone + 'static>(
    first: &C,
    second: &C,
    rollback: bool,
    interruption: LockInterruption,
) {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    let cx = Cx::for_testing();
    let history = unique_table("e2e_lease_history");
    let runner = MigrationRunner::new(vec![])
        .table_name(&history)
        .lock_timeout(std::time::Duration::from_secs(2));
    let probe = InterruptLockReply {
        inner: first.clone(),
        interruption,
        reached: std::sync::atomic::AtomicBool::new(false),
    };
    let mut operation = Box::pin(async {
        if rollback {
            runner.rollback(&cx, &probe).await.map(|_| ())
        } else {
            runner.migrate(&cx, &probe).await.map(|_| ())
        }
    });
    if matches!(
        interruption,
        LockInterruption::AcquireAcknowledged | LockInterruption::ReleaseAcknowledged
    ) {
        poll_fn(|task_cx| {
            assert!(operation.as_mut().poll(task_cx).is_pending());
            if probe.reached.load(std::sync::atomic::Ordering::Acquire) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        drop(operation);
    } else {
        let outcome = operation.await;
        assert!(
            matches!(outcome, Outcome::Err(error) if error.to_string().contains("lock")),
            "invalid unlock must be visible"
        );
    }
    assert!(matches!(
        first.query(&cx, "SELECT 1", &[]).await,
        Outcome::Err(_)
    ));
    assert!(matches!(
        first.validate_for_pool(&cx, false).await,
        Outcome::Err(_)
    ));
    // A distinct server session must be able to take the same real advisory
    // lock. Retaining the first connection and its clone rules out cleanup by
    // their final drop as an accidental explanation.
    expect_outcome(
        runner.migrate(&cx, second).await,
        "reacquire abandoned migration lock",
    );
    expect_outcome(
        second
            .execute(&cx, &format!("DROP TABLE {history}"), &[])
            .await,
        "drop lease history",
    );
}

async fn cancelled_native_migration<C: Connection + Clone + 'static>(
    first: &C,
    second: &C,
    rollback: bool,
    before_unlock: bool,
) where
    for<'conn> C::Tx<'conn>: Sync,
{
    use sqlmodel_core::test_support::CancelAt;
    let fresh = Cx::for_testing();
    let history = unique_table("e2e_cancel_lease_history");
    let runner = MigrationRunner::new(vec![])
        .table_name(&history)
        .lock_timeout(std::time::Duration::from_secs(2));
    let baseline = CancelAt::new(second.clone(), 0);
    expect_outcome(
        runner.migrate(&fresh, &baseline).await,
        "discover lock checkpoints",
    );
    let log = baseline.log();
    let checkpoint = if before_unlock {
        log.iter()
            .position(|call| {
                call.sql.as_deref().is_some_and(|sql| {
                    sql.contains("pg_advisory_unlock") || sql.contains("RELEASE_LOCK(")
                })
            })
            .unwrap()
            + 1
    } else {
        log.iter()
            .position(|call| {
                call.sql
                    .as_deref()
                    .is_some_and(|sql| sql.starts_with("CREATE TABLE"))
            })
            .unwrap()
            + 1
    };
    let probe = CancelAt::new(first.clone(), u64::try_from(checkpoint).unwrap());
    let cancelled = Cx::for_testing();
    let outcome = if rollback {
        runner.rollback(&cancelled, &probe).await.map(|_| ())
    } else {
        runner.migrate(&cancelled, &probe).await.map(|_| ())
    };
    assert!(probe.cancellation_injected());
    assert!(matches!(outcome, Outcome::Cancelled(_)));
    assert!(matches!(
        first.query(&fresh, "SELECT 1", &[]).await,
        Outcome::Err(_)
    ));
    assert!(matches!(
        first.validate_for_pool(&fresh, false).await,
        Outcome::Err(_)
    ));
    expect_outcome(
        runner.migrate(&fresh, second).await,
        "reacquire cancelled migration lock",
    );
    expect_outcome(
        second
            .execute(&fresh, &format!("DROP TABLE {history}"), &[])
            .await,
        "drop cancelled lease history",
    );
}

#[test]
fn native_migration_locks_release_after_cancellation_drop_and_untrusted_unlock_replies() {
    let rt = asupersync::runtime::RuntimeBuilder::current_thread()
        .build()
        .unwrap();
    let cx = Cx::for_testing();
    for driver in DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() != Dialect::Sqlite)
    {
        for rollback in [false, true] {
            for interruption in [
                LockInterruption::AcquireAcknowledged,
                LockInterruption::ReleaseAcknowledged,
                LockInterruption::FalseRelease,
                LockInterruption::NullRelease,
                LockInterruption::MissingRelease,
            ] {
                match open_connection_pair(&cx, &rt, &driver).unwrap() {
                    ConnectionPair::Postgres(first, second) => rt.block_on(
                        interrupted_native_migration(&first, &second, rollback, interruption),
                    ),
                    ConnectionPair::MySql(first, second) => rt.block_on(
                        interrupted_native_migration(&first, &second, rollback, interruption),
                    ),
                    _ => unreachable!("native drivers selected"),
                }
            }
            for before_unlock in [false, true] {
                match open_connection_pair(&cx, &rt, &driver).unwrap() {
                    ConnectionPair::Postgres(first, second) => rt.block_on(
                        cancelled_native_migration(&first, &second, rollback, before_unlock),
                    ),
                    ConnectionPair::MySql(first, second) => rt.block_on(
                        cancelled_native_migration(&first, &second, rollback, before_unlock),
                    ),
                    _ => unreachable!("native drivers selected"),
                }
            }
        }
    }
}

#[test]
fn migration_runner_works_on_every_available_driver() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &Migrations);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
}

struct DependentObjectRebuilds;

impl Scenario for DependentObjectRebuilds {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let q = |name: &str| Dialect::Sqlite.quote_identifier(name);
        for case in [
            "success",
            "late failure",
            "column layout",
            "unique layout",
            "invalid view",
            "temp table",
            "temp view",
            "temp trigger",
        ] {
            let context = format!("{}: dependent rebuild: {case}", driver.name());
            let items = unique_table("e2e_dep_items");
            let audit = unique_table("e2e_dep_audit");
            let source = unique_table("e2e_dep_source");
            let view = unique_table("e2e_dep_view");
            let nested = unique_table("e2e_dep_nested");
            let history = unique_table("e2e_dep_history");
            let trigger = format!("{items};audit");
            let view_trigger = format!("{view}_insert");
            let external_trigger = format!("{source}_insert");
            let temporary = unique_table("e2e_dep_temp");
            let qi = q(&items);
            let qa = q(&audit);
            let qs = q(&source);
            let qv = q(&view);
            let qn = q(&nested);
            let qt = q(&trigger);
            let has_triggers = case != "invalid view";
            let unique = if case == "unique layout" {
                " UNIQUE"
            } else {
                ""
            };

            for sql in [
                "PRAGMA foreign_keys=ON".to_string(),
                format!(
                    "CREATE TABLE {qi} (id INTEGER PRIMARY KEY, name TEXT{unique}, obsolete TEXT)"
                ),
                format!("CREATE TABLE {qa} (id INTEGER PRIMARY KEY, name TEXT)"),
                format!("CREATE TABLE {qs} (id INTEGER PRIMARY KEY)"),
                format!(
                    "CREATE VIEW {qv} AS SELECT id, {} AS name FROM {qi}",
                    if has_triggers { "name" } else { "obsolete" }
                ),
                format!("CREATE VIEW {qn} AS SELECT id, name FROM {qv}"),
                format!("INSERT INTO {qi} VALUES (1, 'seed', 'old')"),
            ] {
                expect_outcome(conn.execute(cx, &sql, &[]).await, &context);
            }
            let audit_definition = |prefix: &str| {
                format!(
                    "CREATE TRIGGER {qt} AFTER INSERT ON {qi} BEGIN \
                     INSERT INTO {qa} VALUES (NEW.id, CASE WHEN NEW.name IS NULL \
                     THEN 'null;value' ELSE '{prefix}' || NEW.name END); \
                     UPDATE {qa} SET name = name || ';done' WHERE id = NEW.id; END"
                )
            };
            if has_triggers {
                for sql in [
                    audit_definition("initial:"),
                    format!(
                        "CREATE TRIGGER {} INSTEAD OF INSERT ON {qv} BEGIN \
                         INSERT INTO {qi}(id, name) VALUES (NEW.id, NEW.name); END",
                        q(&view_trigger)
                    ),
                    format!(
                        "CREATE TRIGGER {} AFTER INSERT ON {qs} BEGIN \
                         INSERT INTO {qi}(id, name) VALUES (NEW.id, 'external'); END",
                        q(&external_trigger)
                    ),
                ] {
                    expect_outcome(conn.execute(cx, &sql, &[]).await, &context);
                }
            }
            let table = expect_outcome(
                Introspector::new(Dialect::Sqlite)
                    .table_info(cx, conn, &items)
                    .await,
                &context,
            );
            let operation = match case {
                "column layout" | "invalid view" => SchemaOperation::DropColumn {
                    table: items.clone(),
                    column: "obsolete".into(),
                    table_info: Some(table.clone()),
                },
                "unique layout" => SchemaOperation::DropUnique {
                    table: items.clone(),
                    name: table.unique_constraints[0].name.clone().unwrap(),
                    table_info: Some(table.clone()),
                },
                _ => default_rebuild(table.clone()),
            };
            let ddl = generator_for_dialect(Dialect::Sqlite);
            let mut migration =
                Migration::from_operations(&[operation], &*ddl, "dependent objects");
            migration.id = "0001_dependents".into();
            if case == "success" {
                let mut after_default = table.clone();
                after_default
                    .columns
                    .iter_mut()
                    .find(|column| column.name == "name")
                    .unwrap()
                    .default = Some("'new default'".into());
                let second = Migration::from_operations(
                    &[SchemaOperation::AlterColumnNullable {
                        table: items.clone(),
                        column: after_default.column("name").unwrap().clone(),
                        from_nullable: true,
                        to_nullable: false,
                        table_info: Some(after_default),
                    }],
                    &*ddl,
                    "second dependent rebuild",
                );
                // Objects must be restored between groups. Changing the trigger
                // here also proves the next group captures live definitions.
                migration.up.push_str(&format!(
                    "\nINSERT INTO {qv}(id, name) VALUES (2, 'middle');\n\
                     DROP TRIGGER {qt};\n{};\n{}",
                    audit_definition("updated:"),
                    second.up
                ));
                migration.down = format!("{}\n{}", second.down, migration.down);
            } else if case == "late failure" {
                migration.up.push_str(&format!(
                    "\nINSERT INTO {} VALUES (1);",
                    q(&unique_table("e2e_dep_missing"))
                ));
            }
            let temporary_sql = match case {
                // The TEMP table deliberately shadows the main rebuild target.
                "temp table" => Some(format!("CREATE TEMP TABLE {qi}(id INTEGER PRIMARY KEY)")),
                "temp view" => Some(format!(
                    "CREATE TEMP VIEW {} AS SELECT * FROM main.{qi}",
                    q(&temporary)
                )),
                "temp trigger" => Some(format!(
                    "CREATE TEMP TRIGGER {} AFTER INSERT ON main.{qi} BEGIN SELECT NEW.id; END",
                    q(&temporary)
                )),
                _ => None,
            };
            if let Some(sql) = temporary_sql {
                expect_outcome(conn.execute(cx, &sql, &[]).await, &context);
            }
            let runner = MigrationRunner::new(vec![migration]).table_name(&history);
            expect_outcome(runner.init(cx, conn).await, &context);
            let tables = [
                format!("main.{qi}"),
                format!("main.{qa}"),
                format!("main.{qs}"),
                format!("main.{}", q(&history)),
            ];
            let table_refs: Vec<_> = tables.iter().map(String::as_str).collect();
            let before = sqlite_rebuild_snapshot(cx, conn, &table_refs).await;
            let temp_before = expect_outcome(
                conn.query(
                    cx,
                    "SELECT type, name, sql FROM sqlite_temp_master ORDER BY type, name",
                    &[],
                )
                .await,
                &context,
            )
            .into_iter()
            .map(|row| format!("{:?}", row.iter().collect::<Vec<_>>()))
            .collect::<Vec<_>>();

            if case == "success" {
                expect_outcome(runner.migrate(cx, conn).await, &context);
                let migrated = expect_outcome(
                    Introspector::new(Dialect::Sqlite)
                        .table_info(cx, conn, &items)
                        .await,
                    &context,
                );
                let name = migrated.column("name").unwrap();
                assert_eq!(name.default.as_deref(), Some("'new default'"), "{context}");
                assert!(
                    !name.nullable,
                    "{context}: up migration changes nullability"
                );
                for sql in [
                    format!("INSERT INTO {qs} VALUES (3)"),
                    format!("INSERT INTO {qv}(id, name) VALUES (4, 'through view')"),
                ] {
                    expect_outcome(conn.execute(cx, &sql, &[]).await, &context);
                }
                let rows = expect_outcome(
                    conn.query(cx, &format!("SELECT name FROM {qa} ORDER BY id"), &[])
                        .await,
                    &context,
                );
                let names: Vec<String> = rows.iter().map(|row| row.get_as(0).unwrap()).collect();
                assert_eq!(
                    names,
                    [
                        "initial:middle;done",
                        "updated:external;done",
                        "updated:through view;done"
                    ],
                    "{context}"
                );
                let rows = expect_outcome(
                    conn.query(cx, &format!("SELECT id FROM {qn} ORDER BY id"), &[])
                        .await,
                    &context,
                );
                assert_eq!(
                    rows.iter()
                        .map(|row| row.get_as::<i64>(0).unwrap())
                        .collect::<Vec<_>>(),
                    [1, 2, 3, 4],
                    "{context}"
                );
                expect_outcome(runner.rollback(cx, conn).await, &context);
                let restored = expect_outcome(
                    Introspector::new(Dialect::Sqlite)
                        .table_info(cx, conn, &items)
                        .await,
                    &context,
                );
                let name = restored.column("name").unwrap();
                assert_eq!(
                    name.default, None,
                    "{context}: down migration restores default"
                );
                assert!(
                    name.nullable,
                    "{context}: down migration restores nullability"
                );
                expect_outcome(
                    conn.execute(cx, &format!("INSERT INTO {qs} VALUES (5)"), &[])
                        .await,
                    &context,
                );
                let rows = expect_outcome(
                    conn.query(cx, &format!("SELECT name FROM {qa} WHERE id=5"), &[])
                        .await,
                    &context,
                );
                assert_eq!(
                    rows[0].get_as::<String>(0).unwrap(),
                    "updated:external;done",
                    "{context}: trigger survives down migration"
                );
            } else {
                assert!(
                    matches!(runner.migrate(cx, conn).await, Outcome::Err(_)),
                    "{context}: unsafe or failing rebuild must not commit"
                );
                assert_eq!(
                    sqlite_rebuild_snapshot(cx, conn, &table_refs).await,
                    before,
                    "{context}: original schema, data and history restored"
                );
                let temp_after = expect_outcome(
                    conn.query(
                        cx,
                        "SELECT type, name, sql FROM sqlite_temp_master ORDER BY type, name",
                        &[],
                    )
                    .await,
                    &context,
                )
                .into_iter()
                .map(|row| format!("{:?}", row.iter().collect::<Vec<_>>()))
                .collect::<Vec<_>>();
                assert_eq!(
                    temp_after, temp_before,
                    "{context}: temporary objects retained"
                );
            }
            assert_eq!(sqlite_foreign_keys(cx, conn).await, 1, "{context}");
            let tx = expect_outcome(conn.begin(cx).await, &context);
            expect_outcome(tx.rollback(cx).await, &context);
            let temp_drop = match case {
                "temp table" => Some(format!("DROP TABLE temp.{qi}")),
                "temp view" => Some(format!("DROP VIEW temp.{}", q(&temporary))),
                "temp trigger" => Some(format!("DROP TRIGGER temp.{}", q(&temporary))),
                _ => None,
            };
            if let Some(sql) = temp_drop {
                expect_outcome(conn.execute(cx, &sql, &[]).await, &context);
            }
            for sql in [
                format!("DROP VIEW {qn}"),
                format!("DROP VIEW {qv}"),
                format!("DROP TABLE {qs}"),
                format!("DROP TABLE {qi}"),
                format!("DROP TABLE {qa}"),
                format!("DROP TABLE {}", q(&history)),
            ] {
                expect_outcome(conn.execute(cx, &sql, &[]).await, &context);
            }
        }
    }
}

#[test]
fn sqlite_rebuild_preserves_live_triggers_and_views_or_rolls_back() {
    let cx = Cx::for_testing();
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Sqlite)
        .collect();
    let ran = run_on_drivers(&cx, &drivers, &DependentObjectRebuilds);
    assert_eq!(ran.len(), 3, "{ran:?}");
}

#[test]
fn quoted_sqlite_migration_history_stays_in_main_under_temp_shadowing() {
    let runtime = asupersync::runtime::RuntimeBuilder::current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let cx = Cx::for_testing();
        let conn = sqlmodel_sqlite::SqliteConnection::open_memory().unwrap();
        let name = "history.\"select";
        let quoted = Dialect::Sqlite.quote_identifier(name);
        expect_outcome(
            conn.execute(
                &cx,
                &format!("CREATE TEMP TABLE {quoted}(sentinel INTEGER)"),
                &[],
            )
            .await,
            "temporary history decoy",
        );
        expect_outcome(
            conn.execute(&cx, &format!("INSERT INTO temp.{quoted} VALUES (41)"), &[])
                .await,
            "temporary history sentinel",
        );
        let migration = Migration::new(
            "001",
            "quoted history",
            "CREATE TABLE main.payload(id INTEGER)",
            "DROP TABLE main.payload",
        );
        let qualified =
            MigrationRunner::new(vec![migration.clone()]).table_name(format!("main.{quoted}"));
        let local = MigrationRunner::new(vec![migration]).table_name(&quoted);
        assert_eq!(
            expect_outcome(qualified.migrate(&cx, &conn).await, "qualified apply"),
            ["001"]
        );
        let rows = expect_outcome(
            conn.query(&cx, &format!("SELECT id FROM main.{quoted}"), &[])
                .await,
            "physical history rows",
        );
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "001");
        assert!(
            expect_outcome(local.migrate(&cx, &conn).await, "unqualified idempotence").is_empty()
        );
        assert_eq!(
            expect_outcome(local.rollback(&cx, &conn).await, "unqualified rollback").as_deref(),
            Some("001")
        );
        let rows = expect_outcome(
            conn.query(&cx, &format!("SELECT sentinel FROM temp.{quoted}"), &[])
                .await,
            "temporary history unchanged",
        );
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 41);
        assert_eq!(
            expect_outcome(qualified.status(&cx, &conn).await, "qualified status")[0].1,
            MigrationStatus::Pending
        );
    });
}

#[test]
fn generated_sqlite_rebuild_preserves_namespace_boundaries() {
    let rt = asupersync::runtime::RuntimeBuilder::current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        let cx = Cx::for_testing();
        for (setup, read) in [
            ("DROP TABLE main.items; CREATE TEMP TABLE Items AS SELECT 41 AS id, 7 AS obsolete", "SELECT id FROM temp.Items"),
            ("DROP TABLE main.items; CREATE TABLE aux.items AS SELECT 42 AS id, 7 AS obsolete", "SELECT id FROM aux.items"),
            ("CREATE TEMP TABLE ITEMS AS SELECT 43 AS id, 7 AS obsolete", "SELECT id FROM main.items UNION ALL SELECT id FROM temp.items"),
            ("CREATE TEMP TABLE __SqlModel_New_Items_Drop_Obsolete AS SELECT 44 AS id", "SELECT id FROM main.items UNION ALL SELECT id FROM temp.__sqlmodel_new_items_drop_obsolete"),
            ("CREATE TEMP VIEW __SqlModel_New_Items_Drop_Obsolete AS SELECT 45 AS id", "SELECT id FROM main.items UNION ALL SELECT id FROM temp.__sqlmodel_new_items_drop_obsolete"),
            ("", "SELECT id FROM main.items"),
        ] {
            let conn = sqlmodel_sqlite::SqliteConnection::open_memory().unwrap();
            for sql in [
                "ATTACH ':memory:' AS aux",
                "PRAGMA ignore_check_constraints=ON",
                "CREATE TABLE main.items (id INTEGER PRIMARY KEY AUTOINCREMENT, obsolete INTEGER)",
                "INSERT INTO main.items VALUES (1, 7), (100, 7)",
                "DELETE FROM main.items WHERE id = 100",
                // A TEMP allocator may exist even when neither physical name is shadowed.
                "CREATE TEMP TABLE allocator (id INTEGER PRIMARY KEY AUTOINCREMENT)",
                "INSERT INTO temp.allocator VALUES (70)",
            ] {
                expect_outcome(conn.execute(&cx, sql, &[]).await, sql);
            }
            let snapshot = expect_outcome(Introspector::new(Dialect::Sqlite).table_info(&cx, &conn, "items").await, "snapshot main.items");
            let op = SchemaOperation::DropColumn {
                table: "items".into(), column: "obsolete".into(), table_info: Some(snapshot),
            };
            let plan = generator_for_dialect(Dialect::Sqlite).generate(&op);
            for sql in setup.split(';').filter(|s| !s.is_empty()) {
                expect_outcome(conn.execute(&cx, sql, &[]).await, sql);
            }
            let ids = |rows: Vec<Row>| rows.iter().map(|r| r.get_as::<i64>(0).unwrap()).collect::<Vec<_>>();
            let before = ids(expect_outcome(conn.query(&cx, read, &[]).await, read));
            let mut failed = false;
            for sql in plan {
                match conn.execute(&cx, &sql, &[]).await {
                    Outcome::Ok(_) => {}
                    Outcome::Err(_) => { failed = true; break; }
                    other => panic!("unexpected rebuild outcome for {sql}: {other:?}"),
                }
            }
            assert_eq!(failed, !setup.is_empty(), "{setup}");
            assert_eq!(ids(expect_outcome(conn.query(&cx, read, &[]).await, read)), before);
            if failed {
                // Check before rolling back: the guard must fire before writing either table.
                let replacements = expect_outcome(conn.query(&cx, "SELECT name FROM main.sqlite_master WHERE name = '__sqlmodel_new_items_drop_obsolete'", &[]).await, "check main replacement");
                assert!(replacements.is_empty(), "{setup}");
                expect_outcome(conn.execute(&cx, "ROLLBACK", &[]).await, "rollback rejected rebuild");
            } else {
                expect_outcome(conn.execute(&cx, "INSERT INTO main.items DEFAULT VALUES", &[]).await, "allocate after rebuild");
                assert_eq!(ids(expect_outcome(conn.query(&cx, "SELECT id FROM main.items ORDER BY id", &[]).await, "verify sequence")), [1, 101]);
                assert_eq!(ids(expect_outcome(conn.query(&cx, "SELECT seq FROM temp.sqlite_sequence WHERE name='allocator'", &[]).await, "verify TEMP allocator")), [70]);
            }
        }
    });
}
