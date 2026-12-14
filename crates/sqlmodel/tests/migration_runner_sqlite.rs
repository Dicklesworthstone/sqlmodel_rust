#![cfg(feature = "c-sqlite-tests")]

//! `MigrationRunner` against a real SQLite database.
//!
//! Until this test existed the runner had only SQL-string unit tests; nothing
//! ever executed `init`/`migrate`/`rollback` against a database. Writing it
//! surfaced a real defect (the runner hard-coded PostgreSQL `$n` placeholders
//! when recording migrations, which cannot work on MySQL), so this file also
//! asserts the tracking rows through raw SQL rather than through the runner.

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Cx, Outcome};

use sqlmodel::prelude::*;
use sqlmodel_schema::MigrationStatus;
use sqlmodel_sqlite::SqliteConnection;

fn unwrap_outcome<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(v) => v,
        Outcome::Err(e) => panic!("unexpected error: {e}"),
        Outcome::Cancelled(r) => panic!("cancelled: {r:?}"),
        Outcome::Panicked(p) => panic!("panicked: {p:?}"),
    }
}

#[derive(sqlmodel::Model)]
#[sqlmodel(table = "tickets")]
struct IndexedTicket {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(index = "by_queue_status", column = "queue_id")]
    queue: i64,
    #[sqlmodel(sa_column(index))]
    assignee: String,
    #[sqlmodel(sa_column(index = "by_queue_status"))]
    status: String,
}

#[test]
fn composite_model_index_round_trips_and_repairs_a_shortened_index() {
    use sqlmodel_schema::{
        Dialect, Introspector, SchemaBuilder, SqliteDdlGenerator, diff::schema_diff,
        expected_schema,
    };

    for dialect in [Dialect::Postgres, Dialect::Mysql] {
        let q = |name| dialect.quote_identifier(name);
        let expected = format!(
            "{} ON {} ({}, {})",
            q("by_queue_status"),
            q("tickets"),
            q("queue_id"),
            q("status")
        );
        let batch = SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<IndexedTicket>()
            .build();
        assert_eq!(batch.len(), 3);
        assert!(batch[1].contains(&expected), "{}", batch[1]);
    }

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let inspector = Introspector::new(Dialect::Sqlite);
        let expected = expected_schema::<IndexedTicket>(Dialect::Sqlite);
        let indexes = &expected.tables["tickets"].indexes;
        assert_eq!(indexes.len(), 2);
        assert_eq!(indexes[0].columns, ["queue_id", "status"]);
        assert_eq!(indexes[1].name, "ix_tickets_assignee");

        for sql in SchemaBuilder::new().create_table::<IndexedTicket>().build() {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        assert!(schema_diff(&actual, &expected).is_empty());

        for sql in [
            "DROP INDEX by_queue_status",
            "CREATE INDEX by_queue_status ON tickets(queue_id)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let before = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        let changes = schema_diff(&before, &expected);
        let migration = Migration::from_operations(
            &changes.operations,
            &SqliteDdlGenerator,
            "repair ticket index",
        );
        let runner = MigrationRunner::new(vec![migration]);
        unwrap_outcome(runner.migrate(&cx, &conn).await);
        let actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        assert!(schema_diff(&actual, &expected).is_empty());
        unwrap_outcome(runner.rollback(&cx, &conn).await);
        let actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        assert!(schema_diff(&actual, &before).is_empty());
    });
}

#[test]
fn related_table_renames_preserve_populated_rows_in_both_directions() {
    use sqlmodel_schema::{Dialect, Introspector, SqliteDdlGenerator, diff::{SchemaOperation, schema_diff}};

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let target = SqliteConnection::open_memory().unwrap();
        for (db, node, edge, note) in [
            (&conn, "nodes_old", "edges_old", "notes_old"),
            (&target, "nodes", "edges", "notes"),
        ] {
            for sql in [
                "PRAGMA foreign_keys = ON".to_owned(),
                format!("CREATE TABLE {node}(id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES {node}(id))"),
                format!("CREATE TABLE {edge}(id INTEGER PRIMARY KEY, node_id INTEGER REFERENCES {node}(id))"),
                format!("CREATE TABLE {note}(id INTEGER PRIMARY KEY, edge_id INTEGER REFERENCES {edge}(id))"),
                format!("CREATE TABLE bookmarks(id INTEGER PRIMARY KEY, note_id INTEGER REFERENCES {note}(id))"),
            ] {
                unwrap_outcome(db.execute(&cx, &sql, &[]).await);
            }
        }
        for sql in [
            "INSERT INTO nodes_old VALUES(1,NULL),(2,1)",
            "INSERT INTO edges_old VALUES(3,2)",
            "INSERT INTO notes_old VALUES(4,3)",
            "INSERT INTO bookmarks VALUES(5,4)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let inspector = Introspector::new(Dialect::Sqlite);
        let before = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        let after = unwrap_outcome(inspector.introspect_all(&cx, &target).await);
        let changes = schema_diff(&before, &after);
        assert_eq!(changes.operations.len(), 3, "{:?}", changes.operations);
        assert!(changes.operations.iter().all(|op| matches!(op, SchemaOperation::RenameTable { .. })));
        let migration = Migration::from_operations(&changes.operations, &SqliteDdlGenerator, "rename graph");
        let runner = MigrationRunner::new(vec![migration]);
        for forward in [true, false] {
            let suffix = if forward {
                unwrap_outcome(runner.migrate(&cx, &conn).await);
                ""
            } else {
                unwrap_outcome(runner.rollback(&cx, &conn).await);
                "_old"
            };
            let sql = format!("SELECT n.parent_id FROM bookmarks b JOIN notes{suffix} t ON t.id=b.note_id JOIN edges{suffix} e ON e.id=t.edge_id JOIN nodes{suffix} n ON n.id=e.node_id WHERE b.id=5");
            let rows = unwrap_outcome(conn.query(&cx, &sql, &[]).await);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
            assert!(unwrap_outcome(conn.query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
            let mut actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
            actual.tables.remove("_sqlmodel_migrations");
            assert!(schema_diff(&actual, if forward { &after } else { &before }).is_empty());
        }
    });
}

#[test]
fn migrations_rename_mutually_referencing_populated_tables_without_recreation() {
    use sqlmodel_schema::{
        Dialect, Introspector, SqliteDdlGenerator,
        diff::{SchemaOperation, schema_diff},
    };

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let target = SqliteConnection::open_memory().unwrap();
        for (db, prefix) in [(&conn, "legacy_"), (&target, "")] {
            for sql in [
                "PRAGMA foreign_keys=ON".to_owned(),
                format!("CREATE TABLE {prefix}teams(id INTEGER PRIMARY KEY, captain INTEGER REFERENCES {prefix}players(id))"),
                format!("CREATE TABLE {prefix}players(id INTEGER PRIMARY KEY, team INTEGER REFERENCES {prefix}teams(id))"),
                format!("CREATE TABLE fixtures(id INTEGER PRIMARY KEY, host INTEGER REFERENCES {prefix}teams(id))"),
            ] {
                unwrap_outcome(db.execute(&cx, &sql, &[]).await);
            }
        }
        for sql in [
            "INSERT INTO legacy_teams VALUES(11,NULL)",
            "INSERT INTO legacy_players VALUES(19,11)",
            "UPDATE legacy_teams SET captain=19 WHERE id=11",
            "INSERT INTO fixtures VALUES(3,11)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let inspector = Introspector::new(Dialect::Sqlite);
        let before = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        let after = unwrap_outcome(inspector.introspect_all(&cx, &target).await);
        let changes = schema_diff(&before, &after);
        assert_eq!(changes.operations.len(), 2);
        assert!(changes.operations.iter().all(|op| matches!(op, SchemaOperation::RenameTable { .. })));
        let migration = Migration::from_operations(&changes.operations, &SqliteDdlGenerator, "rename teams and players");
        let runner = MigrationRunner::new(vec![migration]);
        for (prefix, wanted) in [("", &after), ("legacy_", &before)] {
            if prefix.is_empty() {
                unwrap_outcome(runner.migrate(&cx, &conn).await);
            } else {
                unwrap_outcome(runner.rollback(&cx, &conn).await);
            }
            let sql = format!("SELECT p.id FROM fixtures f JOIN {prefix}teams t ON f.host=t.id JOIN {prefix}players p ON t.captain=p.id AND p.team=t.id WHERE f.id=3");
            let rows = unwrap_outcome(conn.query(&cx, &sql, &[]).await);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 19);
            assert!(unwrap_outcome(conn.query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
            let actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
            assert!(schema_diff(&actual, wanted).is_empty());
        }
    });
}

#[test]
fn version_targets_bound_apply_and_preflight_the_full_rollback_range() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let defs = migrations();
        let first = defs[0].id.clone();
        let second = defs[1].id.clone();
        let third = defs[2].id.clone();
        let runner = MigrationRunner::new(defs.clone());
        assert!(matches!(runner.migrate_through(&cx, &conn, "absent").await, Outcome::Err(_)));
        assert!(!table_exists(&cx, &conn, "_sqlmodel_migrations").await);
        assert_eq!(unwrap_outcome(runner.migrate_through(&cx, &conn, &second).await), [first.clone(), second.clone()]);
        assert!(!table_exists(&cx, &conn, "gadgets").await);
        assert!(matches!(runner.rollback_to(&cx, &conn, &third).await, Outcome::Err(_)));
        assert_eq!(unwrap_outcome(runner.migrate(&cx, &conn).await), [third.clone()]);
        assert!(unwrap_outcome(runner.migrate_through(&cx, &conn, &first).await).is_empty());
        unwrap_outcome(conn.execute(&cx, "UPDATE _sqlmodel_migrations SET applied_at=10", &[]).await);

        // The newest DOWN would drop gadgets. Detect the changed middle DOWN
        // before any SQL from the planned range is dispatched.
        let mut edited = defs.clone();
        edited[1].down.push_str("; SELECT 1");
        assert!(matches!(MigrationRunner::new(edited).rollback_to(&cx, &conn, &first).await, Outcome::Err(_)));
        let partial = MigrationRunner::new(vec![defs[0].clone(), defs[2].clone()]);
        assert!(matches!(partial.rollback_to(&cx, &conn, &first).await, Outcome::Err(_)));
        assert!(table_exists(&cx, &conn, "gadgets").await);
        assert_eq!(recorded_ids(&cx, &conn, "_sqlmodel_migrations").await.len(), 3);

        assert_eq!(unwrap_outcome(runner.rollback_to(&cx, &conn, &first).await), [third.clone(), second.clone()]);
        assert!(!table_exists(&cx, &conn, "gadgets").await);
        assert!(unwrap_outcome(conn.query(&cx, "SELECT id FROM widgets", &[]).await).is_empty());
        assert!(unwrap_outcome(runner.rollback_to(&cx, &conn, &first).await).is_empty());
        assert_eq!(unwrap_outcome(runner.migrate_through(&cx, &conn, &third).await), [second, third]);
    });
}

fn migrations() -> Vec<Migration> {
    vec![
        Migration::new(
            "0001_create_widgets",
            "create widgets",
            "CREATE TABLE widgets (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "DROP TABLE widgets",
        ),
        Migration::new(
            "0002_seed_widgets",
            "seed one widget",
            "INSERT INTO widgets (id, name) VALUES (1, 'gear')",
            "DELETE FROM widgets WHERE id = 1",
        ),
        Migration::new(
            "0003_create_gadgets",
            "create gadgets",
            "CREATE TABLE gadgets (id INTEGER PRIMARY KEY, widget_id INTEGER NOT NULL REFERENCES widgets(id))",
            "DROP TABLE gadgets",
        ),
    ]
}

async fn table_exists(cx: &Cx, conn: &SqliteConnection, table: &str) -> bool {
    let rows = unwrap_outcome(
        conn.query(
            cx,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            &[Value::Text(table.to_string())],
        )
        .await,
    );
    rows[0].get_as::<i64>(0).unwrap() == 1
}

async fn recorded_ids(cx: &Cx, conn: &SqliteConnection, table: &str) -> Vec<String> {
    let rows = unwrap_outcome(
        conn.query(cx, &format!("SELECT id FROM {table} ORDER BY id"), &[])
            .await,
    );
    rows.iter()
        .map(|r| r.get_as::<String>(0).unwrap())
        .collect()
}

#[test]
fn sqlite_column_collation_rebuild_preserves_fixed_keys_generated_values_and_live_objects() {
    use sqlmodel_schema::{
        Dialect, Introspector, SqliteDdlGenerator,
        diff::{SchemaOperation, schema_diff},
    };

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "PRAGMA foreign_keys = ON;
             CREATE TABLE registry(
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               code TEXT COLLATE BINARY NOT NULL,
               slug TEXT GENERATED ALWAYS AS (lower(code)) STORED,
               UNIQUE(code COLLATE BINARY)
             );
             CREATE INDEX registry_order ON registry(code COLLATE RTRIM);
             CREATE TABLE registry_events(code TEXT);
             CREATE VIEW registry_view AS SELECT id,code,slug FROM registry;
             CREATE TRIGGER registry_updated AFTER UPDATE OF code ON registry
               BEGIN INSERT INTO registry_events VALUES(NEW.code); END;
             INSERT INTO registry(id,code) VALUES(1,'Alpha'),(2,'alpha'),(40,'removed');
             DELETE FROM registry WHERE id=40;"
        ).unwrap();
        let inspector = Introspector::new(Dialect::Sqlite);
        let before = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        let mut expected = before.clone();
        expected.tables.get_mut("registry").unwrap().columns[1].sqlite_collation = Some("NOCASE".into());
        let changes = schema_diff(&before, &expected);
        assert!(matches!(changes.operations.as_slice(), [SchemaOperation::AlterSqliteColumnCollation { .. }]));
        let migration = Migration::from_operations(&changes.operations, &SqliteDdlGenerator, "compare registry codes without case");
        let runner = MigrationRunner::new(vec![migration]);
        for (forward, matches) in [(true, 2_i64), (false, 0_i64)] {
            if forward { unwrap_outcome(runner.migrate(&cx, &conn).await); }
            else { unwrap_outcome(runner.rollback(&cx, &conn).await); }
            let rows = unwrap_outcome(conn.query(&cx, "SELECT COUNT(*) FROM registry_view WHERE code='ALPHA'", &[]).await);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), matches);
            let rows = unwrap_outcome(conn.query(&cx, "SELECT id,code,slug FROM registry_view ORDER BY id", &[]).await);
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
            assert_eq!(rows[0].get_as::<String>(1).unwrap(), "Alpha");
            assert_eq!(rows[1].get_as::<String>(1).unwrap(), "alpha");
            assert!(rows.iter().all(|row| row.get_as::<String>(2).unwrap() == "alpha"));

            // A redundant explicit BINARY key remains fixed through both
            // rebuilds. The ordinary column comparisons can still be NOCASE.
            conn.execute_raw("SAVEPOINT probe; INSERT INTO registry(code) VALUES('ALPHA'); UPDATE registry SET code='Beta' WHERE id=1").unwrap();
            let rows = unwrap_outcome(conn.query(&cx, "SELECT id FROM registry WHERE code='ALPHA' COLLATE BINARY", &[]).await);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 41);
            let rows = unwrap_outcome(conn.query(&cx, "SELECT code FROM registry_events", &[]).await);
            assert_eq!(rows[0].get_as::<String>(0).unwrap(), "Beta");
            conn.execute_raw("ROLLBACK TO probe; RELEASE probe").unwrap();

            let mut actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
            actual.tables.remove("_sqlmodel_migrations");
            assert!(schema_diff(&actual, if forward { &expected } else { &before }).is_empty());
            assert_eq!(actual.tables["registry"].unique_constraints[0].sqlite_key_collations, [Some("BINARY".into())]);
            assert!(unwrap_outcome(conn.query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
        }
    });
}

#[test]
fn sqlite_column_collation_failures_restore_rows_schema_history_and_foreign_keys() {
    use sqlmodel_schema::{Dialect, Introspector, SqliteDdlGenerator, diff::schema_diff};

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            for foreign_key_case in [false, true] {
                let conn = SqliteConnection::open_memory().unwrap();
                conn.execute_raw("PRAGMA foreign_keys=ON").unwrap();
                if foreign_key_case {
                    conn.execute_raw(
                    "CREATE TABLE codes(id INTEGER PRIMARY KEY, code TEXT COLLATE NOCASE UNIQUE);
                     CREATE TABLE references_to_codes(code TEXT REFERENCES codes(code));
                     INSERT INTO codes VALUES(1,'Alpha');
                     INSERT INTO references_to_codes VALUES('alpha');"
                ).unwrap();
                } else {
                    conn.execute_raw(
                    "CREATE TABLE codes(id INTEGER PRIMARY KEY, code TEXT COLLATE BINARY UNIQUE);
                     INSERT INTO codes VALUES(1,'Alpha'),(2,'alpha');"
                ).unwrap();
                }
                let inspector = Introspector::new(Dialect::Sqlite);
                let before = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
                let mut expected = before.clone();
                expected.tables.get_mut("codes").unwrap().columns[1].sqlite_collation =
                    Some(if foreign_key_case { "BINARY" } else { "NOCASE" }.into());
                let changes = schema_diff(&before, &expected);
                let migration = Migration::from_operations(
                    &changes.operations,
                    &SqliteDdlGenerator,
                    "change code comparisons",
                );
                let runner = MigrationRunner::new(vec![migration]);
                let result = runner.migrate(&cx, &conn).await;
                assert!(matches!(&result, Outcome::Err(_)), "{result:?}");
                let rows = unwrap_outcome(
                    conn.query(&cx, "SELECT code FROM codes ORDER BY id", &[])
                        .await,
                );
                let values: Vec<_> = rows
                    .iter()
                    .map(|row| row.get_as::<String>(0).unwrap())
                    .collect();
                assert_eq!(
                    values,
                    if foreign_key_case {
                        vec!["Alpha"]
                    } else {
                        vec!["Alpha", "alpha"]
                    }
                );
                assert!(
                    recorded_ids(&cx, &conn, "_sqlmodel_migrations")
                        .await
                        .is_empty()
                );
                let mut actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
                actual.tables.remove("_sqlmodel_migrations");
                assert!(schema_diff(&actual, &before).is_empty());
                assert!(
                    unwrap_outcome(conn.query(&cx, "PRAGMA foreign_key_check", &[]).await)
                        .is_empty()
                );
                let rows = unwrap_outcome(conn.query(&cx, "PRAGMA foreign_keys", &[]).await);
                assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
            }
        });
}

#[test]
fn sqlite_rebuild_preserves_native_conflict_actions_and_refuses_lossy_copies() {
    use sqlmodel_schema::{Introspector, SqliteDdlGenerator, diff::SchemaOperation};

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE jobs (
               id INTEGER PRIMARY KEY ON CONFLICT REPLACE,
               tenant TEXT COLLATE NOCASE NOT NULL ON CONFLICT REPLACE DEFAULT 'unknown',
               code TEXT, state TEXT DEFAULT 'before',
               CONSTRAINT natural_key UNIQUE(tenant COLLATE NOCASE, code) ON CONFLICT IGNORE
             );
             INSERT INTO jobs VALUES(1, 'Town', '01', 'first'),(2, 'Town', '1', 'second');"
        ).unwrap();
        let source = unwrap_outcome(Introspector::new(Dialect::Sqlite).table_info(&cx, &conn, "jobs").await);
        let change = SchemaOperation::AlterColumnDefault {
            table: "jobs".into(), column: "state".into(),
            from_default: Some("'before'".into()), to_default: Some("'after'".into()),
            table_info: Some(source.clone()),
        };
        let migration = Migration::from_operations(&[change], &SqliteDdlGenerator, "change job default");
        assert!(migration.up.contains("ON CONFLICT IGNORE"), "{}", migration.up);
        assert!(migration.down.contains("ON CONFLICT IGNORE"), "{}", migration.down);

        // Previously exported SQL could omit the catalog policy. The runner
        // must roll such a rebuild back even after it has copied the rows.
        let old = Migration::new("stale", "old script", migration.up.replace(" ON CONFLICT IGNORE", "").replace("DROP TABLE main.", "DROP TABLE "), "");
        let stale = MigrationRunner::new(vec![old]).migrate(&cx, &conn).await;
        assert!(matches!(&stale, Outcome::Err(error) if error.to_string().contains("ON CONFLICT")), "{stale:?}");

        let runner = MigrationRunner::new(vec![migration]);
        for state in ["after", "before"] {
            if state == "after" { unwrap_outcome(runner.migrate(&cx, &conn).await); }
            else { unwrap_outcome(runner.rollback(&cx, &conn).await); }
            conn.execute_raw(
                "SAVEPOINT probe;
                 INSERT INTO jobs VALUES(3, 'town', '01', 'ignored');
                 INSERT INTO jobs(id,tenant,code) VALUES(1, NULL, 'replaced')"
            ).unwrap();
            let rows = unwrap_outcome(conn.query(&cx, "SELECT id,tenant,code,state FROM jobs ORDER BY id", &[]).await);
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].get_as::<String>(1).unwrap(), "unknown");
            assert_eq!(rows[0].get_as::<String>(2).unwrap(), "replaced");
            assert_eq!(rows[0].get_as::<String>(3).unwrap(), state);
            conn.execute_raw("ROLLBACK TO probe; RELEASE probe").unwrap();
        }

        let cast = SchemaOperation::AlterColumnType {
            table: "jobs".into(), column: "code".into(), from_type: "TEXT".into(), to_type: "INTEGER".into(),
            table_info: Some(source),
        };
        let collision = Migration::from_operations(&[cast], &SqliteDdlGenerator, "convert job code");
        let legacy = Migration::new("old_copy", "legacy conflict copy",
            collision.up.replace("INSERT OR ABORT INTO", "INSERT INTO").replace("DROP TABLE main.", "DROP TABLE "), "");
        for migration in [collision, legacy] {
            let result = MigrationRunner::new(vec![migration]).migrate(&cx, &conn).await;
            assert!(matches!(&result, Outcome::Err(error) if error.to_string().contains("UNIQUE")), "{result:?}");
        }
        let rows = unwrap_outcome(conn.query(&cx, "SELECT code FROM jobs ORDER BY id", &[]).await);
        assert_eq!(rows.iter().map(|row| row.get_as::<String>(0).unwrap()).collect::<Vec<_>>(), ["01", "1"]);
        assert!(recorded_ids(&cx, &conn, "_sqlmodel_migrations").await.is_empty());
    });
}

#[test]
fn ordinary_migrations_preserve_searchable_fts5_tables_and_their_storage() {
    use sqlmodel_schema::{Dialect, Introspector, SqliteDdlGenerator, SqliteModuleTable, diff::{schema_diff, SchemaOperation}};

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let desired = SqliteConnection::open_memory().unwrap();
        conn.execute_raw(
            "CREATE TABLE articles(id INTEGER PRIMARY KEY);
             CREATE TABLE search_archive_data(id INTEGER);
             CREATE VIRTUAL TABLE search USING fts5(content);
             INSERT INTO search(rowid,content) VALUES(9,'archived article'),(21,'new article');
             INSERT INTO articles VALUES(9);",
        ).unwrap();
        desired.execute_raw(
            "CREATE TABLE articles(id INTEGER PRIMARY KEY, created TEXT DEFAULT CURRENT_TIMESTAMP);
             CREATE TABLE search_archive_data(id INTEGER);",
        ).unwrap();
        let inspector = Introspector::new(Dialect::Sqlite);
        let before = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        let expected = unwrap_outcome(inspector.introspect_all(&cx, &desired).await);
        assert!(before.tables.contains_key("search_archive_data"));
        assert_eq!(before.sqlite_module_tables["search"], SqliteModuleTable::Virtual);
        assert_eq!(before.sqlite_module_tables["search_data"], SqliteModuleTable::Shadow);
        let discovered = unwrap_outcome(inspector.table_names(&cx, &conn).await);
        for name in before.sqlite_module_tables.keys() {
            assert!(discovered.contains(name));
            assert!(!before.tables.contains_key(name));
        }
        for name in ["SEARCH", "SEARCH_DATA"] {
            let mut conflicting = expected.clone();
            let mut ordinary = expected.tables["search_archive_data"].clone();
            ordinary.name = name.into();
            conflicting.tables.insert(name.into(), ordinary);
            assert!(matches!(schema_diff(&before, &conflicting).operations.as_slice(),
                [SchemaOperation::UnsupportedTableIdentity { .. }]));
        }
        let ops = schema_diff(&before, &expected).operations;
        assert_eq!(ops.len(), 1);
        let runner = MigrationRunner::new(vec![Migration::from_operations(&ops, &SqliteDdlGenerator, "date articles")]);
        unwrap_outcome(runner.migrate(&cx, &conn).await);
        let query = "SELECT rowid FROM search WHERE search MATCH 'archived' ORDER BY rowid";
        let hits = unwrap_outcome(conn.query(&cx, query, &[]).await);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].get_as::<i64>(0).unwrap(), 9);
        conn.execute_raw("INSERT INTO search(rowid, content) VALUES(35,'another archived article')").unwrap();
        unwrap_outcome(runner.rollback(&cx, &conn).await);
        let hits = unwrap_outcome(conn.query(&cx, query, &[]).await);
        assert_eq!(hits.iter().map(|row| row.get_as::<i64>(0).unwrap()).collect::<Vec<_>>(), [9, 35]);
        let after = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        assert_eq!(after.sqlite_module_tables, before.sqlite_module_tables);
        assert!(schema_diff(&after, &before).is_empty());
    });
}

#[test]
fn second_live_schema_diff_preserves_existing_migration_history() {
    use sqlmodel_schema::{
        Dialect, Introspector, SqliteDdlGenerator,
        diff::{DestructivePolicy, schema_diff},
    };
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for (tracking, reference) in [
            ("_sqlmodel_migrations", "_sqlmodel_migrations"),
            ("run.history", "main.\"Run.History\""),
        ] {
            let conn = SqliteConnection::open_memory().unwrap();
            let desired = SqliteConnection::open_memory().unwrap();
            let first = Migration::new("001", "create widgets",
                "CREATE TABLE widgets(id INTEGER PRIMARY KEY)", "DROP TABLE widgets");
            let configured = |migrations| MigrationRunner::new(migrations).table_name(reference);
            let previous = configured(vec![first.clone()]);
            unwrap_outcome(previous.migrate(&cx, &conn).await);
            unwrap_outcome(conn.execute(&cx, "INSERT INTO widgets VALUES (7)", &[]).await);
            unwrap_outcome(desired.execute(&cx,
                "CREATE TABLE widgets(id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL DEFAULT 1)", &[]).await);
            let introspector = Introspector::new(Dialect::Sqlite);
            let current = unwrap_outcome(introspector.introspect_all(&cx, &conn).await);
            let expected = unwrap_outcome(introspector.introspect_all(&cx, &desired).await);
            assert!(current.tables.keys().any(|name| name.eq_ignore_ascii_case(tracking)));
            let diff = if reference == "_sqlmodel_migrations" {
                schema_diff(&current, &expected)
            } else {
                previous.schema_diff(&current, &expected, DestructivePolicy::Warn).unwrap()
            };
            assert_eq!(diff.operations.len(), 1, "{:?}", diff.operations);
            let second = Migration::from_operations(&diff.operations, &SqliteDdlGenerator, "enable widgets");
            let second_id = second.id.clone();
            let runner = configured(vec![first, second]);
            assert_eq!(unwrap_outcome(runner.migrate(&cx, &conn).await), [second_id.clone()]);
            let table = format!("main.\"{tracking}\"");
            assert_eq!(recorded_ids(&cx, &conn, &table).await, ["001", second_id.as_str()]);
            let after = unwrap_outcome(introspector.introspect_all(&cx, &conn).await);
            assert!(runner.schema_diff(&after, &expected, DestructivePolicy::Warn).unwrap().is_empty());
            assert_eq!(unwrap_outcome(runner.rollback(&cx, &conn).await), Some(second_id));
            assert_eq!(recorded_ids(&cx, &conn, &table).await, ["001"]);
            let row = unwrap_outcome(conn.query_one(&cx, "SELECT id FROM widgets", &[]).await).unwrap();
            assert_eq!(row.get_as::<i64>(0).unwrap(), 7);
        }
    });
}

#[test]
fn schema_diff_backfills_clock_and_expression_defaults_on_existing_rows() {
    use sqlmodel_schema::{Dialect, Introspector, SqliteDdlGenerator, diff::schema_diff};

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let desired = SqliteConnection::open_memory().unwrap();
        let inspector = Introspector::new(Dialect::Sqlite);
        for (db, columns) in [
            (&conn, ""),
            (&desired, ", created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, token BLOB NOT NULL DEFAULT (randomblob(16))"),
        ] {
            let sql = format!("CREATE TABLE events (name TEXT DEFAULT (lower('READY')){columns})");
            unwrap_outcome(db.execute(&cx, &sql, &[]).await);
            unwrap_outcome(db.execute(&cx, "CREATE INDEX by_name ON events(name)", &[]).await);
        }
        unwrap_outcome(conn.execute(&cx, "INSERT INTO events(rowid) VALUES (-7), (80)", &[]).await);
        let before = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        let expected = unwrap_outcome(inspector.introspect_all(&cx, &desired).await);
        let changes = schema_diff(&before, &expected);
        let migration = Migration::from_operations(&changes.operations, &SqliteDdlGenerator, "backfill event defaults");
        let runner = MigrationRunner::new(vec![migration]);
        unwrap_outcome(runner.migrate(&cx, &conn).await);
        unwrap_outcome(conn.execute(&cx, "INSERT INTO events(rowid) VALUES (81)", &[]).await);
        let rows = unwrap_outcome(conn.query(&cx,
            "SELECT rowid FROM events WHERE name='ready' AND datetime(created_at) IS NOT NULL AND typeof(token)='blob' AND length(token)=16 ORDER BY rowid", &[]).await);
        assert_eq!(rows.iter().map(|row| row.get_as::<i64>(0).unwrap()).collect::<Vec<_>>(), [-7, 80, 81]);
        let row = unwrap_outcome(conn.query_one(&cx, "SELECT count(DISTINCT token) FROM events", &[]).await).unwrap();
        assert_eq!(row.get_as::<i64>(0).unwrap(), 3);
        let mut actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        assert!(schema_diff(&actual, &expected).is_empty());
        unwrap_outcome(runner.rollback(&cx, &conn).await);
        actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        assert!(schema_diff(&actual, &before).is_empty());
        let row = unwrap_outcome(conn.query_one(&cx, "SELECT count(*) FROM events INDEXED BY by_name WHERE name='ready'", &[]).await).unwrap();
        assert_eq!(row.get_as::<i64>(0).unwrap(), 3);

        // Reject an invalid backfill after an earlier successful addition
        // in the same migration, including its history record.
        let mut invalid = expected.clone();
        let token = invalid.tables.get_mut("events").unwrap().columns.last_mut().unwrap();
        token.default = Some("nullif(1, 1)".into());
        let changes = schema_diff(&before, &invalid);
        let failed = Migration::from_operations(&changes.operations, &SqliteDdlGenerator, "invalid backfill");
        let failed_runner = MigrationRunner::new(vec![failed]);
        assert!(matches!(failed_runner.migrate(&cx, &conn).await, Outcome::Err(_)));
        assert!(recorded_ids(&cx, &conn, "_sqlmodel_migrations").await.is_empty());
        let after = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        assert!(schema_diff(&after, &before).is_empty());
    });
}

#[test]
fn generated_column_additions_backfill_together_and_rollback_on_sqlite() {
    use sqlmodel_schema::{Dialect, Introspector, SqliteDdlGenerator, diff::schema_diff};

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let desired = SqliteConnection::open_memory().unwrap();
        for (db, columns) in [
            (&conn, "qty INT, price INT"),
            (&desired, "units INT, price INT, gross INT AS (net + fee) STORED, net INT AS (units * price), fee INT NOT NULL DEFAULT (1 + 2)"),
        ] {
            unwrap_outcome(db.execute(&cx, &format!("CREATE TABLE lines ({columns})"), &[]).await);
            unwrap_outcome(db.execute(&cx, "CREATE INDEX by_price ON lines(price)", &[]).await);
        }
        unwrap_outcome(desired.execute(&cx, "CREATE INDEX by_gross ON lines(gross)", &[]).await);
        unwrap_outcome(conn.execute(&cx, "INSERT INTO lines(rowid,qty,price) VALUES (-7,2,10),(80,3,20)", &[]).await);
        let inspector = Introspector::new(Dialect::Sqlite);
        let before = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        let expected = unwrap_outcome(inspector.introspect_all(&cx, &desired).await);
        let changes = schema_diff(&before, &expected);
        let migration = Migration::from_operations(&changes.operations, &SqliteDdlGenerator, "add computed prices");
        assert_eq!(migration.up.matches("BEGIN /* sqlmodel:sqlite-rebuild:v1 */").count(), 1);
        assert_eq!(migration.down.matches("BEGIN /* sqlmodel:sqlite-rebuild:v1 */").count(), 1);
        let runner = MigrationRunner::new(vec![migration]);
        unwrap_outcome(runner.migrate(&cx, &conn).await);
        let mut actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        assert!(schema_diff(&actual, &expected).is_empty());
        let prices = "SELECT rowid, gross FROM lines INDEXED BY by_gross ORDER BY rowid";
        let row_prices = |rows: Vec<sqlmodel_core::Row>| {
            rows.iter()
                .map(|r| (r.get_as::<i64>(0).unwrap(), r.get_as::<i64>(1).unwrap()))
                .collect::<Vec<_>>()
        };
        assert_eq!(row_prices(unwrap_outcome(conn.query(&cx, prices, &[]).await)), [(-7, 23), (80, 63)]);
        unwrap_outcome(conn.execute(&cx, "UPDATE lines SET units=5 WHERE rowid=-7", &[]).await);
        unwrap_outcome(conn.execute(&cx, "INSERT INTO lines(units, price, fee) VALUES (4, 5, 1)", &[]).await);
        assert_eq!(row_prices(unwrap_outcome(conn.query(&cx, prices, &[]).await)), [(-7, 53), (80, 63), (81, 21)]);
        unwrap_outcome(runner.rollback(&cx, &conn).await);
        actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await);
        assert!(schema_diff(&actual, &before).is_empty());
        let rows = unwrap_outcome(conn.query(&cx, "SELECT rowid, qty FROM lines INDEXED BY by_price ORDER BY rowid", &[]).await);
        assert_eq!(row_prices(rows), [(-7, 5), (80, 3), (81, 4)]);
    });
}

#[test]
fn temp_history_cannot_redirect_status_apply_or_rollback() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            r#"CREATE TEMP TABLE "custom-history" (id TEXT PRIMARY KEY, description TEXT, applied_at INTEGER, checksum TEXT)"#,
            r#"INSERT INTO temp."custom-history" VALUES ('001', 'temporary record', 1, 'different checksum')"#,
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        let migration = Migration::new(
            "001",
            "create widgets",
            "CREATE TABLE main.widgets (id INTEGER PRIMARY KEY)",
            "DROP TABLE main.widgets",
        );
        let runner = MigrationRunner::new(vec![migration]).table_name("custom-history");
        let durable_history = r#"main."custom-history""#;
        unwrap_outcome(runner.init(&cx, &conn).await);
        assert!(recorded_ids(&cx, &conn, durable_history).await.is_empty());
        assert_eq!(
            unwrap_outcome(runner.status(&cx, &conn).await),
            vec![("001".into(), MigrationStatus::Pending)]
        );
        assert_eq!(unwrap_outcome(runner.migrate(&cx, &conn).await), ["001"]);
        assert!(table_exists(&cx, &conn, "widgets").await);
        assert_eq!(recorded_ids(&cx, &conn, durable_history).await, ["001"]);
        assert!(unwrap_outcome(runner.migrate(&cx, &conn).await).is_empty());
        assert_eq!(unwrap_outcome(runner.rollback(&cx, &conn).await).as_deref(), Some("001"));
        assert!(!table_exists(&cx, &conn, "widgets").await);
        assert!(recorded_ids(&cx, &conn, durable_history).await.is_empty());
        let rows = unwrap_outcome(conn.query(&cx,
            r#"SELECT checksum FROM temp."custom-history" WHERE id='001'"#, &[],
        ).await);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "different checksum");
    });
}

#[test]
fn migration_runner_applies_records_is_idempotent_and_rolls_back_on_sqlite() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite memory db");
        let tracking_name = "schema-history";
        let tracking = r#"main."schema-history""#;
        let runner = MigrationRunner::new(migrations()).table_name(tracking_name);

        // init creates the tracking table.
        unwrap_outcome(runner.init(&cx, &conn).await);
        assert!(
            table_exists(&cx, &conn, tracking_name).await,
            "tracking table created"
        );

        // Everything pending before the first run.
        let status = unwrap_outcome(runner.status(&cx, &conn).await);
        assert_eq!(status.len(), 3);
        assert!(status.iter().all(|(_, s)| *s == MigrationStatus::Pending));

        // migrate applies all three in declaration order and records each one.
        let applied = unwrap_outcome(runner.migrate(&cx, &conn).await);
        assert_eq!(
            applied,
            vec![
                "0001_create_widgets",
                "0002_seed_widgets",
                "0003_create_gadgets"
            ]
        );
        assert!(table_exists(&cx, &conn, "widgets").await);
        assert!(table_exists(&cx, &conn, "gadgets").await);
        assert_eq!(
            recorded_ids(&cx, &conn, tracking).await,
            vec![
                "0001_create_widgets",
                "0002_seed_widgets",
                "0003_create_gadgets"
            ],
            "every applied migration has a tracking row (raw SQL check)"
        );
        let seeded = unwrap_outcome(
            conn.query(&cx, "SELECT name FROM widgets WHERE id = 1", &[])
                .await,
        );
        assert_eq!(seeded[0].get_as::<String>(0).unwrap(), "gear");

        // status reflects the records with a plausible applied_at timestamp.
        let status = unwrap_outcome(runner.status(&cx, &conn).await);
        for (_, s) in &status {
            match s {
                MigrationStatus::Applied { at } => {
                    assert!(*at > 1_600_000_000, "unix seconds: {at}");
                }
                other => panic!("expected Applied, got {other:?}"),
            }
        }

        // Idempotent: a second run applies nothing and adds no rows.
        let applied_again = unwrap_outcome(runner.migrate(&cx, &conn).await);
        assert!(
            applied_again.is_empty(),
            "nothing pending on the second run"
        );
        assert_eq!(recorded_ids(&cx, &conn, tracking).await.len(), 3);

        // rollback reverts the most recent migration and removes its record.
        let rolled = unwrap_outcome(runner.rollback(&cx, &conn).await);
        assert_eq!(rolled.as_deref(), Some("0003_create_gadgets"));
        assert!(
            !table_exists(&cx, &conn, "gadgets").await,
            "down SQL executed"
        );
        assert!(
            table_exists(&cx, &conn, "widgets").await,
            "earlier migrations untouched"
        );
        assert_eq!(
            recorded_ids(&cx, &conn, tracking).await,
            vec!["0001_create_widgets", "0002_seed_widgets"]
        );

        // Re-applying only runs the rolled-back one.
        let reapplied = unwrap_outcome(runner.migrate(&cx, &conn).await);
        assert_eq!(reapplied, vec!["0003_create_gadgets"]);
        assert!(table_exists(&cx, &conn, "gadgets").await);
    });
}

#[test]
fn failing_migration_is_not_recorded_and_earlier_ones_stay_applied() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite memory db");
        let mut list = migrations();
        list.push(Migration::new(
            "0004_broken",
            "references a missing table",
            "INSERT INTO does_not_exist (id) VALUES (1)",
            "DELETE FROM does_not_exist WHERE id = 1",
        ));
        let runner = MigrationRunner::new(list);

        let result = runner.migrate(&cx, &conn).await;
        assert!(
            matches!(result, Outcome::Err(_)),
            "a failing up-migration must surface as an error, got {result:?}"
        );

        // The three good migrations were applied and recorded; the broken one was not.
        assert_eq!(
            recorded_ids(&cx, &conn, "_sqlmodel_migrations").await,
            vec![
                "0001_create_widgets",
                "0002_seed_widgets",
                "0003_create_gadgets"
            ]
        );
        let status = unwrap_outcome(runner.status(&cx, &conn).await);
        let broken = status
            .iter()
            .find(|(id, _)| id == "0004_broken")
            .expect("broken migration listed");
        assert_eq!(broken.1, MigrationStatus::Pending);

        // Rolling back after the failure removes the last *successful* migration.
        let rolled = unwrap_outcome(runner.rollback(&cx, &conn).await);
        assert_eq!(rolled.as_deref(), Some("0003_create_gadgets"));
    });
}

#[test]
fn rollback_on_a_fresh_database_is_a_no_op() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite memory db");
        let runner = MigrationRunner::new(migrations());
        let rolled = unwrap_outcome(runner.rollback(&cx, &conn).await);
        assert_eq!(rolled, None);
    });
}

#[test]
fn named_composite_unique_constraints_survive_sqlite_rebuild_and_rollback() {
    use sqlmodel_schema::diff::schema_diff;
    use sqlmodel_schema::{
        DatabaseSchema, Introspector, SchemaBuilder, generator_for_dialect, table_schema_from_model,
    };

    #[derive(Model)]
    #[sqlmodel(table = "tenant_contacts")]
    struct ContactBefore {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(column = "tenant_id", unique_group = "uq_contact_email")]
        tenant: i64,
        #[sqlmodel(column = "email_address", unique_group = "uq_contact_email")]
        email: Option<String>,
        #[sqlmodel(unique)]
        handle: String,
        #[sqlmodel(default = "'before'")]
        note: String,
    }

    #[derive(Model)]
    #[sqlmodel(table = "tenant_contacts")]
    struct ContactAfter {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(column = "tenant_id", unique_group = "uq_contact_email")]
        tenant: i64,
        #[sqlmodel(column = "email_address", unique_group = "uq_contact_email")]
        email: Option<String>,
        #[sqlmodel(unique)]
        handle: String,
        #[sqlmodel(default = "'after'")]
        note: String,
    }

    #[derive(Model)]
    #[sqlmodel(table = "contact_references")]
    struct ContactReference {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(
            column = "contact_tenant",
            foreign_key = "tenant_contacts.tenant_id",
            foreign_key_group = "fk_contact_reference"
        )]
        tenant: i64,
        #[sqlmodel(
            column = "contact_email",
            foreign_key = "tenant_contacts.email_address",
            foreign_key_group = "fk_contact_reference"
        )]
        email: String,
    }

    fn expected<M: Model>() -> DatabaseSchema {
        let mut schema = DatabaseSchema::new(Dialect::Sqlite);
        for table in [
            table_schema_from_model::<M>(Dialect::Sqlite),
            table_schema_from_model::<ContactReference>(Dialect::Sqlite),
        ] {
            schema.tables.insert(table.name.clone(), table);
        }
        schema
    }

    async fn snapshot(cx: &Cx, conn: &SqliteConnection) -> DatabaseSchema {
        let inspector = Introspector::new(Dialect::Sqlite);
        let mut schema = DatabaseSchema::new(Dialect::Sqlite);
        for name in ["tenant_contacts", "contact_references"] {
            let table = unwrap_outcome(inspector.table_info(cx, conn, name).await);
            schema.tables.insert(name.to_owned(), table);
        }
        schema
    }

    async fn stored_rows(cx: &Cx, conn: &SqliteConnection) -> Vec<Vec<Vec<Value>>> {
        let mut tables = Vec::new();
        for sql in [
            "SELECT id, tenant_id, email_address, handle, note FROM tenant_contacts ORDER BY id",
            "SELECT id, contact_tenant, contact_email FROM contact_references ORDER BY id",
        ] {
            let rows = unwrap_outcome(conn.query(cx, sql, &[]).await);
            tables.push(
                rows.iter()
                    .map(|row| row.values().cloned().collect())
                    .collect(),
            );
        }
        tables
    }

    async fn exercise_constraints(cx: &Cx, conn: &SqliteConnection, expected_default: &str) {
        let tx = unwrap_outcome(conn.begin(cx).await);

        // A complete key conflicts, while neither individual member is unique.
        let duplicate = tx.execute(cx,
            "INSERT INTO tenant_contacts (id, tenant_id, email_address, handle) VALUES (900, 1, 'shared', 'unused')",
            &[]).await;
        assert!(
            matches!(&duplicate, Outcome::Err(Error::Query(error)) if error.is_unique_violation()),
            "complete unique tuple must be enforced: {duplicate:?}"
        );
        let scalar_duplicate = tx.execute(cx,
            "INSERT INTO tenant_contacts (id, tenant_id, email_address, handle) VALUES (901, 3, 'new', 't1-shared')",
            &[]).await;
        assert!(
            matches!(&scalar_duplicate, Outcome::Err(Error::Query(error)) if error.is_unique_violation()),
            "independent scalar unique must be enforced: {scalar_duplicate:?}"
        );

        for (id, tenant, email, handle) in [
            (1000, 3, Some("shared"), "probe-other-tenant"),
            (1001, 1, Some("fresh"), "probe-same-tenant"),
            (1002, 1, None, "probe-null-a"),
            (1003, 1, None, "probe-null-b"),
        ] {
            unwrap_outcome(tx.execute(cx,
                "INSERT INTO tenant_contacts (id, tenant_id, email_address, handle) VALUES (?1, ?2, ?3, ?4)",
                &[
                    Value::BigInt(id),
                    Value::BigInt(tenant),
                    email.map_or(Value::Null, |email| Value::Text(email.to_owned())),
                    Value::Text(handle.to_owned()),
                ]).await);
        }
        let defaults = unwrap_outcome(
            tx.query(
                cx,
                "SELECT note FROM tenant_contacts WHERE id >= 1000 ORDER BY id",
                &[],
            )
            .await,
        );
        assert_eq!(defaults.len(), 4);
        assert!(
            defaults
                .iter()
                .all(|row| row.get_as::<String>(0).unwrap() == expected_default)
        );

        // Tenant 2 exists, and 'other' exists, but never together. A pair of
        // scalar foreign keys would accept this crossed identity incorrectly.
        let crossed = tx.execute(cx,
            "INSERT INTO contact_references (id, contact_tenant, contact_email) VALUES (900, 2, 'other')",
            &[]).await;
        assert!(
            matches!(&crossed, Outcome::Err(Error::Query(error)) if error.is_foreign_key_violation()),
            "foreign key must reference the complete unique tuple: {crossed:?}"
        );
        unwrap_outcome(tx.execute(cx,
            "INSERT INTO contact_references (id, contact_tenant, contact_email) VALUES (1000, 3, 'shared')",
            &[]).await);
        assert!(unwrap_outcome(tx.query(cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
        let foreign_keys = unwrap_outcome(tx.query(cx, "PRAGMA foreign_keys", &[]).await);
        assert_eq!(foreign_keys[0].get_as::<i64>(0).unwrap(), 1);
        unwrap_outcome(tx.rollback(cx).await);
    }

    let runtime = RuntimeBuilder::current_thread()
        .build()
        .expect("create runtime");
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite");
        conn.execute_raw("PRAGMA foreign_keys = ON").unwrap();
        for sql in SchemaBuilder::new()
            .dialect(Dialect::Sqlite)
            .create_table::<ContactBefore>()
            .create_table::<ContactReference>()
            .build()
        {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        conn.execute_raw(
            "INSERT INTO tenant_contacts (id, tenant_id, email_address, handle, note) VALUES
                (1, 1, 'shared', 't1-shared', 'seed-one'),
                (2, 2, 'shared', 't2-shared', 'seed-two'),
                (3, 1, 'other', 't1-other', 'seed-three'),
                (4, 1, NULL, 't1-null-a', 'seed-null-a'),
                (5, 1, NULL, 't1-null-b', 'seed-null-b');
             INSERT INTO contact_references (id, contact_tenant, contact_email) VALUES
                (1, 1, 'shared'), (2, 2, 'shared');",
        )
        .unwrap();

        let before = expected::<ContactBefore>();
        let actual = snapshot(&cx, &conn).await;
        let initial_diff = schema_diff(&actual, &before);
        assert!(initial_diff.is_empty(), "{:#?}", initial_diff.operations);
        let original_rows = stored_rows(&cx, &conn).await;
        exercise_constraints(&cx, &conn, "before").await;
        assert_eq!(stored_rows(&cx, &conn).await, original_rows);

        let after = expected::<ContactAfter>();
        let changes = schema_diff(&before, &after);
        assert_eq!(changes.operations.len(), 1, "{:#?}", changes.operations);
        let ddl = generator_for_dialect(Dialect::Sqlite);
        let up = ddl.generate_all(&changes.operations).join(";\n");
        assert!(
            up.contains("CREATE TABLE"),
            "default change must rebuild SQLite table: {up}"
        );
        let runner = MigrationRunner::new(vec![Migration::new(
            "composite_unique_default",
            "change note default while retaining composite identity constraints",
            up,
            ddl.generate_rollback(&changes.operations).join(";\n"),
        )]);
        assert_eq!(
            unwrap_outcome(runner.migrate(&cx, &conn).await),
            ["composite_unique_default"]
        );
        let actual = snapshot(&cx, &conn).await;
        let applied_diff = schema_diff(&actual, &after);
        assert!(applied_diff.is_empty(), "{:#?}", applied_diff.operations);
        assert_eq!(stored_rows(&cx, &conn).await, original_rows);
        exercise_constraints(&cx, &conn, "after").await;
        assert_eq!(stored_rows(&cx, &conn).await, original_rows);

        assert_eq!(
            unwrap_outcome(runner.rollback(&cx, &conn).await).as_deref(),
            Some("composite_unique_default")
        );
        let restored = snapshot(&cx, &conn).await;
        let restored_diff = schema_diff(&restored, &before);
        assert!(restored_diff.is_empty(), "{:#?}", restored_diff.operations);
        assert_eq!(stored_rows(&cx, &conn).await, original_rows);
        exercise_constraints(&cx, &conn, "before").await;
        assert_eq!(stored_rows(&cx, &conn).await, original_rows);
        assert!(
            recorded_ids(&cx, &conn, "_sqlmodel_migrations")
                .await
                .is_empty()
        );
    });
}

#[test]
fn sqlite_rebuild_and_policy_changes_preserve_deferred_foreign_keys_on_rollback() {
    use sqlmodel_schema::diff::schema_diff;
    use sqlmodel_schema::{
        DatabaseSchema, ForeignKeyDeferrability, Introspector, TableInfo, generator_for_dialect,
    };

    fn snapshot(table: TableInfo) -> DatabaseSchema {
        let mut schema = DatabaseSchema::new(Dialect::Sqlite);
        schema.tables.insert(table.name.clone(), table);
        schema
    }

    async fn child_before_parents(cx: &Cx, conn: &SqliteConnection, id: i64) {
        let tx = unwrap_outcome(conn.begin(cx).await);
        unwrap_outcome(tx.execute(cx,
            "INSERT INTO deferred_child (id, scalar_id, tenant, pair_id) VALUES (?1, ?1, 7, ?1)",
            &[Value::BigInt(id)]).await);
        unwrap_outcome(
            tx.execute(
                cx,
                "INSERT INTO deferred_single VALUES (?1)",
                &[Value::BigInt(id)],
            )
            .await,
        );
        unwrap_outcome(
            tx.execute(
                cx,
                "INSERT INTO deferred_pair VALUES (?1, 7)",
                &[Value::BigInt(id)],
            )
            .await,
        );
        unwrap_outcome(tx.commit(cx).await);
    }

    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite");
        conn.execute_raw("PRAGMA foreign_keys=ON;
            CREATE TABLE deferred_single (id INTEGER PRIMARY KEY);
            CREATE TABLE deferred_pair (id INTEGER, tenant INTEGER, PRIMARY KEY (id, tenant));
            CREATE TABLE deferred_child (
                id INTEGER PRIMARY KEY,
                scalar_id INTEGER REFERENCES deferred_single(id) DEFAULT NULL CHECK (scalar_id > 0)
                    CONSTRAINT scalar_timing DEFERRABLE INITIALLY DEFERRED,
                tenant INTEGER,
                pair_id INTEGER,
                immediate_id INTEGER REFERENCES deferred_single(id) DEFERRABLE INITIALLY DEFERRED
                    NOT DEFERRABLE INITIALLY DEFERRED,
                memo TEXT DEFAULT 'before',
                CONSTRAINT pair_fk FOREIGN KEY (pair_id, tenant) REFERENCES deferred_pair(id, tenant)
                    ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED
            )").unwrap();
        child_before_parents(&cx, &conn, 1).await;
        let inspector = Introspector::new(Dialect::Sqlite);
        let before = snapshot(unwrap_outcome(inspector.table_info(&cx, &conn, "deferred_child").await));
        for key in &before.tables["deferred_child"].foreign_keys {
            assert_eq!(key.deferrability, if key.column == "immediate_id" {
                ForeignKeyDeferrability::NotDeferrable
            } else {
                ForeignKeyDeferrability::InitiallyDeferred
            });
        }
        assert_eq!(before.tables["deferred_child"].foreign_keys.len(), 4);

        let mut after = before.clone();
        after.tables.get_mut("deferred_child").unwrap().columns.iter_mut()
            .find(|column| column.name == "memo").unwrap().default = Some("'after'".into());
        let diff = schema_diff(&before, &after);
        assert_eq!(diff.operations.len(), 1, "{:#?}", diff.operations);
        let ddl = generator_for_dialect(Dialect::Sqlite);
        let runner = MigrationRunner::new(vec![Migration::new(
            "deferred_default", "unrelated default change",
            ddl.generate_all(&diff.operations).join(";\n"),
            ddl.generate_rollback(&diff.operations).join(";\n"),
        )]);
        unwrap_outcome(runner.migrate(&cx, &conn).await);
        child_before_parents(&cx, &conn, 2).await;
        let actual = snapshot(unwrap_outcome(inspector.table_info(&cx, &conn, "deferred_child").await));
        assert!(schema_diff(&actual, &after).is_empty());
        assert_eq!(unwrap_outcome(runner.rollback(&cx, &conn).await).as_deref(), Some("deferred_default"));
        child_before_parents(&cx, &conn, 3).await;
        let restored = snapshot(unwrap_outcome(inspector.table_info(&cx, &conn, "deferred_child").await));
        assert!(schema_diff(&restored, &before).is_empty());

        // Deferred does not disable enforcement: an unresolved reference fails
        // at COMMIT and the owning transaction restores the original rows.
        let tx = unwrap_outcome(conn.begin(&cx).await);
        unwrap_outcome(tx.execute(&cx,
            "INSERT INTO deferred_child (id, scalar_id, tenant, pair_id) VALUES (999, 999, 7, 999)", &[]).await);
        assert!(matches!(tx.commit(&cx).await, Outcome::Err(_)));
        let rows = unwrap_outcome(conn.query(&cx, "SELECT id FROM deferred_child WHERE id = 999", &[]).await);
        assert!(rows.is_empty());
        let tx = unwrap_outcome(conn.begin(&cx).await);
        assert!(matches!(tx.execute(&cx,
            "INSERT INTO deferred_child (id, immediate_id) VALUES (1000, 1000)", &[]).await, Outcome::Err(_)));
        unwrap_outcome(tx.rollback(&cx).await);

        // A deliberate timing-only edit must change both scalar and complete
        // composite constraints, and its inverse must restore both policies.
        let mut immediate = restored.clone();
        for key in &mut immediate.tables.get_mut("deferred_child").unwrap().foreign_keys {
            key.deferrability = ForeignKeyDeferrability::NotDeferrable;
        }
        let timing_diff = schema_diff(&restored, &immediate);
        assert!(!timing_diff.is_empty());
        let timing = MigrationRunner::new(vec![Migration::new(
            "deferred_policy", "change constraint checking time",
            ddl.generate_all(&timing_diff.operations).join(";\n"),
            ddl.generate_rollback(&timing_diff.operations).join(";\n"),
        )]);
        unwrap_outcome(timing.migrate(&cx, &conn).await);
        for sql in [
            "INSERT INTO deferred_child (id, scalar_id) VALUES (2000, 2000)",
            "INSERT INTO deferred_child (id, tenant, pair_id) VALUES (2001, 7, 2001)",
        ] {
            let tx = unwrap_outcome(conn.begin(&cx).await);
            assert!(matches!(tx.execute(&cx, sql, &[]).await, Outcome::Err(_)), "{sql}");
            unwrap_outcome(tx.rollback(&cx).await);
        }
        assert_eq!(unwrap_outcome(timing.rollback(&cx, &conn).await).as_deref(), Some("deferred_policy"));
        child_before_parents(&cx, &conn, 4).await;
        let restored = snapshot(unwrap_outcome(inspector.table_info(&cx, &conn, "deferred_child").await));
        assert!(schema_diff(&restored, &before).is_empty());
        let rows = unwrap_outcome(conn.query(&cx, "SELECT id, memo FROM deferred_child ORDER BY id", &[]).await);
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0].get_as::<String>(1).unwrap(), "before");
        assert_eq!(rows[1].get_as::<String>(1).unwrap(), "after");
        assert_eq!(rows[2].get_as::<String>(1).unwrap(), "before");
        assert_eq!(rows[3].get_as::<String>(1).unwrap(), "before");
    });
}

#[test]
fn invalid_unique_blueprints_refuse_schema_creation_and_migrations_before_writes() {
    use sqlmodel_schema::diff::{SchemaOperation, schema_diff};
    use sqlmodel_schema::{
        DdlGenerator, Introspector, SqliteDdlGenerator, UniqueConstraintInfo, create_all,
        table_schema_from_model,
    };

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE protected (id INTEGER PRIMARY KEY); INSERT INTO protected VALUES (7)").unwrap();
        let source = unwrap_outcome(Introspector::new(Dialect::Sqlite).introspect_all(&cx, &conn).await);
        let mut desired = source.clone();
        desired.tables.remove("protected");
        let mut tickets = table_schema_from_model::<IndexedTicket>(Dialect::Sqlite);
        let unique = UniqueConstraintInfo {
            name: Some("uq_queue".into()), columns: vec!["misspelled_queue".into()],
            sqlite_key_collations: vec![], postgres: None,
        };
        tickets.unique_constraints.push(unique.clone());
        desired.tables.insert(tickets.name.clone(), tickets.clone());

        let refusal = SqliteDdlGenerator.generate(&SchemaOperation::CreateTable(tickets));
        assert_eq!(refusal.len(), 1);
        let annotated = format!("/* generated definition */ {};", refusal[0]);
        let create = create_all(&cx, &conn, &["CREATE TABLE partial (id INTEGER)", &annotated]).await;
        assert!(matches!(create, Outcome::Err(ref error) if error.to_string().contains("UNIQUE")), "{create:?}");
        assert!(!table_exists(&cx, &conn, "partial").await);

        let changes = schema_diff(&source, &desired);
        assert!(matches!(changes.operations.as_slice(), [SchemaOperation::UnsupportedUniqueDefinition { table }] if table == "tickets"));
        let migration = Migration::from_operations(&changes.operations, &SqliteDdlGenerator, "invalid ticket constraint");
        assert_eq!(migration.up, migration.down);
        let runner = MigrationRunner::new(vec![migration]);
        let result = runner.migrate(&cx, &conn).await;
        assert!(matches!(result, Outcome::Err(ref error) if error.to_string().contains("UNIQUE")), "{result:?}");
        let rows = unwrap_outcome(conn.query(&cx, "SELECT id FROM protected", &[]).await);
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 7);
        assert!(!table_exists(&cx, &conn, "tickets").await);
        assert!(recorded_ids(&cx, &conn, "_sqlmodel_migrations").await.is_empty());

        // An explicitly authored ADD without a snapshot still delegates name
        // resolution to SQLite. A misspelling must not create a constant key.
        let sql = SqliteDdlGenerator.generate(&SchemaOperation::AddUnique {
            table: "protected".into(), constraint: unique, table_info: None,
        });
        assert!(matches!(conn.execute(&cx, &sql[0], &[]).await, Outcome::Err(_)));
        unwrap_outcome(conn.execute(&cx, "INSERT INTO protected VALUES (8)", &[]).await);
        unwrap_outcome(conn.execute(&cx, "INSERT INTO protected VALUES (9)", &[]).await);
    });
}

#[test]
fn unsupported_foreign_key_policy_refuses_prefixed_dml_before_any_write() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite");
        conn.execute_raw("CREATE TABLE protected (id INTEGER PRIMARY KEY); INSERT INTO protected VALUES (1)").unwrap();
        let runner = MigrationRunner::new(vec![Migration::new(
            "unsupported_policy", "refuse unsupported generated policy",
            "DELETE FROM protected; SELECT __sqlmodel_unsupported_foreign_key_deferrability__()",
            "SELECT 1",
        )]);
        let result = runner.migrate(&cx, &conn).await;
        assert!(matches!(&result, Outcome::Err(error) if error.to_string().contains("foreign-key checking policy")), "{result:?}");
        let rows = unwrap_outcome(conn.query(&cx, "SELECT id FROM protected", &[]).await);
        assert_eq!(rows.len(), 1);
        assert!(recorded_ids(&cx, &conn, "_sqlmodel_migrations").await.is_empty());
    });
}

#[test]
fn rollback_refuses_missing_or_drifted_latest_history_without_touching_data() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite");
        let full = MigrationRunner::new(migrations());
        unwrap_outcome(full.migrate(&cx, &conn).await);
        let partial = MigrationRunner::new(migrations().into_iter().take(2).collect());
        let empty = MigrationRunner::new(vec![]);
        // A shared timestamp is normal for several migrations in one call.
        // The absent migration can be latest even when every timestamp ties.
        for latest_at in [10, 11] {
            unwrap_outcome(conn.execute(&cx,
                "UPDATE _sqlmodel_migrations SET applied_at = 10", &[]).await);
            unwrap_outcome(conn.execute(&cx,
                "UPDATE _sqlmodel_migrations SET applied_at = ?1 WHERE id = '0003_create_gadgets'",
                &[Value::BigInt(latest_at)]).await);
            for runner in [&partial, &empty] {
                let result = runner.rollback(&cx, &conn).await;
                assert!(matches!(&result, Outcome::Err(error) if error.to_string().contains("no supplied definition")), "{result:?}");
            }
            assert!(table_exists(&cx, &conn, "gadgets").await);
            assert_eq!(recorded_ids(&cx, &conn, "_sqlmodel_migrations").await.len(), 3);
            let rows = unwrap_outcome(conn.query(&cx, "SELECT name FROM widgets WHERE id = 1", &[]).await);
            assert_eq!(rows[0].get_as::<String>(0).unwrap(), "gear");
        }

        let mut changed = migrations();
        // Editing only the inverse must never authorize different destructive SQL.
        changed[2].down = "DELETE FROM widgets".to_string();
        let changed = MigrationRunner::new(changed);
        assert!(matches!(unwrap_outcome(changed.status(&cx, &conn).await)[2].1, MigrationStatus::Drifted { .. }));
        assert!(matches!(changed.migrate(&cx, &conn).await, Outcome::Err(_)));
        let result = changed.rollback(&cx, &conn).await;
        assert!(matches!(&result, Outcome::Err(error) if error.to_string().contains("original definition")), "{result:?}");
        let rows = unwrap_outcome(conn.query(&cx, "SELECT name FROM widgets WHERE id = 1", &[]).await);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "gear");
        assert_eq!(recorded_ids(&cx, &conn, "_sqlmodel_migrations").await.len(), 3);

        // A strictly older unlisted prefix is harmless, so a targeted rollback
        // of the unambiguous latest definition remains supported.
        let latest = MigrationRunner::new(vec![migrations().remove(2)]);
        assert_eq!(unwrap_outcome(latest.rollback(&cx, &conn).await).as_deref(), Some("0003_create_gadgets"));
        assert!(!table_exists(&cx, &conn, "gadgets").await);
        assert_eq!(recorded_ids(&cx, &conn, "_sqlmodel_migrations").await.len(), 2);
    });
}

#[test]
fn duplicate_migration_ids_fail_before_creating_any_schema() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite");
        let mut definitions = migrations();
        definitions[1].id = definitions[0].id.clone();
        let runner = MigrationRunner::new(definitions);
        for result in [runner.init(&cx, &conn).await, runner.migrate(&cx, &conn).await.map(|_| ()), runner.rollback(&cx, &conn).await.map(|_| ())] {
            assert!(matches!(&result, Outcome::Err(error) if error.to_string().contains("duplicate migration ID")), "{result:?}");
        }
        assert!(!table_exists(&cx, &conn, "widgets").await);
        assert!(!table_exists(&cx, &conn, "_sqlmodel_migrations").await);
    });
}

#[test]
fn malformed_history_never_replays_a_migration_or_authorizes_rollback() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite");
        for sql in [
            "CREATE TABLE protected_rows (value INTEGER)",
            "INSERT INTO protected_rows VALUES (1)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await);
        }
        // Deliberately malformed/custom history can contain NULLs, wrong types
        // or duplicate IDs. Decoding must reject all of it before script dispatch.
        unwrap_outcome(conn.execute(&cx,
            "CREATE TABLE unsafe_history (id, applied_at, checksum, description)", &[]).await);
        let definition = Migration::new("one", "increment", "UPDATE protected_rows SET value = value + 1", "DELETE FROM protected_rows");
        let checksum = definition.checksum();
        let runner = MigrationRunner::new(vec![definition]).table_name("unsafe_history");
        for (id, at, digest) in [
            (Value::Text("one".into()), Value::Text("bad timestamp".into()), Value::Text(checksum.clone())),
            (Value::Text("one".into()), Value::BigInt(10), Value::Null),
            (Value::Null, Value::BigInt(10), Value::Text(checksum.clone())),
        ] {
            unwrap_outcome(conn.execute(&cx, "DELETE FROM unsafe_history", &[]).await);
            unwrap_outcome(conn.execute(&cx, "INSERT INTO unsafe_history (id, applied_at, checksum) VALUES (?1, ?2, ?3)", &[id, at, digest]).await);
            assert!(matches!(runner.status(&cx, &conn).await, Outcome::Err(_)));
            assert!(matches!(runner.migrate(&cx, &conn).await, Outcome::Err(_)));
            assert!(matches!(runner.rollback(&cx, &conn).await, Outcome::Err(_)));
            let rows = unwrap_outcome(conn.query(&cx, "SELECT value FROM protected_rows", &[]).await);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
        }
        unwrap_outcome(conn.execute(&cx, "DELETE FROM unsafe_history", &[]).await);
        for _ in 0..2 {
            unwrap_outcome(conn.execute(&cx, "INSERT INTO unsafe_history (id, applied_at, checksum) VALUES ('one', 10, ?1)", &[Value::Text(checksum.clone())]).await);
        }
        let result = runner.rollback(&cx, &conn).await;
        assert!(matches!(&result, Outcome::Err(error) if error.to_string().contains("duplicate migration")), "{result:?}");
    });
}

#[test]
fn generated_sql_directory_runs_in_id_order_and_rolls_back_from_disk() {
    use sqlmodel_schema::MigrationWriter;
    use std::time::{SystemTime, UNIX_EPOCH};

    let dir = std::env::temp_dir().join(format!(
        "sqlmodel-migrations-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let writer = MigrationWriter::new(&dir);
    let second = Migration::new("02", "insert", "INSERT INTO disk_items VALUES (7);\n", "DELETE FROM disk_items;\n");
    let first = Migration::new("01", "create", "CREATE TABLE disk_items(id INTEGER);", "DROP TABLE disk_items;");
    let file = writer.write(&second).unwrap();
    writer.write(&first).unwrap();
    assert_eq!(Migration::from_sql_file(&file).unwrap().checksum(), second.checksum());

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        let runner = MigrationRunner::from_sql_dir(&dir).unwrap();
        assert_eq!(unwrap_outcome(runner.migrate(&cx, &conn).await), ["01", "02"]);
        let rows = unwrap_outcome(conn.query(&cx, "SELECT id FROM disk_items", &[]).await);
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 7);
        let reloaded = MigrationRunner::from_sql_dir(&dir).unwrap();
        assert!(unwrap_outcome(reloaded.migrate(&cx, &conn).await).is_empty());
        assert_eq!(unwrap_outcome(reloaded.rollback(&cx, &conn).await).as_deref(), Some("02"));
        assert!(unwrap_outcome(conn.query(&cx, "SELECT id FROM disk_items", &[]).await).is_empty());
        assert_eq!(unwrap_outcome(reloaded.rollback(&cx, &conn).await).as_deref(), Some("01"));
        assert!(!table_exists(&cx, &conn, "disk_items").await);
    });
    std::fs::copy(file, dir.join("copy.sql")).unwrap();
    assert!(matches!(MigrationRunner::from_sql_dir(&dir), Err(e) if e.kind() == std::io::ErrorKind::InvalidData));
    std::fs::remove_dir_all(dir).unwrap();
}
