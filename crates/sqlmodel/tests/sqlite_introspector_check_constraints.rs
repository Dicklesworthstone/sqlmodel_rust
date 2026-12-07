#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Cx, Outcome};

use sqlmodel::prelude::*;
use sqlmodel_schema::introspect::{Dialect, Introspector};
use sqlmodel_sqlite::SqliteConnection;

fn unwrap_outcome<T>(outcome: Outcome<T, Error>) -> std::result::Result<T, String> {
    match outcome {
        Outcome::Ok(v) => Ok(v),
        Outcome::Err(e) => Err(format!("unexpected error: {e}")),
        Outcome::Cancelled(r) => Err(format!("cancelled: {r:?}")),
        Outcome::Panicked(p) => Err(format!("panicked: {p:?}")),
    }
}

fn compact_sql_fragment(input: &str) -> String {
    input
        .chars()
        .filter(|c| !c.is_whitespace() && *c != '"' && *c != '`')
        .collect::<String>()
        .to_ascii_lowercase()
}

#[test]
fn full_schema_uses_main_even_when_temp_objects_shadow_its_tables() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open SQLite");
        let inspector = Introspector::new(Dialect::Sqlite);
        for sql in [
            "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
            "CREATE TABLE sqliteXitems (owner INTEGER REFERENCES parents(id), qty INTEGER CHECK(qty > 0))",
            "CREATE INDEX items_idx ON sqliteXitems(qty) WHERE qty > 2",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await).expect(sql);
        }
        let expected = unwrap_outcome(inspector.introspect_all(&cx, &conn).await).unwrap();
        assert!(expected.tables.contains_key("sqliteXitems"));
        for sql in [
            "CREATE TEMP VIEW parents AS SELECT 'shadow' AS marker",
            "CREATE TEMP TABLE sqliteXitems (marker TEXT)",
            "CREATE INDEX temp.items_idx ON sqliteXitems(marker)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await).expect(sql);
        }
        let actual = unwrap_outcome(inspector.introspect_all(&cx, &conn).await).unwrap();
        assert!(sqlmodel_schema::diff::schema_diff(&actual, &expected).is_empty());
        let table = &actual.tables["sqliteXitems"];
        assert_eq!(table.foreign_keys[0].foreign_table, "parents");
        assert_eq!(table.indexes[0].sqlite_terms.as_deref(), Some("(qty) WHERE qty > 2"));
        assert_eq!(table.check_constraints[0].expression, "qty > 0");
        assert_eq!(actual.tables["parents"].primary_key, ["id"]);

        let visible = unwrap_outcome(inspector.table_info(&cx, &conn, "sqliteXitems").await).unwrap();
        assert!(visible.column("marker").is_some());
        assert!(visible.foreign_keys.is_empty());

        let mut desired = actual.clone();
        desired.tables.get_mut("sqliteXitems").unwrap().indexes.clear();
        let mut operations = sqlmodel_schema::diff::schema_diff(&actual, &desired).operations;
        assert_eq!(operations.len(), 1);
        operations.push(sqlmodel_schema::diff::SchemaOperation::RenameColumn {
            table: "sqliteXitems".into(),
            from: "qty".into(),
            to: "quantity".into(),
        });
        let migration = sqlmodel_schema::Migration::from_operations(
            &operations, &sqlmodel_schema::SqliteDdlGenerator, "rename quantity and remove its index",
        );
        let runner = sqlmodel_schema::MigrationRunner::new(vec![migration]);
        for up in [true, false] {
            if up {
                unwrap_outcome(runner.migrate(&cx, &conn).await).unwrap();
            } else {
                unwrap_outcome(runner.rollback(&cx, &conn).await).unwrap();
            }
            let catalog = unwrap_outcome(inspector.introspect_all(&cx, &conn).await).unwrap();
            let main = &catalog.tables["sqliteXitems"];
            assert!(main.column(if up { "quantity" } else { "qty" }).is_some());
            assert_eq!(main.indexes.is_empty(), up);
            if !up {
                assert_eq!(main.indexes[0].sqlite_terms, table.indexes[0].sqlite_terms);
            }
            let temp = unwrap_outcome(inspector.table_info(&cx, &conn, "sqliteXitems").await).unwrap();
            assert_eq!(temp.indexes[0].columns, ["marker"]);
            assert!(temp.column("marker").is_some());
        }
    });
}

#[test]
fn sqlite_introspector_extracts_check_constraints_from_live_schema() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite memory db");
        let create_sql = r"
            CREATE TABLE heroes (
                id INTEGER PRIMARY KEY,
                age INTEGER NOT NULL,
                kind TEXT,
                CONSTRAINT age_non_negative CHECK (age >= 0),
                CHECK (age <= 150),
                CHECK (kind IN ('A,B', 'C'))
            )
        ";

        unwrap_outcome(conn.execute(&cx, create_sql, &[]).await).expect("create heroes");

        let introspector = Introspector::new(Dialect::Sqlite);
        let table_info = unwrap_outcome(introspector.table_info(&cx, &conn, "heroes").await)
            .expect("introspect heroes");

        assert_eq!(table_info.comment, None);
        assert_eq!(
            table_info.check_constraints.len(),
            3,
            "unexpected checks: {:?}",
            table_info
                .check_constraints
                .iter()
                .map(|c| (&c.name, &c.expression))
                .collect::<Vec<_>>()
        );

        let named = table_info
            .check_constraints
            .iter()
            .find(|c| c.name.as_deref() == Some("age_non_negative"));
        assert!(
            named.is_some(),
            "missing age_non_negative in {:?}",
            table_info
                .check_constraints
                .iter()
                .map(|c| (&c.name, &c.expression))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            named.expect("named check should exist").expression,
            "age >= 0"
        );

        for check in &table_info.check_constraints {
            let expr = check.expression.trim_start();
            assert!(
                !expr
                    .get(..5)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("CHECK")),
                "expression should be normalized without CHECK prefix: {}",
                check.expression
            );
        }

        let normalized: Vec<String> = table_info
            .check_constraints
            .iter()
            .map(|c| compact_sql_fragment(&c.expression))
            .collect();
        assert!(
            normalized.iter().any(|expr| expr == "age<=150"),
            "missing age<=150 check expression in {normalized:?}"
        );
        assert!(
            normalized.iter().any(|expr| expr == "kindin('a,b','c')"),
            "missing kind IN ('A,B','C') check expression in {normalized:?}"
        );
    });
}

#[test]
fn sqlite_introspector_handles_special_character_table_names() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite memory db");
        let table_name = "heroes table-1";
        let create_sql = r#"
            CREATE TABLE "heroes table-1" (
                id INTEGER PRIMARY KEY,
                age INTEGER NOT NULL,
                CHECK (age >= 0)
            )
        "#;

        unwrap_outcome(conn.execute(&cx, create_sql, &[]).await).expect("create quoted table");

        let introspector = Introspector::new(Dialect::Sqlite);
        let names =
            unwrap_outcome(introspector.table_names(&cx, &conn).await).expect("table names");
        assert!(
            names.iter().any(|name| name == table_name),
            "expected table_names to include quoted-name table, got: {names:?}"
        );

        let table_info = unwrap_outcome(introspector.table_info(&cx, &conn, table_name).await)
            .expect("introspect quoted-name table");
        assert_eq!(table_info.name, table_name);
        assert!(
            table_info.columns.iter().any(|c| c.name == "id"),
            "expected id column in {:?}",
            table_info
                .columns
                .iter()
                .map(|c| &c.name)
                .collect::<Vec<_>>()
        );
        assert!(
            table_info
                .check_constraints
                .iter()
                .any(|c| compact_sql_fragment(&c.expression) == "age>=0"),
            "expected CHECK(age>=0), got {:?}",
            table_info
                .check_constraints
                .iter()
                .map(|c| (&c.name, &c.expression))
                .collect::<Vec<_>>()
        );
    });
}
