#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use sqlmodel_core::{Connection, Cx, Outcome, PreparedStatement, Value};
use sqlmodel_sqlite::SqliteConnection;

#[test]
fn prepared_handles_belong_to_one_preparation_on_one_connection() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let owner = SqliteConnection::open_memory().unwrap();
            let other = SqliteConnection::open_memory().unwrap();
            let sql = "INSERT INTO entries VALUES (?1) RETURNING value";
            for db in [&owner, &other] {
                db.execute_raw("CREATE TABLE entries(value INTEGER PRIMARY KEY)")
                    .unwrap();
            }
            let original = owner.prepare(&cx, sql).await.expect("prepare");
            let alias = original.clone();
            let foreign = other
                .prepare(&cx, sql)
                .await
                .expect("prepare on another connection");
            let forged = PreparedStatement::with_columns(
                original.id(),
                original.sql().to_owned(),
                original.param_count(),
                original.columns().unwrap().to_vec(),
            );
            let args = [Value::BigInt(1)];
            for invalid in [&foreign, &forged] {
                assert!(matches!(
                    owner.execute_prepared(&cx, invalid, &args).await,
                    Outcome::Err(_)
                ));
                assert!(matches!(
                    owner.query_prepared(&cx, invalid, &args).await,
                    Outcome::Err(_)
                ));
                assert!(matches!(
                    owner.close_prepared(&cx, invalid).await,
                    Outcome::Err(_)
                ));
            }
            let rows = owner
                .query_prepared(&cx, &alias, &args)
                .await
                .expect("use valid clone");
            assert_eq!(rows[0].get_named::<i64>("value").unwrap(), 1);

            owner
                .close_prepared(&cx, &alias)
                .await
                .expect("release through clone");
            let fresh = owner
                .prepare(&cx, sql)
                .await
                .expect("prepare identical SQL again");
            let args = [Value::BigInt(2)];
            assert!(matches!(
                owner.query_prepared(&cx, &original, &args).await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                owner.execute_prepared(&cx, &alias, &args).await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                owner.close_prepared(&cx, &original).await,
                Outcome::Err(_)
            ));
            let rows = owner
                .query_prepared(&cx, &fresh, &args)
                .await
                .expect("fresh handle survived stale close");
            assert_eq!(rows[0].get_named::<i64>("value").unwrap(), 2);
            let rows = other
                .query_prepared(&cx, &foreign, &args)
                .await
                .expect("foreign owner still works");
            assert_eq!(rows.len(), 1);
        });
}

#[test]
fn unpolled_prepared_operations_leave_rows_and_handles_untouched() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let db = SqliteConnection::open_memory().unwrap();
            db.execute_raw("CREATE TABLE entries(value INTEGER PRIMARY KEY)")
                .unwrap();
            let write = db
                .prepare(&cx, "INSERT INTO entries VALUES (?1)")
                .await
                .expect("prepare insert");
            let returning = db
                .prepare(&cx, "INSERT INTO entries VALUES (?1) RETURNING value")
                .await
                .expect("prepare returning");
            let first = [Value::BigInt(1)];
            let second = [Value::BigInt(2)];
            drop(db.execute_prepared(&cx, &write, &first));
            drop(db.query_prepared(&cx, &returning, &second));
            drop(db.close_prepared(&cx, &returning));
            let rows = db
                .query(&cx, "SELECT COUNT(*) AS count FROM entries", &[])
                .await
                .expect("count rows");
            assert_eq!(rows[0].get_named::<i64>("count").unwrap(), 0);
            assert_eq!(
                db.execute_prepared(&cx, &write, &first)
                    .await
                    .expect("execute"),
                1
            );
            let rows = db
                .query_prepared(&cx, &returning, &second)
                .await
                .expect("query");
            assert_eq!(rows[0].get_named::<i64>("value").unwrap(), 2);
        });
}

#[test]
fn prepared_statements_recover_after_errors_and_read_current_result_columns() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let db = SqliteConnection::open_memory().unwrap();
            db.execute_raw("CREATE TABLE entries(id INTEGER PRIMARY KEY, value TEXT)")
                .unwrap();
            let write = db
                .prepare(&cx, "INSERT INTO entries VALUES (?1, ?2)")
                .await
                .expect("prepare insert");
            let read = db
                .prepare(&cx, "SELECT * FROM entries WHERE id >= ?1 ORDER BY id")
                .await
                .expect("prepare read");
            assert_eq!(read.param_count(), 1);
            assert_eq!(read.columns().unwrap(), ["id", "value"]);
            let first = [Value::BigInt(1), Value::from("first")];
            db.execute_prepared(&cx, &write, &first)
                .await
                .expect("first insert");
            for _ in 0..2 {
                assert!(matches!(
                    db.execute_prepared(&cx, &write, &first).await,
                    Outcome::Err(_)
                ));
                assert!(matches!(
                    db.execute_prepared(&cx, &write, &[Value::BigInt(2)]).await,
                    Outcome::Err(_)
                ));
            }
            db.execute_prepared(&cx, &write, &[Value::BigInt(2), Value::Null])
                .await
                .expect("reuse after failures");
            // Run the cached read before and after DDL so SQLite must recompile it.
            let before = db
                .query_prepared(&cx, &read, &[Value::BigInt(1)])
                .await
                .expect("before schema change");
            assert_eq!(before.len(), 2);
            db.execute_raw("ALTER TABLE entries ADD COLUMN score INTEGER NOT NULL DEFAULT 27")
                .unwrap();
            let after = db
                .query_prepared(&cx, &read, &[Value::BigInt(2)])
                .await
                .expect("recompiled read");
            assert_eq!(after.len(), 1);
            assert_eq!(
                after[0].column_names().collect::<Vec<_>>(),
                ["id", "value", "score"]
            );
            assert_eq!(after[0].get_by_name("value"), Some(&Value::Null));
            assert_eq!(after[0].get_named::<i64>("score").unwrap(), 27);
            assert_eq!(read.columns().unwrap(), ["id", "value"]);
        });
}
