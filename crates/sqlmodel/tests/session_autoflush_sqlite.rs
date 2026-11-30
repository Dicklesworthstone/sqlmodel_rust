#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "parents")]
struct Parent {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(model = "Child", foreign_key = "parent_id"))]
    children: RelatedMany<Child>,
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "children")]
struct Child {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "parents.id")]
    parent_id: i64,
}

fn ok<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        Outcome::Err(error) => panic!("database error: {error}"),
        Outcome::Cancelled(reason) => panic!("cancelled: {reason:?}"),
        Outcome::Panicked(panic) => panic!("panicked: {panic:?}"),
    }
}

#[test]
fn collection_query_sees_autoflushed_inserts_and_rollback_removes_them() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    for auto_flush in [false, true] {
        rt.block_on(async {
            let conn = SqliteConnection::open_memory().expect("SQLite");
            for ddl in [
                "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
                "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parents(id))",
                "INSERT INTO parents VALUES (1)",
            ] {
                ok(conn.execute(&cx, ddl, &[]).await);
            }
            let mut session = Session::with_config(
                conn,
                SessionConfig {
                    auto_flush,
                    ..SessionConfig::default()
                },
            );
            let mut parent = ok(session.get::<Parent>(&cx, 1_i64).await).expect("parent");
            let child = Child {
                id: 7,
                parent_id: 1,
            };
            session.add(&child);
            let count = ok(session
                .load_one_to_many(
                    &cx,
                    std::slice::from_mut(&mut parent),
                    |p| &mut p.children,
                    |p| Value::BigInt(p.id),
                )
                .await);
            assert_eq!(count, usize::from(auto_flush));
            let children = parent.children.get().expect("loaded collection");
            if auto_flush {
                assert_eq!(children, std::slice::from_ref(&child));
            } else {
                assert!(children.is_empty());
            }
            assert_eq!(session.in_transaction(), auto_flush);
            assert_eq!(session.pending_new_count(), usize::from(!auto_flush));
            ok(session.rollback(&cx).await);
            assert!(
                ok(session
                    .connection()
                    .query(&cx, "SELECT id FROM children", &[])
                    .await)
                .is_empty()
            );
        });
    }
}
