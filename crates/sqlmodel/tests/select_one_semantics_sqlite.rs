#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Cx, Outcome};

use sqlmodel::SchemaBuilder;
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

fn unwrap_outcome<T>(outcome: Outcome<T, Error>) -> std::result::Result<T, String> {
    match outcome {
        Outcome::Ok(v) => Ok(v),
        Outcome::Err(e) => Err(format!("unexpected error: {e}")),
        Outcome::Cancelled(r) => Err(format!("cancelled: {r:?}")),
        Outcome::Panicked(p) => Err(format!("panicked: {p:?}")),
    }
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
#[sqlmodel(table)]
struct User {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
}

#[test]
fn sqlite_select_one_enforces_exactly_one_row() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("open sqlite memory db");

        let stmts = SchemaBuilder::new().create_table::<User>().build();
        for stmt in stmts {
            unwrap_outcome(conn.execute(&cx, &stmt, &[]).await).expect("execute ddl");
        }

        unwrap_outcome(
            conn.execute(
                &cx,
                "INSERT INTO users (id, name) VALUES (?1, ?2)",
                &[Value::BigInt(1), Value::Text("Alice".to_string())],
            )
            .await,
        )
        .expect("insert alice");
        unwrap_outcome(
            conn.execute(
                &cx,
                "INSERT INTO users (id, name) VALUES (?1, ?2)",
                &[Value::BigInt(2), Value::Text("Bob".to_string())],
            )
            .await,
        )
        .expect("insert bob");

        let alice = unwrap_outcome(
            select!(User)
                .filter(Expr::col("id").eq(1_i64))
                .one(&cx, &conn)
                .await,
        )
        .expect("one should return alice");
        assert_eq!(
            alice,
            User {
                id: 1,
                name: "Alice".to_string()
            }
        );

        let none = select!(User)
            .filter(Expr::col("id").eq(999_i64))
            .one(&cx, &conn)
            .await;
        assert!(matches!(none, Outcome::Err(Error::Custom(_))));
        if let Outcome::Err(Error::Custom(msg)) = none {
            assert!(msg.contains("found none"));
        }

        let many = select!(User).one(&cx, &conn).await;
        assert!(matches!(many, Outcome::Err(Error::Custom(_))));
        if let Outcome::Err(Error::Custom(msg)) = many {
            assert!(
                msg.contains("Expected zero or one row, found 2"),
                "unexpected message: {msg}"
            );
        }

        let one_or_none_hit = unwrap_outcome(
            select!(User)
                .filter(Expr::col("id").eq(1_i64))
                .one_or_none(&cx, &conn)
                .await,
        )
        .expect("one_or_none should return alice");
        assert_eq!(
            one_or_none_hit,
            Some(User {
                id: 1,
                name: "Alice".to_string()
            })
        );

        let one_or_none_missing = unwrap_outcome(
            select!(User)
                .filter(Expr::col("id").eq(999_i64))
                .one_or_none(&cx, &conn)
                .await,
        )
        .expect("one_or_none should return none");
        assert!(one_or_none_missing.is_none());

        let one_or_none_many = select!(User).one_or_none(&cx, &conn).await;
        assert!(matches!(one_or_none_many, Outcome::Err(Error::Custom(_))));
        if let Outcome::Err(Error::Custom(msg)) = one_or_none_many {
            assert!(
                msg.contains("Expected zero or one row, found 2"),
                "unexpected message: {msg}"
            );
        }
    });
}

#[test]
fn keyless_eager_cardinality_ignores_computed_fields() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "notes_without_keys")]
    struct Note {
        body: Option<String>,
        user_id: Option<i64>,
        #[sqlmodel(computed)]
        summary: String,
        #[sqlmodel(relationship(model = "User", foreign_key = "user_id"))]
        user: Lazy<User>,
    }

    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for statement in [
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE notes_without_keys (body TEXT, user_id INTEGER)",
            "INSERT INTO users VALUES (1, 'Alice')",
            "INSERT INTO notes_without_keys VALUES ('first', 1), ('first', 1), ('second', 1), (NULL, NULL)",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await).unwrap();
        }
        let query = || select!(Note).eager(EagerLoader::new().include("user"));
        let rows = unwrap_outcome(query().all_eager(&cx, &conn).await).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|note| note.summary.is_empty()));
        assert!(rows.iter().all(|note| note.user.get().unwrap().id == 1));
        assert_eq!(unwrap_outcome(query().count(&cx, &conn).await).unwrap(), 2);
        assert_eq!(unwrap_outcome(query().count_page(&cx, &conn).await).unwrap(), 2);
        assert!(unwrap_outcome(query().exists(&cx, &conn).await).unwrap());

        // All-NULL stored values have no root identity. A virtual field must
        // not make the aggregate count a row that hydration discards.
        let empty = || query().filter(Expr::col("user_id").is_null());
        assert!(unwrap_outcome(empty().all_eager(&cx, &conn).await).unwrap().is_empty());
        assert_eq!(unwrap_outcome(empty().count(&cx, &conn).await).unwrap(), 0);
        assert_eq!(unwrap_outcome(empty().count_page(&cx, &conn).await).unwrap(), 0);
        assert!(!unwrap_outcome(empty().exists(&cx, &conn).await).unwrap());
    });
}
