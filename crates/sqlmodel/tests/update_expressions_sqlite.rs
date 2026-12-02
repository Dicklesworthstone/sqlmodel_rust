#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use sqlmodel::UpdateBuilder;
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;
use std::sync::Arc;

fn ok<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        Outcome::Err(error) => panic!("{error}"),
        Outcome::Cancelled(reason) => panic!("cancelled: {reason:?}"),
        Outcome::Panicked(panic) => panic!("panicked: {panic:?}"),
    }
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "atomic_accounts")]
struct Account {
    #[sqlmodel(primary_key)]
    id: i64,
    balance: i64,
    label: String,
}

#[test]
fn concurrent_expression_updates_preserve_every_increment_and_rollback() {
    let conn = Arc::new(SqliteConnection::open_memory().unwrap());
    let cx = Cx::for_testing();
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    runtime.block_on(async {
        ok(conn.execute(&cx, "CREATE TABLE atomic_accounts(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL DEFAULT 0, label TEXT NOT NULL)", &[]).await);
        ok(insert!(&Account { id: 1, balance: 0, label: "before".into() }).execute(&cx, conn.as_ref()).await);
    });
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let conn = Arc::clone(&conn);
            scope.spawn(move || {
                let cx = Cx::for_testing();
                RuntimeBuilder::current_thread()
                    .build()
                    .unwrap()
                    .block_on(async {
                        for _ in 0..50 {
                            assert_eq!(
                                ok(UpdateBuilder::<Account>::empty()
                                    .set_expr("balance", Expr::col("balance").add(1_i64))
                                    .filter(Expr::col("id").eq(1_i64))
                                    .execute(&cx, conn.as_ref())
                                    .await),
                                1
                            );
                        }
                    });
            });
        }
    });
    runtime.block_on(async {
        let row = ok(select!(Account).one(&cx, conn.as_ref()).await);
        assert_eq!(row.balance, 200);
        let tx = ok(conn.begin(&cx).await);
        ok(UpdateBuilder::<Account>::empty()
            .set_expr("balance", Expr::col("balance").sub(50_i64))
            .set_expr(
                "label",
                Expr::case()
                    .when(Expr::col("balance").ge(100_i64), Expr::lit("large"))
                    .otherwise(Expr::lit("small")),
            )
            .filter(Expr::col("id").eq(1_i64))
            .execute_in_transaction(&cx, &tx, Dialect::Sqlite)
            .await);
        ok(tx.rollback(&cx).await);
        let row = ok(select!(Account).one(&cx, conn.as_ref()).await);
        assert_eq!((row.balance, row.label.as_str()), (200, "before"));

        for returning in [false, true] {
            let invalid = UpdateBuilder::<Account>::empty()
                .set_expr("balance", Expr::lit(Value::Default).paren())
                .filter(Expr::col("id").eq(1_i64));
            let rejected = if returning {
                matches!(
                    invalid.execute_returning(&cx, conn.as_ref()).await,
                    Outcome::Err(_)
                )
            } else {
                matches!(invalid.execute(&cx, conn.as_ref()).await, Outcome::Err(_))
            };
            assert!(rejected);
        }
        let stale = Account {
            id: 1,
            balance: -999,
            label: "stale".into(),
        };
        let rows = ok(UpdateBuilder::new(&stale)
            .set_expr("BALANCE", Expr::col("balance").add(3_i64))
            .set_expr("label", Expr::col("label").upper())
            .execute_returning(&cx, conn.as_ref())
            .await);
        assert_eq!(rows[0].get_named::<i64>("balance").unwrap(), 203);
        assert_eq!(rows[0].get_named::<String>("label").unwrap(), "BEFORE");
    });
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "main.atomic_people", inheritance = "joined")]
struct Person {
    #[sqlmodel(primary_key)]
    id: i64,
    points: i64,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "main.atomic_members", inherits = "Person")]
struct Member {
    #[sqlmodel(parent)]
    person: Person,
    #[sqlmodel(primary_key)]
    id: i64,
    rank: i64,
}

#[test]
fn qualified_joined_expression_updates_preserve_table_ownership_and_atomicity() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE main.atomic_people(id INTEGER PRIMARY KEY, points INTEGER NOT NULL)",
            "CREATE TABLE main.atomic_members(id INTEGER PRIMARY KEY REFERENCES atomic_people(id), rank INTEGER NOT NULL UNIQUE)",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        for (id, points, rank) in [(7, 10, 2), (8, 20, 4)] {
            ok(insert!(&Member { person: Person { id, points }, id, rank }).execute(&cx, &conn).await);
        }
        let rows = ok(UpdateBuilder::<Member>::empty()
            .set_expr("main.atomic_people.points", Expr::table_column("main.atomic_people", "points").add(3_i64))
            .set_expr("main.atomic_members.rank", Expr::col("rank").add(1_i64))
            .filter(Expr::table_column("main.atomic_members", "id").eq(7_i64))
            .execute_returning(&cx, &conn).await);
        assert_eq!(rows.len(), 1);
        let member = ok(select!(Member).filter(Expr::col("rank").eq(3_i64)).one(&cx, &conn).await);
        assert_eq!((member.person.points, member.rank), (13, 3));
        for expression in [
            Expr::col("points"),
            Expr::table_column("main.atomic_people", "points"),
            Expr::raw("rank + 1"),
        ] {
            assert!(matches!(UpdateBuilder::<Member>::empty()
                .set_expr("points", Expr::col("points").add(50_i64))
                .set_expr("rank", expression)
                .filter(Expr::table_column("main.atomic_members", "id").eq(7_i64))
                .execute(&cx, &conn).await, Outcome::Err(_)));
        }
        assert!(matches!(UpdateBuilder::<Member>::empty()
            .set_expr("points", Expr::col("points").add(100_i64))
            .set_expr("rank", Expr::col("rank").add(1_i64))
            .filter(Expr::table_column("main.atomic_members", "id").eq(7_i64))
            .execute_returning(&cx, &conn).await, Outcome::Err(_)));
        let member = ok(select!(Member).filter(Expr::col("rank").eq(3_i64)).one(&cx, &conn).await);
        assert_eq!((member.person.points, member.rank), (13, 3));
    });
}
