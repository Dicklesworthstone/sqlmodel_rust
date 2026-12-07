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
fn update_returning_composes_with_caller_owned_commit_and_rollback() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        for commit in [false, true] {
            let conn = SqliteConnection::open_memory().unwrap();
            ok(conn.execute(&cx, "CREATE TABLE atomic_accounts(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, label TEXT NOT NULL)", &[]).await);
            ok(conn.execute(&cx, "INSERT INTO atomic_accounts VALUES (1, 10, 'selected'), (2, 20, 'neighbor')", &[]).await);
            let tx = ok(conn.begin(&cx).await);
            ok(tx.execute(&cx, "INSERT INTO atomic_accounts VALUES (3, 30, 'prefix')", &[]).await);
            let rows = ok(UpdateBuilder::<Account>::empty()
                .set_expr("balance", Expr::col("balance").add(7_i64))
                .set("label", "returned")
                .filter(Expr::col("label").eq("selected"))
                .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite)
                .await);
            assert_eq!(rows.len(), 1);
            let returned = Account::from_row(&rows[0]).unwrap();
            assert_eq!((returned.id, returned.balance, returned.label.as_str()), (1, 17, "returned"));

            // Instance updates retain their identity guard even with a broad
            // filter, and return stored fields omitted by set_only.
            let input = Account { id: 2, balance: -999, label: "instance".into() };
            let rows = ok(UpdateBuilder::new(&input)
                .set_only(&["label"])
                .filter(Expr::col("id").gt(0_i64))
                .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite)
                .await);
            assert_eq!(rows.len(), 1);
            let returned = Account::from_row(&rows[0]).unwrap();
            assert_eq!((returned.id, returned.balance, returned.label.as_str()), (2, 20, "instance"));
            assert!(ok(UpdateBuilder::<Account>::empty()
                .set("balance", 0_i64)
                .filter(Expr::col("id").eq(99_i64))
                .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite)
                .await).is_empty());
            assert!(ok(UpdateBuilder::<Account>::empty()
                .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite)
                .await).is_empty());
            let invalid = UpdateBuilder::<Account>::empty()
                .set_expr("balance", Expr::lit(Value::Default).paren())
                .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite)
                .await;
            assert!(matches!(invalid, Outcome::Err(_)), "{invalid:?}");
            // Success, an empty result, and preflight failure all leave the
            // transaction and its preceding writes owned by the application.
            ok(tx.execute(&cx, "INSERT INTO atomic_accounts VALUES (4, 40, 'suffix')", &[]).await);
            if commit {
                ok(tx.commit(&cx).await);
            } else {
                ok(tx.rollback(&cx).await);
            }
            let models = ok(select!(Account).order_by(Expr::col("id").asc()).all(&cx, &conn).await);
            assert_eq!(models.len(), if commit { 4 } else { 2 });
            assert_eq!((models[0].balance, models[0].label.as_str()), if commit { (17, "returned") } else { (10, "selected") });
            assert_eq!((models[1].balance, models[1].label.as_str()), if commit { (20, "instance") } else { (20, "neighbor") });
        }
    });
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

#[test]
fn upserts_preserve_stored_insert_only_columns_across_single_and_bulk_writes() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "protected_upserts")]
    struct Record {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(unique)]
        code: String,
        #[sqlmodel(skip_update)]
        created_by: String,
        label: String,
    }
    fn record(id: i64, code: &str, creator: &str, label: &str) -> Record {
        Record {
            id,
            code: code.into(),
            created_by: creator.into(),
            label: label.into(),
        }
    }

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let db = SqliteConnection::open_memory().unwrap();
        ok(db.execute(&cx, "CREATE TABLE protected_upserts(id INTEGER PRIMARY KEY, code TEXT UNIQUE, created_by TEXT, label TEXT)", &[]).await);
        ok(insert!(&record(1,"alpha","Ada","first")).execute(&cx,&db).await);
        let changed = record(100,"alpha","unexpected","updated");
        let sql = insert!(&changed).on_conflict_target_do_update(&["code"], &[]);
        for dialect in [Dialect::Sqlite,Dialect::Postgres,Dialect::Mysql] {
            let (sql, _) = sql.build_with_dialect(dialect);
            let assignments = sql.split("UPDATE ").last().unwrap();
            assert!(assignments.contains(&dialect.quote_identifier("label")));
            assert!(!assignments.contains(&dialect.quote_identifier("created_by")));
        }
        let row = ok(sql.execute_returning(&cx,&db).await).unwrap();
        let stored = Record::from_row(&row).unwrap();
        assert_eq!((stored.id,stored.created_by.as_str(),stored.label.as_str()), (1,"Ada","updated"));

        let tx = ok(db.begin(&cx).await);
        let rows = [record(1,"alpha","unexpected","again"),record(2,"beta","Bea","new")];
        let returned = ok(insert_many!(&rows).on_conflict_do_update(&[]).execute_returning_in_transaction(&cx,&tx,Dialect::Sqlite).await);
        assert_eq!(returned.len(), 2);
        assert_eq!(returned[0].get_named::<String>("created_by").unwrap(),"Ada");
        assert_eq!(returned[1].get_named::<String>("created_by").unwrap(),"Bea");
        let invalid = [record(3,"fresh","new","fresh"),changed.clone()];
        for field in ["id","created_by"] {
            assert!(matches!(insert_many!(&invalid).on_conflict_target_do_update(&["code"], &[field]).execute_in_transaction(&cx,&tx,Dialect::Sqlite).await, Outcome::Err(_)));
        }
        assert!(ok(tx.query(&cx,"SELECT id FROM protected_upserts WHERE code='fresh'",&[]).await).is_empty());
        ok(tx.commit(&cx).await);
        let stored = ok(select!(Record).filter(Expr::col("code").eq("alpha")).one(&cx,&db).await);
        assert_eq!((stored.id,stored.created_by.as_str(),stored.label.as_str()), (1,"Ada","again"));
    });
}
