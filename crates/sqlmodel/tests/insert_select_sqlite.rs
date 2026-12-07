#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

fn ok<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        Outcome::Err(error) => panic!("{error}"),
        Outcome::Cancelled(reason) => panic!("cancelled: {reason:?}"),
        Outcome::Panicked(info) => panic!("panicked: {info:?}"),
    }
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "source_entries")]
struct Entry {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "main.archive")]
struct Archive {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(column = "display name")]
    title: String,
    #[sqlmodel(skip_insert)]
    stamp: String,
}

#[test]
fn insert_select_copies_a_compound_page_with_defaults_and_rolls_back_a_failed_statement() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let db = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE source_entries(id INTEGER PRIMARY KEY, name TEXT)",
            r#"CREATE TABLE archive(id INTEGER PRIMARY KEY, "display name" TEXT UNIQUE, stamp TEXT DEFAULT 'new')"#,
            "INSERT INTO source_entries VALUES(1,'Ada'),(2,'Bea'),(3,'Cy')",
        ] { ok(db.execute(&cx,sql,&[]).await); }
        let names = |id:i64| select!(Entry).filter(Expr::col("id").ge(id)).project("name",Expr::col("name"));
        let page = names(1).cte("all names").select().union(names(3)).order_by(Expr::col("name").asc()).limit(2);
        let insert = page.insert_into::<Archive>(&["display name"]);
        assert!(insert.build_returning_with_dialect(Dialect::Mysql).is_err());
        let tx = ok(db.begin(&cx).await);
        let rows = ok(insert.execute_returning_in_transaction(&cx,&tx,Dialect::Sqlite).await);
        let mut names_returned = rows.iter().map(|r|r.get_named::<String>("display name").unwrap()).collect::<Vec<_>>();
        names_returned.sort();
        assert_eq!(names_returned,["Ada","Bea"]);
        assert!(rows.iter().all(|r|r.get_named::<String>("stamp").unwrap()=="new" && r.get_named::<i64>("id").unwrap()>0));
        ok(tx.rollback(&cx).await);
        assert_eq!(ok(select!(Archive).count(&cx,&db).await),0);
        assert_eq!(ok(insert.execute(&cx,&db).await),2);
        // Cy is selected first, then Bea collides. SQLite must undo Cy too.
        let failed = names(2).into_compound().order_by(Expr::col("name").desc()).insert_into::<Archive>(&["display name"]);
        assert!(matches!(failed.execute(&cx,&db).await,Outcome::Err(_)));
        assert_eq!(ok(select!(Archive).count(&cx,&db).await),2);
        assert!(ok(names(9).insert_into::<Archive>(&["display name"]).execute_returning(&cx,&db).await).is_empty());
        for columns in [vec![],vec!["stamp"],vec!["missing"],vec!["id","display name"]] {
            assert!(names(1).insert_into::<Archive>(&columns).build_with_dialect(Dialect::Sqlite).is_err());
        }
        let duplicate = names(1).project("second",Expr::col("name")).insert_into::<Archive>(&["display name","display name"]);
        assert!(duplicate.build_with_dialect(Dialect::Sqlite).is_err());
    });
}

#[test]
fn insert_select_supplies_single_table_subtype_ownership_before_source_bindings() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "staff", inheritance = "single", discriminator = "kind")]
    struct Staff {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
        kind: String,
    }
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(inherits = "Staff", discriminator_value = "manager")]
    struct Manager {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
    }
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE source_entries(id INTEGER PRIMARY KEY,name TEXT)",
                "CREATE TABLE staff(id INTEGER PRIMARY KEY,name TEXT,kind TEXT NOT NULL)",
                "INSERT INTO source_entries VALUES(3,'Cy'),(4,'Dee')",
            ] {
                ok(db.execute(&cx, sql, &[]).await);
            }
            let names = || {
                select!(Entry)
                    .filter(Expr::col("id").gt(3_i64))
                    .project("name", Expr::col("name"))
            };
            let insert = names().insert_into::<Manager>(&["name"]);
            for d in [Dialect::Mysql, Dialect::Postgres, Dialect::Sqlite] {
                let (sql, params) = insert.build_with_dialect(d).unwrap();
                assert_eq!(params, [Value::from("manager"), Value::BigInt(3)]);
                if d != Dialect::Mysql {
                    assert!(sql.contains(&d.placeholder(2)));
                }
            }
            let tx = ok(db.begin(&cx).await);
            assert_eq!(
                ok(insert
                    .execute_in_transaction(&cx, &tx, Dialect::Sqlite)
                    .await),
                1
            );
            ok(tx.commit(&cx).await);
            let actual = ok(select!(Staff).one(&cx, &db).await);
            assert_eq!(
                (actual.name.as_str(), actual.kind.as_str()),
                ("Dee", "manager")
            );
            assert!(
                names()
                    .insert_into::<Manager>(&["kind"])
                    .build_with_dialect(Dialect::Sqlite)
                    .is_err()
            );
        });
}
