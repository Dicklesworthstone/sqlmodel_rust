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
            for dialect in [Dialect::Sqlite, Dialect::Postgres] {
                assert!(
                    names()
                        .insert_into::<Manager>(&["name"])
                        .on_conflict_do_update_exprs([("name", Expr::lit("wrong owner"))])
                        .build_with_dialect(dialect)
                        .is_err(),
                    "expression updates cannot bypass subtype ownership checks"
                );
            }
        });
}

#[test]
fn refresh_from_select_preserves_existing_fields_and_rolls_back_unrelated_conflicts() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "main.excluded")]
    struct Summary {
        #[sqlmodel(primary_key, auto_increment)]
        id: Option<i64>,
        tenant: i64,
        #[sqlmodel(column = "external key")]
        key: String,
        revision: i64,
        #[sqlmodel(skip_update)]
        creator: String,
        note: String,
    }

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let db = SqliteConnection::open_memory().unwrap();
        db.execute_raw(r#"
            CREATE TABLE source_entries(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
            CREATE TABLE excluded(
                id INTEGER PRIMARY KEY, tenant INTEGER, "external key" TEXT COLLATE NOCASE,
                revision INTEGER UNIQUE, creator TEXT, note TEXT DEFAULT 'fresh',
                UNIQUE(tenant, "external key")
            );
            INSERT INTO source_entries VALUES (1,'Ada'),(2,'Bea');
            INSERT INTO excluded VALUES (100,0,'ADA',5,'original','retained');
        "#).unwrap();
        let transfer = |minimum| {
            select!(Entry).filter(Expr::col("id").ge(Expr::lit(Value::BigInt(minimum))))
                .project("true", Expr::lit(0_i64))
                .project("incoming_key", Expr::col("name"))
                .project("revision", Expr::col("id").add(10_i64))
                .project("creator", Expr::lit("import"))
                .cte("incoming").select()
                .into_compound().order_by(Expr::col("revision").desc()).limit(20)
                .insert_into::<Summary>(&["tenant", "external key", "revision", "creator"])
        };
        let refresh = || transfer(1).on_conflict_target_do_update(&["tenant","external key"], &[]);
        let (pg, params) = refresh().build_returning_with_dialect(Dialect::Postgres).unwrap();
        assert!(pg.contains(r#"ON CONFLICT ("tenant", "external key") DO UPDATE SET "revision" = EXCLUDED."revision" RETURNING *"#));
        assert_eq!(params, [Value::BigInt(0), Value::BigInt(10), Value::from("import"), Value::BigInt(1)]);
        assert!(refresh().build_with_dialect(Dialect::Mysql).is_err());

        let tx = ok(db.begin(&cx).await);
        let rows = ok(refresh().execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await);
        assert_eq!(rows.len(), 2);
        let preserved = rows.iter().find(|row|row.get_named::<String>("external key").unwrap() == "ADA").unwrap();
        assert_eq!(preserved.get_named::<i64>("id").unwrap(),100);
        assert_eq!(preserved.get_named::<i64>("revision").unwrap(),11);
        assert_eq!(preserved.get_named::<String>("creator").unwrap(),"original");
        assert_eq!(preserved.get_named::<String>("note").unwrap(),"retained");
        let fresh = rows.iter().find(|row|row.get_named::<String>("external key").unwrap() == "Bea").unwrap();
        assert_eq!(fresh.get_named::<String>("creator").unwrap(),"import");
        assert_eq!(fresh.get_named::<String>("note").unwrap(),"fresh");
        ok(tx.rollback(&cx).await);
        let only = ok(select!(Summary).one(&cx, &db).await);
        assert_eq!((only.key.as_str(), only.revision), ("ADA", 5));

        // Cy is visited before Bea. Bea's revision collides with an unrelated
        // key, so a targeted ignore must roll back Cy as well.
        db.execute_raw(r#"INSERT INTO source_entries VALUES (3,'Cy');
            INSERT INTO excluded (tenant, "external key", revision) VALUES (0,'other',12);"#).unwrap();
        let targeted = transfer(2).on_conflict_target_do_nothing(&["tenant", "external key"]);
        assert!(matches!(targeted.execute(&cx,&db).await, Outcome::Err(_)));
        assert_eq!(ok(select!(Summary).count(&cx,&db).await),2);
        let inserted = ok(transfer(1).on_conflict_do_nothing().execute_returning(&cx,&db).await);
        assert_eq!(inserted.len(),1);
        assert_eq!(inserted[0].get_named::<String>("external key").unwrap(),"Cy");

        for update in ["id","creator","note","missing"] {
            assert!(transfer(1).on_conflict_do_update(&[update]).build_with_dialect(Dialect::Sqlite).is_err());
        }
        for target in [vec!["missing"], vec!["tenant","tenant"]] {
            assert!(transfer(1).on_conflict_target_do_nothing(&target).build_with_dialect(Dialect::Sqlite).is_err());
        }
    });
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "main.excluded")]
struct RevisionSummary {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    revision: i64,
    #[sqlmodel(column = "hit count")]
    hits: i64,
    applied: i64,
    blocked: bool,
    #[sqlmodel(skip_update)]
    creator: String,
    #[sqlmodel(skip_insert)]
    stamp: String,
}

fn revision_source(minimum: i64) -> impl SetQuery<Output = Row> {
    select!(Entry)
        .filter(Expr::col("id").ge(minimum))
        .project("id", Expr::col("id"))
        .project("name", Expr::col("name"))
        .project("revision", Expr::col("id").add(10_i64))
        .project("hits", Expr::col("id").mul(100_i64))
        .project("creator", Expr::lit("import"))
        .cte("incoming revisions")
        .select()
        .into_compound()
        .order_by(Expr::col("id").asc())
}

#[test]
fn conditional_import_accumulates_only_newer_revisions_and_returns_actual_writes() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteConnection::open_memory().unwrap();
            db.execute_raw(
                r#"
                CREATE TABLE source_entries(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
                CREATE TABLE excluded(
                    id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE,
                    revision INTEGER NOT NULL, "hit count" INTEGER NOT NULL,
                    applied INTEGER NOT NULL DEFAULT 7,
                    blocked BOOLEAN NOT NULL DEFAULT FALSE,
                    creator TEXT NOT NULL, stamp TEXT NOT NULL DEFAULT 'generated'
                );
                INSERT INTO source_entries VALUES (1,'Ada'),(2,'Bea'),(3,'Cy'),(4,'Dee');
                INSERT INTO excluded VALUES
                    (1,'original Ada',50,100,2,FALSE,'original','old stamp'),
                    (2,'original Bea',1,20,2,FALSE,'original','old stamp'),
                    (4,'original Dee',1,40,4,TRUE,'original','old stamp');
                "#,
            )
            .unwrap();
            let import = revision_source(1)
                .insert_into::<RevisionSummary>(&["id", "name", "revision", "hit count", "creator"])
                // A predicate can precede the action; both predicates survive.
                .on_conflict_update_where(
                    Expr::qualified("excluded", "revision")
                        .gt(Expr::qualified("insert_target", "revision")),
                )
                .on_conflict_do_update_exprs([
                    (
                        "hit count",
                        Expr::qualified("insert_target", "hit count")
                            .add(Expr::qualified("excluded", "hit count"))
                            .add(5_i64),
                    ),
                    (
                        "applied",
                        Expr::qualified("insert_target", "applied").add(1_i64),
                    ),
                    ("revision", Expr::qualified("excluded", "revision")),
                    ("name", Expr::qualified("excluded", "name")),
                ])
                .on_conflict_update_where(Expr::qualified("insert_target", "blocked").eq(false));
            for dialect in [Dialect::Sqlite, Dialect::Postgres] {
                let (sql, params) = import.build_returning_with_dialect(dialect).unwrap();
                assert!(sql.starts_with(r#"INSERT INTO "main"."excluded" AS insert_target"#));
                assert!(sql.contains(
                    r#""hit count" = "insert_target"."hit count" + "excluded"."hit count""#
                ));
                assert!(sql.ends_with("RETURNING *"));
                assert_eq!(
                    params,
                    [
                        Value::BigInt(10),
                        Value::BigInt(100),
                        Value::from("import"),
                        Value::BigInt(1),
                        Value::BigInt(5),
                        Value::BigInt(1),
                        Value::Bool(false),
                    ],
                );
            }
            assert!(import.build_with_dialect(Dialect::Mysql).is_err());

            let tx = ok(db.begin(&cx).await);
            let mut returned = ok(import
                .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite)
                .await);
            returned.sort_by_key(|row| row.get_named::<i64>("id").unwrap());
            assert_eq!(returned.len(), 2, "stale and blocked rows are not returned");
            assert_eq!(returned[0].get_named::<i64>("id").unwrap(), 2);
            assert_eq!(returned[0].get_named::<i64>("revision").unwrap(), 12);
            assert_eq!(returned[0].get_named::<i64>("hit count").unwrap(), 225);
            assert_eq!(returned[0].get_named::<i64>("applied").unwrap(), 3);
            assert_eq!(
                returned[0].get_named::<String>("creator").unwrap(),
                "original"
            );
            assert_eq!(
                returned[0].get_named::<String>("stamp").unwrap(),
                "old stamp"
            );
            assert_eq!(returned[1].get_named::<i64>("id").unwrap(), 3);
            assert_eq!(returned[1].get_named::<i64>("hit count").unwrap(), 300);
            assert_eq!(returned[1].get_named::<i64>("applied").unwrap(), 7);
            assert_eq!(
                returned[1].get_named::<String>("creator").unwrap(),
                "import"
            );
            assert_eq!(
                returned[1].get_named::<String>("stamp").unwrap(),
                "generated"
            );
            ok(tx.rollback(&cx).await);
            let originals = ok(select!(RevisionSummary)
                .order_by(Expr::col("id").asc())
                .all(&cx, &db)
                .await);
            assert_eq!(originals.len(), 3);
            assert_eq!(
                (
                    originals[1].revision,
                    originals[1].hits,
                    originals[1].applied
                ),
                (1, 20, 2)
            );

            assert_eq!(ok(import.execute(&cx, &db).await), 2);
            assert_eq!(
                ok(import.execute(&cx, &db).await),
                0,
                "replaying revisions does not accumulate twice"
            );
            assert!(ok(import.execute_returning(&cx, &db).await).is_empty());

            let snapshot = || async {
                ok(select!(RevisionSummary)
                    .order_by(Expr::col("id").asc())
                    .all(&cx, &db)
                    .await)
                .into_iter()
                .map(|row| (row.id, row.name, row.revision, row.hits, row.applied))
                .collect::<Vec<_>>()
            };
            let before = snapshot().await;
            assert_eq!(before[0], (1, "original Ada".into(), 50, 100, 2));
            assert_eq!(before[3], (4, "original Dee".into(), 1, 40, 4));
            let guarded_raw = revision_source(1)
                .insert_into::<RevisionSummary>(&["id", "name", "revision", "hit count", "creator"])
                .on_conflict_do_update_exprs([(
                    "applied",
                    Expr::qualified("insert_target", "applied").add(1_i64),
                )])
                .on_conflict_update_where(Expr::raw("1 = 1 OR 1 = 0"))
                .on_conflict_update_where(Expr::lit(false));
            assert_eq!(ok(guarded_raw.execute(&cx, &db).await), 0);
            assert_eq!(
                snapshot().await,
                before,
                "raw OR cannot bypass a later update guard"
            );
            // Row 2 updates first; row 3 then violates the separate unique name
            // constraint. The entire INSERT SELECT must undo both assignments.
            let failed = revision_source(2)
                .insert_into::<RevisionSummary>(&["id", "name", "revision", "hit count", "creator"])
                .on_conflict_target_do_update_exprs(
                    &["id"],
                    [
                        ("name", Expr::lit("same import name")),
                        (
                            "hit count",
                            Expr::qualified("insert_target", "hit count").add(1_i64),
                        ),
                    ],
                );
            assert!(matches!(failed.execute(&cx, &db).await, Outcome::Err(_)));
            assert_eq!(snapshot().await, before);

            // The conditional policy also composes with existing copied-column
            // actions, without overwriting omitted counters or insert-only data.
            db.execute_raw("UPDATE excluded SET revision = 1 WHERE id = 2")
                .unwrap();
            let copied = revision_source(1)
                .insert_into::<RevisionSummary>(&["id", "name", "revision", "hit count", "creator"])
                .on_conflict_target_do_update(&["id"], &["revision"])
                .on_conflict_update_where(
                    Expr::qualified("excluded", "revision")
                        .gt(Expr::qualified("insert_target", "revision"))
                        .and(Expr::qualified("insert_target", "blocked").eq(false)),
                );
            let rows = ok(copied.execute_returning(&cx, &db).await);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 2);
            assert_eq!(rows[0].get_named::<i64>("hit count").unwrap(), 225);
        });
}

#[test]
fn conditional_import_preflights_assignments_predicates_and_nested_queries() {
    let transfer = || {
        revision_source(1).insert_into::<RevisionSummary>(&[
            "id",
            "name",
            "revision",
            "hit count",
            "creator",
        ])
    };
    for column in ["missing", "id", "creator", "stamp"] {
        assert!(
            transfer()
                .on_conflict_do_update_exprs([(column, Expr::lit(1_i64))])
                .build_with_dialect(Dialect::Sqlite)
                .is_err()
        );
    }
    assert!(
        transfer()
            .on_conflict_do_update_exprs([
                ("revision", Expr::lit(1_i64)),
                ("revision", Expr::lit(2_i64))
            ])
            .build_with_dialect(Dialect::Postgres)
            .is_err()
    );
    assert!(
        transfer()
            .on_conflict_do_update_exprs(Vec::<(&str, Expr)>::new())
            .build_with_dialect(Dialect::Postgres)
            .is_err()
    );
    assert!(
        transfer()
            .on_conflict_update_where(Expr::lit(true))
            .build_with_dialect(Dialect::Sqlite)
            .is_err()
    );
    assert!(
        transfer()
            .on_conflict_do_nothing()
            .on_conflict_update_where(Expr::lit(true))
            .build_with_dialect(Dialect::Sqlite)
            .is_err()
    );
    assert!(
        select!(Entry)
            .project("id", Expr::col("id"))
            .insert_into::<RevisionSummary>(&["id"])
            .on_conflict_do_update(&[])
            .on_conflict_update_where(Expr::lit(true))
            .build_with_dialect(Dialect::Sqlite)
            .is_err()
    );
    let defaults =
        transfer().on_conflict_do_update_exprs([("applied", Expr::lit(Value::Default).paren())]);
    let (sql, params) = defaults.build_with_dialect(Dialect::Postgres).unwrap();
    assert!(sql.ends_with(r#"DO UPDATE SET "applied" = DEFAULT"#));
    assert_eq!(params.len(), 4);
    assert!(defaults.build_with_dialect(Dialect::Sqlite).is_err());

    for expression in [
        Expr::lit(Value::Default).add(1_i64),
        Expr::tuple([Expr::lit(1_i64), Expr::lit(2_i64)]),
        Expr::exists("SELECT $1", vec![Value::Default]),
        select!(Entry)
            .project("id", Expr::col("id"))
            .project("name", Expr::col("name"))
            .into_scalar(),
    ] {
        assert!(
            transfer()
                .on_conflict_do_update_exprs([("revision", expression)])
                .build_with_dialect(Dialect::Postgres)
                .is_err()
        );
    }
    for predicate in [
        Expr::lit(Value::Default),
        Expr::tuple([Expr::lit(true), Expr::lit(false)]),
        Expr::exists_query(select!(Entry).for_update().into_query()),
    ] {
        assert!(
            transfer()
                .on_conflict_do_update(&["revision"])
                .on_conflict_update_where(predicate)
                .build_with_dialect(Dialect::Sqlite)
                .is_err()
        );
    }
}
