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
fn typed_reads_share_the_callers_transaction_and_savepoints() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "reader_notes")]
    struct Note {
        #[sqlmodel(primary_key)]
        id: i64,
        user_id: i64,
        #[sqlmodel(relationship(model = "User", foreign_key = "user_id"))]
        user: Lazy<User>,
    }

    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for statement in [
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE reader_notes (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL)",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await).unwrap();
        }
        let dialect = conn.dialect();
        let tx = unwrap_outcome(conn.begin(&cx).await).unwrap();
        let reader = TransactionReader::new(&tx, dialect);
        unwrap_outcome(
            tx.execute(&cx, "INSERT INTO users VALUES (1,'Ada')", &[])
                .await,
        )
        .unwrap();
        unwrap_outcome(
            tx.execute(&cx, "INSERT INTO reader_notes VALUES (1,1)", &[])
                .await,
        )
        .unwrap();
        let notes = || select!(Note).eager(EagerLoader::new().include("user"));
        let note = unwrap_outcome(notes().one(&cx, &reader).await).unwrap();
        assert_eq!(note.user.get().unwrap().name, "Ada");
        unwrap_outcome(tx.savepoint(&cx, "more").await).unwrap();
        unwrap_outcome(
            tx.execute(&cx, "INSERT INTO reader_notes VALUES (2,1)", &[])
                .await,
        )
        .unwrap();
        assert!(matches!(
            notes().one_or_none(&cx, &reader).await,
            Outcome::Err(_)
        ));
        assert_eq!(
            unwrap_outcome(notes().count(&cx, &reader).await).unwrap(),
            2
        );
        assert_eq!(
            unwrap_outcome(notes().offset(1).count_page(&cx, &reader).await).unwrap(),
            1
        );
        let page = notes()
            .order_by(Expr::table_column(Note::TABLE_NAME, "id").asc())
            .offset(1);
        let second = unwrap_outcome(page.first(&cx, &reader).await)
            .unwrap()
            .unwrap();
        assert_eq!(second.id, 2);
        assert_eq!(second.user.get().unwrap().name, "Ada");
        let scores = select!(Note)
            .order_by(Expr::col("id").asc())
            .project("value", Expr::col("id").add(10_i64));
        assert_eq!(
            unwrap_outcome(scores.values::<i64>(&cx, &reader).await).unwrap(),
            [11, 12]
        );
        unwrap_outcome(tx.rollback_to(&cx, "more").await).unwrap();
        assert!(!unwrap_outcome(notes().offset(1).exists(&cx, &reader).await).unwrap());
        assert_eq!(
            unwrap_outcome(notes().all_eager(&cx, &reader).await)
                .unwrap()
                .len(),
            1
        );
        unwrap_outcome(tx.rollback(&cx).await).unwrap();
        assert!(!unwrap_outcome(select!(User).exists(&cx, &conn).await).unwrap());
        assert!(!unwrap_outcome(select!(Note).exists(&cx, &conn).await).unwrap());
    });
}

#[test]
fn typed_ctes_compose_recursive_projections_and_compound_reads_in_transactions() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "edges")]
    struct Edge {
        #[sqlmodel(primary_key)]
        id: i64,
        src: i64,
        dst: i64,
    }

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT)",
            "CREATE TABLE edges(id INTEGER PRIMARY KEY, src INTEGER, dst INTEGER)",
            "INSERT INTO users VALUES(1,'Ada'), (2,'Bea'), (3,'Cy'), (4,'Dee')",
            "INSERT INTO edges VALUES(1,0,1), (2,1,2), (3,2,1), (4,3,4)",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await).unwrap();
        }
        let dialect = conn.dialect();
        let tx = unwrap_outcome(conn.begin(&cx).await).unwrap();
        let reader = TransactionReader::new(&tx, dialect);
        unwrap_outcome(
            tx.execute(&cx, "INSERT INTO edges VALUES(5,2,3)", &[])
                .await,
        )
        .unwrap();

        let anchor = || {
            select!(Edge)
                .filter(Expr::col("src").eq(0_i64))
                .project("node", Expr::col("dst"))
        };
        let reach = anchor().cte("reach").columns(&["node id"]);
        let step = select!(Edge)
            .join(sqlmodel::Join::inner(
                reach.name(),
                Expr::table_column("edges", "src").eq(reach.col("node id")),
            ))
            .filter(Expr::col("dst").le(3_i64))
            .project("id", Expr::col("dst"));
        // The 1 -> 2 -> 1 cycle terminates because the recursive member uses UNION.
        let reach = reach.recursive_union(step);
        let names = select!(User)
            .join(sqlmodel::Join::inner(
                reach.name(),
                Expr::table_column("users", "id").eq(reach.col("node id")),
            ))
            .filter(Expr::col("id").ge(2_i64))
            .project("name", Expr::col("name"))
            .cte("names")
            .columns(&["eligible name"]);
        let main = select!(User)
            .join(sqlmodel::Join::inner(
                names.name(),
                Expr::table_column("users", "name").eq(names.col("eligible name")),
            ))
            .filter(Expr::col("id").le(8_i64));
        let query = main
            .union_all(select!(User).filter(Expr::col("id").eq(99_i64)))
            .with_cte(reach)
            .with_cte(names)
            .order_by(Expr::col("id").asc());
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let (sql, params) = query.build_with_dialect(dialect).unwrap();
            assert!(sql.starts_with("WITH RECURSIVE "));
            assert!(sql.contains(&dialect.quote_identifier("eligible name")));
            assert_eq!(params, [0_i64, 3, 2, 8, 99].map(Value::BigInt));
            if dialect != Dialect::Mysql {
                assert!(sql.contains(&dialect.placeholder(5)), "{sql}");
            }
        }
        let rows = unwrap_outcome(query.all(&cx, &reader).await).unwrap();
        assert_eq!(
            rows.iter().map(|row| row.name.as_str()).collect::<Vec<_>>(),
            ["Bea", "Cy"]
        );

        let rows = unwrap_outcome(
            anchor()
                .cte("first.step")
                .columns(&["renamed"])
                .select()
                .all(&cx, &reader)
                .await,
        )
        .unwrap();
        assert_eq!(rows[0].get_named::<i64>("renamed").unwrap(), 1);
        let invalid = anchor().cte("bad").columns(&["a", "b"]).select();
        assert!(matches!(invalid.all(&cx, &reader).await, Outcome::Err(_)));

        unwrap_outcome(tx.rollback(&cx).await).unwrap();
        let rows = unwrap_outcome(query.all(&cx, &conn).await).unwrap();
        assert_eq!(
            rows.iter().map(|row| row.name.as_str()).collect::<Vec<_>>(),
            ["Bea"]
        );
    });
}

#[test]
fn typed_compounds_keep_scope_bindings_multiplicity_and_transaction_visibility() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "aliases")]
    struct Alias {
        #[sqlmodel(primary_key)]
        id: i64,
        label: String,
    }

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT)",
            "CREATE TABLE aliases(id INTEGER PRIMARY KEY, label TEXT)",
            "INSERT INTO users VALUES(1,'Ada'), (2,'Bea'), (3,'Cy')",
            "INSERT INTO aliases VALUES(1,'Ada'), (2,'Ada'), (3,'Di')",
        ] {
            unwrap_outcome(conn.execute(&cx, sql, &[]).await).unwrap();
        }
        let dialect = conn.dialect();
        let tx = unwrap_outcome(conn.begin(&cx).await).unwrap();
        let reader = TransactionReader::new(&tx, dialect);
        unwrap_outcome(
            tx.execute(&cx, "INSERT INTO users VALUES(4,'Di')", &[])
                .await,
        )
        .unwrap();

        let users = |min: i64| select!(User).filter(Expr::col("id").ge(min));
        let models = users(3).union(users(4)).order_by(Expr::col("id").desc());
        let actual = unwrap_outcome(models.all(&cx, &reader).await).unwrap();
        assert_eq!(actual.iter().map(|u| u.id).collect::<Vec<_>>(), [4, 3]);

        let names = || users(1).project("name", Expr::col("name"));
        let aliases = |min: i64| {
            select!(Alias)
                .filter(Expr::col("id").ge(min))
                .project("alias", Expr::col("label"))
        };
        let overlap = names()
            .intersect(aliases(1))
            .order_by(Expr::col("name").asc());
        let rows = unwrap_outcome(overlap.all(&cx, &reader).await).unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| r.get_named::<String>("name").unwrap())
                .collect::<Vec<_>>(),
            ["Ada", "Di"]
        );

        // Apply the page inside the right operand. Its union removes duplicate
        // aliases before LIMIT. The outer UNION ALL keeps the duplicate Ada.
        let right = aliases(2)
            .union(aliases(3))
            .order_by(Expr::col("alias").asc())
            .limit(1);
        let page = names()
            .union_all(right)
            .order_by(Expr::col("name").asc())
            .limit(2);
        let values = unwrap_outcome(page.values::<String>(&cx, &reader).await).unwrap();
        assert_eq!(values, ["Ada", "Ada"]);

        let first_name = names()
            .union(aliases(1))
            .order_by(Expr::col("name").asc())
            .limit(1);
        let recombined = first_name
            .union_all(aliases(3))
            .order_by(Expr::col("name").asc());
        assert_eq!(
            unwrap_outcome(recombined.values::<String>(&cx, &reader).await).unwrap(),
            ["Ada", "Di"],
        );

        let partial = users(1).columns(&["name", "id"]).union(users(2));
        assert!(matches!(partial.all(&cx, &reader).await, Outcome::Err(_)));
        let invalid = names().union(aliases(1).project("id", Expr::col("id")));
        assert!(matches!(invalid.all(&cx, &reader).await, Outcome::Err(_)));
        assert!(matches!(
            names().except_all(aliases(1)).all(&cx, &reader).await,
            Outcome::Err(_)
        ));
        for dialect in [
            sqlmodel::Dialect::Postgres,
            sqlmodel::Dialect::Mysql,
            sqlmodel::Dialect::Sqlite,
        ] {
            let (sql, params) = page.build_with_dialect(dialect).unwrap();
            assert_eq!(
                params,
                [Value::BigInt(1), Value::BigInt(2), Value::BigInt(3)]
            );
            assert!(sql.contains(&dialect.quote_identifier("aliases")), "{sql}");
            if dialect != sqlmodel::Dialect::Mysql {
                assert!(sql.contains(&dialect.placeholder(3)), "{sql}");
            }
        }

        unwrap_outcome(tx.rollback(&cx).await).unwrap();
        let actual = unwrap_outcome(models.all(&cx, &conn).await).unwrap();
        assert_eq!(actual.iter().map(|u| u.id).collect::<Vec<_>>(), [3]);
    });
}

#[test]
fn attached_schema_joins_return_only_the_selected_models_columns() {
    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "archive.accounts")]
    struct ArchivedAccount {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(column = "display name")]
        label: String,
        #[sqlmodel(column = "label size", skip_insert, skip_update)]
        label_size: i64,
        #[sqlmodel(computed)]
        caption: String,
    }

    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for statement in [
            "ATTACH ':memory:' AS archive",
            "PRAGMA short_column_names=OFF",
            "PRAGMA full_column_names=ON",
            r#"CREATE TABLE archive.accounts (id INTEGER PRIMARY KEY, "display name" TEXT,
                "label size" INTEGER GENERATED ALWAYS AS (length("display name")) STORED)"#,
            r#"CREATE TABLE main.accounts (id INTEGER PRIMARY KEY, "display name" TEXT)"#,
            r#"INSERT INTO archive.accounts (id, "display name") VALUES (1, 'Ada')"#,
            "INSERT INTO main.accounts VALUES (9, 'other'), (10, 'another')",
        ] {
            unwrap_outcome(conn.execute(&cx, statement, &[]).await).unwrap();
        }
        let query = || {
            select!(ArchivedAccount)
                .join(sqlmodel_query::Join::inner(
                    "main.accounts",
                    Expr::table_column(ArchivedAccount::TABLE_NAME, "id")
                        .lt(Expr::table_column("main.accounts", "id")),
                ))
                .distinct()
        };
        let direct = query().build_with_dialect(conn.dialect());
        let deferred = query().into_query().build_with_dialect(conn.dialect());
        assert_eq!(direct, deferred);
        let account = unwrap_outcome(query().one(&cx, &conn).await).unwrap();
        assert_eq!(
            account,
            ArchivedAccount {
                id: 1,
                label: "Ada".to_string(),
                label_size: 3,
                caption: String::new(),
            }
        );
        assert_eq!(unwrap_outcome(query().count(&cx, &conn).await).unwrap(), 1);
        assert!(!unwrap_outcome(query().offset(1).exists(&cx, &conn).await).unwrap());
    });
}

#[test]
fn inferred_primary_keys_keep_metadata_and_key_hooks_consistent() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    struct GeneratedIdentity {
        #[sqlmodel(column = "record_id", auto_increment)]
        id: Option<i64>,
        name: String,
    }

    let mut generated = GeneratedIdentity {
        id: None,
        name: "kept".into(),
    };
    assert_eq!(GeneratedIdentity::PRIMARY_KEY, ["record_id"]);
    assert!(GeneratedIdentity::fields()[0].primary_key);
    assert!(generated.is_new());
    generated
        .set_generated_primary_key("record_id", Value::BigInt(42))
        .unwrap();
    assert_eq!(generated.primary_key_value(), [Value::BigInt(42)]);
    assert!(!generated.is_new());
    assert_eq!(generated.name, "kept");

    #[derive(sqlmodel::Model, Debug, Clone)]
    struct CompositeIdentity {
        id: Option<i64>,
        #[sqlmodel(primary_key, column = "tenant_key")]
        tenant: Option<i64>,
        #[sqlmodel(primary_key, column = "record_key")]
        record: Option<i64>,
    }

    let mut composite = CompositeIdentity {
        id: None,
        tenant: Some(7),
        record: Some(8),
    };
    assert_eq!(CompositeIdentity::PRIMARY_KEY, ["tenant_key", "record_key"]);
    assert_eq!(
        composite.primary_key_value(),
        [Value::BigInt(7), Value::BigInt(8)]
    );
    assert!(!composite.is_new());
    composite.record = None;
    assert!(composite.is_new());
    composite
        .set_primary_key("record_key", Value::BigInt(9))
        .unwrap();
    assert!(!composite.is_new());
    assert!(composite.set_primary_key("id", Value::BigInt(10)).is_err());
    assert_eq!(composite.id, None);

    // A skipped Rust identifier need not implement conversion to a SQL Value.
    #[derive(Debug, Clone, Default)]
    struct LocalIdentity;
    #[derive(sqlmodel::Model, Debug, Clone)]
    struct KeylessSkipped {
        #[sqlmodel(skip)]
        id: LocalIdentity,
        value: i64,
    }
    #[derive(sqlmodel::Model, Debug, Clone)]
    struct KeylessComputed {
        #[sqlmodel(computed)]
        id: String,
        value: i64,
    }

    let mut skipped = KeylessSkipped {
        id: LocalIdentity,
        value: 1,
    };
    let mut computed = KeylessComputed {
        id: "display only".into(),
        value: 2,
    };
    assert!(KeylessSkipped::PRIMARY_KEY.is_empty());
    assert!(KeylessComputed::PRIMARY_KEY.is_empty());
    assert!(skipped.primary_key_value().is_empty());
    assert!(computed.primary_key_value().is_empty());
    assert!(skipped.set_primary_key("id", Value::BigInt(3)).is_err());
    assert!(
        computed
            .set_primary_key("id", Value::from("changed"))
            .is_err()
    );
    assert!(matches!(skipped.id, LocalIdentity));
    assert_eq!(computed.id, "display only");
}

#[test]
fn renamed_implicit_primary_key_targets_the_requested_row() {
    #[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
    #[sqlmodel(table = "renamed_identities")]
    struct RenamedIdentity {
        #[sqlmodel(column = "public_id")]
        id: i64,
        #[sqlmodel(column = "id")]
        legacy_id: i64,
        name: String,
    }

    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for statement in SchemaBuilder::new()
            .create_table::<RenamedIdentity>()
            .build()
        {
            unwrap_outcome(conn.execute(&cx, &statement, &[]).await).unwrap();
        }
        let columns = unwrap_outcome(
            conn.query(&cx, "PRAGMA table_info(renamed_identities)", &[])
                .await,
        )
        .unwrap();
        let keys: Vec<String> = columns
            .iter()
            .filter(|row| row.get_named::<i64>("pk").unwrap() != 0)
            .map(|row| row.get_named("name").unwrap())
            .collect();
        assert_eq!(keys, ["public_id"]);

        // The unrelated physical `id` values deliberately point at the other
        // row's public key. Using the Rust field name would mutate that row.
        let mut first = RenamedIdentity {
            id: 1,
            legacy_id: 2,
            name: "first".into(),
        };
        let second = RenamedIdentity {
            id: 2,
            legacy_id: 1,
            name: "second".into(),
        };
        let models = [first.clone(), second.clone()];
        unwrap_outcome(insert_many!(&models).execute(&cx, &conn).await).unwrap();
        first.name = "updated".into();
        assert_eq!(
            unwrap_outcome(
                update!(&first)
                    .set_only(&["name"])
                    .execute(&cx, &conn)
                    .await
            )
            .unwrap(),
            1
        );
        let loaded = unwrap_outcome(
            select!(RenamedIdentity)
                .order_by(Expr::col("public_id").asc())
                .all(&cx, &conn)
                .await,
        )
        .unwrap();
        assert_eq!(loaded, [first.clone(), second.clone()]);

        assert_eq!(
            unwrap_outcome(
                sqlmodel_query::DeleteBuilder::from_model(&first)
                    .execute(&cx, &conn)
                    .await
            )
            .unwrap(),
            1
        );
        assert_eq!(
            unwrap_outcome(select!(RenamedIdentity).one(&cx, &conn).await).unwrap(),
            second
        );

        first
            .set_primary_key("public_id", Value::BigInt(3))
            .unwrap();
        assert_eq!(first.legacy_id, 2);
        let inserted = unwrap_outcome(insert!(&first).execute_returning(&cx, &conn).await)
            .unwrap()
            .unwrap();
        assert_eq!(RenamedIdentity::from_row(&inserted).unwrap(), first);
    });
}

#[test]
fn implicit_primary_key_normalizes_database_alias_during_merge() {
    #[derive(sqlmodel::Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
    #[sqlmodel(table = "implicit_aliases")]
    struct ImplicitAlias {
        id: String,
        name: String,
        #[sqlmodel(skip)]
        local_note: String,
    }

    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        unwrap_outcome(conn.execute(&cx,
            "CREATE TABLE implicit_aliases (id TEXT COLLATE NOCASE PRIMARY KEY NOT NULL, name TEXT NOT NULL)",
            &[]).await).unwrap();
        unwrap_outcome(conn.execute(&cx,
            "INSERT INTO implicit_aliases VALUES ('StoredKey', 'before')", &[]).await).unwrap();

        let mut session = sqlmodel::Session::new(conn);
        let merged = unwrap_outcome(session.merge(&cx, ImplicitAlias {
            id: "storedkey".into(),
            name: "merged".into(),
            local_note: "keep this application state".into(),
        }, true).await).unwrap();
        assert_eq!(merged.id, "StoredKey");
        assert_eq!(merged.local_note, "keep this application state");
        unwrap_outcome(session.commit(&cx).await).unwrap();
        let conn = session.into_connection();
        let stored = unwrap_outcome(select!(ImplicitAlias).one(&cx, &conn).await).unwrap();
        assert_eq!((stored.id.as_str(), stored.name.as_str()), ("StoredKey", "merged"));
    });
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
