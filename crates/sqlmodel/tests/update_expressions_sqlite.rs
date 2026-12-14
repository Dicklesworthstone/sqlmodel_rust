#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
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

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "generated_lines")]
struct GeneratedLine {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(column = "units")]
    quantity: i64,
    price: i64,
    #[sqlmodel(generated = "units * price")]
    total: i64,
    #[sqlmodel(generated = "units + price", generated_storage = "virtual")]
    preview: i64,
    #[sqlmodel(computed)]
    display: String,
}

fn generated_line(id: Option<i64>, quantity: i64, price: i64) -> GeneratedLine {
    GeneratedLine {
        id,
        quantity,
        price,
        total: -999,
        preview: -999,
        display: "Rust only".into(),
    }
}

#[derive(sqlmodel::Model, Debug)]
#[sqlmodel(table = "generated_lines")]
struct GeneratedLineV2 {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(column = "units")]
    quantity: i64,
    price: i64,
    #[sqlmodel(generated = "units * price + 1")]
    total: i64,
    #[sqlmodel(generated = "units + price", generated_storage = "virtual")]
    preview: i64,
    #[sqlmodel(generated = "units * price - 1")]
    net: i64,
}

#[test]
fn generated_model_migrations_recompute_existing_rows_and_restore_the_old_definition() {
    use sqlmodel_schema::{
        DatabaseSchema, Introspector, SqliteDdlGenerator, diff::schema_diff, expected_schema,
    };
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteConnection::open_memory().unwrap();
            ok(db
                .execute(
                    &cx,
                    &sqlmodel_schema::create_table::<GeneratedLine>().build(),
                    &[],
                )
                .await);
            ok(insert!(&generated_line(Some(1), 2, 3))
                .execute(&cx, &db)
                .await);
            let inspector = Introspector::new(Dialect::Sqlite);
            let snapshot = |table: sqlmodel_schema::TableInfo| {
                let mut schema = DatabaseSchema::new(Dialect::Sqlite);
                schema.tables.insert(table.name.clone(), table);
                schema
            };
            let before = snapshot(ok(inspector.table_info(&cx, &db, "generated_lines").await));
            assert!(
                schema_diff(&before, &expected_schema::<GeneratedLine>(Dialect::Sqlite)).is_empty()
            );
            let target = expected_schema::<GeneratedLineV2>(Dialect::Sqlite);
            let changes = schema_diff(&before, &target);
            assert!(!changes.is_empty());
            let migration = Migration::from_operations(
                &changes.operations,
                &SqliteDdlGenerator,
                "recompute generated invoice values",
            );
            let runner = MigrationRunner::new(vec![migration]).table_name("generated_history");
            ok(runner.migrate(&cx, &db).await);
            let after = snapshot(ok(inspector.table_info(&cx, &db, "generated_lines").await));
            assert!(schema_diff(&after, &target).is_empty());
            let row = ok(select!(GeneratedLineV2).one(&cx, &db).await);
            assert_eq!(
                (row.quantity, row.price, row.total, row.preview, row.net),
                (2, 3, 7, 5, 5)
            );
            ok(runner.rollback(&cx, &db).await);
            let restored = snapshot(ok(inspector.table_info(&cx, &db, "generated_lines").await));
            assert!(schema_diff(&restored, &before).is_empty());
            let row = ok(select!(GeneratedLine).one(&cx, &db).await);
            assert_eq!(
                (row.quantity, row.price, row.total, row.preview),
                (2, 3, 6, 5)
            );
        });
}

#[derive(Debug, Clone, Serialize)]
struct InvalidGenerated {
    id: i64,
}

impl Model for InvalidGenerated {
    const TABLE_NAME: &'static str = "invalid_generated";
    const PRIMARY_KEY: &'static [&'static str] = &["id"];

    fn fields() -> &'static [sqlmodel::FieldInfo] {
        static FIELDS: &[sqlmodel::FieldInfo] = &[
            sqlmodel::FieldInfo::new("id", "id", sqlmodel::SqlType::BigInt).primary_key(true),
            sqlmodel::FieldInfo::new("total", "total", sqlmodel::SqlType::BigInt)
                .generated_stored("id * 2")
                .default("0"),
        ];
        FIELDS
    }

    fn to_row(&self) -> Vec<(&'static str, Value)> {
        vec![("id", self.id.into()), ("total", (-1_i64).into())]
    }
    fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
        Err(Error::Custom(
            "invalid metadata must never be decoded".into(),
        ))
    }
    fn primary_key_value(&self) -> Vec<Value> {
        vec![self.id.into()]
    }
    fn is_new(&self) -> bool {
        true
    }
}

#[test]
fn malformed_generated_metadata_refuses_schema_batches_and_session_writes_before_sql() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let db = SqliteConnection::open_memory().unwrap();
        let statements = sqlmodel_schema::SchemaBuilder::new()
            .raw("CREATE TABLE must_not_run (id INTEGER)")
            .create_table::<InvalidGenerated>().build();
        let borrowed: Vec<_> = statements.iter().map(String::as_str).collect();
        assert!(matches!(sqlmodel_schema::create_all(&cx, &db, &borrowed).await, Outcome::Err(Error::Custom(_))));
        assert!(ok(db.query(&cx, "SELECT name FROM sqlite_master WHERE type='table'", &[]).await).is_empty());
        let mut session = Session::new(db);
        let models = [InvalidGenerated { id: 1 }];
        for path in 0..4 {
            let result = match path {
                0 => session.bulk_insert(&cx, &models).await.map(|_| ()),
                1 => session.bulk_insert_returning(&cx, &models).await.map(|_| ()),
                2 => session.bulk_update(&cx, &models).await.map(|_| ()),
                _ => session.bulk_update_returning(&cx, &models).await.map(|_| ()),
            };
            assert!(matches!(&result, Outcome::Err(Error::Custom(message)) if message.contains("database-generated column")), "path {path}: {result:?}");
            assert!(!session.in_transaction());
        }
        let cancelled = Cx::for_testing();
        cancelled.cancel_with(asupersync::CancelKind::User, Some("before invalid model preflight"));
        assert!(matches!(session.bulk_insert(&cancelled, &models).await, Outcome::Cancelled(_)));
        assert!(!session.in_transaction());
        session.add(&InvalidGenerated { id: 1 });
        let result = session.flush(&cx).await;
        assert!(matches!(&result, Outcome::Err(Error::Custom(message)) if message.contains("database-generated column")), "{result:?}");
        assert!(!session.in_transaction());
        assert!(ok(session.connection().query(&cx, "SELECT name FROM sqlite_master WHERE type='table'", &[]).await).is_empty());
    });
}

#[test]
fn generated_fields_follow_database_values_in_returning_queries_and_session_refresh() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteConnection::open_memory().unwrap();
            for sql in sqlmodel_schema::SchemaBuilder::new()
                .create_table::<GeneratedLine>()
                .build()
            {
                ok(db.execute(&cx, &sql, &[]).await);
            }
            let input = generated_line(None, 2, 3);
            let row = ok(insert!(&input).execute_returning(&cx, &db).await).unwrap();
            let mut stored = GeneratedLine::from_row(&row).unwrap();
            assert_eq!((stored.id, stored.total, stored.preview), (Some(1), 6, 5));
            assert!(stored.display.is_empty());
            assert_eq!(
                input.total, -999,
                "input Rust values are not mutated implicitly"
            );

            stored.quantity = 4;
            stored.total = -123;
            stored.preview = -123;
            let rows = ok(update!(&stored).execute_returning(&cx, &db).await);
            assert_eq!(rows[0].get_named::<i64>("total").unwrap(), 12);
            let rows = ok(UpdateBuilder::<GeneratedLine>::empty()
                .set_expr("price", Expr::col("price").add(2_i64))
                .filter(Expr::col("id").eq(1_i64))
                .execute_returning(&cx, &db)
                .await);
            assert_eq!(
                (
                    rows[0].get_named::<i64>("total").unwrap(),
                    rows[0].get_named::<i64>("preview").unwrap()
                ),
                (20, 9)
            );

            let rows = [generated_line(Some(1), 2, 11), generated_line(None, 5, 4)];
            let returned = ok(insert_many!(&rows)
                .on_conflict_do_update(&[])
                .execute_returning(&cx, &db)
                .await);
            assert_eq!(returned.len(), 2);
            assert_eq!(returned[0].get_named::<i64>("total").unwrap(), 22);
            assert_eq!(returned[1].get_named::<i64>("total").unwrap(), 20);
            let delta = generated_line(Some(1), 4, 1);
            let row = ok(insert!(&delta)
                .on_conflict_do_update_exprs([(
                    "units",
                    Expr::qualified("insert_target", "units")
                        .add(Expr::qualified("excluded", "units")),
                )])
                .on_conflict_update_where(Expr::qualified("excluded", "price").gt(0_i64))
                .execute_returning(&cx, &db)
                .await)
            .unwrap();
            assert_eq!(row.get_named::<i64>("total").unwrap(), 66);
            let copied = select!(GeneratedLine)
                .filter(Expr::col("id").eq(1_i64))
                .project("units", Expr::lit(9_i64))
                .project("price", Expr::col("price"))
                .insert_into::<GeneratedLine>(&["units", "price"]);
            let rows = ok(copied.execute_returning(&cx, &db).await);
            assert_eq!(rows[0].get_named::<i64>("total").unwrap(), 99);

            let tx = ok(db.begin(&cx).await);
            let changes = [generated_line(Some(1), 8, 3), generated_line(None, 9, 2)];
            let rows = ok(insert_many!(&changes)
                .on_conflict_do_update(&[])
                .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite)
                .await);
            assert_eq!(rows[0].get_named::<i64>("total").unwrap(), 24);
            assert_eq!(rows[1].get_named::<i64>("total").unwrap(), 18);
            assert!(matches!(
                UpdateBuilder::<GeneratedLine>::empty()
                    .set("total", 0_i64)
                    .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite)
                    .await,
                Outcome::Err(Error::Custom(_))
            ));
            assert!(matches!(
                insert!(&changes[0])
                    .on_conflict_do_update(&["total"])
                    .execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite)
                    .await,
                Outcome::Err(Error::Custom(_))
            ));
            let row = ok(tx
                .query_one(&cx, "SELECT total FROM generated_lines WHERE id=1", &[])
                .await)
            .unwrap();
            assert_eq!(row.get_named::<i64>("total").unwrap(), 24);
            ok(tx.rollback(&cx).await);
            let stored = ok(select!(GeneratedLine)
                .filter(Expr::col("id").eq(1_i64))
                .one(&cx, &db)
                .await);
            assert_eq!((stored.quantity, stored.total, stored.preview), (6, 66, 17));
            assert_eq!(ok(select!(GeneratedLine).count(&cx, &db).await), 3);

            // Session follows its established server-default visibility contract:
            // flush writes sources; explicit refresh replaces cached generated values.
            let mut session = Session::new(db);
            let input = generated_line(Some(99), 7, 6);
            session.add(&input);
            ok(session.flush(&cx).await);
            let mut refreshed = ok(session.refresh(&cx, &input).await).unwrap();
            assert_eq!((refreshed.total, refreshed.preview), (42, 13));
            refreshed.quantity = 9;
            session.mark_dirty(&refreshed);
            ok(session.flush(&cx).await);
            let refreshed = ok(session.refresh(&cx, &refreshed).await).unwrap();
            assert_eq!((refreshed.total, refreshed.preview), (54, 15));
            ok(session.commit(&cx).await);
        });
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "atomic_accounts")]
struct Account {
    #[sqlmodel(primary_key)]
    id: i64,
    balance: i64,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "write_policy")]
struct WritePolicy {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(column = "stored_label")]
    label: String,
    #[sqlmodel(skip_update, column = "created_by")]
    creator: String,
    #[sqlmodel(skip_insert, default = "41")]
    server_value: i64,
    #[sqlmodel(computed)]
    display: String,
}

fn write_policy(id: i64, label: &str, creator: &str) -> WritePolicy {
    WritePolicy {
        id,
        label: label.into(),
        creator: creator.into(),
        server_value: 999,
        display: "local only".into(),
    }
}

#[test]
fn native_upserts_preserve_write_policy_in_single_bulk_and_returning_paths() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        for path in 0..4 {
            let conn = SqliteConnection::open_memory().unwrap();
            ok(conn.execute(&cx, "CREATE TABLE write_policy(id INTEGER PRIMARY KEY, stored_label TEXT NOT NULL, created_by TEXT NOT NULL, server_value INTEGER NOT NULL DEFAULT 41)", &[]).await);
            ok(insert!(&write_policy(1, "before", "seed")).execute(&cx, &conn).await);
            let models = [write_policy(1, "after", "overwrite"), write_policy(2, "new", "new owner")];
            match path {
                0 => assert_eq!(ok(insert!(&models[0]).on_conflict_do_update(&[]).execute(&cx, &conn).await), 1),
                1 => {
                    let row = ok(insert!(&models[0]).on_conflict_do_update(&[]).execute_returning(&cx, &conn).await).unwrap();
                    assert_eq!(WritePolicy::from_row(&row).unwrap().creator, "seed");
                }
                2 => assert_eq!(ok(insert_many!(&models).on_conflict_do_update(&[]).execute(&cx, &conn).await), 2),
                _ => {
                    let rows = ok(insert_many!(&models).on_conflict_do_update(&[]).execute_returning(&cx, &conn).await);
                    assert_eq!(rows.len(), 2);
                    let stored = rows.iter().find(|row| row.get_named::<i64>("id").unwrap() == 1).unwrap();
                    assert_eq!(WritePolicy::from_row(stored).unwrap().creator, "seed");
                }
            }
            let stored = ok(select!(WritePolicy).filter(Expr::col("id").eq(1_i64)).one(&cx, &conn).await);
            assert_eq!((stored.label.as_str(), stored.creator.as_str(), stored.server_value), ("after", "seed", 41));
            assert!(stored.display.is_empty());
            if path >= 2 {
                let added = ok(select!(WritePolicy).filter(Expr::col("id").eq(2_i64)).one(&cx, &conn).await);
                assert_eq!((added.creator.as_str(), added.server_value), ("new owner", 41));
            }
            for column in ["id", "created_by", "server_value", "display", "creator", "missing"] {
                // Refuse even a fresh row before it can be inserted. A bulk
                // request must not leave its valid-looking prefix behind.
                let invalid = [write_policy(3, "prefix", "prefix"), write_policy(4, "tail", "tail")];
                let result = match path {
                    0 => insert!(&invalid[0]).on_conflict_do_update(&[column]).execute(&cx, &conn).await.map(|_| ()),
                    1 => insert!(&invalid[0]).on_conflict_do_update(&[column]).execute_returning(&cx, &conn).await.map(|_| ()),
                    2 => insert_many!(&invalid).on_conflict_do_update(&[column]).execute(&cx, &conn).await.map(|_| ()),
                    _ => insert_many!(&invalid).on_conflict_do_update(&[column]).execute_returning(&cx, &conn).await.map(|_| ()),
                };
                assert!(matches!(result, Outcome::Err(_)), "path {path}, {column}: {result:?}");
                assert_eq!(ok(select!(WritePolicy).filter(Expr::col("id").ge(3_i64)).count(&cx, &conn).await), 0);
            }
        }
    });
}

#[test]
fn borrowed_upserts_preserve_write_policy_and_leave_finalization_to_the_owner() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        for path in 0..3 {
            for commit in [false, true] {
                let conn = SqliteConnection::open_memory().unwrap();
                ok(conn.execute(&cx, "CREATE TABLE write_policy(id INTEGER PRIMARY KEY, stored_label TEXT NOT NULL, created_by TEXT NOT NULL, server_value INTEGER NOT NULL DEFAULT 41)", &[]).await);
                ok(insert!(&write_policy(1, "before", "seed")).execute(&cx, &conn).await);
                let tx = ok(conn.begin(&cx).await);
                ok(tx.execute(&cx, "INSERT INTO write_policy(id, stored_label, created_by) VALUES (9, 'owner prefix', 'owner')", &[]).await);
                let models = [write_policy(1, "after", "overwrite"), write_policy(2, "new", "new owner")];
                match path {
                    0 => {
                        let row = ok(insert!(&models[0]).on_conflict_do_update(&[]).execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await).unwrap();
                        assert_eq!(WritePolicy::from_row(&row).unwrap().creator, "seed");
                    }
                    1 => { ok(insert_many!(&models).on_conflict_do_update(&[]).execute_in_transaction(&cx, &tx, Dialect::Sqlite).await); }
                    _ => {
                        let rows = ok(insert_many!(&models).on_conflict_do_update(&[]).execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await);
                        assert_eq!(rows.len(), 2);
                    }
                }
                let stored = ok(tx.query_one(&cx, "SELECT * FROM write_policy WHERE id = 1", &[]).await).unwrap();
                let stored = WritePolicy::from_row(&stored).unwrap();
                assert_eq!((stored.label.as_str(), stored.creator.as_str(), stored.server_value), ("after", "seed", 41));
                let invalid = [write_policy(3, "invalid", "never")];
                let result = match path {
                    0 => insert!(&invalid[0]).on_conflict_do_update(&["created_by"]).execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await.map(|_| ()),
                    1 => insert_many!(&invalid).on_conflict_do_update(&["created_by"]).execute_in_transaction(&cx, &tx, Dialect::Sqlite).await.map(|_| ()),
                    _ => insert_many!(&invalid).on_conflict_do_update(&["created_by"]).execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await.map(|_| ()),
                };
                assert!(matches!(result, Outcome::Err(_)), "{result:?}");
                assert!(ok(tx.query_one(&cx, "SELECT id FROM write_policy WHERE id = 3", &[]).await).is_none());
                // Preflight failure neither finalizes nor damages earlier work.
                ok(tx.execute(&cx, "INSERT INTO write_policy(id, stored_label, created_by) VALUES (10, 'owner suffix', 'owner')", &[]).await);
                if commit { ok(tx.commit(&cx).await); } else { ok(tx.rollback(&cx).await); }
                let stored = ok(select!(WritePolicy).filter(Expr::col("id").eq(1_i64)).one(&cx, &conn).await);
                assert_eq!(stored.label, if commit { "after" } else { "before" });
                assert_eq!(stored.creator, "seed");
                assert_eq!(ok(select!(WritePolicy).filter(Expr::col("id").ge(9_i64)).count(&cx, &conn).await), if commit { 2 } else { 0 });
            }
        }
    });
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
fn json_mutation_updates_and_upserts_preserve_documents_and_statement_atomicity() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "json_documents")]
    struct Document {
        #[sqlmodel(primary_key)]
        id: i64,
        payload: String,
        incoming: Option<String>,
    }

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        conn.execute_raw("CREATE TABLE json_documents(id INTEGER PRIMARY KEY, payload TEXT NOT NULL, incoming TEXT)").unwrap();
        let initial = serde_json::json!({"count":0,"keep":"safe","items":[{"label":"old"}],"obsolete":true});
        for id in [1, 2] {
            ok(insert!(&Document { id, payload: initial.to_string(), incoming: Some(r#"{"theme":"dark"}"#.into()) })
                .execute(&cx, &conn).await);
        }
        let count = [JsonPath::Key("count".into())];
        let increment = || Expr::col("payload").json_get_text("count").cast("bigint").add(1_i64);
        let changed = Expr::col("payload")
            .json_set(&count, increment())
            .json_replace(&[JsonPath::Key("items".into()), JsonPath::Index(0), JsonPath::Key("label".into())], "written")
            .json_set_json(&[JsonPath::Key("settings".into())], Expr::col("incoming"))
            .json_remove(&[JsonPath::Key("obsolete".into())]);
        let rows = ok(UpdateBuilder::<Document>::empty().set_expr("payload", changed)
            .filter(Expr::col("id").eq(1_i64)).execute_returning(&cx, &conn).await);
        assert_eq!(rows.len(), 1);
        let returned = Document::from_row(&rows[0]).unwrap();
        let mut expected = serde_json::json!({"count":1,"keep":"safe","items":[{"label":"written"}],"settings":{"theme":"dark"}});
        assert_eq!(serde_json::from_str::<serde_json::Value>(&returned.payload).unwrap(), expected);
        ok(UpdateBuilder::<Document>::empty().set_expr("payload", Expr::col("payload").json_set(&count, increment()))
            .filter(Expr::col("id").eq(1_i64)).execute(&cx, &conn).await);

        // The conflict expression reads the stored document and incoming
        // counter on the server; unrelated stored members remain intact.
        let incoming = Document { id: 1, payload: r#"{"count":5}"#.into(), incoming: None };
        let stored = Expr::qualified("insert_target", "payload");
        let sum = stored.clone().json_get_text("count").cast("bigint")
            .add(Expr::qualified("excluded", "payload").json_get_text("count").cast("bigint"));
        let returned = ok(insert!(&incoming).on_conflict_do_update_exprs([
            ("payload", stored.json_set(&count, sum)),
        ]).execute_returning(&cx, &conn).await).unwrap();
        expected["count"] = serde_json::json!(7);
        assert_eq!(serde_json::from_str::<serde_json::Value>(&Document::from_row(&returned).unwrap().payload).unwrap(), expected);

        ok(conn.execute(&cx, "UPDATE json_documents SET incoming = ?1 WHERE id = ?2", &[Value::from("not JSON"), Value::from(2_i64)]).await);
        let before = ok(select!(Document).order_by(Expr::col("id").asc()).all(&cx, &conn).await)
            .into_iter().map(|document| document.payload).collect::<Vec<_>>();
        let failed = UpdateBuilder::<Document>::empty().set_expr("payload", Expr::col("payload")
            .json_set_json(&[JsonPath::Key("settings".into())], Expr::col("incoming")))
            .execute(&cx, &conn).await;
        assert!(matches!(failed, Outcome::Err(_)), "{failed:?}");
        let after = ok(select!(Document).order_by(Expr::col("id").asc()).all(&cx, &conn).await)
            .into_iter().map(|document| document.payload).collect::<Vec<_>>();
        assert_eq!(after, before, "malformed JSON in one row must roll back the whole UPDATE");

        let tx = ok(conn.begin(&cx).await);
        ok(tx.execute(&cx, "INSERT INTO json_documents VALUES (?1, ?2, NULL)", &[Value::from(3_i64), Value::from("{}")]).await);
        ok(UpdateBuilder::<Document>::empty().set_expr("payload", Expr::col("payload").json_set(&count, increment()))
            .filter(Expr::col("id").eq(1_i64)).execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await);
        let invalid = UpdateBuilder::<Document>::empty().set_expr("payload", Expr::col("payload")
            .json_set(&count, Expr::lit("{}").json_remove(&[])))
            .execute_in_transaction(&cx, &tx, Dialect::Sqlite).await;
        assert!(matches!(invalid, Outcome::Err(_)), "{invalid:?}");
        assert!(ok(tx.query_one(&cx, "SELECT id FROM json_documents WHERE id = ?1", &[Value::from(3_i64)]).await).is_some());
        ok(tx.rollback(&cx).await);
        let after = ok(select!(Document).order_by(Expr::col("id").asc()).all(&cx, &conn).await)
            .into_iter().map(|document| document.payload).collect::<Vec<_>>();
        assert_eq!(after, before, "JSON updates and preflight failures preserve caller-owned rollback");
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

fn account_conflict_assignments() -> [(&'static str, Expr); 2] {
    [
        (
            "balance",
            Expr::qualified("insert_target", "balance")
                .add(Expr::qualified("excluded", "balance"))
                .add(1_i64),
        ),
        ("label", Expr::qualified("excluded", "label")),
    ]
}

fn conditional_account_insert(model: &Account) -> sqlmodel::InsertBuilder<'_, Account> {
    insert!(model)
        .on_conflict_do_update_exprs(account_conflict_assignments())
        .on_conflict_update_where(Expr::raw("1 = 1 OR 1 = 0"))
        .on_conflict_update_where(
            Expr::qualified("excluded", "balance").gt(Expr::qualified("insert_target", "balance")),
        )
}

fn conditional_account_batch(models: &[Account]) -> sqlmodel::InsertManyBuilder<'_, Account> {
    insert_many!(models)
        .on_conflict_do_update_exprs(account_conflict_assignments())
        .on_conflict_update_where(Expr::raw("1 = 1 OR 1 = 0"))
        .on_conflict_update_where(
            Expr::qualified("excluded", "balance").gt(Expr::qualified("insert_target", "balance")),
        )
}

#[test]
fn conditional_expression_upserts_keep_native_write_and_skip_results_across_all_terminals() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        for path in 0..7 {
            for commit in [false, true] {
                if commit && path < 4 { continue; }
                let db = SqliteConnection::open_memory().unwrap();
                db.execute_raw("CREATE TABLE atomic_accounts(id INTEGER PRIMARY KEY, balance INTEGER NOT NULL, label TEXT NOT NULL);
                    INSERT INTO atomic_accounts VALUES(1,50,'original one'),(2,10,'original two');").unwrap();
                let models = [
                    Account { id: 1, balance: 5, label: "stale".into() },
                    Account { id: 2, balance: 20, label: "updated".into() },
                    Account { id: 3, balance: 30, label: "inserted".into() },
                ];
                match path {
                    0 => {
                        assert_eq!(ok(conditional_account_insert(&models[1]).execute(&cx, &db).await), 2);
                        // ID-returning execution follows the documented supplied
                        // key convention for a conditional skip.
                        assert_eq!(ok(conditional_account_insert(&models[0]).execute(&cx, &db).await), 1);
                    }
                    1 => {
                        let row = ok(conditional_account_insert(&models[1]).execute_returning(&cx, &db).await).unwrap();
                        assert_eq!(row.get_named::<i64>("balance").unwrap(), 31);
                        assert!(ok(conditional_account_insert(&models[0]).execute_returning(&cx, &db).await).is_none());
                    }
                    2 => {
                        assert_eq!(ok(conditional_account_batch(&models).execute(&cx, &db).await), 2);
                        assert_eq!(ok(conditional_account_batch(&models).execute(&cx, &db).await), 0);
                    }
                    3 => {
                        let mut rows = ok(conditional_account_batch(&models).execute_returning(&cx, &db).await);
                        rows.sort_by_key(|row| row.get_named::<i64>("id").unwrap());
                        assert_eq!(rows.iter().map(|row|row.get_named::<i64>("id").unwrap()).collect::<Vec<_>>(), [2,3]);
                        assert!(ok(conditional_account_batch(&models).execute_returning(&cx, &db).await).is_empty());
                    }
                    _ => {
                        let tx = ok(db.begin(&cx).await);
                        ok(tx.execute(&cx, "INSERT INTO atomic_accounts VALUES(99,1,'owner prefix')", &[]).await);
                        match path {
                            4 => {
                                let row = ok(conditional_account_insert(&models[1]).execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await).unwrap();
                                assert_eq!(row.get_named::<i64>("balance").unwrap(), 31);
                                assert!(ok(conditional_account_insert(&models[0]).execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await).is_none());
                            }
                            5 => {
                                assert_eq!(ok(conditional_account_batch(&models).execute_in_transaction(&cx, &tx, Dialect::Sqlite).await), 2);
                                assert_eq!(ok(conditional_account_batch(&models).execute_in_transaction(&cx, &tx, Dialect::Sqlite).await), 0);
                            }
                            _ => {
                                let rows = ok(conditional_account_batch(&models).execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await);
                                assert_eq!(rows.len(), 2);
                                assert!(rows.iter().all(|row|row.get_named::<i64>("id").unwrap()!=1));
                            }
                        }
                        assert!(ok(tx.query_one(&cx, "SELECT id FROM atomic_accounts WHERE id=99", &[]).await).is_some());
                        if commit { ok(tx.commit(&cx).await); } else { ok(tx.rollback(&cx).await); }
                    }
                }
                let rows = ok(select!(Account).order_by(Expr::col("id").asc()).all(&cx, &db).await);
                assert_eq!((rows[0].balance, rows[0].label.as_str()), (50, "original one"), "raw OR cannot bypass the later guard");
                let written = path < 4 || commit;
                assert_eq!((rows[1].balance, rows[1].label.as_str()), if written {(31,"updated")} else {(10,"original two")}, "path={path}, commit={commit}");
                let bulk = matches!(path, 2 | 3 | 5 | 6);
                assert_eq!(rows.iter().any(|row| row.id==3), written && bulk);
                assert_eq!(rows.iter().any(|row| row.id==99), path>=4 && commit);
            }
        }
    });
}
