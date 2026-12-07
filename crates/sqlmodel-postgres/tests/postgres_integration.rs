use std::future::{Future, poll_fn};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Budget, CancelKind, Cx, Outcome};

use sqlmodel_core::error::{ConnectionErrorKind, QueryErrorKind, TransactionErrorKind};
use sqlmodel_core::{Connection, Error, IsolationLevel, TransactionOps, Value};

use sqlmodel_postgres::SharedPgConnection;
use sqlmodel_schema::introspect::{Dialect, Introspector};

mod common;

fn unwrap_outcome<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(v) => v,
        Outcome::Err(e) => {
            eprintln!("unexpected error: {e}");
            std::process::abort();
        }
        Outcome::Cancelled(r) => {
            eprintln!("cancelled: {r:?}");
            std::process::abort();
        }
        Outcome::Panicked(p) => {
            eprintln!("panicked: {p:?}");
            std::process::abort();
        }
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
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_native_column_roundtrip_preserves_generation_identity_types_and_collation() {
    use sqlmodel_schema::diff::{SchemaOperation, schema_diff};
    use sqlmodel_schema::{DatabaseSchema, Migration, MigrationRunner, generator_for_dialect};

    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        let schema = test_table_name("native_columns");
        let table = format!("{schema}.items");
        let copy = format!("{schema}.copy");
        for sql in [
            format!("CREATE SCHEMA \"{schema}\""),
            format!("SET search_path TO \"{schema}\", pg_catalog"),
            format!("CREATE TYPE \"{schema}\".\"Mood.Type\" AS ENUM ('Ready','ready')"),
            format!("CREATE DOMAIN \"{schema}\".\"Money.Domain\" AS numeric(12,3) CHECK (VALUE >= 0)"),
            format!("CREATE DOMAIN \"{schema}\".\"Label.Domain\" AS text COLLATE \"C\""),
            format!("CREATE TABLE {table} (
                id bigint GENERATED ALWAYS AS IDENTITY (START WITH 41 INCREMENT BY 7 MINVALUE 3 MAXVALUE 1000 CACHE 9 NO CYCLE) PRIMARY KEY,
                qty integer NOT NULL DEFAULT 3,
                label varchar(12) COLLATE \"C\" NOT NULL,
                domain_label \"Label.Domain\",
                amount \"Money.Domain\",
                mood \"Mood.Type\",
                moods \"Mood.Type\"[],
                observed timestamp(3) with time zone,
                span interval day to second(4),
                doubled integer GENERATED ALWAYS AS (qty * 2) STORED
            )"),
        ] {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let inspector = Introspector::new(Dialect::Postgres);
        let original = unwrap_outcome(inspector.table_info(&cx, &conn, &table).await);
        assert_eq!(original.column("amount").unwrap().sql_type,
            format!("\"{schema}\".\"Money.Domain\""));
        assert_eq!(original.column("mood").unwrap().sql_type,
            format!("\"{schema}\".\"Mood.Type\""));
        assert_eq!(original.column("moods").unwrap().sql_type,
            format!("\"{schema}\".\"Mood.Type\"[]"));
        assert_eq!(original.column("domain_label").unwrap().postgres.as_ref().unwrap().collation,
            original.column("label").unwrap().postgres.as_ref().unwrap().collation);
        assert_eq!(original.column("observed").unwrap().sql_type, "timestamp(3) with time zone");
        assert_eq!(original.column("span").unwrap().sql_type, "interval day to second(4)");
        let identity = original.column("id").unwrap().postgres.as_ref().unwrap().identity.as_ref().unwrap();
        assert!(identity.always);
        assert_eq!((identity.start, identity.increment, identity.minimum, identity.maximum, identity.cache), (41, 7, 3, 1000, 9));
        assert!(!identity.cycle);
        assert!(original.column("doubled").unwrap().is_generated(Dialect::Postgres));
        assert!(original.column("doubled").unwrap().default.is_none());

        // Replay under a different search_path: domain/enum names must retain
        // their original namespace, including array element types. Opaque
        // default/generated expressions with custom object references still
        // require their original search_path; this fixture uses no such refs.
        unwrap_outcome(conn.execute(&cx, "SET search_path TO public, pg_catalog", &[]).await);
        let ddl = generator_for_dialect(Dialect::Postgres);
        let mut cloned = original.clone();
        cloned.name.clone_from(&copy);
        // The original PK's catalog index is not an independent CREATE INDEX.
        for sql in ddl.generate(&SchemaOperation::CreateTable(cloned)) {
            unwrap_outcome(conn.execute(&cx, &sql, &[]).await);
        }
        let copied = unwrap_outcome(inspector.table_info(&cx, &conn, &copy).await);
        for name in ["id", "qty", "label", "domain_label", "amount", "mood", "moods", "observed", "span", "doubled"] {
            assert_eq!(copied.column(name).unwrap().sql_type, original.column(name).unwrap().sql_type, "{name}");
            assert_eq!(copied.column(name).unwrap().postgres, original.column(name).unwrap().postgres, "{name}");
            assert_eq!(copied.column(name).unwrap().default, original.column(name).unwrap().default, "{name}");
        }

        let mut current = DatabaseSchema::new(Dialect::Postgres);
        current.default_namespace = Some(schema.clone());
        current.tables.insert(table.clone(), original.clone());
        let mut expected = current.clone();
        let target = expected.tables.get_mut(&table).unwrap();
        target.columns.retain(|column| !column.is_generated(Dialect::Postgres));
        for column in &mut target.columns {
            column.postgres = None;
            if matches!(column.name.as_str(), "label" | "domain_label") { column.sql_type = "text".into(); }
        }
        let changes = schema_diff(&current, &expected);
        assert_eq!(changes.operations.len(), 2, "{:?}", changes.operations);
        assert!(changes.operations.iter().all(|operation| matches!(operation, SchemaOperation::AlterColumnType { .. })), "{:?}", changes.operations);
        let mut migration = Migration::from_operations(&changes.operations, &*ddl, "preserve native columns");
        migration.id = "0001_native_columns".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(format!("{schema}.history"));

        for step in 0_i64..3 {
            if step == 1 { unwrap_outcome(runner.migrate(&cx, &conn).await); }
            if step == 2 { unwrap_outcome(runner.rollback(&cx, &conn).await); }
            let row = unwrap_outcome(conn.query(&cx,
                &format!("INSERT INTO {table}(qty,label) VALUES ($1,'value') RETURNING id,doubled"),
                &[(step + 3).into()],
            ).await);
            assert_eq!(row[0].get_named::<i64>("id").unwrap(), 41 + step * 7);
            assert_eq!(row[0].get_named::<i64>("doubled").unwrap(), (step + 3) * 2);
            let live = unwrap_outcome(inspector.table_info(&cx, &conn, &table).await);
            for name in ["id", "label", "domain_label", "doubled"] {
                assert_eq!(live.column(name).unwrap().postgres, original.column(name).unwrap().postgres);
            }
        }
        let history = unwrap_outcome(conn.query(&cx,
            &format!("SELECT COUNT(*) AS n FROM \"{schema}\".\"history\""), &[],
        ).await);
        assert_eq!(history[0].get_named::<i64>("n").unwrap(), 0,
            "rollback must remove the row from the requested schema's history table");
        assert!(matches!(conn.execute(&cx,
            &format!("INSERT INTO {copy}(id,qty,label) VALUES (500,1,'explicit')"), &[],
        ).await, Outcome::Err(_)), "ALWAYS policy was lost");
        let rows = unwrap_outcome(conn.query(&cx,
            &format!("INSERT INTO {copy}(qty,label) VALUES (5,'copy') RETURNING id,doubled"), &[],
        ).await);
        assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 41);
        assert_eq!(rows[0].get_named::<i64>("doubled").unwrap(), 10);

        // Explicitly changing native generation is never silently ignored or
        // partially applied before the runner notices the unsupported change.
        let mut changed_policy = current.clone();
        changed_policy.tables.get_mut(&table).unwrap().columns.iter_mut()
            .find(|column| column.name == "doubled").unwrap().postgres.as_mut().unwrap()
            .generated.as_mut().unwrap().expression = "qty * 3".into();
        let changes = schema_diff(&current, &changed_policy);
        let script = ddl.generate_all(&changes.operations).join(";\n");
        let refusal = Migration::new("0002_refuse", "refuse policy change",
            format!("INSERT INTO {table}(qty,label) VALUES (99,'must not run');\n{script};"), "");
        let refusal_runner = MigrationRunner::new(vec![refusal]).table_name(format!("{schema}.refusal_history"));
        assert!(matches!(refusal_runner.migrate(&cx, &conn).await, Outcome::Err(_)));
        let rows = unwrap_outcome(conn.query(&cx, &format!("SELECT COUNT(*) AS n FROM {table}"), &[]).await);
        assert_eq!(rows[0].get_named::<i64>("n").unwrap(), 3);
        unwrap_outcome(conn.execute(&cx, "RESET search_path", &[]).await);
        unwrap_outcome(conn.execute(&cx, &format!("DROP SCHEMA \"{schema}\" CASCADE"), &[]).await);
    });
}

fn unique_suffix() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0))
        .as_nanos()
}

fn test_table_name(prefix: &str) -> String {
    format!("{prefix}_{}", unique_suffix())
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_connect_select_1() {
    let cfg = common::require_postgres_integration_config();

    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        let rows = unwrap_outcome(conn.query(&cx, "SELECT 1", &[]).await);
        assert_eq!(rows.len(), 1);
        let one: i64 = rows[0].get_as(0).expect("row[0] as i64");
        assert_eq!(one, 1);
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_timestamps_preserve_instants_in_a_non_utc_session() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        unwrap_outcome(
            conn.execute(&cx, "SET TIME ZONE 'Asia/Kathmandu'", &[])
                .await,
        );
        let values = [
            Value::TimestampTz(-1),
            Value::TimestampTz(1_700_000_000_123_456),
            Value::Timestamp(-1),
        ];
        let rows = unwrap_outcome(
            conn.query(
                &cx,
                "SELECT $1::timestamptz, $2::timestamptz, $3::timestamp",
                &values,
            )
            .await,
        );
        for (index, expected) in values.iter().enumerate() {
            assert_eq!(rows[0].get(index), Some(expected));
        }
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn returning_conversion_errors_leave_the_transaction_under_caller_control() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        unwrap_outcome(
            conn.execute(&cx, "CREATE TEMP TABLE deadlines (revision INT)", &[])
                .await,
        );
        unwrap_outcome(
            conn.execute(&cx, "INSERT INTO deadlines VALUES (0), (0)", &[])
                .await,
        );
        // No Rust date can represent infinity. PostgreSQL still executes the
        // UPDATE, so the caller must retain the choice to commit or roll back.
        let sql = "UPDATE deadlines SET revision = revision + $1 RETURNING DATE 'infinity'";
        for commit in [false, true] {
            let tx = unwrap_outcome(conn.begin(&cx).await);
            assert!(matches!(
                tx.query(&cx, sql, &[Value::Int(1)]).await,
                Outcome::Err(Error::Type(_))
            ));
            assert_eq!(
                unwrap_outcome(tx.execute(&cx, sql, &[Value::Int(2)]).await),
                2
            );
            if commit {
                unwrap_outcome(tx.commit(&cx).await);
            } else {
                unwrap_outcome(tx.rollback(&cx).await);
            }
            let rows = unwrap_outcome(conn.query(&cx, "SELECT revision FROM deadlines", &[]).await);
            assert_eq!(rows.len(), 2);
            let expected = Value::Int(if commit { 3 } else { 0 });
            assert!(rows.iter().all(|row| row.get(0) == Some(&expected)));
        }
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_array_bindings_round_trip_through_queries_and_prepared_statements() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        let params = [
            Value::Array(vec!["NULL".into(), Value::Null, "a,{b}\\\"".into()]),
            Value::Array(vec![vec![1_i32, 2].into(), vec![3_i32, 4].into()]),
            Value::Array(vec![]),
            Value::Array(vec![Value::Null]),
        ];
        let sql = "SELECT $1::text[], $2::int4[], $3::int8[], $4::uuid[], 3 = ANY($2)";
        let statement = unwrap_outcome(conn.prepare(&cx, sql).await);
        for rows in [
            unwrap_outcome(conn.query(&cx, sql, &params).await),
            unwrap_outcome(conn.query_prepared(&cx, &statement, &params).await),
        ] {
            assert_eq!(rows.len(), 1);
            for (index, expected) in params.iter().enumerate() {
                assert_eq!(rows[0].get(index), Some(expected));
            }
            assert_eq!(rows[0].get(4), Some(&Value::Bool(true)));
        }
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_dropped_query_future_invalidates_unfinished_exchange() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);

    rt.block_on(async {
        for prepared in [false, true] {
            let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg.clone()).await);
            let sql = "SELECT 424242 AS abandoned_marker FROM pg_sleep(0.2)";
            let incomplete = if prepared {
                let statement = unwrap_outcome(conn.prepare(&cx, sql).await);
                asupersync::time::timeout(
                    asupersync::time::wall_now(),
                    Duration::from_millis(20),
                    conn.query_prepared(&cx, &statement, &[]),
                )
                .await
            } else {
                asupersync::time::timeout(
                    asupersync::time::wall_now(),
                    Duration::from_millis(20),
                    conn.query(&cx, sql, &[]),
                )
                .await
            };
            assert!(incomplete.is_err(), "the response must still be pending");

            // A future drop cannot leave the old response available for a
            // different request, even when the caller retains the connection.
            let next = asupersync::time::timeout(
                asupersync::time::wall_now(),
                Duration::from_secs(2),
                conn.query(&cx, "SELECT 7 AS fresh_marker", &[]),
            )
            .await
            .expect("an interrupted connection must reject new work promptly");
            match next {
                Outcome::Err(Error::Connection(error)) => {
                    assert_eq!(error.kind, ConnectionErrorKind::Disconnected);
                }
                other => panic!(
                    "prepared={prepared}: unfinished exchange was reused; SELECT 7 must not consume the abandoned response: {other:?}"
                ),
            }
        }
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_pending_wire_read_observes_cancellation_and_request_deadline() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);

    rt.block_on(async {
        for deadline in [false, true] {
            let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg.clone()).await);
            let budget = if deadline {
                Budget::new().with_deadline(
                    asupersync::time::wall_now() + Duration::from_millis(20),
                )
            } else {
                Budget::INFINITE
            };
            let query_cx = rt.request_cx_with_budget(budget);
            let mut query = Box::pin(conn.query(
                &query_cx,
                "SELECT 424242 AS abandoned_marker FROM pg_sleep(1)",
                &[],
            ));
            let (mut pending, canceller) = if deadline {
                (None, None)
            } else {
                let (pending_tx, pending_rx) = std::sync::mpsc::channel();
                let cancel_cx = query_cx.clone();
                let canceller = std::thread::spawn(move || {
                    pending_rx
                        .recv_timeout(Duration::from_secs(2))
                        .expect("query entered a pending wire exchange");
                    std::thread::sleep(Duration::from_millis(20));
                    cancel_cx.cancel_with(CancelKind::User, Some("cancel pending PostgreSQL read"));
                });
                (Some(pending_tx), Some(canceller))
            };
            let started = std::time::Instant::now();
            let result = asupersync::time::timeout(
                asupersync::time::wall_now(),
                Duration::from_millis(500),
                poll_fn(|task_cx| {
                    let outcome = query.as_mut().poll(task_cx);
                    if outcome.is_pending()
                        && let Some(pending) = pending.take()
                    {
                        pending.send(()).expect("notify cancellation thread");
                    }
                    outcome
                }),
            )
            .await;
            if let Some(canceller) = canceller {
                canceller.join().expect("cancellation thread completed");
            }
            let result = result.expect("cancellation must finish before the one-second server query");
            assert!(
                started.elapsed() < Duration::from_millis(400),
                "the query must be woken by its Cx, before the outer watchdog"
            );
            match result {
                Outcome::Cancelled(reason) if deadline => assert_eq!(reason.kind, CancelKind::Deadline),
                Outcome::Cancelled(reason) => assert_eq!(reason, query_cx.cancel_reason().expect("explicit cancellation reason")),
                other => panic!("pending wire read did not propagate cancellation: {other:?}"),
            }
            // Keep the completed future allocated: ownership must already be
            // released when it reports Cancelled, not deferred to its Drop.
            assert!(matches!(
                conn.query(&cx, "SELECT 7", &[]).await,
                Outcome::Err(Error::Connection(error)) if error.kind == ConnectionErrorKind::Disconnected
            ));
            drop(query);
        }
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_completed_or_unstarted_exchange_remains_reusable() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        let before = unwrap_outcome(conn.query(&cx, "SELECT pg_backend_pid()", &[]).await)[0]
            .get_as::<i64>(0)
            .expect("original backend PID");
        let timely = rt.request_cx_with_budget(
            Budget::new().with_deadline(asupersync::time::wall_now() + Duration::from_secs(2)),
        );
        let rows = unwrap_outcome(conn.query(&timely, "SELECT 7", &[]).await);
        assert_eq!(rows[0].get_as::<i64>(0).expect("completed query"), 7);
        let cancelled = rt.request_cx_with_budget(Budget::INFINITE);
        cancelled.cancel_with(CancelKind::User, Some("cancel before any wire write"));
        match conn.query(&cancelled, "SELECT 999", &[]).await {
            Outcome::Cancelled(reason) => assert_eq!(
                reason,
                cancelled
                    .cancel_reason()
                    .expect("preflight cancellation reason")
            ),
            other => panic!("preflight cancellation was not observed: {other:?}"),
        }
        let rows = unwrap_outcome(conn.query(&cx, "SELECT 7, pg_backend_pid()", &[]).await);
        assert_eq!(rows[0].get_as::<i64>(0).expect("fresh result"), 7);
        assert_eq!(rows[0].get_as::<i64>(1).expect("same backend PID"), before);
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_fully_drained_server_errors_preserve_connection_reuse() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        let before = unwrap_outcome(conn.query(&cx, "SELECT pg_backend_pid()", &[]).await)[0]
            .get_as::<i64>(0)
            .expect("original backend PID");
        assert!(matches!(
            conn.query(&cx, "SELECT FROM", &[]).await,
            Outcome::Err(Error::Query(_))
        ));
        assert!(matches!(
            conn.prepare(&cx, "SELECT FROM").await,
            Outcome::Err(Error::Query(_))
        ));
        unwrap_outcome(
            conn.execute(
                &cx,
                "CREATE TEMP TABLE sqlmodel_error_recovery (id INTEGER PRIMARY KEY)",
                &[],
            )
            .await,
        );
        unwrap_outcome(
            conn.execute(&cx, "INSERT INTO sqlmodel_error_recovery VALUES (1)", &[])
                .await,
        );
        match conn
            .execute(&cx, "INSERT INTO sqlmodel_error_recovery VALUES (1)", &[])
            .await
        {
            Outcome::Err(Error::Query(error)) => {
                assert_eq!(error.sqlstate.as_deref(), Some("23505"));
            }
            other => panic!("expected a fully drained unique violation: {other:?}"),
        }
        let rows = unwrap_outcome(conn.query(&cx, "SELECT 7, pg_backend_pid()", &[]).await);
        assert_eq!(rows[0].get_as::<i64>(0).expect("fresh result"), 7);
        assert_eq!(
            rows[0].get_as::<i64>(1).expect("reused backend PID"),
            before
        );
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_insert_and_select_roundtrip() {
    let cfg = common::require_postgres_integration_config();

    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);

        let table = test_table_name("sqlmodel_pg_roundtrip");
        let create_sql = format!(
            "CREATE TABLE \"{table}\" (\
             id BIGSERIAL PRIMARY KEY,\
             name TEXT NOT NULL\
             )"
        );
        let insert_sql = format!("INSERT INTO \"{table}\" (name) VALUES ($1) RETURNING id");
        let select_sql = format!("SELECT id, name FROM \"{table}\" WHERE id = $1");
        let drop_sql = format!("DROP TABLE IF EXISTS \"{table}\"");

        let _ = conn.execute(&cx, &drop_sql, &[]).await;
        unwrap_outcome(conn.execute(&cx, &create_sql, &[]).await);

        let id = unwrap_outcome(
            conn.insert(&cx, &insert_sql, &[Value::Text("Alice".into())])
                .await,
        );
        assert!(id > 0);

        let rows = unwrap_outcome(conn.query(&cx, &select_sql, &[Value::BigInt(id)]).await);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_as::<i64>(0).expect("id"), id);
        assert_eq!(rows[0].get_as::<String>(1).expect("name"), "Alice");

        let _ = conn.execute(&cx, &drop_sql, &[]).await;
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_prepared_bindings_accept_compatible_values_and_reject_invalid_typed_input() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        unwrap_outcome(
            conn.execute(
                &cx,
                "CREATE TEMP TABLE prepared_text_bindings (\
                 label VARCHAR(8), code CHAR(2), small_number SMALLINT, number INTEGER, \
                 wide_number BIGINT, amount NUMERIC(10, 2), payload JSON, optional_number INTEGER)",
                &[],
            )
            .await,
        );
        let insert = unwrap_outcome(
            conn.prepare(
                &cx,
                "INSERT INTO prepared_text_bindings VALUES ($1, $2, $3, $4, $5, $6, $7, $8) \
                 RETURNING label, code, small_number, number, wide_number, \
                 amount::text AS amount_text, payload::text AS payload_text, optional_number",
            )
            .await,
        );
        assert_eq!(insert.param_count(), 8);
        let params = vec![
            Value::Text("original".into()),
            Value::Text("ab".into()),
            Value::BigInt(123),
            Value::SmallInt(456),
            Value::Int(789),
            Value::Decimal("12.50".into()),
            Value::Json(serde_json::json!({"prepared": true})),
            Value::Null,
        ];
        let rows = unwrap_outcome(conn.query_prepared(&cx, &insert, &params).await);
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.get_named::<String>("label").unwrap(), "original");
        assert_eq!(row.get_named::<String>("code").unwrap(), "ab");
        assert_eq!(row.get_named::<i64>("small_number").unwrap(), 123);
        assert_eq!(row.get_named::<i64>("number").unwrap(), 456);
        assert_eq!(row.get_named::<i64>("wide_number").unwrap(), 789);
        assert_eq!(row.get_named::<String>("amount_text").unwrap(), "12.50");
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(
                &row.get_named::<String>("payload_text").unwrap()
            )
            .unwrap(),
            serde_json::json!({"prepared": true})
        );
        assert_eq!(
            row.get_named::<Option<i64>>("optional_number").unwrap(),
            None
        );

        let update = unwrap_outcome(
            conn.prepare(
                &cx,
                "UPDATE prepared_text_bindings SET label = $1 WHERE number = $2",
            )
            .await,
        );
        assert_eq!(
            unwrap_outcome(
                conn.execute_prepared(
                    &cx,
                    &update,
                    &[Value::Text("updated".into()), Value::BigInt(456)],
                )
                .await
            ),
            1
        );
        let select = unwrap_outcome(
            conn.prepare(
                &cx,
                "SELECT label FROM prepared_text_bindings WHERE number = $1",
            )
            .await,
        );

        for (index, value, sqlstate) in [
            (2, Value::BigInt(32_768), "22003"),
            (3, Value::Text("not-an-integer".into()), "22P02"),
            (0, Value::Text("longer than eight".into()), "22001"),
        ] {
            let mut invalid = params.clone();
            invalid[index] = value;
            let rejected = conn.query_prepared(&cx, &insert, &invalid).await;
            let Outcome::Err(Error::Query(error)) = rejected else {
                panic!("invalid typed input must produce a PostgreSQL error: {rejected:?}");
            };
            assert_eq!(error.sqlstate.as_deref(), Some(sqlstate));
            let rows = unwrap_outcome(
                conn.query_prepared(&cx, &select, &[Value::BigInt(456)])
                    .await,
            );
            assert_eq!(rows.len(), 1, "a rejected INSERT must not persist a row");
            assert_eq!(rows[0].get_named::<String>("label").unwrap(), "updated");
        }
        assert!(matches!(
            conn.execute_prepared(&cx, &update, &[Value::Text("short".into())]).await,
            Outcome::Err(Error::Query(error)) if error.sqlstate.is_none()
        ));
        let rows = unwrap_outcome(
            conn.query(&cx, "SELECT COUNT(*) FROM prepared_text_bindings", &[])
                .await,
        );
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
        conn.close(&cx).await.unwrap();
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_ended_typed_handle_never_autocommits_a_later_write() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    rt.block_on(async {
        for boundary in ["COMMIT", "ROLLBACK"] {
            let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg.clone()).await);
            unwrap_outcome(
                conn.execute(
                    &cx,
                    "CREATE TEMPORARY TABLE typed_state_probe (id INTEGER PRIMARY KEY)",
                    &[],
                )
                .await,
            );
            let tx = unwrap_outcome(conn.begin(&cx).await);
            unwrap_outcome(
                tx.execute(&cx, "INSERT INTO typed_state_probe VALUES (1)", &[])
                    .await,
            );
            unwrap_outcome(tx.execute(&cx, boundary, &[]).await);
            assert!(matches!(
                tx.execute(&cx, "INSERT INTO typed_state_probe VALUES (2)", &[])
                    .await,
                Outcome::Err(Error::Custom(_))
            ));
            assert!(matches!(
                tx.commit(&cx).await,
                Outcome::Err(Error::Custom(_))
            ));

            // The stale owner is gone. A fresh transaction is still usable,
            // and rollback cannot leave either its own row or the refused row.
            let fresh = unwrap_outcome(conn.begin(&cx).await);
            unwrap_outcome(
                fresh
                    .execute(&cx, "INSERT INTO typed_state_probe VALUES (3)", &[])
                    .await,
            );
            unwrap_outcome(fresh.rollback(&cx).await);
            let rows = unwrap_outcome(
                conn.query(&cx, "SELECT id FROM typed_state_probe ORDER BY id", &[])
                    .await,
            );
            let keys: Vec<i32> = rows.iter().map(|row| row.get_as(0).expect("id")).collect();
            assert_eq!(
                keys,
                if boundary == "COMMIT" {
                    vec![1]
                } else {
                    vec![]
                }
            );
            conn.close(&cx).await.expect("close connection");
        }
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_transaction_rollback_discards_changes() {
    let cfg = common::require_postgres_integration_config();

    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);

        let table = test_table_name("sqlmodel_pg_tx");
        let create_sql = format!(
            "CREATE TABLE \"{table}\" (\
             id BIGSERIAL PRIMARY KEY,\
             name TEXT NOT NULL\
             )"
        );
        let insert_sql = format!("INSERT INTO \"{table}\" (name) VALUES ($1)");
        let count_sql = format!("SELECT COUNT(*) FROM \"{table}\" WHERE name = $1");
        let drop_sql = format!("DROP TABLE IF EXISTS \"{table}\"");

        let _ = conn.execute(&cx, &drop_sql, &[]).await;
        unwrap_outcome(conn.execute(&cx, &create_sql, &[]).await);

        let tx = unwrap_outcome(conn.begin(&cx).await);
        unwrap_outcome(
            tx.execute(&cx, &insert_sql, &[Value::Text("Bob".into())])
                .await,
        );
        unwrap_outcome(tx.rollback(&cx).await);

        let rows = unwrap_outcome(
            conn.query(&cx, &count_sql, &[Value::Text("Bob".into())])
                .await,
        );
        assert_eq!(rows.len(), 1);
        let count: i64 = rows[0].get_as(0).expect("COUNT(*) as i64");
        assert_eq!(count, 0);

        let _ = conn.execute(&cx, &drop_sql, &[]).await;
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_transaction_isolation_is_applied_by_begin() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        for isolation in [
            IsolationLevel::Serializable,
            IsolationLevel::RepeatableRead,
            IsolationLevel::ReadCommitted,
        ] {
            let tx = unwrap_outcome(conn.begin_with(&cx, isolation).await);
            let rows = unwrap_outcome(tx.query(&cx, "SHOW transaction_isolation", &[]).await);
            let observed = rows[0].get_as::<String>(0).expect("transaction isolation");
            unwrap_outcome(tx.rollback(&cx).await);
            assert_eq!(observed, isolation.as_sql().to_ascii_lowercase());
        }
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_transaction_excludes_connection_clones_until_finalized() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        let clone = conn.clone();
        let before = unwrap_outcome(conn.query(&cx, "SELECT pg_backend_pid()", &[]).await)[0]
            .get_as::<i64>(0)
            .expect("original backend PID");
        unwrap_outcome(
            conn.execute(
                &cx,
                "CREATE TEMP TABLE sqlmodel_tx_exclusion (id INTEGER)",
                &[],
            )
            .await,
        );
        let tx = unwrap_outcome(conn.begin(&cx).await);
        unwrap_outcome(
            tx.execute(
                &cx,
                "INSERT INTO sqlmodel_tx_exclusion VALUES (424242)",
                &[],
            )
            .await,
        );
        let started = std::time::Instant::now();
        let waiter_cx = rt.request_cx_with_budget(
            Budget::new().with_deadline(asupersync::time::wall_now() + Duration::from_millis(30)),
        );
        let mut waiting = Box::pin(clone.query(
            &waiter_cx,
            "SELECT count(*) FROM sqlmodel_tx_exclusion",
            &[],
        ));
        let outcome = asupersync::time::timeout(
            asupersync::time::wall_now(),
            Duration::from_millis(500),
            waiting.as_mut(),
        )
        .await
        .expect("a waiting connection clone must honor its request deadline");
        match outcome {
            Outcome::Cancelled(reason) => assert_eq!(reason.kind, CancelKind::Deadline),
            other => panic!("connection clone entered another owner's transaction: {other:?}"),
        }
        assert!(started.elapsed() >= Duration::from_millis(30));
        assert!(started.elapsed() < Duration::from_millis(400));

        // The cancelled waiter must leave its owner and the connection alone,
        // even while the caller retains the completed waiting future.
        let rows = unwrap_outcome(
            tx.query(&cx, "SELECT count(*) FROM sqlmodel_tx_exclusion", &[])
                .await,
        );
        assert_eq!(
            rows[0].get_as::<i64>(0).expect("owner's uncommitted row"),
            1
        );

        let cancelled_cx = rt.request_cx_with_budget(Budget::INFINITE);
        let (pending_tx, pending_rx) = std::sync::mpsc::channel();
        let cancel_cx = cancelled_cx.clone();
        let canceller = std::thread::spawn(move || {
            pending_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("clone waits for transaction owner");
            std::thread::sleep(Duration::from_millis(20));
            cancel_cx.cancel_with(CancelKind::User, Some("cancel waiting connection clone"));
        });
        let mut cancel_waiter = Box::pin(clone.query(&cancelled_cx, "SELECT 7", &[]));
        let mut pending = Some(pending_tx);
        let started = std::time::Instant::now();
        let outcome = asupersync::time::timeout(
            asupersync::time::wall_now(),
            Duration::from_millis(500),
            poll_fn(|task_cx| {
                let outcome = cancel_waiter.as_mut().poll(task_cx);
                if outcome.is_pending()
                    && let Some(pending) = pending.take()
                {
                    pending.send(()).expect("notify cancellation thread");
                }
                outcome
            }),
        )
        .await;
        canceller.join().expect("cancel waiting clone");
        match outcome.expect("explicit cancellation must wake the connection-lock waiter") {
            Outcome::Cancelled(reason) => assert_eq!(
                reason,
                cancelled_cx
                    .cancel_reason()
                    .expect("explicit cancellation reason")
            ),
            other => panic!("connection-lock waiter lost cancellation: {other:?}"),
        }
        assert!(started.elapsed() < Duration::from_millis(400));
        unwrap_outcome(tx.rollback(&cx).await);
        let rows = unwrap_outcome(
            clone
                .query(
                    &cx,
                    "SELECT pg_backend_pid(), (SELECT count(*) FROM sqlmodel_tx_exclusion)",
                    &[],
                )
                .await,
        );
        assert_eq!(
            rows[0].get_as::<i64>(0).expect("reused backend PID"),
            before
        );
        assert_eq!(rows[0].get_as::<i64>(1).expect("rolled-back row count"), 0);
        drop(cancel_waiter);
        drop(waiting);
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_transaction_commit_and_rollback_preserve_backend() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        let before = unwrap_outcome(conn.query(&cx, "SELECT pg_backend_pid()", &[]).await)[0]
            .get_as::<i64>(0)
            .expect("original backend PID");
        unwrap_outcome(
            conn.execute(
                &cx,
                "CREATE TEMP TABLE sqlmodel_tx_finalization (id INTEGER PRIMARY KEY DEFERRABLE INITIALLY IMMEDIATE)",
                &[],
            )
            .await,
        );
        for rollback in [false, true] {
            let tx = unwrap_outcome(conn.begin(&cx).await);
            let id = if rollback { 2 } else { 1 };
            unwrap_outcome(
                tx.execute(
                    &cx,
                    "INSERT INTO sqlmodel_tx_finalization VALUES ($1)",
                    &[Value::Int(id)],
                )
                .await,
            );
            unwrap_outcome(tx.savepoint(&cx, "recovery_point").await);
            unwrap_outcome(
                tx.execute(&cx, "INSERT INTO sqlmodel_tx_finalization VALUES (99)", &[])
                    .await,
            );
            unwrap_outcome(tx.rollback_to(&cx, "recovery_point").await);
            unwrap_outcome(tx.release(&cx, "recovery_point").await);

            let mut finish: std::pin::Pin<
                Box<dyn Future<Output = Outcome<(), Error>> + Send + '_>,
            > = if rollback {
                Box::pin(tx.rollback(&cx))
            } else {
                Box::pin(tx.commit(&cx))
            };
            unwrap_outcome(finish.as_mut().await);
            // Keep the completed finalization future allocated. It must no
            // longer retain the transaction's exclusive connection guard.
            let rows = unwrap_outcome(
                asupersync::time::timeout(
                    asupersync::time::wall_now(),
                    Duration::from_millis(500),
                    conn.query(
                        &cx,
                        "SELECT pg_backend_pid(), (SELECT count(*) FROM sqlmodel_tx_finalization)",
                        &[],
                    ),
                )
                .await
                .expect("completed finalization must release connection ownership"),
            );
            assert_eq!(rows[0].get_as::<i64>(0).expect("same backend PID"), before);
            assert_eq!(
                rows[0]
                    .get_as::<i64>(1)
                    .expect("only committed row remains"),
                1
            );
            drop(finish);
        }

        for deferred in [false, true] {
            let tx = unwrap_outcome(conn.begin(&cx).await);
            if deferred {
                unwrap_outcome(tx.execute(&cx, "SET CONSTRAINTS ALL DEFERRED", &[]).await);
            }
            let duplicate = tx.execute(&cx, "INSERT INTO sqlmodel_tx_finalization VALUES (1)", &[]).await;
            if deferred {
                unwrap_outcome(duplicate);
            } else {
                assert!(matches!(duplicate, Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("23505")));
            }
            let mut commit = Box::pin(tx.commit(&cx));
            match commit.as_mut().await {
                Outcome::Err(Error::Query(error)) if deferred => assert_eq!(error.sqlstate.as_deref(), Some("23505")),
                Outcome::Err(Error::Transaction(error)) if !deferred => assert_eq!(error.kind, TransactionErrorKind::AlreadyRolledBack),
                other => panic!("commit must report its real server outcome, deferred={deferred}: {other:?}"),
            }
            let rows = unwrap_outcome(
                asupersync::time::timeout(
                    asupersync::time::wall_now(),
                    Duration::from_millis(500),
                    conn.query(&cx, "SELECT pg_backend_pid(), (SELECT count(*) FROM sqlmodel_tx_finalization)", &[]),
                )
                .await
                .expect("fully drained failed commit must release ownership"),
            );
            assert_eq!(rows[0].get_as::<i64>(0).expect("same backend after failed commit"), before);
            assert_eq!(rows[0].get_as::<i64>(1).expect("failed commit preserves prior rows"), 1);
            drop(commit);
        }
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_transaction_cancelled_or_unpolled_finish_closes_connection() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("production runtime");
    let cx = rt.request_cx_with_budget(Budget::INFINITE);

    rt.block_on(async {
        let admin = unwrap_outcome(SharedPgConnection::connect(&cx, cfg.clone()).await);
        let table = test_table_name("sqlmodel_pg_abandoned_finish");
        unwrap_outcome(admin.execute(&cx, &format!("CREATE TABLE \"{table}\" (id INTEGER)"), &[]).await);
        for rollback in [false, true] {
            for cancelled in [false, true] {
                let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg.clone()).await);
                let tx = unwrap_outcome(conn.begin(&cx).await);
                unwrap_outcome(tx.execute(&cx, &format!("INSERT INTO \"{table}\" VALUES (424242)"), &[]).await);
                let finish_cx = rt.request_cx_with_budget(Budget::INFINITE);
                if cancelled {
                    finish_cx.cancel_with(CancelKind::User, Some("abandon transaction finalization"));
                }
                let finish: std::pin::Pin<Box<dyn Future<Output = Outcome<(), Error>> + Send + '_>> =
                    if rollback {
                        Box::pin(tx.rollback(&finish_cx))
                    } else {
                        Box::pin(tx.commit(&finish_cx))
                    };
                let mut finish = Some(finish);
                if cancelled {
                    match finish.as_mut().expect("finalization future").as_mut().await {
                        Outcome::Cancelled(reason) => assert_eq!(reason, finish_cx.cancel_reason().expect("explicit cancellation")),
                        other => panic!("cancelled finalization lost cancellation: {other:?}"),
                    }
                } else {
                    drop(finish.take());
                }
                let next = asupersync::time::timeout(
                    asupersync::time::wall_now(),
                    Duration::from_millis(500),
                    conn.query(&cx, "SELECT 7", &[]),
                )
                .await
                .expect("abandoned finalization must release its ownership promptly");
                assert!(matches!(next, Outcome::Err(Error::Connection(_))), "rollback={rollback}, cancelled={cancelled}: abandoned transaction remained usable: {next:?}");
                // For cancellation, the completed finalization future is
                // still allocated until after the connection is invalidated.
                drop(finish);
                let rows = unwrap_outcome(admin.query(&cx, &format!("SELECT count(*) FROM \"{table}\""), &[]).await);
                assert_eq!(rows[0].get_as::<i64>(0).expect("uncommitted rows"), 0);
            }
        }
        unwrap_outcome(admin.execute(&cx, &format!("DROP TABLE \"{table}\""), &[]).await);
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_unique_violation_maps_to_constraint() {
    let cfg = common::require_postgres_integration_config();

    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);

        let table = test_table_name("sqlmodel_pg_unique");
        let create_sql = format!(
            "CREATE TABLE \"{table}\" (\
             id BIGSERIAL PRIMARY KEY,\
             name TEXT NOT NULL UNIQUE\
             )"
        );
        let insert_sql = format!("INSERT INTO \"{table}\" (name) VALUES ($1)");
        let drop_sql = format!("DROP TABLE IF EXISTS \"{table}\"");

        let _ = conn.execute(&cx, &drop_sql, &[]).await;
        unwrap_outcome(conn.execute(&cx, &create_sql, &[]).await);

        unwrap_outcome(
            conn.execute(&cx, &insert_sql, &[Value::Text("x".into())])
                .await,
        );
        let outcome = conn
            .execute(&cx, &insert_sql, &[Value::Text("x".into())])
            .await;
        assert!(
            matches!(&outcome, Outcome::Err(Error::Query(q)) if q.kind == QueryErrorKind::Constraint),
            "expected constraint error, got: {outcome:?}"
        );

        let _ = conn.execute(&cx, &drop_sql, &[]).await;
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_syntax_error_maps_to_syntax() {
    let cfg = common::require_postgres_integration_config();

    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        let outcome = conn.query(&cx, "SELEC 1", &[]).await;
        assert!(
            matches!(&outcome, Outcome::Err(Error::Query(q)) if q.kind == QueryErrorKind::Syntax),
            "expected syntax error, got: {outcome:?}"
        );
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_introspection_reports_check_constraints_and_table_comment() {
    let cfg = common::require_postgres_integration_config();

    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);

        let schema = test_table_name("sqlmodel_pg_schema");
        let table = test_table_name("sqlmodel_pg_intro");
        let create_schema_sql = format!("CREATE SCHEMA \"{schema}\"");
        let set_search_path_sql = format!("SET search_path TO \"{schema}\", public");
        let reset_search_path_sql = "RESET search_path";
        let create_sql = format!(
            "CREATE TABLE \"{schema}\".\"{table}\" (\
             id BIGSERIAL PRIMARY KEY,\
             age INTEGER NOT NULL,\
             CONSTRAINT age_non_negative CHECK (age >= 0),\
             CHECK (age <= 150)\
             )"
        );
        let comment_sql =
            format!("COMMENT ON TABLE \"{schema}\".\"{table}\" IS 'hero table comment'");
        let drop_schema_sql = format!("DROP SCHEMA IF EXISTS \"{schema}\" CASCADE");

        let _ = conn.execute(&cx, &drop_schema_sql, &[]).await;
        unwrap_outcome(conn.execute(&cx, &create_schema_sql, &[]).await);
        unwrap_outcome(conn.execute(&cx, &set_search_path_sql, &[]).await);
        unwrap_outcome(conn.execute(&cx, &create_sql, &[]).await);
        unwrap_outcome(conn.execute(&cx, &comment_sql, &[]).await);

        let introspector = Introspector::new(Dialect::Postgres);
        let table_names = unwrap_outcome(introspector.table_names(&cx, &conn).await);
        assert!(
            table_names.iter().any(|name| name == &table),
            "expected table {table} in current schema table list, got {:?}",
            table_names
        );
        let table_info = unwrap_outcome(introspector.table_info(&cx, &conn, &table).await);

        assert_eq!(table_info.comment.as_deref(), Some("hero table comment"));
        assert!(
            table_info.check_constraints.len() >= 2,
            "expected >=2 check constraints, got {:?}",
            table_info
                .check_constraints
                .iter()
                .map(|c| (&c.name, &c.expression))
                .collect::<Vec<_>>()
        );

        let named_check = table_info
            .check_constraints
            .iter()
            .find(|c| c.name.as_deref() == Some("age_non_negative"));
        assert!(
            named_check.is_some(),
            "missing age_non_negative check in {:?}",
            table_info
                .check_constraints
                .iter()
                .map(|c| (&c.name, &c.expression))
                .collect::<Vec<_>>()
        );
        let named_check = named_check.expect("named check should exist");
        let normalized = compact_sql_fragment(&named_check.expression);
        assert!(
            normalized.contains("age>=0"),
            "unexpected normalized expression for age_non_negative: {}",
            named_check.expression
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

        let _ = conn.execute(&cx, reset_search_path_sql, &[]).await;
        let _ = conn.execute(&cx, &drop_schema_sql, &[]).await;
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_introspection_preserves_composite_index_column_order() {
    let cfg = common::require_postgres_integration_config();

    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);

        let table = test_table_name("sqlmodel_pg_idx_order");
        let index = format!("{table}_c_a_idx");
        let create_sql = format!(
            "CREATE TABLE \"{table}\" (\
             id BIGSERIAL PRIMARY KEY,\
             a INTEGER NOT NULL,\
             b INTEGER NOT NULL,\
             c INTEGER NOT NULL\
             )"
        );
        let create_index_sql = format!("CREATE INDEX \"{index}\" ON \"{table}\" (c, a)");
        let drop_sql = format!("DROP TABLE IF EXISTS \"{table}\"");

        let _ = conn.execute(&cx, &drop_sql, &[]).await;
        unwrap_outcome(conn.execute(&cx, &create_sql, &[]).await);
        unwrap_outcome(conn.execute(&cx, &create_index_sql, &[]).await);

        let introspector = Introspector::new(Dialect::Postgres);
        let table_info = unwrap_outcome(introspector.table_info(&cx, &conn, &table).await);
        let index_info = table_info.indexes.iter().find(|idx| idx.name == index);
        assert!(
            index_info.is_some(),
            "missing expected index {index} in {:?}",
            table_info.indexes
        );
        let index_info = index_info.expect("checked above");

        assert_eq!(
            index_info.columns,
            vec!["c".to_string(), "a".to_string()],
            "composite index columns should preserve defined order"
        );

        let _ = conn.execute(&cx, &drop_sql, &[]).await;
    });
}

#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_cached_statements_recover_after_result_shape_change_and_deallocate() {
    let cfg = common::require_postgres_integration_config();
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);
        unwrap_outcome(
            conn.execute(&cx, "CREATE TEMP TABLE stale_result (id int PRIMARY KEY)", &[])
                .await,
        );
        let insert = "INSERT INTO stale_result (id) VALUES ($1) RETURNING *";
        let rows = unwrap_outcome(conn.query(&cx, insert, &[Value::Int(1)]).await);
        assert_eq!(rows[0].len(), 1);
        // Keep an unrelated cached plan to check that eviction is per statement.
        unwrap_outcome(conn.query(&cx, "SELECT $1::int", &[Value::Int(7)]).await);
        unwrap_outcome(
            conn.execute(&cx, "ALTER TABLE stale_result ADD COLUMN n int DEFAULT 42", &[])
                .await,
        );
        let tx = unwrap_outcome(conn.begin(&cx).await);
        unwrap_outcome(tx.savepoint(&cx, "before_insert").await);
        assert!(matches!(
            tx.query(&cx, insert, &[Value::Int(2)]).await,
            Outcome::Err(Error::Query(e)) if e.sqlstate.as_deref() == Some("0A000")
        ));
        // The pending protocol Close must work even in the failed transaction.
        unwrap_outcome(tx.rollback_to(&cx, "before_insert").await);
        let pre_retry =
            unwrap_outcome(tx.query(&cx, "SELECT count(*) FROM stale_result", &[]).await);
        assert_eq!(pre_retry[0].get_as::<i64>(0).unwrap(), 1);
        let rows = unwrap_outcome(tx.query(&cx, insert, &[Value::Int(2)]).await);
        assert_eq!(rows[0].get_as::<i32>(1).unwrap(), 42);
        unwrap_outcome(tx.commit(&cx).await);

        let names = unwrap_outcome(
            conn.query(
                &cx,
                "SELECT name FROM pg_prepared_statements WHERE statement LIKE 'INSERT INTO stale_result%'",
                &[],
            )
            .await,
        );
        assert_eq!(names.len(), 1, "the obsolete server plan must be closed");
        let name = names[0].get_as::<String>(0).unwrap();
        unwrap_outcome(conn.execute(&cx, &format!("DEALLOCATE {name}"), &[]).await);
        assert!(matches!(
            conn.query(&cx, insert, &[Value::Int(3)]).await,
            Outcome::Err(Error::Query(e)) if e.sqlstate.as_deref() == Some("26000")
        ));
        assert_eq!(conn.statement_cache_len(&cx).await, 1);
        let rows = unwrap_outcome(conn.query(&cx, insert, &[Value::Int(3)]).await);
        assert_eq!(rows[0].get_as::<i32>(0).unwrap(), 3);
        assert_eq!(conn.statement_cache_len(&cx).await, 2);

        // A user function can raise the same SQLSTATE during Execute while
        // the successfully bound plan remains valid.
        unwrap_outcome(
            conn.execute(
                &cx,
                "CREATE FUNCTION pg_temp.checked_id(i int) RETURNS int
                 LANGUAGE plpgsql VOLATILE AS $$ BEGIN IF i = 0 THEN
                 RAISE EXCEPTION USING ERRCODE = '26000', MESSAGE = 'bad id';
                 END IF; RETURN i; END $$",
                &[],
            )
            .await,
        );
        let checked = "SELECT pg_temp.checked_id($1)";
        unwrap_outcome(conn.query(&cx, checked, &[Value::Int(1)]).await);
        assert!(matches!(
            conn.query(&cx, checked, &[Value::Int(0)]).await,
            Outcome::Err(Error::Query(e)) if e.sqlstate.as_deref() == Some("26000")
        ));
        assert_eq!(conn.statement_cache_len(&cx).await, 3);
        conn.close(&cx).await.unwrap();
    });
}

/// Parameterized `query`/`execute` calls go through named prepared statements
/// with a per-connection cache: `pg_prepared_statements` shows one statement
/// per distinct (SQL, param types), no duplicate prepares on cache hits,
/// and LRU eviction closing statements when exceeding capacity.
#[test]
#[ignore = "requires SQLMODEL_TEST_POSTGRES_URL (run with -- --ignored)"]
fn postgres_parameterized_queries_are_prepared_once_and_cached() {
    let cfg = common::require_postgres_integration_config();

    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("create asupersync runtime");
    let cx = Cx::for_testing();

    rt.block_on(async {
        let conn = unwrap_outcome(SharedPgConnection::connect(&cx, cfg).await);

        // Helper to count prepared statements created by sqlmodel on this session
        let count_sqlmodel_stmts = || {
            let conn = &conn;
            let cx = &cx;
            async move {
                let rows = unwrap_outcome(
                    conn.query(
                        cx,
                        "SELECT count(*) FROM pg_prepared_statements WHERE name LIKE 'sqlmodel_s%'",
                        &[],
                    )
                    .await,
                );
                rows[0].get_as::<i64>(0).expect("count column")
            }
        };

        let initial_count = count_sqlmodel_stmts().await;

        // 1. Same query with same param type executed 5 times:
        // Cache should grow by exactly 1 on the first call, and stay unchanged for subsequent calls.
        for i in 0..5 {
            let rows = unwrap_outcome(
                conn.query(&cx, "SELECT $1::bigint + 1", &[Value::BigInt(i)])
                    .await,
            );
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), i + 1);
        }

        assert_eq!(
            count_sqlmodel_stmts().await - initial_count,
            1,
            "exactly one prepared statement created for 5 identical-signature query calls"
        );
        assert_eq!(conn.statement_cache_len(&cx).await, 1);

        // 2. Different query with parameters:
        let rows = unwrap_outcome(
            conn.query(&cx, "SELECT $1::bigint * 2", &[Value::BigInt(21)])
                .await,
        );
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 42);
        assert_eq!(
            count_sqlmodel_stmts().await - initial_count,
            2,
            "one additional statement for distinct query"
        );

        // 3. Same query with DIFFERENT parameter types (Int vs BigInt):
        // Statement cache key includes param OIDs, so alternating types must not conflict or error.
        let rows1 = unwrap_outcome(conn.query(&cx, "SELECT $1 + 10", &[Value::Int(5)]).await);
        assert_eq!(rows1[0].get_as::<i32>(0).unwrap(), 15);

        let rows2 = unwrap_outcome(
            conn.query(&cx, "SELECT $1 + 10", &[Value::BigInt(50)])
                .await,
        );
        assert_eq!(rows2[0].get_as::<i64>(0).unwrap(), 60);

        // 4. Parameterless queries do not create cached named statements:
        let count_before = count_sqlmodel_stmts().await;
        let rows = unwrap_outcome(conn.query(&cx, "SELECT 42", &[]).await);
        assert_eq!(rows[0].get_as::<i32>(0).unwrap(), 42);
        assert_eq!(
            count_sqlmodel_stmts().await,
            count_before,
            "parameterless query must not create a cached statement"
        );

        // 5. Cache capacity and eviction:
        // Execute enough distinct statements to exceed capacity (64 + 8).
        for i in 0..(sqlmodel_postgres::STATEMENT_CACHE_CAPACITY + 8) {
            unwrap_outcome(
                conn.query(
                    &cx,
                    &format!("SELECT $1::bigint + {i}"),
                    &[Value::BigInt(1)],
                )
                .await,
            );
        }

        // Cache length in memory is bounded by capacity
        assert_eq!(
            conn.statement_cache_len(&cx).await,
            sqlmodel_postgres::STATEMENT_CACHE_CAPACITY
        );

        assert_eq!(
            count_sqlmodel_stmts().await,
            sqlmodel_postgres::STATEMENT_CACHE_CAPACITY as i64,
            "LRU eviction must bound the server's allocation as well as the local map"
        );

        // 6. Invalidation on DISCARD ALL:
        unwrap_outcome(conn.execute(&cx, "DISCARD ALL", &[]).await);
        assert_eq!(conn.statement_cache_len(&cx).await, 0);

        let explicit = unwrap_outcome(conn.prepare(&cx, "SELECT $1::int + 1").await);
        for _ in 0..8 {
            unwrap_outcome(conn.query(&cx, "SELECT $1::int", &[Value::Int(1)]).await);
            conn.clear_statement_cache(&cx).await;
            assert_eq!(conn.statement_cache_len(&cx).await, 0);
            assert_eq!(
                count_sqlmodel_stmts().await,
                1,
                "only explicit handle remains"
            );
        }
        let rows = unwrap_outcome(conn.query_prepared(&cx, &explicit, &[Value::Int(41)]).await);
        assert_eq!(rows[0].get_as::<i32>(0).unwrap(), 42);

        // A successful Parse still allocates a name when execution fails.
        for _ in 0..(sqlmodel_postgres::STATEMENT_CACHE_CAPACITY + 8) {
            assert!(matches!(
                conn.query(&cx, "SELECT 1 / $1::int", &[Value::Int(0)]).await,
                Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("22012")
            ));
            assert_eq!(
                count_sqlmodel_stmts().await,
                1,
                "failed queries must release their names"
            );
        }

        // Cleanup must also work while a failed transaction awaits ROLLBACK.
        unwrap_outcome(conn.execute(&cx, "BEGIN", &[]).await);
        assert!(matches!(
            conn.query(&cx, "SELECT 1 / $1::int", &[Value::Int(0)]).await,
            Outcome::Err(Error::Query(error)) if error.sqlstate.as_deref() == Some("22012")
        ));
        unwrap_outcome(conn.execute(&cx, "ROLLBACK", &[]).await);
        assert_eq!(count_sqlmodel_stmts().await, 1);
        unwrap_outcome(conn.close_prepared(&cx, &explicit).await);
        assert_eq!(count_sqlmodel_stmts().await, 0);
    });
}
