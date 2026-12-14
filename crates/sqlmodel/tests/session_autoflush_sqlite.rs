#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use sqlmodel::LinkTableInfo;
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "measurements")]
struct Measurement {
    #[sqlmodel(primary_key)]
    id: i64,
    reading: f64,
    label: String,
    note: String,
}

#[test]
fn merge_reinserts_a_detached_row_after_a_confirmed_database_miss() {
    check_merge_after_removal(true);
}

#[test]
fn merge_rechecks_an_expired_identity_before_choosing_update_or_insert() {
    check_merge_after_removal(false);
}

fn check_merge_after_removal(detach: bool) {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for (change_label, rollback) in [(false, false), (true, false), (true, true)] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE measurements (id INTEGER PRIMARY KEY, reading REAL, label TEXT, note TEXT)",
                "INSERT INTO measurements VALUES (1, 2.5, 'initial', 'original')",
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::new(connection);
            let mut candidate = ok(session.get::<Measurement>(&cx, 1_i64).await).unwrap();
            if detach {
                session.expunge(&candidate);
            } else {
                session.expire(&candidate, None);
            }
            if rollback {
                ok(session.begin(&cx).await);
            }
            ok(session
                .connection()
                .execute(&cx, "DELETE FROM measurements WHERE id = 1", &[])
                .await);
            if change_label {
                candidate.label = "replacement".into();
            }
            ok(session.merge(&cx, candidate.clone(), true).await);
            assert_eq!(session.pending_new_count(), 1);
            assert_eq!(session.pending_dirty_count(), 0);
            if rollback {
                ok(session.flush(&cx).await);
                ok(session.rollback(&cx).await);
                let original = ok(session.get::<Measurement>(&cx, 1_i64).await).unwrap();
                assert_eq!(original.label, "initial");
                ok(session.merge(&cx, candidate.clone(), true).await);
                assert_eq!(session.pending_new_count(), 0);
                assert_eq!(session.pending_dirty_count(), 1);
            }
            ok(session.commit(&cx).await);
            let stored = ok(session.get::<Measurement>(&cx, 1_i64).await).unwrap();
            assert_eq!(stored.label, candidate.label);
            assert_eq!(stored.reading, 2.5);
            assert_eq!(stored.note, "original");
        }
    });
}

#[test]
fn nonfinite_readings_preserve_sparse_updates_and_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE measurements (id INTEGER PRIMARY KEY, reading REAL, label TEXT, note TEXT)",
            "INSERT INTO measurements VALUES (1, 1e999, 'initial', 'old')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let mut sample = ok(session.get::<Measurement>(&cx, 1_i64).await).unwrap();
        assert_eq!(sample.reading, f64::INFINITY);
        ok(session.connection().execute(
            &cx,
            "UPDATE measurements SET note = 'independent edit' WHERE id = 1",
            &[],
        ).await);
        sample.label = "reviewed".into();
        session.mark_dirty(&sample);
        assert_eq!(session.modified_attributes(&sample), ["label"]);
        ok(session.commit(&cx).await);
        let mut stored = ok(session.get::<Measurement>(&cx, 1_i64).await).unwrap();
        assert_eq!(stored.label, "reviewed");
        assert_eq!(stored.note, "independent edit");
        assert_eq!(stored.reading, f64::INFINITY);

        stored.reading = f64::NEG_INFINITY;
        session.mark_dirty(&stored);
        assert_eq!(session.modified_attributes(&stored), ["reading"]);
        ok(session.flush(&cx).await);
        let row = ok(session.connection().query_one(
            &cx,
            "SELECT reading FROM measurements WHERE id = 1",
            &[],
        ).await).unwrap();
        assert_eq!(row.get_named::<f64>("reading").unwrap(), f64::NEG_INFINITY);
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<Measurement>(&cx, 1_i64).await).unwrap();
        assert_eq!(restored.reading, f64::INFINITY);
        assert_eq!(restored.label, "reviewed");
        assert_eq!(restored.note, "independent edit");
        assert!(session.modified_attributes(&restored).is_empty());
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "managed_records")]
struct ManagedRecord {
    #[sqlmodel(primary_key)]
    id: String,
    name: String,
}

impl sqlmodel_core::ModelEvents for ManagedRecord {
    fn on_load(&mut self) -> sqlmodel_core::Result<()> {
        if self.name == "veto" {
            return Err(Error::Custom("rejected managed row".into()));
        }
        Ok(())
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "refresh_rows")]
struct BatchRefreshRow {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    code: String,
    label: String,
    #[sqlmodel(skip)]
    refresh_call: usize,
}

thread_local! {
    static BATCH_REFRESH_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl sqlmodel_core::ModelEvents for BatchRefreshRow {
    fn on_refresh(&mut self) -> sqlmodel_core::Result<()> {
        if self.label == "veto" {
            return Err(Error::Custom("veto batch refresh".into()));
        }
        self.refresh_call = BATCH_REFRESH_CALLS.with(|calls| {
            let next = calls.get() + 1;
            calls.set(next);
            next
        });
        Ok(())
    }
}

fn refresh_row_key(code: &str) -> Vec<Value> {
    vec![1_i64.into(), code.into()]
}

async fn batch_refresh_fixture(cx: &Cx) -> Session<SqliteConnection> {
    let connection = SqliteConnection::open_memory().unwrap();
    for sql in [
        "CREATE TABLE refresh_rows (tenant INTEGER, code TEXT COLLATE NOCASE, label TEXT NOT NULL, PRIMARY KEY(tenant, code))",
        "INSERT INTO refresh_rows VALUES (1,'Alpha','first'), (1,'Beta','second'), (1,'Gone','original')",
    ] {
        ok(connection.execute(cx, sql, &[]).await);
    }
    let mut session = Session::with_config(
        connection,
        SessionConfig {
            auto_flush: true,
            ..SessionConfig::default()
        },
    );
    session.enable_model_events::<BatchRefreshRow>();
    session
}

#[test]
fn batch_refresh_discards_only_selected_edits_and_preserves_native_aliases() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let mut session = batch_refresh_fixture(&cx).await;
        let originals = ok(session
            .get_many_by_pk::<BatchRefreshRow>(
                &cx,
                &[
                    refresh_row_key("Alpha"),
                    refresh_row_key("Beta"),
                    refresh_row_key("Gone"),
                ],
            )
            .await);
        for row in originals.iter().flatten() {
            let mut edit = row.clone();
            edit.label = "local".into();
            session.mark_dirty(&edit);
        }
        ok(session.begin(&cx).await);
        ok(session
            .connection()
            .execute(
                &cx,
                "UPDATE refresh_rows SET label='database value' WHERE code='alpha'",
                &[],
            )
            .await);
        ok(session
            .connection()
            .execute(&cx, "DELETE FROM refresh_rows WHERE code='Gone'", &[])
            .await);
        BATCH_REFRESH_CALLS.with(|calls| calls.set(0));
        let rows = ok(session
            .refresh_many_by_pk::<BatchRefreshRow>(
                &cx,
                &[
                    refresh_row_key("aLpHa"),
                    refresh_row_key("missing"),
                    refresh_row_key("ALPHA"),
                    refresh_row_key("ALPHA"),
                    refresh_row_key("Gone"),
                ],
            )
            .await);
        assert_eq!(rows.len(), 5);
        for index in [0, 2, 3] {
            let row = rows[index].as_ref().unwrap();
            assert_eq!(
                (row.code.as_str(), row.label.as_str(), row.refresh_call),
                ("Alpha", "database value", 1)
            );
        }
        assert!(rows[1].is_none() && rows[4].is_none());
        assert_eq!(BATCH_REFRESH_CALLS.with(|calls| calls.get()), 1);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.tracked_count(), 2);
        let beta = ok(session
            .connection()
            .query_one(&cx, "SELECT label FROM refresh_rows WHERE code='Beta'", &[])
            .await)
        .unwrap();
        assert_eq!(beta.get_named::<String>("label").unwrap(), "second");
        let cached = ok(session
            .get_by_pk::<BatchRefreshRow>(&cx, &refresh_row_key("Alpha"))
            .await)
        .unwrap();
        assert_eq!(
            (cached.label.as_str(), cached.refresh_call),
            ("database value", 1)
        );
        ok(session.rollback(&cx).await);
        let restored = ok(session
            .get_many_by_pk::<BatchRefreshRow>(
                &cx,
                &[refresh_row_key("Alpha"), refresh_row_key("Gone")],
            )
            .await);
        assert_eq!(restored[0].as_ref().unwrap().label, "first");
        assert_eq!(restored[1].as_ref().unwrap().label, "original");
    });
}

async fn refresh_spelling(
    session: &mut Session<SqliteConnection>,
    cx: &Cx,
    scalar: bool,
    input: &BatchRefreshRow,
) -> Outcome<Option<BatchRefreshRow>, Error> {
    if scalar {
        session.refresh(cx, input).await
    } else {
        session
            .refresh_many_by_pk::<BatchRefreshRow>(cx, &[refresh_row_key(&input.code)])
            .await
            .map(|mut results| results.pop().unwrap())
    }
}

#[test]
fn refresh_retires_rekeyed_aliases_and_restores_the_original_identity_on_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for scalar in [false, true] {
            for requested in ["ALPHA", "alpha"] {
                let connection = SqliteConnection::open_memory().unwrap();
                ok(connection.execute(&cx, "CREATE TABLE refresh_rows (tenant INTEGER, code TEXT COLLATE NOCASE, label TEXT, PRIMARY KEY(tenant, code))", &[]).await);
                let mut session = Session::with_config(connection, SessionConfig {
                    auto_flush: true, expire_on_commit: false, ..SessionConfig::default()
                });
                let original = BatchRefreshRow {
                    tenant: 1, code: "ALPHA".into(), label: "durable".into(), refresh_call: 0,
                };
                let token = session.add(&original);
                ok(session.commit(&cx).await);
                session.enable_model_events::<BatchRefreshRow>();
                let mut input = original.clone();
                input.label = "local".into();
                session.mark_dirty(&input);
                input.code = requested.into();

                ok(session.begin(&cx).await);
                ok(session.connection().execute(&cx, "UPDATE refresh_rows SET code='Alpha', label='veto'", &[]).await);
                assert!(matches!(refresh_spelling(&mut session, &cx, scalar, &input).await,
                    Outcome::Err(Error::Custom(message)) if message == "veto batch refresh"));
                assert_eq!(session.pending_dirty_count(), 1);
                assert_eq!(session.tracked::<BatchRefreshRow>(&token).unwrap().label, "local");

                ok(session.connection().execute(&cx, "UPDATE refresh_rows SET label='fresh'", &[]).await);
                let row = ok(refresh_spelling(&mut session, &cx, scalar, &input).await).unwrap();
                assert_eq!((row.code.as_str(), row.label.as_str()), ("Alpha", "fresh"));
                assert_eq!((session.tracked_count(), session.pending_dirty_count()), (1, 0));
                assert!(!session.contains(&original));
                ok(session.flush(&cx).await);
                let stored = ok(session.connection().query_one(&cx, "SELECT code, label FROM refresh_rows", &[]).await).unwrap();
                assert_eq!(stored.get_named::<String>("code").unwrap(), "Alpha");
                assert_eq!(stored.get_named::<String>("label").unwrap(), "fresh");

                ok(session.rollback(&cx).await);
                assert_eq!(session.tracked::<BatchRefreshRow>(&token).unwrap().code, "ALPHA");
                // Compare to the restored snapshot before a database reload can replace it.
                session.add(&original);
                assert_eq!((session.pending_new_count(), session.pending_dirty_count()), (0, 0));
                let restored = ok(session.get_by_pk::<BatchRefreshRow>(&cx, &refresh_row_key("ALPHA")).await).unwrap();
                assert_eq!((restored.code.as_str(), restored.label.as_str()), ("ALPHA", "durable"));

                if requested == "alpha" {
                    ok(session.begin(&cx).await);
                    ok(session.connection().execute(&cx, "UPDATE refresh_rows SET code='Alpha'", &[]).await);
                    session.delete(&original);
                    assert!(matches!(refresh_spelling(&mut session, &cx, scalar, &input).await, Outcome::Err(_)));
                    assert_eq!(session.pending_delete_count(), 1);
                    ok(session.rollback(&cx).await);
                }
            }
        }
    });
}

#[test]
fn refresh_preserves_edits_to_binary_distinct_keys() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for scalar in [false, true] {
            let connection = SqliteConnection::open_memory().unwrap();
            ok(connection.execute(&cx, "CREATE TABLE refresh_rows (tenant INTEGER, code TEXT COLLATE BINARY, label TEXT, PRIMARY KEY(tenant, code))", &[]).await);
            ok(connection.execute(&cx, "INSERT INTO refresh_rows VALUES (1,'ALPHA','old'), (1,'alpha','selected')", &[]).await);
            let mut session = Session::with_config(connection, SessionConfig { auto_flush: true, ..SessionConfig::default() });
            let mut old = ok(session.get_by_pk::<BatchRefreshRow>(&cx, &refresh_row_key("ALPHA")).await).unwrap();
            old.label = "edited".into();
            session.mark_dirty(&old);
            let mut input = old.clone();
            input.code = "alpha".into();
            let result = ok(refresh_spelling(&mut session, &cx, scalar, &input).await).unwrap();
            assert_eq!(result.label, "selected");
            assert_eq!(session.pending_dirty_count(), 1);
            assert!(session.contains(&old));
            ok(session.commit(&cx).await);
            let rows = ok(session.connection().query(&cx, "SELECT label FROM refresh_rows ORDER BY code COLLATE BINARY", &[]).await);
            assert_eq!(rows[0].get_named::<String>("label").unwrap(), "edited");
            assert_eq!(rows[1].get_named::<String>("label").unwrap(), "selected");
        }
    });
}

#[test]
fn refresh_rejects_a_native_match_to_two_binary_primary_keys() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for scalar in [false, true] {
            let connection = SqliteConnection::open_memory().unwrap();
            ok(connection.execute(&cx, "CREATE TABLE refresh_rows (tenant INTEGER, code TEXT COLLATE NOCASE, label TEXT, PRIMARY KEY(tenant, code COLLATE BINARY))", &[]).await);
            ok(connection.execute(&cx, "INSERT INTO refresh_rows VALUES (1,'ALPHA','first')", &[]).await);
            let mut session = Session::with_config(connection, SessionConfig { auto_flush: true, ..SessionConfig::default() });
            let mut old = ok(session.get_by_pk::<BatchRefreshRow>(&cx, &refresh_row_key("ALPHA")).await).unwrap();
            old.label = "keep this edit".into();
            session.mark_dirty(&old);
            ok(session.connection().execute(&cx, "INSERT INTO refresh_rows VALUES (1,'Alpha','second')", &[]).await);
            let mut input = old.clone();
            input.code = "alpha".into();
            assert!(matches!(refresh_spelling(&mut session, &cx, scalar, &input).await,
                Outcome::Err(Error::Custom(message)) if message.contains("multiple database rows")));
            assert_eq!((session.tracked_count(), session.pending_dirty_count()), (1, 1));
            assert_eq!(ok(session.get_by_pk::<BatchRefreshRow>(&cx, &refresh_row_key("ALPHA")).await).unwrap().label, "keep this edit");
            assert!(!session.in_transaction());
        }
    });
}

#[test]
fn batch_refresh_late_veto_and_pending_alias_leave_all_edits_intact() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let mut session = batch_refresh_fixture(&cx).await;
        let mut alpha = ok(session.get_by_pk::<BatchRefreshRow>(&cx, &refresh_row_key("Alpha")).await).unwrap();
        let beta = ok(session.get_by_pk::<BatchRefreshRow>(&cx, &refresh_row_key("Beta")).await).unwrap();
        alpha.label = "still pending".into();
        session.mark_dirty(&alpha);
        ok(session.connection().execute(&cx, "UPDATE refresh_rows SET label='veto' WHERE code='Beta'", &[]).await);
        let mut keys = vec![refresh_row_key("Alpha"), refresh_row_key("Gone")];
        keys.extend((0..500).map(|i| refresh_row_key(&format!("missing-{i}"))));
        keys.push(refresh_row_key("Beta"));
        let result = session.refresh_many_by_pk::<BatchRefreshRow>(&cx, &keys).await;
        assert!(matches!(result, Outcome::Err(Error::Custom(message)) if message == "veto batch refresh"));
        assert_eq!(session.tracked_count(), 2);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(ok(session.get_by_pk::<BatchRefreshRow>(&cx, &refresh_row_key("Alpha")).await).unwrap().label, "still pending");

        session.delete(&beta);
        assert!(matches!(session.refresh_many_by_pk::<BatchRefreshRow>(&cx, &[refresh_row_key("Alpha"), refresh_row_key("bETA")]).await, Outcome::Err(_)));
        assert_eq!((session.pending_dirty_count(), session.pending_delete_count()), (1, 1));
        let mut new = alpha.clone();
        new.code = "New".into();
        session.add(&new);
        assert!(matches!(session.refresh_many_by_pk::<BatchRefreshRow>(&cx, &[refresh_row_key("New")]).await, Outcome::Err(_)));
        assert_eq!(session.pending_new_count(), 1);
        assert!(!session.in_transaction());
    });
}

#[test]
fn managed_select_preserves_query_membership_and_local_writes() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE managed_records (id TEXT COLLATE NOCASE PRIMARY KEY, name TEXT NOT NULL)",
            "INSERT INTO managed_records VALUES ('A', 'stored'), ('B', 'stored'), ('C', 'other')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let selected = || {
            sqlmodel::select!(ManagedRecord)
                .filter(Expr::col("name").eq("stored"))
                .order_by(OrderBy::desc(Expr::col("id")))
        };
        let mut records = ok(session.exec(&cx, selected()).await);
        assert_eq!(
            records.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(),
            ["B", "A"]
        );
        assert_eq!(session.tracked_count(), 2);
        session.delete(&records[0]);
        records[1].name = "local".into();
        session.mark_dirty(&records[1]);
        let pending = ManagedRecord {
            id: "D".into(),
            name: "stored".into(),
        };
        session.add(&pending);
        let visible = ok(session.exec(&cx, selected()).await);
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].name, "local");
        assert_eq!(
            ok(session.get::<ManagedRecord>(&cx, "a").await)
                .unwrap()
                .name,
            "local"
        );
        ok(session.commit(&cx).await);
        let remaining = ok(session.exec(&cx, selected()).await);
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, "D");
        assert!(ok(session.get::<ManagedRecord>(&cx, "b").await).is_none());
        assert_eq!(
            ok(session.get::<ManagedRecord>(&cx, "A").await)
                .unwrap()
                .name,
            "local"
        );
    });
}

#[test]
fn managed_select_validates_before_autoflush_and_stages_load_hooks() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        ok(connection.execute(&cx, "CREATE TABLE managed_records (id TEXT PRIMARY KEY, name TEXT)", &[]).await);
        let mut session = Session::with_config(connection, SessionConfig { auto_flush: true, ..SessionConfig::default() });
        let pending = ManagedRecord { id: "1".into(), name: "pending".into() };
        session.add(&pending);
        for invalid in [
            sqlmodel::select!(ManagedRecord).columns(&["id"]),
            sqlmodel::select!(ManagedRecord).columns(&["'fake' AS id", "name"]),
            sqlmodel::select!(ManagedRecord).for_update(),
            sqlmodel::select!(ManagedRecord).eager(EagerLoader::new().include("missing")),
        ] {
            assert!(matches!(session.exec(&cx, invalid).await, Outcome::Err(_)));
            assert_eq!(session.pending_new_count(), 1);
            assert!(!session.in_transaction());
        }
        let rows = ok(session.exec(&cx, sqlmodel::select!(ManagedRecord).columns(&["name", "id"])).await);
        assert_eq!(rows[0].id, "1");
        assert_eq!(session.pending_new_count(), 0);
        ok(session.rollback(&cx).await);
        assert!(ok(session.exec(&cx, sqlmodel::select!(ManagedRecord)).await).is_empty());

        ok(session.connection().execute(&cx, "INSERT INTO managed_records VALUES ('1', 'good'), ('2', 'veto')", &[]).await);
        session.enable_model_events::<ManagedRecord>();
        let result = session.exec(&cx, sqlmodel::select!(ManagedRecord).order_by(OrderBy::asc(Expr::col("id")))).await;
        assert!(matches!(result, Outcome::Err(Error::Custom(message)) if message == "rejected managed row"));
        assert_eq!(session.tracked_count(), 0);
    });
}

#[test]
fn managed_eager_select_hydrates_and_enrolls_joined_root_models() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let (mut session, _, _) = mapped_association_fixture(&cx).await;
        let plain = ok(session.exec(&cx, sqlmodel::select!(MappedOwner)).await);
        assert_eq!(plain.len(), 3);
        assert!(plain.iter().all(|owner| !owner.tags.is_loaded()));
        let eager = ok(session
            .exec(
                &cx,
                sqlmodel::select!(MappedOwner)
                    .eager(EagerLoader::new().include("tags"))
                    .order_by(OrderBy::asc(Expr::qualified(MappedOwner::TABLE_NAME, "id")))
                    .limit(2),
            )
            .await);
        assert_eq!(eager.len(), 2);
        assert_eq!(eager[0].base.owner_code, "Alpha");
        assert_eq!(eager[0].tags.get().unwrap()[0].id, Some(11));
        assert_eq!(eager[1].tags.get().unwrap()[0].id, Some(12));
        assert_eq!(session.tracked_count(), 3);
        let cached = ok(session
            .exec(
                &cx,
                sqlmodel::select!(MappedOwner)
                    .filter(Expr::qualified(MappedOwner::TABLE_NAME, "id").eq(1)),
            )
            .await);
        assert_eq!(cached[0].tags.get().unwrap()[0].id, Some(11));
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "parents")]
struct Parent {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(model = "Child", foreign_key = "parent_id"))]
    children: RelatedMany<Child>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "batch_records")]
struct BatchRecord {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    code: String,
    label: String,
}

#[test]
fn pending_natural_keys_share_one_token_across_get_merge_savepoint_and_flush() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE batch_records (tenant INTEGER, code TEXT COLLATE NOCASE, label TEXT, PRIMARY KEY(tenant,code))",
            "INSERT INTO batch_records VALUES (8,'ALPHA','other tenant')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let key = |tenant: i64, code: &str| vec![tenant.into(), Value::from(code)];
        let record = |code: &str, label: &str| BatchRecord {
            tenant: 7,
            code: code.into(),
            label: label.into(),
        };
        let original = record("Alpha", "before");
        let token = session.add(&original);
        let alias = key(7, "ALPHA");
        let pending = ok(session.get_by_pk::<BatchRecord>(&cx, &alias).await).unwrap();
        assert_eq!((pending.code.as_str(), pending.label.as_str()), ("Alpha", "before"));
        let mut keys = vec![key(8, "alpha"), key(9, "alpha"), key(7, "Alpha")];
        keys.extend((0..502).map(|i| key(7, &format!("missing-{i}"))));
        keys.push(vec![Value::from("008"), Value::from("ALPHA")]);
        keys.extend([alias.clone(), key(7, "alPha"), alias.clone()]);
        let rows = ok(session.get_many_by_pk::<BatchRecord>(&cx, &keys).await);
        assert_eq!(rows[0].as_ref().unwrap().label, "other tenant");
        assert!(rows[1].is_none());
        assert_eq!(rows[2].as_ref().unwrap().label, "before");
        assert!(rows[3..505].iter().all(Option::is_none));
        assert_eq!(rows[505].as_ref().unwrap().label, "other tenant");
        assert!(rows[506..].iter().all(|row| row.as_ref().unwrap().code == "Alpha"));
        assert_eq!((session.pending_new_count(), session.tracked_count()), (1, 2));
        assert!(!session.in_transaction());
        assert!(matches!(
            session.refresh(&cx, &record("ALPHA", "ignored")).await,
            Outcome::Err(Error::Custom(message)) if message.contains("pending INSERT")
        ));
        assert!(matches!(
            session.refresh_many_by_pk::<BatchRecord>(&cx, &[key(8, "ALPHA"), alias]).await,
            Outcome::Err(Error::Custom(message)) if message.contains("pending INSERT")
        ));
        ok(session.savepoint(&cx, "before_merge").await);
        let merged = ok(session.merge(&cx, record("alpha", "changed"), true).await);
        assert_eq!(merged.code, "Alpha");
        assert_eq!(session.tracked::<BatchRecord>(&token).unwrap().label, "changed");
        assert_eq!((session.pending_new_count(), session.pending_dirty_count()), (1, 0));
        ok(session.flush(&cx).await);
        ok(session.rollback_to(&cx, "before_merge").await);
        assert_eq!(session.tracked::<BatchRecord>(&token).unwrap().label, "before");
        assert_eq!(session.pending_new_count(), 1);
        ok(session.merge(&cx, record("aLPha", "committed"), true).await);
        ok(session.commit(&cx).await);
        let stored = ok(session.connection().query(
            &cx, "SELECT code, label FROM batch_records ORDER BY tenant", &[],
        ).await);
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].get_named::<String>("code").unwrap(), "Alpha");
        assert_eq!(stored[0].get_named::<String>("label").unwrap(), "committed");
        assert_eq!(stored[1].get_named::<String>("label").unwrap(), "other tenant");
    });
}

#[test]
fn ambiguous_primary_key_lookups_never_pick_a_merge_target_or_load_a_prefix() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for stored_count in 0..=2 {
            let conn = SqliteConnection::open_memory().unwrap();
            ok(conn.execute(&cx, "CREATE TABLE managed_records (id TEXT COLLATE NOCASE, name TEXT, PRIMARY KEY(id COLLATE BINARY))", &[]).await);
            ok(conn.execute(&cx, "INSERT INTO managed_records VALUES ('unrelated','must not be loaded')", &[]).await);
            let mut session = Session::new(conn);
            let mut tokens = Vec::new();
            for (i, id) in ["Alpha", "ALPHA"].iter().enumerate() {
                if i < stored_count {
                    ok(session.connection().execute(&cx, "INSERT INTO managed_records VALUES (?, 'stored')", &[Value::from(*id)]).await);
                } else {
                    tokens.push(session.add(&ManagedRecord { id: (*id).into(), name: "pending".into() }));
                }
            }
            assert!(matches!(session.get::<ManagedRecord>(&cx, "alpha").await, Outcome::Err(_)));
            assert!(matches!(session.get_many_by_pk::<ManagedRecord>(
                &cx, &[vec!["unrelated".into()], vec!["alpha".into()]],
            ).await, Outcome::Err(_)));
            assert!(matches!(session.merge(&cx, ManagedRecord {
                id: "alpha".into(), name: "wrong target".into(),
            }, true).await, Outcome::Err(_)));
            assert_eq!((session.tracked_count(), session.pending_new_count()), (tokens.len(), tokens.len()));
            assert_eq!(session.pending_dirty_count(), 0);
            for token in tokens {
                assert_eq!(session.tracked::<ManagedRecord>(&token).unwrap().name, "pending");
            }
            assert!(!session.in_transaction());
        }
    });
}

#[test]
fn rekeyed_database_rows_cannot_bypass_queued_writes_through_another_spelling() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for deleting in [false, true] {
            let db = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE batch_records (tenant INTEGER, code TEXT COLLATE NOCASE, label TEXT, PRIMARY KEY(tenant, code))",
                "INSERT INTO batch_records VALUES (7,'Alpha','durable'), (8,'Alpha','other tenant')",
            ] {
                ok(db.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::new(db);
            let key = |tenant: i64, code: &str| vec![tenant.into(), Value::from(code)];
            let original = ok(session.get_by_pk::<BatchRecord>(&cx, &key(7, "Alpha")).await).unwrap();
            let mut edit = original.clone();
            edit.label = "local".into();
            if deleting {
                session.delete(&original);
            } else {
                session.mark_dirty(&edit);
            }
            ok(session.begin(&cx).await);
            ok(session.connection().execute(
                &cx, "UPDATE batch_records SET code='ALPHA' WHERE tenant=7", &[],
            ).await);
            let alias = key(7, "alpha");
            let single = ok(session.get_by_pk::<BatchRecord>(&cx, &alias).await);
            assert_eq!(single.as_ref().map(|row| row.label.as_str()), (!deleting).then_some("local"));
            assert_eq!(session.tracked_count(), 1);
            let rows = ok(session.get_many_by_pk::<BatchRecord>(
                &cx, &[key(8,"alpha"), alias.clone(), key(7, "ALPHA"), alias.clone()],
            ).await);
            assert_eq!(rows[0].as_ref().unwrap().label, "other tenant");
            for row in &rows[1..] {
                assert_eq!(row.as_ref().map(|r| r.code.as_str()), (!deleting).then_some("Alpha"));
            }
            let selected = ok(session.exec(&cx, sqlmodel::select!(BatchRecord)
                .filter(Expr::col("tenant").eq(7_i64))).await);
            assert_eq!(selected.len(), usize::from(!deleting));
            if !deleting {
                assert_eq!(selected[0].label, "local");
            }
            edit.code = "aLPha".into();
            edit.label = "merged".into();
            let result = session.merge(&cx, edit, true).await;
            if deleting {
                assert!(matches!(result, Outcome::Err(Error::Custom(message)) if message.contains("pending deletion")));
            } else {
                assert_eq!(ok(result).code, "Alpha");
            }
            assert_eq!(session.pending_new_count(), 0);
            assert_eq!(session.tracked_count(), 2);
            assert_eq!(session.pending_dirty_count(), usize::from(!deleting));
            assert_eq!(session.pending_delete_count(), usize::from(deleting));
            ok(session.flush(&cx).await);
            let durable = ok(session.connection().query(
                &cx, "SELECT code, label FROM batch_records ORDER BY tenant", &[],
            ).await);
            assert_eq!(durable.len(), if deleting { 1 } else { 2 });
            if !deleting {
                assert_eq!(durable[0].get_named::<String>("code").unwrap(), "ALPHA");
                assert_eq!(durable[0].get_named::<String>("label").unwrap(), "merged");
            }
            assert_eq!(durable.last().unwrap().get_named::<String>("label").unwrap(), "other tenant");
            ok(session.rollback(&cx).await);
            let restored = ok(session.get_by_pk::<BatchRecord>(&cx, &alias).await).unwrap();
            assert_eq!((restored.code.as_str(), restored.label.as_str()), ("Alpha", "durable"));
        }
    });
}

#[test]
fn batch_get_aligns_native_composite_aliases_and_preserves_tracked_edits() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE batch_records (tenant INTEGER, code TEXT COLLATE NOCASE, label TEXT, PRIMARY KEY(tenant,code))",
            "INSERT INTO batch_records VALUES (7,'Alpha','stored'),(8,'ALPHA','other tenant')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let key = |tenant: i64, code: &str| vec![tenant.into(), Value::from(code)];
        let keys = vec![
            key(8, "alpha"), key(7, "missing"), key(7, "ALPHA"),
            key(7, "ALPHA"), vec![Value::from("007"), Value::from("alpha")],
        ];
        let rows = ok(session.get_many_by_pk::<BatchRecord>(&cx, &keys).await);
        assert_eq!(rows.len(), keys.len());
        assert_eq!(rows[0].as_ref().unwrap().label, "other tenant");
        assert!(rows[1].is_none());
        assert!(rows[2..].iter().all(|row| row.as_ref().unwrap().code == "Alpha"));
        assert_eq!(session.tracked_count(), 2);
        let mut edited = rows[2].clone().unwrap();
        edited.label = "local edit".into();
        session.mark_dirty(&edited);
        session.delete(rows[0].as_ref().unwrap());
        let local = ok(session.get_many_by_pk::<BatchRecord>(&cx, &keys).await);
        assert!(local[..2].iter().all(Option::is_none));
        assert!(local[2..].iter().all(|row| row.as_ref().unwrap().label == "local edit"));
        ok(session.flush(&cx).await);
        ok(session.rollback(&cx).await);
        let restored = ok(session.get_many_by_pk::<BatchRecord>(&cx, &keys).await);
        assert_eq!(restored[0].as_ref().unwrap().label, "other tenant");
        assert_eq!(restored[2].as_ref().unwrap().label, "stored");

        let removed = restored[0].as_ref().unwrap();
        session.expire(removed, None);
        ok(session.begin(&cx).await);
        ok(session.connection().execute(
            &cx, "DELETE FROM batch_records WHERE tenant = 8", &[],
        ).await);
        let requested = vec![key(8, "ALPHA"), key(8, "ALPHA"), key(7, "ALPHA")];
        let absent = ok(session.get_many_by_pk::<BatchRecord>(&cx, &requested).await);
        assert!(absent[..2].iter().all(Option::is_none));
        assert_eq!(absent[2].as_ref().unwrap().label, "stored");
        assert!(!session.contains(removed));
        ok(session.rollback(&cx).await);
        assert!(session.contains(removed));
        let restored = ok(session.get_many_by_pk::<BatchRecord>(&cx, &requested).await);
        assert_eq!(restored[0].as_ref().unwrap().label, "other tenant");
    });
}

#[test]
fn batch_get_validates_before_autoflush_and_enrolls_no_prefix_on_late_load_veto() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        ok(conn
            .execute(
                &cx,
                "CREATE TABLE managed_records (id TEXT PRIMARY KEY, name TEXT)",
                &[],
            )
            .await);
        let mut session = Session::with_config(
            conn,
            SessionConfig {
                auto_flush: true,
                ..SessionConfig::default()
            },
        );
        let pending = ManagedRecord {
            id: "pending".into(),
            name: "before".into(),
        };
        session.add(&pending);
        let hot = vec![vec![Value::from("pending")]];
        assert_eq!(
            ok(session.get_many_by_pk::<ManagedRecord>(&cx, &hot).await)[0]
                .as_ref()
                .unwrap()
                .name,
            "before"
        );
        for invalid in [
            vec![],
            vec![Value::Null],
            vec![Value::Default],
            vec![1_i64.into(), 2_i64.into()],
        ] {
            let keys = vec![vec![Value::from("cold")], invalid];
            assert!(matches!(
                session.get_many_by_pk::<ManagedRecord>(&cx, &keys).await,
                Outcome::Err(_)
            ));
        }
        assert_eq!(session.pending_new_count(), 1);
        assert!(!session.in_transaction());
        let misses = vec![vec![Value::from("absent")], hot[0].clone()];
        assert!(ok(session.get_many_by_pk::<ManagedRecord>(&cx, &misses).await)[1].is_some());
        assert_eq!(session.pending_new_count(), 0);
        ok(session.rollback(&cx).await);
        ok(session
            .connection()
            .execute(
                &cx,
                "INSERT INTO managed_records VALUES ('0','good'),('501','veto')",
                &[],
            )
            .await);
        session.enable_model_events::<ManagedRecord>();
        let keys: Vec<_> = (0..502)
            .map(|id| vec![Value::from(id.to_string())])
            .collect();
        assert!(
            matches!(session.get_many_by_pk::<ManagedRecord>(&cx, &keys).await,
            Outcome::Err(Error::Custom(message)) if message == "rejected managed row")
        );
        assert_eq!(session.tracked_count(), 0);
    });
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "children")]
struct Child {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "parents.id")]
    parent_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "assignment_db_parents")]
struct AssignmentDbParent {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    tenant: i64,
    code: String,
    #[sqlmodel(relationship(
        model = "AssignmentDbChild",
        local_keys = ["tenant", "code"],
        remote_keys = ["owner_tenant", "owner_code"],
        back_populates = "parent"
    ))]
    children: RelatedMany<AssignmentDbChild>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "assignment_db_children")]
struct AssignmentDbChild {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    owner_tenant: Option<i64>,
    owner_code: Option<String>,
    label: String,
    #[sqlmodel(relationship(
        model = "AssignmentDbParent",
        local_keys = ["owner_tenant", "owner_code"],
        remote_keys = ["tenant", "code"],
        back_populates = "children"
    ))]
    parent: Related<AssignmentDbParent>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "assignment_lookup_probes")]
struct AssignmentLookupProbe {
    #[sqlmodel(primary_key)]
    id: i64,
    owner_tenant: Option<i64>,
    owner_code: Option<String>,
    #[sqlmodel(relationship(
        model = "AssignmentDbParent",
        local_keys = ["owner_code", "owner_tenant"],
        remote_keys = ["code", "tenant"]
    ))]
    related: Related<AssignmentDbParent>,
    #[sqlmodel(relationship(
        model = "AssignmentDbParent",
        local_keys = ["owner_code", "owner_tenant"],
        remote_keys = ["code", "tenant"]
    ))]
    lazy: Lazy<AssignmentDbParent>,
}

#[test]
fn primary_key_batch_misses_retire_only_missing_clean_relationship_targets() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for include_alternate_lookup in [false, true] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE assignment_db_parents (id INTEGER PRIMARY KEY, tenant INTEGER UNIQUE, code TEXT)",
                "INSERT INTO assignment_db_parents VALUES (1, 10, 'removed'), (2, 20, 'survives'), (3, 30, 'edited'), (4, 40, NULL)",
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::new(connection);
            let removed = ok(session.get::<AssignmentDbParent>(&cx, 1_i64).await).unwrap();
            let survivor = ok(session.get::<AssignmentDbParent>(&cx, 2_i64).await).unwrap();
            let mut edited = ok(session.get::<AssignmentDbParent>(&cx, 3_i64).await).unwrap();
            ok(session.begin(&cx).await);
            ok(session.connection().execute(
                &cx, "DELETE FROM assignment_db_parents WHERE id IN (1, 3)", &[],
            ).await);
            edited.code = "pending".into();
            session.mark_dirty(&edited);

            let owner = |id, lazy| AssignmentLookupProbe {
                id,
                owner_tenant: None,
                owner_code: None,
                related: Related::empty(),
                lazy,
            };
            let mut owners = vec![owner(10, Lazy::from_fk(1_i64)), owner(11, Lazy::from_fk(3_i64))];
            if include_alternate_lookup {
                // No row has tenant 2, but a different row still has primary key 2.
                owners.push(owner(12, Lazy::from_fk_columns(2_i64, &["tenant"])));
            }
            // A malformed suffix prevents publication of earlier absences too.
            owners.push(owner(13, Lazy::from_fk(4_i64)));
            assert!(matches!(
                session.load_many(&cx, &owners, |p| &p.lazy).await,
                Outcome::Err(_)
            ));
            assert!(owners.iter().all(|p| !p.lazy.is_loaded()));
            assert!(session.contains(&removed));
            owners.pop().unwrap();
            assert_eq!(ok(session.load_many(&cx, &owners, |p| &p.lazy).await), 1);
            assert!(owners[0].lazy.is_loaded() && owners[0].lazy.get().is_none());
            assert_eq!(owners[1].lazy.get().unwrap().code, "pending");
            if include_alternate_lookup {
                assert!(owners[2].lazy.is_loaded() && owners[2].lazy.get().is_none());
            }
            assert!(!session.contains(&removed));
            assert!(ok(session.get::<AssignmentDbParent>(&cx, 1_i64).await).is_none());
            assert!(session.contains(&survivor));
            assert!(session.contains(&edited));
            assert_eq!(session.pending_dirty_count(), 1);

            ok(session.rollback(&cx).await);
            assert!(session.contains(&removed));
            let restored = ok(session.get::<AssignmentDbParent>(&cx, 1_i64).await).unwrap();
            assert_eq!(restored.code, "removed");
            let restored = ok(session.get::<AssignmentDbParent>(&cx, 3_i64).await).unwrap();
            assert_eq!(restored.code, "edited");
        }
    });
}

#[test]
fn failed_flush_prefix_cannot_be_reloaded_or_cached_by_a_relationship() {
    fn blocked<T>(result: Outcome<T, Error>) {
        assert!(matches!(
            result,
            Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired
        ));
    }

    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for auto_flush in [false, true] {
            let conn = SqliteConnection::open_memory().unwrap();
            ok(conn.execute(
                &cx,
                "CREATE TABLE assignment_db_parents (id INTEGER PRIMARY KEY, tenant INTEGER, code TEXT UNIQUE NOT NULL)",
                &[],
            ).await);
            let mut session = Session::with_config(conn, SessionConfig {
                auto_flush,
                ..SessionConfig::default()
            });
            let parent = AssignmentDbParent {
                id: None,
                tenant: 7,
                code: "written before failure".into(),
                children: RelatedMany::new("owner_tenant"),
            };
            let token = session.add(&parent);
            let duplicate = session.add(&parent);
            assert_ne!(token, duplicate);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
            let local = session.tracked::<AssignmentDbParent>(&token).unwrap();
            let id = local.id.unwrap();
            // The INSERT has already happened inside this transaction.
            let row = ok(session.connection().query_one(
                &cx, "SELECT code FROM assignment_db_parents WHERE id = ?1", &[Value::from(id)],
            ).await).unwrap();
            assert_eq!(row.get_named::<String>("code").unwrap(), local.code);
            blocked(session.get::<AssignmentDbParent>(&cx, id).await);
            blocked(session.refresh(&cx, &local).await);
            let mut edited = local.clone();
            edited.code = "after failure".into();
            blocked(session.merge_without_load(&cx, edited).await);
            assert_eq!(session.pending_dirty_count(), 0);

            let owners = [AssignmentLookupProbe {
                id: 10,
                owner_tenant: None,
                owner_code: None,
                related: Related::empty(),
                lazy: Lazy::from_fk(id),
            }];
            blocked(session.load_many(&cx, &owners, |p| &p.lazy).await);
            assert!(!owners[0].lazy.is_loaded());
            ok(session.rollback(&cx).await);
            assert!(session.tracked::<AssignmentDbParent>(&token).is_none());
            assert!(session.tracked::<AssignmentDbParent>(&duplicate).is_none());
            assert!(ok(session.get::<AssignmentDbParent>(&cx, id).await).is_none());
            assert_eq!(ok(session.load_many(&cx, &owners, |p| &p.lazy).await), 0);
            assert!(owners[0].lazy.is_loaded() && owners[0].lazy.get().is_none());
        }
    });
}

#[test]
fn null_to_one_rows_keep_declared_mappings_after_hydration_and_reset() {
    for (tenant, code) in [(Some(7_i64), None), (None, Some("alpha")), (None, None)] {
        let row = Row::new(
            vec!["id".into(), "owner_tenant".into(), "owner_code".into()],
            vec![1_i64.into(), tenant.into(), code.map(str::to_string).into()],
        );
        let mut probe = AssignmentLookupProbe::from_row(&row).unwrap();
        assert!(probe.related.is_empty() && !probe.related.is_loaded());
        assert!(probe.lazy.is_empty() && !probe.lazy.is_loaded());
        assert_eq!(probe.related.fk_columns(), Some(&["code", "tenant"][..]));
        assert_eq!(probe.lazy.fk_columns(), Some(&["code", "tenant"][..]));
        probe.hydrate_relationship("related", &[]).unwrap();
        probe.hydrate_relationship("lazy", &[]).unwrap();
        assert!(probe.related.is_loaded() && probe.related.get().is_none());
        assert!(probe.lazy.is_loaded() && probe.lazy.get().is_none());
        assert_eq!(probe.related.fk_columns(), Some(&["code", "tenant"][..]));
        assert_eq!(probe.lazy.fk_columns(), Some(&["code", "tenant"][..]));
        probe.lazy.reset();
        assert!(!probe.lazy.is_loaded());
        assert!(probe.lazy.lookup().unwrap().is_none());
        assert_eq!(probe.lazy.fk_columns(), Some(&["code", "tenant"][..]));
    }
}

#[test]
fn to_one_assignment_clear_and_reassignment_persist_matching_alternate_foreign_keys() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE assignment_db_parents (id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, code TEXT NOT NULL, UNIQUE(tenant, code))",
            "CREATE TABLE assignment_db_children (tenant INTEGER NOT NULL, id INTEGER NOT NULL, owner_tenant INTEGER, owner_code TEXT, label TEXT NOT NULL, PRIMARY KEY(tenant,id), FOREIGN KEY(owner_tenant,owner_code) REFERENCES assignment_db_parents(tenant,code))",
            "INSERT INTO assignment_db_parents VALUES (1,7,'alpha'),(2,7,'beta')",
            "INSERT INTO assignment_db_children VALUES (10,5,7,'alpha','moving'),(20,5,7,'beta','other tenant')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let mut old_parent = ok(session.get::<AssignmentDbParent>(&cx, 1_i64).await).unwrap();
        let mut new_parent = ok(session.get::<AssignmentDbParent>(&cx, 2_i64).await).unwrap();
        assert_eq!(ok(session.load_one_to_many(
            &cx, std::slice::from_mut(&mut old_parent), |parent| &mut parent.children,
            |parent| Value::from(parent.id),
        ).await), 1);
        assert_eq!(ok(session.load_one_to_many(
            &cx, std::slice::from_mut(&mut new_parent), |parent| &mut parent.children,
            |parent| Value::from(parent.id),
        ).await), 1);
        let mut child = old_parent.children.get().unwrap()[0].clone();
        child.parent.set_loaded(Some(old_parent.clone())).unwrap();

        session.unrelate_from_one(
            &mut child, |child| &mut child.parent,
            |child| {
                child.owner_tenant = None;
                child.owner_code = None;
            },
            &mut old_parent, |parent| &mut parent.children,
        ).unwrap();
        assert!(old_parent.children.is_loaded() && old_parent.children.is_empty());
        assert!(child.parent.is_loaded() && child.parent.get().is_none());
        assert_eq!(child.parent.fk_columns(), Some(&["tenant", "code"][..]));
        session.relate_to_one(
            &mut child, |child| &mut child.parent,
            |child| {
                child.owner_tenant = Some(7);
                child.owner_code = Some("beta".into());
            },
            &mut new_parent, |parent| &mut parent.children,
        ).unwrap();
        assert_eq!(child.parent.get().unwrap().id, Some(2));
        assert_eq!(
            child.parent.fk(),
            Some(&Value::Array(vec![7_i64.into(), "beta".into()])),
        );
        let mut inverse_keys: Vec<_> = new_parent.children.iter()
            .map(|child| (child.tenant, child.id)).collect();
        inverse_keys.sort_unstable();
        assert_eq!(inverse_keys, [(10, 5), (20, 5)]);
        assert!(!old_parent.children.has_pending_ops());
        assert!(!new_parent.children.has_pending_ops());

        session.mark_dirty(&child);
        ok(session.flush(&cx).await);
        let rows = ok(session.connection().query(
            &cx, "SELECT owner_tenant,owner_code FROM assignment_db_children WHERE tenant=10 AND id=5", &[],
        ).await);
        assert_eq!(rows[0].get_named::<i64>("owner_tenant").unwrap(), 7);
        assert_eq!(rows[0].get_named::<String>("owner_code").unwrap(), "beta");
        ok(session.commit(&cx).await);
        session.expire(&child, None);
        child = ok(session.get_by_pk::<AssignmentDbChild>(&cx, &[10_i64.into(), 5_i64.into()]).await).unwrap();
        assert_eq!(
            child.parent.lookup().unwrap().unwrap().values(),
            &[7_i64.into(), "beta".into()],
        );
        child.parent.set_loaded(Some(new_parent.clone())).unwrap();
        session.unrelate_from_one(
            &mut child, |child| &mut child.parent,
            |child| {
                child.owner_tenant = None;
                child.owner_code = None;
            },
            &mut new_parent, |parent| &mut parent.children,
        ).unwrap();
        assert_eq!(new_parent.children.len(), 1);
        assert_eq!(new_parent.children.get().unwrap()[0].tenant, 20);
        session.mark_dirty(&child);
        ok(session.flush(&cx).await);
        let rows = ok(session.connection().query(
            &cx, "SELECT owner_tenant,owner_code FROM assignment_db_children WHERE tenant=10 AND id=5", &[],
        ).await);
        assert!(rows[0].get_named::<Option<i64>>("owner_tenant").unwrap().is_none());
        assert!(rows[0].get_named::<Option<String>>("owner_code").unwrap().is_none());
        ok(session.commit(&cx).await);
        session.expire(&child, None);
        child = ok(session.get_by_pk::<AssignmentDbChild>(&cx, &[10_i64.into(), 5_i64.into()]).await).unwrap();
        assert!(child.parent.is_empty() && !child.parent.is_loaded());
        assert_eq!(child.parent.fk_columns(), Some(&["tenant", "code"][..]));

        // A NULL database row must keep the alternate mapping. The owner's
        // id is 1, while the referenced tenant/code tuple is (7, "alpha").
        session.relate_to_one(
            &mut child, |child| &mut child.parent,
            |child| {
                child.owner_tenant = Some(7);
                child.owner_code = Some("alpha".into());
            },
            &mut old_parent, |parent| &mut parent.children,
        ).unwrap();
        assert_eq!(
            child.parent.fk(),
            Some(&Value::Array(vec![7_i64.into(), "alpha".into()])),
        );
        assert_eq!(child.parent.get().unwrap().id, Some(1));
        assert_eq!(old_parent.children.len(), 1);
        session.mark_dirty(&child);
        ok(session.flush(&cx).await);
        let rows = ok(session.connection().query(
            &cx, "SELECT owner_tenant,owner_code FROM assignment_db_children WHERE tenant=10 AND id=5", &[],
        ).await);
        assert_eq!(rows[0].get_named::<i64>("owner_tenant").unwrap(), 7);
        assert_eq!(rows[0].get_named::<String>("owner_code").unwrap(), "alpha");
        assert!(!old_parent.children.has_pending_ops());
        assert!(!new_parent.children.has_pending_ops());
        ok(session.commit(&cx).await);
    });
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "collated_records")]
struct CollatedRecord {
    #[sqlmodel(primary_key)]
    id: String,
    name: String,
}

impl sqlmodel_core::ModelEvents for CollatedRecord {
    fn after_delete(&mut self) -> sqlmodel_core::Result<()> {
        assert_ne!(
            self.id, "victim",
            "unverified deletion invoked after_delete"
        );
        Ok(())
    }
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "collated_owners")]
struct CollatedOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    record_id: String,
    #[sqlmodel(relationship(model = "CollatedRecord", foreign_key = "record_id"))]
    record: Lazy<CollatedRecord>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "collated_collection_children")]
struct CollatedCollectionChild {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    tenant: i64,
    owner_code: String,
    label: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "collated_collection_parents")]
struct CollatedCollectionParent {
    #[sqlmodel(primary_key)]
    id: i64,
    tenant: i64,
    code: String,
    #[sqlmodel(skip)]
    children: RelatedMany<CollatedCollectionChild>,
    #[sqlmodel(skip)]
    linked: RelatedMany<CollatedCollectionChild>,
}

fn collated_collection_parents() -> Vec<CollatedCollectionParent> {
    [
        (10, 1, "ALPHA"),
        (11, 1, "alpha"),
        (12, 2, "aLpHa"),
        (13, 1, "missing"),
        (14, 1, "BETA"),
    ]
    .into_iter()
    .map(|(id, tenant, code)| CollatedCollectionParent {
        id,
        tenant,
        code: code.into(),
        children: RelatedMany::with_key_columns(&["tenant", "code"], &["tenant", "owner_code"]),
        linked: RelatedMany::with_link_table(collated_collection_link()),
    })
    .collect()
}

fn collated_collection_link() -> LinkTableInfo {
    LinkTableInfo::composite(
        "collated_collection_links",
        &["tenant", "owner_code"],
        &["child_id"],
    )
}

fn ok<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        Outcome::Err(error) => panic!("database error: {error}"),
        Outcome::Cancelled(reason) => panic!("cancelled: {reason:?}"),
        Outcome::Panicked(panic) => panic!("panicked: {panic:?}"),
    }
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "acknowledged_inserts")]
struct AcknowledgedInsert {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    label: String,
}

#[derive(sqlmodel::Model, Debug)]
#[sqlmodel(table = "bulk_receipts")]
struct BulkReceipt {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    label: String,
    #[sqlmodel(skip_insert, skip_update)]
    revision: i64,
}

#[test]
fn bulk_update_returning_keeps_sql_and_decode_failures_recoverable() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE bulk_receipts (id INTEGER PRIMARY KEY, label TEXT UNIQUE, revision GENERATED ALWAYS AS (CASE WHEN label = 'wrong type' THEN 'invalid' ELSE 41 END))",
            "INSERT INTO bulk_receipts (label) VALUES ('one'), ('two')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let receipt = |id, label: &str| BulkReceipt { id: Some(id), label: label.into(), revision: 0 };
        for suffix in ["prefix", "wrong type"] {
            let changes = [receipt(1, "prefix"), receipt(2, suffix)];
            assert!(matches!(session.bulk_update_returning(&cx, &changes).await, Outcome::Err(_)));
            assert!(matches!(session.bulk_update_returning::<BulkReceipt>(&cx, &[]).await,
                Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            let rows = ok(session.connection().query(&cx, "SELECT label FROM bulk_receipts ORDER BY id", &[]).await);
            assert_eq!(rows[0].get_named::<String>("label").unwrap(), "prefix");
            assert_eq!(rows[1].get_named::<String>("label").unwrap(),
                       if suffix == "prefix" { "two" } else { "wrong type" });
            ok(session.rollback(&cx).await);
            let rows = ok(session.connection().query(&cx, "SELECT label FROM bulk_receipts ORDER BY id", &[]).await);
            assert_eq!(rows[0].get_named::<String>("label").unwrap(), "one");
            assert_eq!(rows[1].get_named::<String>("label").unwrap(), "two");
        }
        let saved = ok(session.bulk_update_returning(&cx, &[receipt(2, "valid retry")]).await);
        assert_eq!((saved[0].id, saved[0].label.as_str(), saved[0].revision), (Some(2), "valid retry", 41));
        ok(session.commit(&cx).await);
    });
}

#[test]
fn bulk_insert_returning_hydrates_generated_values_and_recovers_failed_suffixes() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        ok(connection.execute(&cx, "CREATE TABLE bulk_receipts (id INTEGER PRIMARY KEY, label TEXT UNIQUE, revision GENERATED ALWAYS AS (CASE WHEN label = 'wrong type' THEN 'invalid' ELSE 41 END))", &[]).await);
        let mut session = Session::with_config(connection, SessionConfig {
            auto_begin: false,
            ..SessionConfig::default()
        });
        let receipt = |label: &str| BulkReceipt {
            id: None,
            label: label.into(),
            revision: -1,
        };
        let empty = ok(session.bulk_insert_returning::<BulkReceipt>(&cx, &[]).await);
        assert!(empty.is_empty() && !session.in_transaction());
        assert!(matches!(
            session.bulk_insert_returning(&cx, &[receipt("no transaction")]).await,
            Outcome::Err(_)
        ));

        ok(session.begin(&cx).await);
        let mut saved = ok(session.bulk_insert_returning(&cx, &[receipt("one"), receipt("two")]).await);
        saved.sort_by_key(|row| row.id);
        assert_eq!(
            saved.iter().map(|r| (r.id, r.label.as_str(), r.revision)).collect::<Vec<_>>(),
            [(Some(1), "one", 41), (Some(2), "two", 41)]
        );
        assert_eq!(session.tracked_count(), 0);
        assert!(session.in_transaction());
        ok(session.commit(&cx).await);

        for (suffix, rows_before_rollback) in [("one", 3_i64), ("wrong type", 4_i64)] {
            ok(session.begin(&cx).await);
            let rows = [receipt("prefix"), receipt(suffix)];
            assert!(matches!(
                session.bulk_insert_returning_with_batch_size(&cx, &rows, 1).await,
                Outcome::Err(_)
            ));
            let count = ok(session.connection().query_one(&cx, "SELECT count(*) AS n FROM bulk_receipts", &[]).await)
                .unwrap().get_named::<i64>("n").unwrap();
            assert_eq!(count, rows_before_rollback);
            assert!(matches!(
                session.bulk_insert_returning::<BulkReceipt>(&cx, &[]).await,
                Outcome::Err(Error::Transaction(error))
                    if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired
            ));
            ok(session.rollback(&cx).await);
            let count = ok(session.connection().query_one(&cx, "SELECT count(*) AS n FROM bulk_receipts", &[]).await)
                .unwrap().get_named::<i64>("n").unwrap();
            assert_eq!(count, 2);
        }
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_nodes")]
struct BoundNode {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(foreign_key = "bound_nodes.id")]
    parent_id: Option<i64>,
    label: String,
    payload: String,
    #[sqlmodel(relationship(model = "BoundNode", foreign_key = "parent_id"))]
    parent: Lazy<BoundNode>,
    #[sqlmodel(skip)]
    #[serde(skip)]
    local_notes: Vec<String>,
    #[sqlmodel(skip)]
    #[serde(skip)]
    before_calls: usize,
    #[sqlmodel(skip)]
    #[serde(skip)]
    after_calls: usize,
    #[sqlmodel(skip)]
    #[serde(skip)]
    hook_mode: u8,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_nodes")]
struct BoundChildAlias {
    #[sqlmodel(primary_key)]
    id: i64,
    payload: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_nodes")]
struct BoundCascadeOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(model = "BoundNode", foreign_key = "parent_id", cascade_delete))]
    children: RelatedMany<BoundNode>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_nodes")]
struct BoundPassiveCascadeOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(
        model = "BoundNode",
        foreign_key = "parent_id",
        cascade_delete,
        passive_deletes
    ))]
    children: RelatedMany<BoundNode>,
}

impl BoundNode {
    fn new(label: &str) -> Self {
        Self {
            id: None,
            parent_id: None,
            label: label.into(),
            payload: "pending payload".into(),
            parent: Lazy::empty(),
            local_notes: vec![format!("local {label}")],
            before_calls: 0,
            after_calls: 0,
            hook_mode: 0,
        }
    }
}

impl sqlmodel_core::ModelEvents for BoundNode {
    fn before_insert(&mut self) -> sqlmodel_core::Result<()> {
        self.before_calls += 1;
        if self.hook_mode != 0 && self.parent_id.is_none() {
            return Err(Error::Custom(
                "dependent hook needs its generated foreign key".into(),
            ));
        }
        if self.hook_mode == 2 {
            return Err(Error::Custom("dependent hook veto".into()));
        }
        if self.hook_mode == 3 {
            self.parent_id = Some(999);
        }
        self.payload.push_str("|before");
        Ok(())
    }

    fn after_insert(&mut self) -> sqlmodel_core::Result<()> {
        assert!(self.id.is_some());
        self.after_calls += 1;
        Ok(())
    }

    fn on_attribute_change(
        &mut self,
        changes: &[sqlmodel_core::AttributeChange],
    ) -> sqlmodel_core::Result<()> {
        for change in changes {
            self.local_notes
                .push(format!("changed {}", change.field_name));
        }
        Ok(())
    }

    fn before_update(&mut self) -> sqlmodel_core::Result<()> {
        self.before_calls += 1;
        if self.hook_mode != 0 && self.parent_id.is_none() {
            return Err(Error::Custom(
                "update hook needs its generated foreign key".into(),
            ));
        }
        if self.hook_mode == 2 {
            return Err(Error::Custom("dependent update hook veto".into()));
        }
        if self.hook_mode == 3 {
            self.parent_id = Some(999);
        }
        self.local_notes
            .push(format!("update parent {:?}", self.parent_id));
        self.payload.push_str("|update");
        Ok(())
    }

    fn after_update(&mut self) -> sqlmodel_core::Result<()> {
        self.after_calls += 1;
        Ok(())
    }
}

async fn bound_connection(cx: &Cx) -> SqliteConnection {
    let connection = SqliteConnection::open_memory().unwrap();
    for sql in [
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE bound_nodes (id INTEGER PRIMARY KEY AUTOINCREMENT, parent_id INTEGER REFERENCES bound_nodes(id), label TEXT NOT NULL, payload TEXT NOT NULL)",
    ] {
        ok(connection.execute(cx, sql, &[]).await);
    }
    connection
}

#[allow(clippy::result_large_err)]
fn assign_bound_parent(child: &mut BoundNode, parent: &BoundNode) -> sqlmodel_core::Result<()> {
    let id = parent
        .id
        .ok_or_else(|| Error::Custom("missing parent ID".into()))?;
    child.parent_id = Some(id);
    child.parent = Lazy::from_fk(id);
    Ok(())
}

#[test]
fn persistent_bindings_reject_pending_child_alias_writes_before_any_sql() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for delete_alias in [false, true] {
            for alias_after_binding in [false, true] {
                let connection = bound_connection(&cx).await;
                ok(connection.execute(&cx,
                    "INSERT INTO bound_nodes VALUES (1,NULL,'old','parent'),(2,1,'child','original')", &[],
                ).await);
                let mut session = Session::new(connection);
                let mut child = ok(session.get::<BoundNode>(&cx, 2_i64).await).unwrap();
                let mut alias = ok(session.get::<BoundChildAlias>(&cx, 2_i64).await).unwrap();
                child.payload = "retained child edit".into();
                session.mark_dirty(&child);
                let child_key = ObjectKey::from_model(&child);
                let target = session.add(&BoundNode::new("replacement"));
                if alias_after_binding {
                    session.bind_relationship::<BoundNode, BoundNode>(
                        &child_key, "parent", &target, assign_bound_parent,
                    ).unwrap();
                }
                if delete_alias {
                    session.delete(&alias);
                } else {
                    alias.payload = "competing alias edit".into();
                    session.mark_dirty(&alias);
                }
                assert!(matches!(session.bind_relationship::<BoundNode, BoundNode>(
                    &child_key, "parent", &target, assign_bound_parent,
                ), Err(Error::Custom(message)) if message.contains("child has a pending write")));
                if alias_after_binding {
                    assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                        if message.contains("child has a pending write")));
                }
                assert!(!session.in_transaction(), "alias conflict is a preflight refusal");
                let pending = session.tracked::<BoundNode>(&child_key).unwrap();
                assert_eq!(pending.parent_id, Some(1));
                assert_eq!(pending.payload, "retained child edit");
                assert_eq!(session.tracked::<BoundNode>(&target).unwrap().id, None);
                let row = ok(session.connection().query_one(&cx,
                    "SELECT parent_id, payload FROM bound_nodes WHERE id=2", &[],
                ).await).unwrap();
                assert_eq!(row.get_named::<i64>("parent_id").unwrap(), 1);
                assert_eq!(row.get_named::<String>("payload").unwrap(), "original");
                session.expunge(&alias);
                session.bind_relationship::<BoundNode, BoundNode>(
                    &child_key, "parent", &target, assign_bound_parent,
                ).unwrap();
                ok(session.commit(&cx).await);
                let stored = ok(session.get::<BoundNode>(&cx, 2_i64).await).unwrap();
                assert_eq!(stored.parent_id, session.tracked::<BoundNode>(&target).unwrap().id);
                assert_eq!(stored.payload, "retained child edit");
            }
        }
    });
}

#[test]
fn persistent_relationship_bindings_reparent_clean_and_dirty_children_with_deferred_update_hooks() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for dirty in [false, true] {
            for expired in [false, true] {
                let mut session = Session::new(bound_connection(&cx).await);
                let child = session.add(&BoundNode::new("stored child"));
                ok(session.commit(&cx).await);
                let saved = session.tracked::<BoundNode>(&child).unwrap();
                let id = saved.id.unwrap();
                let mut saved = if expired {
                    saved
                } else {
                    ok(session.get::<BoundNode>(&cx, id).await).unwrap()
                };
                session.enable_model_events::<BoundNode>();
                if dirty {
                    saved.payload = "pending edit".into();
                    saved.hook_mode = 1;
                    session.mark_dirty(&saved);
                }
                let parent = session.add(&BoundNode::new("generated parent"));
                let root = session.add(&BoundNode::new("generated root"));
                session
                    .bind_relationship::<BoundNode, BoundNode>(
                        &parent,
                        "parent",
                        &root,
                        assign_bound_parent,
                    )
                    .unwrap();
                let current_key = sqlmodel_session::ObjectKey::from_model(&saved);
                session
                    .bind_relationship::<BoundNode, BoundNode>(
                        if expired { &child } else { &current_key },
                        "parent",
                        &parent,
                        assign_bound_parent,
                    )
                    .unwrap();
                if !dirty {
                    // An unchanged re-submission must not erase the binding's
                    // queued UPDATE even though it clears ordinary dirty state.
                    session.add(&saved);
                }
                ok(session.savepoint(&cx, "reparent").await);
                for attempt in 0..2 {
                    ok(session.flush(&cx).await);
                    let rebound = session.tracked::<BoundNode>(&child).unwrap();
                    let target = session.tracked::<BoundNode>(&parent).unwrap();
                    assert_eq!(rebound.id, Some(id));
                    assert_eq!(rebound.parent_id, target.id);
                    assert_eq!(
                        target.parent_id,
                        session.tracked::<BoundNode>(&root).unwrap().id
                    );
                    assert_eq!((rebound.before_calls, rebound.after_calls), (1, 1));
                    assert_eq!(
                        rebound.payload,
                        if dirty {
                            "pending edit|update"
                        } else {
                            "pending payload|update"
                        }
                    );
                    assert!(rebound.local_notes.contains(&"changed parent_id".into()));
                    assert!(
                        rebound
                            .local_notes
                            .contains(&format!("update parent {:?}", target.id))
                    );
                    if dirty {
                        assert!(rebound.local_notes.contains(&"changed payload".into()));
                    }
                    ok(session.flush(&cx).await);
                    assert_eq!(
                        session.tracked::<BoundNode>(&child).unwrap().before_calls,
                        1
                    );
                    let row = ok(session
                        .connection()
                        .query_one(
                            &cx,
                            "SELECT parent_id, payload FROM bound_nodes WHERE id = ?",
                            &[id.into()],
                        )
                        .await)
                    .unwrap();
                    assert_eq!(
                        row.get_named::<i64>("parent_id").unwrap(),
                        target.id.unwrap()
                    );
                    assert_eq!(row.get_named::<String>("payload").unwrap(), rebound.payload);
                    if attempt == 0 {
                        ok(session.rollback_to(&cx, "reparent").await);
                        let restored = session.tracked::<BoundNode>(&child).unwrap();
                        assert_eq!(
                            (restored.id, restored.parent_id, restored.before_calls),
                            (Some(id), None, 0)
                        );
                        assert_eq!(restored.payload, saved.payload);
                        assert!(session.tracked::<BoundNode>(&parent).unwrap().id.is_none());
                    }
                }
                ok(session.release(&cx, "reparent").await);
                ok(session.commit(&cx).await);
                assert_eq!(
                    ok(session
                        .connection()
                        .query(&cx, "SELECT id FROM bound_nodes", &[])
                        .await)
                    .len(),
                    3
                );
            }
        }
    });
}

#[test]
fn persistent_bindings_rescue_children_before_old_parent_cascades_and_preserve_other_edits() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for passive in [false, true] {
            for generated_target in [false, true] {
                let connection = SqliteConnection::open_memory().unwrap();
                for sql in [
                    "PRAGMA foreign_keys = ON",
                    "CREATE TABLE bound_nodes (id INTEGER PRIMARY KEY AUTOINCREMENT, parent_id INTEGER REFERENCES bound_nodes(id) ON DELETE CASCADE, label TEXT NOT NULL, payload TEXT NOT NULL)",
                ] {
                    ok(connection.execute(&cx, sql, &[]).await);
                }
                let mut session = Session::new(connection);
                let old = session.add(&BoundNode::new("old parent"));
                let existing = (!generated_target).then(|| session.add(&BoundNode::new("target")));
                ok(session.commit(&cx).await);
                let old_id = session.tracked::<BoundNode>(&old).unwrap().id.unwrap();
                let mut value = BoundNode::new("stored child");
                value.parent_id = Some(old_id);
                value.parent = Lazy::from_fk(old_id);
                let child = session.add(&value);
                let independent = session.add(&BoundNode::new("other edit"));
                ok(session.commit(&cx).await);
                let mut edited = session.tracked::<BoundNode>(&child).unwrap();
                let child_id = edited.id;
                edited.payload = "child edit".into();
                edited.hook_mode = 1;
                session.mark_dirty(&edited);
                let mut other = session.tracked::<BoundNode>(&independent).unwrap();
                other.payload = "independent edit".into();
                session.mark_dirty(&other);
                session.enable_model_events::<BoundNode>();
                if passive {
                    let owner = ok(session.get::<BoundPassiveCascadeOwner>(&cx, old_id).await).unwrap();
                    session.delete(&owner);
                } else {
                    let owner = ok(session.get::<BoundCascadeOwner>(&cx, old_id).await).unwrap();
                    session.delete(&owner);
                }
                let target = existing.unwrap_or_else(|| session.add(&BoundNode::new("target")));
                session.bind_relationship::<BoundNode, BoundNode>(&child, "parent", &target, assign_bound_parent).unwrap();
                ok(session.savepoint(&cx, "rescue").await);
                for attempt in 0..2 {
                    ok(session.flush(&cx).await);
                    let rescued = session.tracked::<BoundNode>(&child).expect("rebound child must survive the cascade");
                    let target_id = session.tracked::<BoundNode>(&target).unwrap().id;
                    assert_eq!((rescued.id, rescued.parent_id), (child_id, target_id));
                    assert_eq!(rescued.payload, "child edit|update");
                    assert_eq!((rescued.before_calls, rescued.after_calls), (1, 1));
                    assert_eq!(session.tracked::<BoundNode>(&independent).unwrap().payload, "independent edit|update");
                    let rows = ok(session.connection().query(&cx,
                        "SELECT child.payload FROM bound_nodes child JOIN bound_nodes parent ON parent.id=child.parent_id WHERE child.id=?", &[child_id.unwrap().into()],
                    ).await);
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0].get_named::<String>("payload").unwrap(), "child edit|update");
                    assert!(ok(session.connection().query(&cx, "SELECT id FROM bound_nodes WHERE id=?", &[old_id.into()]).await).is_empty());
                    if attempt == 0 {
                        ok(session.rollback_to(&cx, "rescue").await);
                        let restored = session.tracked::<BoundNode>(&child).unwrap();
                        assert_eq!((restored.id, restored.parent_id, restored.before_calls), (child_id, Some(old_id), 0));
                        assert_eq!(restored.payload, "child edit");
                    }
                }
                ok(session.release(&cx, "rescue").await);
                ok(session.commit(&cx).await);
                assert!(ok(session.connection().query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
            }
        }
    });
}

#[test]
fn persistent_binding_setter_and_update_hook_failures_restore_savepoint_intents() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for mode in 0..3 {
            let mut session = Session::new(bound_connection(&cx).await);
            let child = session.add(&BoundNode::new("stored child"));
            ok(session.commit(&cx).await);
            session.enable_model_events::<BoundNode>();
            let mut edited = session.tracked::<BoundNode>(&child).unwrap();
            edited.payload = "queued payload".into();
            edited.hook_mode = if mode == 0 { 1 } else { mode + 1 };
            session.mark_dirty(&edited);
            let parent = session.add(&BoundNode::new("new parent"));
            session
                .bind_relationship::<BoundNode, BoundNode>(
                    &child,
                    "parent",
                    &parent,
                    move |child, parent| {
                        assign_bound_parent(child, parent)?;
                        if mode == 0 {
                            child.label = "setter may not edit this column".into();
                        }
                        Ok(())
                    },
                )
                .unwrap();
            ok(session.savepoint(&cx, "retry_update").await);
            assert!(
                matches!(session.flush(&cx).await, Outcome::Err(_)),
                "{mode}"
            );
            let pending = session.tracked::<BoundNode>(&child).unwrap();
            assert_eq!((pending.parent_id, pending.before_calls), (None, 0));
            assert_eq!(pending.payload, "queued payload");
            assert_eq!(pending.label, "stored child");
            assert!(session.tracked::<BoundNode>(&parent).unwrap().id.is_some());
            assert!(
                matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired)
            );
            ok(session.rollback_to(&cx, "retry_update").await);
            edited.hook_mode = 1;
            session.mark_dirty(&edited);
            session
                .bind_relationship::<BoundNode, BoundNode>(
                    &child,
                    "parent",
                    &parent,
                    assign_bound_parent,
                )
                .unwrap();
            ok(session.flush(&cx).await);
            assert_eq!(
                session.tracked::<BoundNode>(&child).unwrap().before_calls,
                1
            );
            ok(session.release(&cx, "retry_update").await);
            ok(session.rollback(&cx).await);
            assert!(session.tracked::<BoundNode>(&parent).is_none());
            let durable = ok(session.get::<BoundNode>(&cx, edited.id.unwrap()).await).unwrap();
            assert_eq!(durable.parent_id, None);
            assert_eq!(durable.payload, "pending payload");
            assert_eq!(
                ok(session
                    .connection()
                    .query(&cx, "SELECT id FROM bound_nodes", &[])
                    .await)
                .len(),
                1
            );
        }
    });
}

#[test]
fn persistent_bindings_reject_suppressed_updates_and_later_trigger_redirection() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for suppressed in [false, true] {
            let mut session = Session::new(bound_connection(&cx).await);
            let child = session.add(&BoundNode::new("stored child"));
            let other = session.add(&BoundNode::new("other parent"));
            ok(session.commit(&cx).await);
            let child_id = session.tracked::<BoundNode>(&child).unwrap().id.unwrap();
            let mut other = session.tracked::<BoundNode>(&other).unwrap();
            let trigger = if suppressed {
                format!("CREATE TRIGGER reject_reparent BEFORE UPDATE ON bound_nodes WHEN OLD.id={child_id} BEGIN SELECT RAISE(IGNORE); END")
            } else {
                format!("CREATE TRIGGER redirect_reparent AFTER UPDATE ON bound_nodes WHEN NEW.label='later update' BEGIN UPDATE bound_nodes SET parent_id=NEW.id WHERE id={child_id}; END")
            };
            ok(session.connection().execute(&cx, &trigger, &[]).await);
            let parent = session.add(&BoundNode::new("generated target"));
            session.bind_relationship::<BoundNode, BoundNode>(&child, "parent", &parent, assign_bound_parent).unwrap();
            other.label = "later update".into();
            session.mark_dirty(&other);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)), "suppressed={suppressed}");
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback(&cx).await);
            let row = ok(session.connection().query_one(&cx, "SELECT parent_id FROM bound_nodes WHERE id=?", &[child_id.into()]).await).unwrap();
            assert_eq!(row.get_named::<Option<i64>>("parent_id").unwrap(), None);
            assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM bound_nodes", &[]).await).len(), 2);
        }
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_write_policies")]
struct BoundWritePolicy {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(skip_update, foreign_key = "bound_nodes.id")]
    insert_only_id: Option<i64>,
    #[sqlmodel(const_field, foreign_key = "bound_nodes.id")]
    fixed_id: Option<i64>,
    #[sqlmodel(skip_insert, foreign_key = "bound_nodes.id")]
    update_only_id: Option<i64>,
    #[sqlmodel(relationship(model = "BoundNode", local_key = "insert_only_id"))]
    insert_only: Lazy<BoundNode>,
    #[sqlmodel(relationship(model = "BoundNode", local_key = "fixed_id"))]
    fixed: Lazy<BoundNode>,
    #[sqlmodel(relationship(model = "BoundNode", local_key = "update_only_id"))]
    update_only: Lazy<BoundNode>,
}

#[test]
fn persistent_bindings_check_update_writability_before_registering_an_assignment() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = bound_connection(&cx).await;
        ok(connection.execute(&cx,
            "CREATE TABLE bound_write_policies (id INTEGER PRIMARY KEY, insert_only_id INTEGER REFERENCES bound_nodes(id), fixed_id INTEGER REFERENCES bound_nodes(id), update_only_id INTEGER REFERENCES bound_nodes(id))", &[],
        ).await);
        let mut session = Session::new(connection);
        let child = session.add(&BoundWritePolicy {
            id: 7, insert_only_id: None, fixed_id: None, update_only_id: None,
            insert_only: Lazy::empty(), fixed: Lazy::empty(), update_only: Lazy::empty(),
        });
        ok(session.commit(&cx).await);
        let parent = session.add(&BoundNode::new("target"));
        for relationship in ["insert_only", "fixed"] {
            assert!(session.bind_relationship::<BoundWritePolicy, BoundNode>(
                &child, relationship, &parent, |_, _| Ok(()),
            ).is_err(), "{relationship} cannot assign a stored read-only FK");
            assert!(!session.in_transaction());
        }
        session.bind_relationship::<BoundWritePolicy, BoundNode>(
            &child, "update_only", &parent, |child, parent| {
                child.update_only_id = parent.id;
                Ok(())
            },
        ).unwrap();
        ok(session.commit(&cx).await);
        let saved = session.tracked::<BoundWritePolicy>(&child).unwrap();
        assert_eq!((saved.insert_only_id, saved.fixed_id), (None, None));
        assert_eq!(saved.update_only_id, session.tracked::<BoundNode>(&parent).unwrap().id);
    });
}

#[test]
fn cascades_preserve_new_children_whose_bound_foreign_keys_replace_old_values() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for passive in [false, true] {
            for generated_target in [false, true] {
                let connection = SqliteConnection::open_memory().unwrap();
                for sql in [
                    "PRAGMA foreign_keys = ON",
                    "CREATE TABLE bound_nodes (id INTEGER PRIMARY KEY AUTOINCREMENT, parent_id INTEGER REFERENCES bound_nodes(id) ON DELETE CASCADE, label TEXT NOT NULL, payload TEXT NOT NULL)",
                ] {
                    ok(connection.execute(&cx, sql, &[]).await);
                }
                let mut session = Session::new(connection);
                let old = session.add(&BoundNode::new("old"));
                let existing = (!generated_target).then(|| session.add(&BoundNode::new("target")));
                ok(session.commit(&cx).await);
                let old_id = session.tracked::<BoundNode>(&old).unwrap().id.unwrap();
                if passive {
                    let owner = ok(session.get::<BoundPassiveCascadeOwner>(&cx, old_id).await).unwrap();
                    session.delete(&owner);
                } else {
                    let owner = ok(session.get::<BoundCascadeOwner>(&cx, old_id).await).unwrap();
                    session.delete(&owner);
                }
                let mut value = BoundNode::new("child");
                value.parent_id = Some(old_id);
                value.parent = Lazy::from_fk(old_id);
                let child = session.add(&value);
                let target = existing.unwrap_or_else(|| session.add(&BoundNode::new("target")));
                session.bind_relationship::<BoundNode, BoundNode>(&child, "parent", &target, assign_bound_parent).unwrap();
                ok(session.savepoint(&cx, "move_child").await);
                ok(session.flush(&cx).await);
                let stored = session.tracked::<BoundNode>(&child).expect("cascade must retain the pending bound child");
                assert_eq!(stored.parent_id, session.tracked::<BoundNode>(&target).unwrap().id);
                assert_ne!(stored.parent_id, Some(old_id));
                ok(session.rollback_to(&cx, "move_child").await);
                let pending = session.tracked::<BoundNode>(&child).unwrap();
                assert_eq!((pending.id, pending.parent_id), (None, Some(old_id)));
                ok(session.flush(&cx).await);
                ok(session.release(&cx, "move_child").await);
                ok(session.commit(&cx).await);
                let rows = ok(session.connection().query(&cx,
                    "SELECT child.label AS child_label, parent.label AS parent_label FROM bound_nodes child JOIN bound_nodes parent ON parent.id=child.parent_id", &[],
                ).await);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].get_named::<String>("child_label").unwrap(), "child");
                assert_eq!(rows[0].get_named::<String>("parent_label").unwrap(), "target");
                assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM bound_nodes", &[]).await).len(), 2);
            }
        }
    });
}

#[test]
fn explicit_bindings_insert_reverse_ordered_generated_graphs_and_reuse_tokens() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let mut session = Session::new(bound_connection(&cx).await);
        session.enable_model_events::<BoundNode>();
        let mut leaf = BoundNode::new("leaf");
        leaf.hook_mode = 1;
        let mut middle = BoundNode::new("middle");
        middle.hook_mode = 1;
        let root = BoundNode::new("same root");
        let leaf_token = session.add(&leaf);
        let middle_token = session.add(&middle);
        let first_root = session.add(&root);
        let second_root = session.add(&root);
        let other_leaf = session.add(&leaf);
        session.bind_relationship::<BoundNode, BoundNode>(
            &leaf_token, "parent", &middle_token, assign_bound_parent,
        ).unwrap();
        session.bind_relationship::<BoundNode, BoundNode>(
            &middle_token, "parent", &first_root, assign_bound_parent,
        ).unwrap();
        session.bind_relationship::<BoundNode, BoundNode>(
            &other_leaf, "parent", &second_root, assign_bound_parent,
        ).unwrap();
        ok(session.flush(&cx).await);
        let saved_root = session.tracked::<BoundNode>(&first_root).unwrap();
        let other_root = session.tracked::<BoundNode>(&second_root).unwrap();
        let saved_middle = session.tracked::<BoundNode>(&middle_token).unwrap();
        let saved_leaf = session.tracked::<BoundNode>(&leaf_token).unwrap();
        assert_ne!(saved_root.id, other_root.id);
        assert_eq!(saved_middle.parent_id, saved_root.id);
        assert_eq!(saved_leaf.parent_id, saved_middle.id);
        assert_eq!(session.tracked::<BoundNode>(&other_leaf).unwrap().parent_id, other_root.id);
        assert_eq!(saved_leaf.local_notes, leaf.local_notes);
        assert_eq!((saved_leaf.before_calls, saved_leaf.after_calls), (1, 1));
        assert_eq!(saved_leaf.payload, "pending payload|before");
        assert_eq!(saved_leaf.parent.fk(), Some(&Value::BigInt(saved_middle.id.unwrap())));
        assert_eq!((root.id, middle.id, leaf.id, leaf.parent_id), (None, None, None, None));
        let row = ok(session.connection().query_one(&cx,
            "SELECT child.parent_id AS direct_parent, parent.parent_id AS grandparent FROM bound_nodes child JOIN bound_nodes parent ON parent.id=child.parent_id WHERE child.id=?1",
            &[saved_leaf.id.unwrap().into()],
        ).await).unwrap();
        assert_eq!(row.get_named::<i64>("direct_parent").unwrap(), saved_middle.id.unwrap());
        assert_eq!(row.get_named::<i64>("grandparent").unwrap(), saved_root.id.unwrap());
        ok(session.flush(&cx).await);
        assert_eq!(session.tracked::<BoundNode>(&leaf_token).unwrap().before_calls, 1);
        ok(session.commit(&cx).await);

        // The original token still resolves after generated rekeying and expiry.
        let later = session.add(&BoundNode::new("later child"));
        session.bind_relationship::<BoundNode, BoundNode>(
            &later, "parent", &middle_token, assign_bound_parent,
        ).unwrap();
        ok(session.commit(&cx).await);
        assert_eq!(session.tracked::<BoundNode>(&later).unwrap().parent_id, saved_middle.id);
        let rows = ok(session.connection().query(&cx, "SELECT id FROM bound_nodes", &[]).await);
        assert_eq!(rows.len(), 6);
    });
}

#[test]
fn bound_children_must_still_reference_their_requested_parents_after_all_writes() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for trigger_on in ["middle", "leaf"] {
            let conn = bound_connection(&cx).await;
            ok(conn.execute(&cx, "INSERT INTO bound_nodes (id,label,payload) VALUES (100,'other','stored')", &[]).await);
            let trigger = format!(
                "CREATE TRIGGER redirect AFTER INSERT ON bound_nodes WHEN NEW.label='{trigger_on}' BEGIN UPDATE bound_nodes SET parent_id=100 WHERE label='middle'; END"
            );
            ok(conn.execute(&cx, &trigger, &[]).await);
            let mut session = Session::new(conn);
            let leaf = session.add(&BoundNode::new("leaf"));
            let middle = session.add(&BoundNode::new("middle"));
            let root = session.add(&BoundNode::new("root"));
            session.bind_relationship::<BoundNode, BoundNode>(&leaf, "parent", &middle, assign_bound_parent).unwrap();
            session.bind_relationship::<BoundNode, BoundNode>(&middle, "parent", &root, assign_bound_parent).unwrap();
            ok(session.savepoint(&cx, "graph").await);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                if message.contains("stored relationship bound_nodes.parent")));
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback_to(&cx, "graph").await);
            assert_eq!(session.pending_new_count(), 3);
            assert!(session.tracked::<BoundNode>(&middle).unwrap().id.is_none());
            ok(session.connection().execute(&cx, "DROP TRIGGER redirect", &[]).await);
            ok(session.commit(&cx).await);
            let row = ok(session.connection().query_one(&cx,
                "SELECT p.label FROM bound_nodes c JOIN bound_nodes p ON p.id=c.parent_id WHERE c.label='middle'", &[],
            ).await).unwrap();
            assert_eq!(row.get_named::<String>("label").unwrap(), "root");
        }
    });
}

#[test]
fn bound_graph_savepoints_restore_pending_assignments_after_a_failed_child() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let mut session = Session::new(bound_connection(&cx).await);
        session.enable_model_events::<BoundNode>();
        ok(session.connection().execute(&cx,
            "CREATE TRIGGER reject_bound_child BEFORE INSERT ON bound_nodes WHEN NEW.label='reject' BEGIN SELECT RAISE(ABORT, 'rejected dependent'); END", &[],
        ).await);
        let leaf = session.add(&BoundNode::new("reject"));
        let middle = session.add(&BoundNode::new("middle"));
        let root = session.add(&BoundNode::new("root"));
        session.bind_relationship::<BoundNode, BoundNode>(&leaf, "parent", &middle, assign_bound_parent).unwrap();
        session.bind_relationship::<BoundNode, BoundNode>(&middle, "parent", &root, assign_bound_parent).unwrap();
        ok(session.savepoint(&cx, "graph").await);
        ok(session.savepoint(&cx, "inner").await);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
        assert!(session.tracked::<BoundNode>(&root).unwrap().id.is_some());
        assert!(session.tracked::<BoundNode>(&middle).unwrap().id.is_some());
        assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
            if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
        ok(session.rollback_to(&cx, "inner").await);
        for token in [&root, &middle, &leaf] {
            let restored = session.tracked::<BoundNode>(token).unwrap();
            assert_eq!((restored.id, restored.parent_id, restored.before_calls), (None, None, 0));
        }
        assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM bound_nodes", &[]).await).len(), 0);
        ok(session.connection().execute(&cx, "DROP TRIGGER reject_bound_child", &[]).await);
        ok(session.release(&cx, "inner").await);
        ok(session.flush(&cx).await);
        assert_eq!(session.pending_new_count(), 0);
        ok(session.rollback_to(&cx, "graph").await);
        assert_eq!(session.pending_new_count(), 3);
        assert_eq!(session.tracked::<BoundNode>(&leaf).unwrap().parent_id, None);
        // The trigger was dropped after graph; rollback restores it as well.
        ok(session.connection().execute(&cx, "DROP TRIGGER reject_bound_child", &[]).await);
        ok(session.flush(&cx).await);
        ok(session.release(&cx, "graph").await);
        ok(session.rollback(&cx).await);
        assert!(session.tracked::<BoundNode>(&root).is_none());
        assert!(session.tracked::<BoundNode>(&leaf).is_none());
        assert!(ok(session.connection().query(&cx, "SELECT id FROM bound_nodes", &[]).await).is_empty());
    });
}

#[test]
fn invalid_graphs_fail_before_begin_and_removed_children_withdraw_bindings() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for removal in ["cycle", "delete parent", "expunge parent"] {
            let mut session = Session::new(bound_connection(&cx).await);
            let child = session.add(&BoundNode::new("child"));
            let parent = session.add(&BoundNode::new("parent"));
            session
                .bind_relationship::<BoundNode, BoundNode>(
                    &child,
                    "parent",
                    &parent,
                    assign_bound_parent,
                )
                .unwrap();
            match removal {
                "cycle" => session
                    .bind_relationship::<BoundNode, BoundNode>(
                        &parent,
                        "parent",
                        &child,
                        assign_bound_parent,
                    )
                    .unwrap(),
                "delete parent" => session.delete_tracked(&parent),
                _ => session.expunge_tracked(&parent),
            }
            assert!(
                matches!(session.flush(&cx).await, Outcome::Err(_)),
                "{removal}"
            );
            assert!(
                !session.in_transaction(),
                "{removal}: no BEGIN for invalid graph"
            );
            assert!(
                ok(session
                    .connection()
                    .query(&cx, "SELECT id FROM bound_nodes", &[])
                    .await)
                .is_empty()
            );
            session.delete_tracked(&child);
            session.expunge_tracked(&parent);
            session.add(&BoundNode::new("independent"));
            ok(session.commit(&cx).await);
            assert_eq!(
                ok(session
                    .connection()
                    .query(&cx, "SELECT id FROM bound_nodes", &[])
                    .await)
                .len(),
                1
            );
        }

        let mut session = Session::new(bound_connection(&cx).await);
        let mut child = BoundNode::new("edited child");
        child.id = Some(900);
        let child_token = session.add(&child);
        let parent = session.add(&BoundNode::new("parent"));
        session
            .bind_relationship::<BoundNode, BoundNode>(
                &child_token,
                "parent",
                &parent,
                assign_bound_parent,
            )
            .unwrap();
        child.parent_id = Some(77);
        session.add(&child);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
        assert!(!session.in_transaction());
        session
            .bind_relationship::<BoundNode, BoundNode>(
                &child_token,
                "parent",
                &parent,
                assign_bound_parent,
            )
            .unwrap();
        ok(session.commit(&cx).await);
        assert_eq!(
            session
                .tracked::<BoundNode>(&child_token)
                .unwrap()
                .parent_id,
            session.tracked::<BoundNode>(&parent).unwrap().id
        );
    });
}

#[test]
fn bound_setter_and_deferred_hook_errors_keep_the_child_unpublished_and_recoverable() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for mode in 0..4 {
            let mut session = Session::new(bound_connection(&cx).await);
            session.enable_model_events::<BoundNode>();
            let mut child = BoundNode::new("child");
            child.hook_mode = if mode >= 2 { mode } else { 1 };
            let child_token = session.add(&child);
            let parent = session.add(&BoundNode::new("parent"));
            session
                .bind_relationship::<BoundNode, BoundNode>(
                    &child_token,
                    "parent",
                    &parent,
                    move |child, parent| {
                        assign_bound_parent(child, parent)?;
                        if mode == 0 {
                            child.payload = "unrelated setter edit".into();
                        } else if mode == 1 {
                            child.parent_id = Some(1234);
                        }
                        Ok(())
                    },
                )
                .unwrap();
            assert!(
                matches!(session.flush(&cx).await, Outcome::Err(_)),
                "{mode}"
            );
            let pending = session.tracked::<BoundNode>(&child_token).unwrap();
            assert_eq!((pending.id, pending.parent_id), (None, None));
            assert_eq!(pending.payload, child.payload);
            assert_eq!(
                pending.before_calls, 0,
                "failed candidates must not publish"
            );
            assert_eq!(
                ok(session
                    .connection()
                    .query(&cx, "SELECT id FROM bound_nodes", &[])
                    .await)
                .len(),
                1
            );
            assert!(
                matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired)
            );
            ok(session.rollback(&cx).await);
            assert!(
                ok(session
                    .connection()
                    .query(&cx, "SELECT id FROM bound_nodes", &[])
                    .await)
                .is_empty()
            );
        }
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_pairs")]
struct BoundPair {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(foreign_key = "bound_nodes.id")]
    left_id: Option<i64>,
    #[sqlmodel(foreign_key = "bound_nodes.ID")]
    right_id: Option<i64>,
    #[sqlmodel(relationship(model = "BoundNode", foreign_key = "left_id"))]
    left: Lazy<BoundNode>,
    #[sqlmodel(relationship(model = "BoundNode", foreign_key = "right_id"))]
    right: Lazy<BoundNode>,
    #[sqlmodel(skip)]
    #[serde(skip)]
    assignments: Vec<String>,
}

#[test]
fn multiple_parent_bindings_publish_together_and_restore_for_retry() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = bound_connection(&cx).await;
        ok(connection.execute(&cx,
            "CREATE TABLE bound_pairs (id INTEGER PRIMARY KEY, left_id INTEGER REFERENCES bound_nodes(id), right_id INTEGER REFERENCES bound_nodes(id))", &[],
        ).await);
        let mut session = Session::new(connection);
        let child = session.add(&BoundPair {
            id: None, left_id: None, right_id: None,
            left: Lazy::empty(), right: Lazy::empty(), assignments: Vec::new(),
        });
        let left = session.add(&BoundNode::new("left"));
        let right = session.add(&BoundNode::new("right"));
        session.bind_relationship::<BoundPair, BoundNode>(&child, "left", &left,
            |child, parent| {
                child.left_id = parent.id;
                child.left = Lazy::from_fk(parent.id.unwrap());
                child.assignments.push("left".into());
                Ok(())
            },
        ).unwrap();
        session.bind_relationship::<BoundPair, BoundNode>(&child, "right", &right,
            |_, _| Err(Error::Custom("second setter veto".into())),
        ).unwrap();
        ok(session.savepoint(&cx, "pair").await);
        assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
        let pending = session.tracked::<BoundPair>(&child).unwrap();
        assert_eq!((pending.left_id, pending.right_id), (None, None));
        assert!(pending.assignments.is_empty(), "earlier setter's local cache is unpublished");
        assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM bound_nodes", &[]).await).len(), 2);
        assert!(ok(session.connection().query(&cx, "SELECT id FROM bound_pairs", &[]).await).is_empty());
        ok(session.rollback_to(&cx, "pair").await);
        session.bind_relationship::<BoundPair, BoundNode>(&child, "right", &right,
            |child, parent| {
                child.right_id = parent.id;
                child.right = Lazy::from_fk(parent.id.unwrap());
                child.assignments.push("right".into());
                Ok(())
            },
        ).unwrap();
        ok(session.flush(&cx).await);
        ok(session.release(&cx, "pair").await);
        ok(session.commit(&cx).await);
        let saved = session.tracked::<BoundPair>(&child).unwrap();
        assert_eq!(saved.assignments, ["left", "right"]);
        let row = ok(session.connection().query_one(&cx,
            "SELECT l.label AS left_label, r.label AS right_label FROM bound_pairs p JOIN bound_nodes l ON l.id=p.left_id JOIN bound_nodes r ON r.id=p.right_id WHERE p.id=?1",
            &[saved.id.unwrap().into()],
        ).await).unwrap();
        assert_eq!(row.get_named::<String>("left_label").unwrap(), "left");
        assert_eq!(row.get_named::<String>("right_label").unwrap(), "right");
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_accounts")]
struct BoundAccount {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(unique_group = "bound_account_key")]
    tenant: i64,
    #[sqlmodel(column = "account_code", unique_group = "bound_account_key")]
    code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_accounts")]
struct BoundAccountAlias {
    #[sqlmodel(primary_key)]
    id: i64,
    tenant: i64,
    #[sqlmodel(column = "account_code")]
    code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_account_entry_notes")]
struct BoundAccountEntryNote {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(unique, foreign_key = "bound_account_entries.id")]
    entry_id: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_account_entries")]
struct BoundAccountEntry {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(
        column = "owner_ref",
        foreign_key = "bound_accounts.account_code",
        foreign_key_group = "bound_entry_owner"
    )]
    owner_code: Option<String>,
    #[sqlmodel(
        foreign_key = "bound_accounts.tenant",
        foreign_key_group = "bound_entry_owner"
    )]
    owner_tenant: Option<i64>,
    #[sqlmodel(relationship(model = "BoundAccount", local_keys = ["owner_ref", "owner_tenant"], remote_keys = ["account_code", "tenant"]))]
    owner: Lazy<BoundAccount>,
    #[sqlmodel(relationship(model = "BoundAccount", local_keys = ["owner_ref"], remote_keys = ["account_code"]))]
    incomplete_owner: Lazy<BoundAccount>,
    #[sqlmodel(relationship(
        model = "BoundAccountEntryNote",
        one_to_one,
        remote_key = "entry_id"
    ))]
    inverse_note: Related<BoundAccountEntryNote>,
}

#[test]
fn bound_parent_alias_updates_and_deletes_are_rejected_before_sql() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for delete_alias in [false, true] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE bound_accounts (id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, account_code TEXT NOT NULL, UNIQUE(tenant, account_code))",
                "CREATE TABLE bound_account_entries (id INTEGER PRIMARY KEY, owner_ref TEXT, owner_tenant INTEGER, FOREIGN KEY(owner_ref, owner_tenant) REFERENCES bound_accounts(account_code, tenant))",
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::new(connection);
            let parent = session.add(&BoundAccount { id: None, tenant: 1, code: "original".into() });
            ok(session.commit(&cx).await);
            let id = session.tracked::<BoundAccount>(&parent).unwrap().id.unwrap();
            let mut alias = ok(session.get::<BoundAccountAlias>(&cx, id).await).unwrap();
            let child = session.add(&BoundAccountEntry {
                id: None, owner_code: None, owner_tenant: None,
                owner: Lazy::empty(), incomplete_owner: Lazy::empty(), inverse_note: Related::empty(),
            });
            session.bind_relationship::<BoundAccountEntry, BoundAccount>(&child, "owner", &parent,
                |child, parent| {
                    child.owner_code = Some(parent.code.clone());
                    child.owner_tenant = Some(parent.tenant);
                    Ok(())
                },
            ).unwrap();
            if delete_alias {
                session.delete(&alias);
            } else {
                alias.code = "pending alias change".into();
                session.mark_dirty(&alias);
            }
            assert!(session.bind_relationship::<BoundAccountEntry, BoundAccount>(&child, "owner", &parent, |_, _| Ok(())).is_err());
            assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                if message.contains("overlapping model view")));
            assert!(!session.in_transaction(), "alias conflicts are preflight errors");
            assert_eq!(session.tracked::<BoundAccountEntry>(&child).unwrap().owner_code, None);
            let rows = ok(session.connection().query(&cx, "SELECT account_code FROM bound_accounts", &[]).await);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_named::<String>("account_code").unwrap(), "original");
            assert!(ok(session.connection().query(&cx, "SELECT id FROM bound_account_entries", &[]).await).is_empty());
        }
    });
}

#[test]
fn relationship_bindings_use_complete_mapped_alternate_keys_from_the_stored_parent() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE bound_accounts (id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, account_code TEXT COLLATE NOCASE NOT NULL, UNIQUE(tenant, account_code))",
            "CREATE TABLE bound_account_entries (id INTEGER PRIMARY KEY, owner_ref TEXT, owner_tenant INTEGER, FOREIGN KEY(owner_ref, owner_tenant) REFERENCES bound_accounts(account_code, tenant))",
            "CREATE TRIGGER normalize_bound_account AFTER INSERT ON bound_accounts BEGIN UPDATE bound_accounts SET account_code=upper(NEW.account_code) WHERE id=NEW.id; END",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let entry = || BoundAccountEntry {
            id: None, owner_code: None, owner_tenant: None,
            owner: Lazy::empty(), incomplete_owner: Lazy::empty(), inverse_note: Related::empty(),
        };
        let second_child = session.add(&entry());
        let first_child = session.add(&entry());
        let first = session.add(&BoundAccount { id: None, tenant: 1, code: "alpha".into() });
        let second = session.add(&BoundAccount { id: None, tenant: 2, code: "alpha".into() });
        assert!(session.bind_relationship::<BoundAccountEntry, BoundAccount>(
            &first_child, "incomplete_owner", &first, |_, _| Ok(()),
        ).is_err(), "a scalar subset cannot replace the declared composite FK");
        assert!(!session.in_transaction());
        for (child, parent) in [(&first_child, &first), (&second_child, &second)] {
            session.bind_relationship::<BoundAccountEntry, BoundAccount>(child, "owner", parent,
                |child, parent| {
                    child.owner_code = Some(parent.code.clone());
                    child.owner_tenant = Some(parent.tenant);
                    child.owner = Lazy::from_fk_columns(
                        Value::Array(vec![parent.code.clone().into(), parent.tenant.into()]),
                        &["account_code", "tenant"],
                    );
                    Ok(())
                },
            ).unwrap();
        }
        ok(session.commit(&cx).await);
        for (child_token, parent_token, tenant) in [(&first_child, &first, 1), (&second_child, &second, 2)] {
            let child = session.tracked::<BoundAccountEntry>(child_token).unwrap();
            let parent = session.tracked::<BoundAccount>(parent_token).unwrap();
            assert_eq!(child.owner_code.as_deref(), Some("ALPHA"), "stored trigger value, not the queued lowercase value");
            assert_eq!(child.owner_tenant, Some(tenant));
            let row = ok(session.connection().query_one(&cx,
                "SELECT parent.id FROM bound_account_entries child JOIN bound_accounts parent ON parent.account_code=child.owner_ref AND parent.tenant=child.owner_tenant WHERE child.id=?1",
                &[child.id.unwrap().into()],
            ).await).unwrap();
            assert_eq!(row.get_named::<i64>("id").unwrap(), parent.id.unwrap());
        }
    });
}

#[test]
fn session_savepoints_restore_pending_edits_deletes_and_generated_key_tokens() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE acknowledged_inserts (id INTEGER PRIMARY KEY, label TEXT NOT NULL UNIQUE)",
            "INSERT INTO acknowledged_inserts VALUES (10, 'original'), (20, 'delete later')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let mut edited = ok(session.get::<AcknowledgedInsert>(&cx, 10_i64).await).unwrap();
        let deleted = ok(session.get::<AcknowledgedInsert>(&cx, 20_i64).await).unwrap();
        edited.label = "before savepoint".into();
        session.mark_dirty(&edited);
        session.delete(&deleted);
        let pending = AcknowledgedInsert { id: None, label: "pending".into() };
        let pending_token = session.add(&pending);
        ok(session.savepoint(&cx, "batch").await);
        assert_eq!(session.pending_new_count(), 1);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.pending_delete_count(), 1);
        let original = ok(session.connection().query_one(
            &cx, "SELECT label FROM acknowledged_inserts WHERE id = 10", &[],
        ).await).unwrap();
        assert_eq!(original.get_named::<String>("label").unwrap(), "original");

        edited.label = "inside savepoint".into();
        session.mark_dirty(&edited);
        let inner_token = session.add(&AcknowledgedInsert { id: None, label: "inner".into() });
        ok(session.flush(&cx).await);
        assert!(session.tracked::<AcknowledgedInsert>(&pending_token).unwrap().id.is_some());
        assert!(session.tracked::<AcknowledgedInsert>(&inner_token).unwrap().id.is_some());
        assert!(ok(session.get::<AcknowledgedInsert>(&cx, 20_i64).await).is_none());

        ok(session.rollback_to(&cx, "BATCH").await);
        assert_eq!(session.tracked::<AcknowledgedInsert>(&pending_token), Some(pending));
        assert!(session.tracked::<AcknowledgedInsert>(&inner_token).is_none());
        assert_eq!(session.pending_new_count(), 1);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.pending_delete_count(), 1);
        let restored = ok(session.get::<AcknowledgedInsert>(&cx, 10_i64).await).unwrap();
        assert_eq!(restored.label, "before savepoint");
        let rows = ok(session.connection().query(
            &cx, "SELECT id, label FROM acknowledged_inserts ORDER BY id", &[],
        ).await);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get_named::<String>("label").unwrap(), "original");
        assert_eq!(rows[1].get_named::<i64>("id").unwrap(), 20);

        // The target boundary remains reusable, including its saved pending queue.
        let second_inner = session.add(&AcknowledgedInsert { id: None, label: "second inner".into() });
        ok(session.flush(&cx).await);
        ok(session.rollback_to(&cx, "batch").await);
        assert!(session.tracked::<AcknowledgedInsert>(&second_inner).is_none());
        assert_eq!(session.tracked::<AcknowledgedInsert>(&pending_token).unwrap().id, None);
        ok(session.release(&cx, "batch").await);
        ok(session.commit(&cx).await);
        let generated = session.tracked::<AcknowledgedInsert>(&pending_token).unwrap();
        assert!(generated.id.is_some());
        assert_eq!(generated.label, "pending");
        let rows = ok(session.connection().query(
            &cx, "SELECT label FROM acknowledged_inserts ORDER BY label", &[],
        ).await);
        assert_eq!(rows.iter().map(|row| row.get_named::<String>("label").unwrap()).collect::<Vec<_>>(),
            ["before savepoint", "pending"]);
    });
}

#[test]
fn nested_session_savepoints_preserve_outer_transaction_rollback_history() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE acknowledged_inserts (id INTEGER PRIMARY KEY, label TEXT NOT NULL UNIQUE)",
            "INSERT INTO acknowledged_inserts VALUES (1, 'durable'), (2, 'restore deleted')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let mut first = ok(session.get::<AcknowledgedInsert>(&cx, 1_i64).await).unwrap();
        let second = ok(session.get::<AcknowledgedInsert>(&cx, 2_i64).await).unwrap();
        first.label = "outer write".into();
        session.mark_dirty(&first);
        session.delete(&second);
        let outer_insert = session.add(&AcknowledgedInsert { id: Some(3), label: "outer insert".into() });
        ok(session.flush(&cx).await);
        ok(session.savepoint(&cx, "outer").await);
        first.label = "middle write".into();
        session.mark_dirty(&first);
        let middle_insert = session.add(&AcknowledgedInsert { id: Some(4), label: "middle insert".into() });
        ok(session.flush(&cx).await);
        ok(session.savepoint(&cx, "inner").await);
        assert!(matches!(session.release(&cx, "outer").await, Outcome::Err(_)));
        session.delete(&first);
        ok(session.flush(&cx).await);
        ok(session.rollback_to(&cx, "inner").await);
        assert_eq!(ok(session.get::<AcknowledgedInsert>(&cx, 1_i64).await).unwrap().label, "middle write");
        assert!(session.tracked::<AcknowledgedInsert>(&middle_insert).is_some());
        ok(session.release(&cx, "inner").await);
        ok(session.rollback_to(&cx, "outer").await);
        assert_eq!(ok(session.get::<AcknowledgedInsert>(&cx, 1_i64).await).unwrap().label, "outer write");
        assert!(session.tracked::<AcknowledgedInsert>(&middle_insert).is_none());
        assert!(session.tracked::<AcknowledgedInsert>(&outer_insert).is_some());
        ok(session.release(&cx, "outer").await);
        ok(session.rollback(&cx).await);
        assert!(session.tracked::<AcknowledgedInsert>(&outer_insert).is_none());
        assert_eq!(ok(session.get::<AcknowledgedInsert>(&cx, 1_i64).await).unwrap().label, "durable");
        assert_eq!(ok(session.get::<AcknowledgedInsert>(&cx, 2_i64).await).unwrap().label, "restore deleted");
        let rows = ok(session.connection().query(&cx, "SELECT id FROM acknowledged_inserts", &[]).await);
        assert_eq!(rows.len(), 2);
        assert!(matches!(session.rollback_to(&cx, "outer").await,
            Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::SavepointNotFound));
    });
}

#[test]
fn session_savepoint_recovers_a_partially_flushed_batch_and_keeps_outer_writes() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        ok(connection.execute(&cx,
            "CREATE TABLE acknowledged_inserts (id INTEGER PRIMARY KEY, label TEXT NOT NULL UNIQUE)", &[],
        ).await);
        let mut session = Session::new(connection);
        let outer = session.add(&AcknowledgedInsert { id: Some(1), label: "outer".into() });
        ok(session.flush(&cx).await);
        ok(session.savepoint(&cx, "batch").await);
        let prefix = session.add(&AcknowledgedInsert { id: Some(2), label: "prefix".into() });
        let rejected = session.add(&AcknowledgedInsert { id: Some(3), label: "outer".into() });
        assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
        let rows = ok(session.connection().query(&cx,
            "SELECT id FROM acknowledged_inserts ORDER BY id", &[],
        ).await);
        assert_eq!(rows.len(), 2, "first INSERT reached the database before the constraint failure");
        assert!(matches!(session.commit(&cx).await,
            Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
        assert!(matches!(session.release(&cx, "batch").await, Outcome::Err(_)));
        ok(session.rollback_to(&cx, "batch").await);
        assert!(session.in_transaction());
        assert!(session.tracked::<AcknowledgedInsert>(&outer).is_some());
        assert!(session.tracked::<AcknowledgedInsert>(&prefix).is_none());
        assert!(session.tracked::<AcknowledgedInsert>(&rejected).is_none());
        assert_eq!(session.pending_new_count(), 0);
        ok(session.savepoint(&cx, "later").await);
        session.add(&AcknowledgedInsert { id: Some(4), label: "discarded".into() });
        ok(session.flush(&cx).await);
        ok(session.rollback_to(&cx, "batch").await);
        assert!(matches!(session.release(&cx, "later").await,
            Outcome::Err(Error::Transaction(error)) if error.kind == sqlmodel_core::TransactionErrorKind::SavepointNotFound));
        session.add(&AcknowledgedInsert { id: Some(5), label: "valid".into() });
        ok(session.commit(&cx).await); // Committing also releases active boundaries.
        let rows = ok(session.connection().query(&cx,
            "SELECT label FROM acknowledged_inserts ORDER BY id", &[],
        ).await);
        assert_eq!(rows.iter().map(|row| row.get_named::<String>("label").unwrap()).collect::<Vec<_>>(),
            ["outer", "valid"]);
        assert!(matches!(session.rollback_to(&cx, "batch").await, Outcome::Err(_)));
        ok(session.savepoint(&cx, "batch").await); // Names are reusable in a later transaction.
        ok(session.rollback(&cx).await);
    });
}

#[test]
fn plain_session_insert_requires_a_row_before_publishing_explicit_or_generated_identity() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for generated in [false, true] {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE acknowledged_inserts (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
                "INSERT INTO acknowledged_inserts VALUES (7,'unrelated')",
                "CREATE TRIGGER ignore_plain_insert BEFORE INSERT ON acknowledged_inserts WHEN NEW.label = 'ignored' BEGIN SELECT RAISE(IGNORE); END",
            ] {
                ok(conn.execute(&cx, sql, &[]).await);
            }
            let rejected = AcknowledgedInsert {
                id: if generated { None } else { Some(9) },
                label: "ignored".into(),
            };
            let mut session = Session::new(conn);
            let token = session.add(&rejected);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)), "generated={generated}");
            assert_eq!(session.pending_new_count(), 1);
            // The generated path must not adopt SQLite's stale rowid 7; the
            // explicit path must not publish a persistent row that never existed.
            assert_eq!(session.tracked::<AcknowledgedInsert>(&token), Some(rejected.clone()));
            for retry in [session.flush(&cx).await, session.commit(&cx).await] {
                assert!(matches!(retry, Outcome::Err(Error::Transaction(error))
                    if error.kind == sqlmodel_core::error::TransactionErrorKind::RollbackRequired));
            }
            ok(session.rollback(&cx).await);
            assert_eq!(session.pending_new_count(), 0);
            assert!(session.tracked::<AcknowledgedInsert>(&token).is_none());
            let rows = ok(session.connection().query(&cx,
                "SELECT id,label FROM acknowledged_inserts", &[],
            ).await);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 7);
            assert_eq!(rows[0].get_named::<String>("label").unwrap(), "unrelated");

            ok(session.connection().execute(&cx, "DROP TRIGGER ignore_plain_insert", &[]).await);
            let retried_token = session.add(&rejected);
            ok(session.commit(&cx).await);
            let retried = session.tracked::<AcknowledgedInsert>(&retried_token).unwrap();
            let id = retried.id.expect("acknowledged stored identity");
            assert_ne!(id, 7);
            assert_eq!(ok(session.get::<AcknowledgedInsert>(&cx, id).await), Some(retried));
            assert_eq!(ok(session.get::<AcknowledgedInsert>(&cx, 7_i64).await).unwrap().label, "unrelated");
            assert_eq!(rejected.id, if generated { None } else { Some(9) });
        }
    });
}

#[test]
fn plain_session_insert_preserves_failed_suffix_and_rolls_back_its_generated_prefix() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        for generated in [false, true] {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE acknowledged_inserts (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
                "INSERT INTO acknowledged_inserts VALUES (7,'unrelated')",
                "CREATE TRIGGER ignore_plain_insert BEFORE INSERT ON acknowledged_inserts WHEN NEW.label = 'ignored' BEGIN SELECT RAISE(IGNORE); END",
            ] {
                ok(conn.execute(&cx, sql, &[]).await);
            }
            let prefix = AcknowledgedInsert { id: None, label: "prefix".into() };
            let suffix = AcknowledgedInsert {
                id: if generated { None } else { Some(9) },
                label: "ignored".into(),
            };
            let mut session = Session::new(conn);
            let prefix_token = session.add(&prefix);
            let suffix_token = session.add(&suffix);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)), "generated={generated}");
            assert_eq!(session.pending_new_count(), 1);
            let acknowledged_prefix = session.tracked::<AcknowledgedInsert>(&prefix_token).unwrap();
            assert!(acknowledged_prefix.id.is_some());
            assert_ne!(acknowledged_prefix.id, Some(7));
            assert_eq!(acknowledged_prefix.label, "prefix");
            // A suppressed generated suffix otherwise inherits the prefix's
            // last rowid and mutates its token before detecting the collision.
            assert_eq!(session.tracked::<AcknowledgedInsert>(&suffix_token), Some(suffix.clone()));
            let rows = ok(session.connection().query(&cx,
                "SELECT label FROM acknowledged_inserts ORDER BY id", &[],
            ).await);
            assert_eq!(rows.iter().map(|row| row.get_as::<String>(0).unwrap()).collect::<Vec<_>>(), ["unrelated", "prefix"]);
            for retry in [session.flush(&cx).await, session.commit(&cx).await] {
                assert!(matches!(retry, Outcome::Err(Error::Transaction(error))
                    if error.kind == sqlmodel_core::error::TransactionErrorKind::RollbackRequired));
            }
            ok(session.rollback(&cx).await);
            assert_eq!(session.pending_new_count(), 0);
            assert!(session.tracked::<AcknowledgedInsert>(&prefix_token).is_none());
            assert!(session.tracked::<AcknowledgedInsert>(&suffix_token).is_none());
            let rows = ok(session.connection().query(&cx,
                "SELECT label FROM acknowledged_inserts", &[],
            ).await);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_as::<String>(0).unwrap(), "unrelated");

            ok(session.connection().execute(&cx, "DROP TRIGGER ignore_plain_insert", &[]).await);
            let prefix_retry = session.add(&prefix);
            let suffix_retry = session.add(&suffix);
            ok(session.commit(&cx).await);
            let prefix = session.tracked::<AcknowledgedInsert>(&prefix_retry).unwrap();
            let suffix = session.tracked::<AcknowledgedInsert>(&suffix_retry).unwrap();
            assert!(prefix.id.is_some() && suffix.id.is_some());
            assert_ne!(prefix.id, suffix.id);
            let rows = ok(session.connection().query(&cx,
                "SELECT label FROM acknowledged_inserts ORDER BY id", &[],
            ).await);
            assert_eq!(rows.iter().map(|row| row.get_as::<String>(0).unwrap()).collect::<Vec<_>>(), ["unrelated", "prefix", "ignored"]);
        }
    });
}

#[test]
fn collated_composite_collections_keep_native_membership_pending_state_and_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE collated_collection_children (id INTEGER PRIMARY KEY AUTOINCREMENT, tenant INTEGER NOT NULL, owner_code TEXT COLLATE NOCASE NOT NULL, label TEXT NOT NULL)",
            "CREATE TABLE collated_collection_links (tenant INTEGER NOT NULL, owner_code TEXT COLLATE NOCASE NOT NULL, child_id INTEGER NOT NULL)",
            "INSERT INTO collated_collection_children VALUES (1, 1, 'Alpha', 'a-one'), (2, 1, 'ALPHA', 'a-two'), (3, 2, 'alpha', 'other-tenant'), (4, 1, 'Beta', 'b-one'), (5, 1, 'bEtA', 'b-two')",
            "INSERT INTO collated_collection_links VALUES (1, 'Alpha', 1), (1, 'ALPHA', 4), (1, 'Alpha', 4), (2, 'alpha', 3), (1, 'Beta', 2)",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let ids = |children: &RelatedMany<CollatedCollectionChild>| {
            let mut ids: Vec<_> = children.iter().map(|child| child.id.unwrap()).collect();
            ids.sort_unstable();
            ids
        };
        let mut initial = collated_collection_parents();
        assert_eq!(ok(session.load_one_to_many(
            &cx, &mut initial, |parent| &mut parent.children, |parent| Value::BigInt(parent.id),
        ).await), 7);
        assert_eq!(ids(&initial[0].children), [1, 2]);
        assert_eq!(ids(&initial[1].children), [1, 2]);
        assert_eq!(ids(&initial[2].children), [3]);
        assert!(initial[3].children.get().unwrap().is_empty());
        assert_eq!(ids(&initial[4].children), [4, 5]);
        let link = collated_collection_link();
        assert_eq!(ok(session.load_many_to_many_pk(
            &cx, &mut initial, |parent| &mut parent.linked,
            |parent| vec![Value::BigInt(parent.tenant), Value::from(parent.code.clone())], &link,
        ).await), 6);
        assert_eq!(ids(&initial[0].linked), [1, 4]);
        assert_eq!(ids(&initial[1].linked), [1, 4]);
        assert_eq!(ids(&initial[2].linked), [3]);
        assert!(initial[3].linked.get().unwrap().is_empty());
        assert_eq!(ids(&initial[4].linked), [2]);
        assert_eq!(session.tracked_count(), 5);

        ok(session.begin(&cx).await);
        let mut moved = ok(session.get::<CollatedCollectionChild>(&cx, 1_i64).await).unwrap();
        moved.owner_code = "bEtA".into();
        moved.label = "local-move".into();
        session.mark_dirty(&moved);
        let deleted = ok(session.get::<CollatedCollectionChild>(&cx, 2_i64).await).unwrap();
        session.delete(&deleted);
        let tokens: Vec<_> = [(1, "alpha", "local-one"), (1, "AlPhA", "local-two"), (2, "ALPHA", "local-other")]
            .into_iter()
            .map(|(tenant, owner_code, label)| session.add(&CollatedCollectionChild {
                id: None, tenant, owner_code: owner_code.into(), label: label.into(),
            }))
            .collect();
        let mut pending = collated_collection_parents();
        assert_eq!(ok(session.load_one_to_many(
            &cx, &mut pending, |parent| &mut parent.children, |parent| Value::BigInt(parent.id),
        ).await), 9);
        for parent in &pending[..2] {
            let children = parent.children.get().unwrap();
            assert_eq!(children.len(), 2);
            assert!(children.iter().all(|child| child.id.is_none()));
            assert!(children.iter().all(|child| child.tenant == 1));
        }
        assert_eq!(pending[2].children.len(), 2);
        assert!(pending[2].children.iter().all(|child| child.tenant == 2));
        assert!(pending[3].children.get().unwrap().is_empty());
        assert_eq!(ids(&pending[4].children), [1, 4, 5]);
        assert_eq!(pending[4].children.iter().find(|child| child.id == Some(1)).unwrap().label, "local-move");
        assert_eq!(ok(session.load_many_to_many_pk(
            &cx, &mut pending, |parent| &mut parent.linked,
            |parent| vec![Value::BigInt(parent.tenant), Value::from(parent.code.clone())], &link,
        ).await), 5);
        assert_eq!(ids(&pending[0].linked), [1, 4]);
        assert_eq!(pending[0].linked.iter().find(|child| child.id == Some(1)).unwrap().label, "local-move");
        assert!(pending[4].linked.get().unwrap().is_empty());
        assert_eq!(session.pending_new_count(), 3);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.pending_delete_count(), 1);
        ok(session.flush(&cx).await);
        assert!(tokens.iter().all(|token| session.tracked::<CollatedCollectionChild>(token).unwrap().id.is_some()));
        ok(session.rollback(&cx).await);
        assert!(tokens.iter().all(|token| session.tracked::<CollatedCollectionChild>(token).is_none()));
        let mut restored = collated_collection_parents();
        assert_eq!(ok(session.load_one_to_many(
            &cx, &mut restored, |parent| &mut parent.children, |parent| Value::BigInt(parent.id),
        ).await), 7);
        assert_eq!(ids(&restored[0].children), [1, 2]);
        assert_eq!(ids(&restored[2].children), [3]);
        assert_eq!(ids(&restored[4].children), [4, 5]);
        assert_eq!(restored[0].children.iter().find(|child| child.id == Some(1)).unwrap().label, "a-one");
    });
}

#[test]
fn collection_sees_pending_children_while_autoflush_controls_database_visibility() {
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
            assert_eq!(count, 1);
            assert_eq!(parent.children.get().expect("loaded collection"), std::slice::from_ref(&child));
            let stored = ok(session.connection().query(&cx, "SELECT id FROM children", &[]).await);
            assert_eq!(stored.len(), usize::from(auto_flush));
            if let Some(row) = stored.first() {
                assert_eq!(row.get_as::<i64>(0).unwrap(), child.id);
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
            let mut refreshed = ok(session.get::<Parent>(&cx, 1_i64).await).expect("parent after rollback");
            let count = ok(session.load_one_to_many(
                &cx, std::slice::from_mut(&mut refreshed),
                |parent| &mut parent.children, |parent| Value::BigInt(parent.id),
            ).await);
            assert_eq!(count, 0);
            assert!(refreshed.children.get().expect("reloaded collection").is_empty());
        });
    }
}

#[test]
fn moving_children_survive_parent_deletion_and_transaction_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    for action in ["RESTRICT", "CASCADE"] {
        for new_parent in [false, true] {
            runtime.block_on(async {
                let connection = SqliteConnection::open_memory().unwrap();
                for sql in [
                    "PRAGMA foreign_keys = ON".to_string(),
                    "CREATE TABLE parents (id INTEGER PRIMARY KEY)".to_string(),
                    format!("CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parents(id) ON DELETE {action})"),
                    "INSERT INTO parents VALUES (1)".to_string(),
                    "INSERT INTO children VALUES (10, 1)".to_string(),
                ] {
                    ok(connection.execute(&cx, &sql, &[]).await);
                }
                if !new_parent {
                    ok(connection.execute(&cx, "INSERT INTO parents VALUES (2)", &[]).await);
                }
                let mut session = Session::new(connection);
                let old_parent = ok(session.get::<Parent>(&cx, 1_i64).await).unwrap();
                if !new_parent {
                    ok(session.begin(&cx).await);
                    ok(session.connection().execute(&cx, "UPDATE children SET parent_id = 2 WHERE id = 10", &[]).await);
                }
                let mut child = ok(session.get::<Child>(&cx, 10_i64).await).unwrap();
                if !new_parent {
                    // The first observation followed a raw write. Its cached
                    // snapshot cannot supply the FK restored by this rollback.
                    ok(session.rollback(&cx).await);
                }
                for commit in [false, true] {
                    if new_parent {
                        session.add(&Parent { id: 2, children: RelatedMany::new("parent_id") });
                    }
                    child.parent_id = 2;
                    session.mark_dirty(&child);
                    session.delete(&old_parent);
                    ok(session.flush(&cx).await);
                    let rows = ok(session.connection().query(&cx, "SELECT parent_id FROM children WHERE id = 10", &[]).await);
                    assert_eq!(rows[0].get_named::<i64>("parent_id").unwrap(), 2);
                    assert!(ok(session.get::<Parent>(&cx, 1_i64).await).is_none());
                    if commit {
                        ok(session.commit(&cx).await);
                        assert_eq!(ok(session.get::<Child>(&cx, 10_i64).await).unwrap().parent_id, 2);
                    } else {
                        ok(session.rollback(&cx).await);
                        child = ok(session.get::<Child>(&cx, 10_i64).await).unwrap();
                        assert_eq!(child.parent_id, 1);
                        assert!(ok(session.get::<Parent>(&cx, 1_i64).await).is_some());
                        assert_eq!(ok(session.get::<Parent>(&cx, 2_i64).await).is_none(), new_parent);
                    }
                }
            });
        }
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "moving_owners")]
struct MovingOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "parents.id")]
    region_id: i64,
    tenant: i64,
    code: String,
    #[sqlmodel(relationship(
        model = "MovingItem",
        local_keys = ["code", "tenant"],
        remote_keys = ["owner_code", "owner_tenant"],
        cascade_delete
    ))]
    items: RelatedMany<MovingItem>,
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "moving_items")]
struct MovingItem {
    #[sqlmodel(primary_key)]
    id: i64,
    owner_tenant: Option<i64>,
    owner_code: Option<String>,
    detail: String,
}

#[test]
fn delete_by_primary_keys_keeps_cascades_pending_until_flush_and_restores_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
            "CREATE TABLE moving_owners (id INTEGER PRIMARY KEY, region_id INTEGER REFERENCES parents(id), tenant INTEGER, code TEXT, UNIQUE(tenant,code))",
            "CREATE TABLE moving_items (id INTEGER PRIMARY KEY, owner_tenant INTEGER, owner_code TEXT, detail TEXT, FOREIGN KEY(owner_tenant,owner_code) REFERENCES moving_owners(tenant,code))",
            "INSERT INTO parents VALUES (1)",
            "INSERT INTO moving_owners VALUES (1,1,10,'A'),(2,1,10,'B'),(3,1,20,'A')",
            "INSERT INTO moving_items VALUES (11,10,'A','delete'),(12,10,'B','delete'),(13,20,'A','keep')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        ok(session.begin(&cx).await);
        let mut surviving = ok(session.get::<MovingItem>(&cx, 13_i64).await).unwrap();
        surviving.detail = "unrelated edit".into();
        session.mark_dirty(&surviving);
        let keys = vec![vec![Value::from("01")], vec![2_i64.into()], vec![1_i64.into()], vec![99_i64.into()]];
        assert_eq!(ok(session.delete_by_pks::<MovingOwner>(&cx, &keys).await), 2);
        assert_eq!(ok(session.delete_by_pks::<MovingOwner>(&cx, &keys).await), 0);
        assert_eq!(session.pending_delete_count(), 2);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM moving_owners", &[]).await).len(), 3);
        ok(session.flush(&cx).await);
        let items = ok(session.connection().query(&cx, "SELECT id,detail FROM moving_items", &[]).await);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].get_named::<i64>("id").unwrap(), 13);
        assert_eq!(items[0].get_named::<String>("detail").unwrap(), "unrelated edit");
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM moving_items", &[]).await).len(), 3);
        assert!(ok(session.get::<MovingOwner>(&cx, 1_i64).await).is_some());
        assert_eq!(ok(session.get::<MovingItem>(&cx, 13_i64).await).unwrap().detail, "keep");
        assert_eq!(ok(session.delete_by_pks::<MovingOwner>(&cx, &keys).await), 2);
        ok(session.commit(&cx).await);
        assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM moving_owners", &[]).await).len(), 1);
    });
}

#[test]
fn batch_delete_rejects_invalid_suffix_and_withdraws_only_selected_new_rows() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let conn = SqliteConnection::open_memory().unwrap();
        ok(conn
            .execute(
                &cx,
                "CREATE TABLE managed_records (id TEXT PRIMARY KEY, name TEXT)",
                &[],
            )
            .await);
        let mut session = Session::new(conn);
        for id in ["keep", "withdraw"] {
            session.add(&ManagedRecord {
                id: id.into(),
                name: id.into(),
            });
        }
        let target = vec![Value::from("withdraw")];
        assert!(matches!(
            session
                .delete_by_pks::<ManagedRecord>(&cx, &[target.clone(), vec![]])
                .await,
            Outcome::Err(_)
        ));
        assert_eq!(session.pending_new_count(), 2);
        assert_eq!(session.pending_delete_count(), 0);
        assert_eq!(
            ok(session
                .delete_by_pks::<ManagedRecord>(&cx, &[target.clone(), target])
                .await),
            1
        );
        assert_eq!(session.pending_new_count(), 1);
        assert_eq!(session.pending_delete_count(), 0);
        ok(session.commit(&cx).await);
        let rows = ok(session
            .connection()
            .query(&cx, "SELECT id FROM managed_records", &[])
            .await);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<String>("id").unwrap(), "keep");
    });
}

#[test]
fn composite_cascade_moves_insert_prerequisites_and_recover_after_a_later_write_fails() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
            "CREATE TABLE moving_owners (id INTEGER PRIMARY KEY, region_id INTEGER REFERENCES parents(id), tenant INTEGER, code TEXT, UNIQUE(tenant, code))",
            "CREATE TABLE moving_items (id INTEGER PRIMARY KEY, owner_tenant INTEGER, owner_code TEXT, detail TEXT UNIQUE, FOREIGN KEY(owner_tenant, owner_code) REFERENCES moving_owners(tenant, code))",
            "INSERT INTO parents VALUES (1)",
            "INSERT INTO moving_owners VALUES (1, 1, 7, 'old')",
            "INSERT INTO moving_items VALUES (10, 7, 'old', 'kept')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let old = ok(session.get::<MovingOwner>(&cx, 1_i64).await).unwrap();
        let original = ok(session.get::<MovingItem>(&cx, 10_i64).await).unwrap();
        for fail_late in [true, false] {
            // Queue a new owner before the region it needs. The old owner's
            // ORM cascade must run after both INSERTs and the child's move.
            session.add(&MovingOwner {
                id: 2, region_id: 2, tenant: 8, code: "new".into(),
                items: RelatedMany::new("owner_code"),
            });
            session.add(&Parent { id: 2, children: RelatedMany::new("parent_id") });
            let mut moved = original.clone();
            moved.owner_tenant = Some(8);
            moved.owner_code = Some("new".into());
            session.mark_dirty(&moved);
            session.delete(&old);
            if fail_late {
                session.add(&MovingItem { id: 11, ..moved.clone() });
                assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
                assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
                ok(session.rollback(&cx).await);
                assert_eq!(ok(session.get::<MovingItem>(&cx, 10_i64).await), Some(original.clone()));
                assert!(ok(session.get::<MovingOwner>(&cx, 1_i64).await).is_some());
                assert!(ok(session.get::<MovingOwner>(&cx, 2_i64).await).is_none());
                assert!(ok(session.get::<Parent>(&cx, 2_i64).await).is_none());
            } else {
                ok(session.commit(&cx).await);
                assert_eq!(ok(session.get::<MovingItem>(&cx, 10_i64).await), Some(moved.clone()));
                let owner = ok(session.get::<MovingOwner>(&cx, 2_i64).await).unwrap();
                moved.owner_code = None;
                session.mark_dirty(&moved);
                session.delete(&owner);
                ok(session.commit(&cx).await);
                assert_eq!(ok(session.get::<MovingItem>(&cx, 10_i64).await), Some(moved));
            }
        }
    });
}

#[test]
fn reference_moves_merge_dirty_fields_with_live_bulk_updated_foreign_keys() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
            "CREATE TABLE moving_owners (id INTEGER PRIMARY KEY, region_id INTEGER REFERENCES parents(id), tenant INTEGER, code TEXT, UNIQUE(tenant, code))",
            "CREATE TABLE moving_items (id INTEGER PRIMARY KEY, owner_tenant INTEGER, owner_code TEXT, detail TEXT UNIQUE, FOREIGN KEY(owner_tenant, owner_code) REFERENCES moving_owners(tenant, code))",
            "INSERT INTO parents VALUES (1)",
            "INSERT INTO moving_owners VALUES (1, 1, 7, 'old'), (2, 1, 8, 'bulk'), (3, 1, 8, 'final')",
            "INSERT INTO moving_items VALUES (10, 7, 'old', 'kept')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let original = ok(session.get::<MovingItem>(&cx, 10_i64).await).unwrap();
        let removed = ok(session.get::<MovingOwner>(&cx, 2_i64).await).unwrap();
        let mut bulk = original.clone();
        bulk.owner_tenant = Some(8);
        bulk.owner_code = Some("bulk".into());
        ok(session.bulk_update(&cx, &[bulk]).await);

        // Change only code on the older clone. The tenant written by the bulk
        // update must survive, and the live owner is the row being deleted.
        let mut edited = original.clone();
        edited.owner_code = Some("final".into());
        session.mark_dirty(&edited);
        session.delete(&removed);
        ok(session.flush(&cx).await);
        let stored = ok(session.get::<MovingItem>(&cx, 10_i64).await).unwrap();
        assert_eq!((stored.owner_tenant, stored.owner_code.as_deref()), (Some(8), Some("final")));
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<MovingItem>(&cx, 10_i64).await), Some(original));
        assert!(ok(session.get::<MovingOwner>(&cx, 2_i64).await).is_some());
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "children")]
struct ChildView {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "parents.id")]
    parent_id: i64,
}

#[test]
fn ordinary_delete_invalidates_alternate_views_and_rollback_restores_their_identity() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL)",
            "INSERT INTO children VALUES (10, 1), (20, 2)",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::with_config(
            connection,
            SessionConfig {
                expire_on_commit: false,
                ..SessionConfig::default()
            },
        );
        let victim = ok(session.get::<Child>(&cx, 10_i64).await).unwrap();
        let alias = ok(session.get::<ChildView>(&cx, 10_i64).await).unwrap();
        let mut other = ok(session.get::<ChildView>(&cx, 20_i64).await).unwrap();
        other.parent_id = 3;
        session.mark_dirty(&other);
        session.delete(&victim);
        ok(session.flush(&cx).await);
        assert!(ok(session.get::<ChildView>(&cx, 10_i64).await).is_none());
        assert!(!session.contains(&alias));
        assert!(!session.is_expired(&other));
        assert_eq!(
            ok(session.get::<ChildView>(&cx, 20_i64).await)
                .unwrap()
                .parent_id,
            3
        );
        ok(session.rollback(&cx).await);
        assert!(session.contains(&alias));
        assert_eq!(
            ok(session.get::<ChildView>(&cx, 10_i64).await)
                .unwrap()
                .parent_id,
            1
        );
        assert_eq!(
            ok(session.get::<ChildView>(&cx, 20_i64).await)
                .unwrap()
                .parent_id,
            2
        );

        session.delete(&victim);
        ok(session.commit(&cx).await);
        assert!(ok(session.get::<ChildView>(&cx, 10_i64).await).is_none());
    });
}

// This view tracks the same rows by another unique, collated column. Its
// Session key cannot be compared with CollatedRecord's id to infer removal.
#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "main.collated_records")]
struct RecordByName {
    id: String,
    #[sqlmodel(primary_key)]
    name: String,
}

#[test]
fn ordinary_delete_rechecks_collated_aliases_with_their_own_lookup_keys() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE main.collated_records (id TEXT PRIMARY KEY COLLATE NOCASE, name TEXT UNIQUE COLLATE NOCASE)",
            "INSERT INTO main.collated_records VALUES ('Alpha','First'), ('Beta','Second')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let source = ok(session.get::<CollatedRecord>(&cx, "alpha").await).unwrap();
        let alias = ok(session.get::<RecordByName>(&cx, "FIRST").await).unwrap();
        let survivor = ok(session.get::<RecordByName>(&cx, "SECOND").await).unwrap();
        session.delete(&source);
        ok(session.flush(&cx).await);
        // Use the stored spelling so a stale clean cache would mask deletion.
        assert!(ok(session.get::<RecordByName>(&cx, "First").await).is_none());
        assert!(!session.contains(&alias));
        assert_eq!(ok(session.get::<RecordByName>(&cx, "Second").await).unwrap().id, survivor.id);
        ok(session.rollback(&cx).await);
        assert!(session.contains(&alias));
        assert_eq!(ok(session.get::<RecordByName>(&cx, "first").await).unwrap().id, "Alpha");
    });
}

#[test]
fn plain_model_views_share_reference_invalidation_before_a_parent_delete() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
            "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES parents(id) ON DELETE CASCADE)",
            "INSERT INTO parents VALUES (1), (2), (3)",
            "INSERT INTO children VALUES (10, 1)",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let removed = ok(session.get::<Parent>(&cx, 2_i64).await).unwrap();
        let mut child = ok(session.get::<Child>(&cx, 10_i64).await).unwrap();
        let mut alternate = ok(session.get::<ChildView>(&cx, 10_i64).await).unwrap();
        alternate.parent_id = 2;
        session.mark_dirty(&alternate);
        ok(session.flush(&cx).await);
        assert!(session.is_expired(&child));

        child.parent_id = 3;
        session.mark_dirty(&child);
        session.delete(&removed);
        ok(session.flush(&cx).await);
        assert_eq!(ok(session.get::<Child>(&cx, 10_i64).await).unwrap().parent_id, 3);
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<Child>(&cx, 10_i64).await).unwrap().parent_id, 1);
        assert_eq!(ok(session.get::<ChildView>(&cx, 10_i64).await).unwrap().parent_id, 1);
        assert!(ok(session.get::<Parent>(&cx, 2_i64).await).is_some());
    });
}

#[test]
fn unacknowledged_deletes_keep_callbacks_and_commit_behind_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for (setup, expected) in [
            ("DELETE FROM collated_records WHERE id='victim'", "affected 0"),
            ("CREATE TRIGGER suppress_delete BEFORE DELETE ON collated_records WHEN OLD.id='victim' BEGIN SELECT RAISE(IGNORE); END", "affected 0"),
            ("CREATE TRIGGER resurrect_delete AFTER DELETE ON collated_records WHEN OLD.id='victim' BEGIN INSERT INTO collated_records VALUES ('VICTIM', 'trigger replacement'); END", "left the tracked primary key"),
        ] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE collated_records (id TEXT PRIMARY KEY COLLATE NOCASE, name TEXT NOT NULL)",
                "INSERT INTO collated_records VALUES ('prefix','first row'), ('victim','original')",
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::new(connection);
            session.enable_model_events::<CollatedRecord>();
            let prefix = ok(session.get::<CollatedRecord>(&cx, "prefix").await).unwrap();
            let victim = ok(session.get::<CollatedRecord>(&cx, "victim").await).unwrap();
            ok(session.connection().execute(&cx, setup, &[]).await);

            session.delete(&prefix);
            ok(session.flush(&cx).await);
            session.delete(&victim);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                if message.contains(expected)));
            assert_eq!(session.pending_delete_count(), 1);
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));

            ok(session.rollback(&cx).await);
            assert_eq!(ok(session.get::<CollatedRecord>(&cx, "prefix").await), Some(prefix));
            assert_eq!(ok(session.get::<CollatedRecord>(&cx, "victim").await),
                (!setup.starts_with("DELETE")).then_some(victim));
        }
    });
}

#[test]
fn missing_or_trigger_suppressed_updates_cannot_commit_an_earlier_successful_write() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for suppress_with_trigger in [false, true] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE collated_records (id TEXT PRIMARY KEY NOT NULL, name TEXT NOT NULL)",
                "INSERT INTO collated_records VALUES ('first', 'stored first'), ('victim', 'stored victim')",
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            if suppress_with_trigger {
                ok(connection.execute(
                    &cx,
                    "CREATE TRIGGER suppress_victim_update BEFORE UPDATE ON collated_records WHEN OLD.id='victim' BEGIN SELECT RAISE(IGNORE); END",
                    &[],
                ).await);
            }
            let mut session = Session::with_config(connection, SessionConfig {
                expire_on_commit: false,
                ..SessionConfig::default()
            });
            let first = ok(session.get::<CollatedRecord>(&cx, "first").await).unwrap();
            let victim = ok(session.get::<CollatedRecord>(&cx, "victim").await).unwrap();
            assert!(!session.in_transaction());
            if !suppress_with_trigger {
                // A row can disappear after loading without changing the cached
                // clone. This deletion is durable before the write transaction.
                assert_eq!(ok(session.connection().execute(
                    &cx, "DELETE FROM collated_records WHERE id='victim'", &[],
                ).await), 1);
            }
            let mut changed_first = first.clone();
            changed_first.name = "uncommitted first".into();
            let mut changed_victim = victim.clone();
            changed_victim.name = "unwritten victim".into();
            session.mark_dirty(&changed_first);
            session.mark_dirty(&changed_victim);

            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Custom(message))
                if message.contains("did not affect the tracked row")));
            assert!(session.in_transaction());
            assert_eq!(session.pending_dirty_count(), 2);
            assert!(session.is_modified(&changed_victim));
            let rows = ok(session.connection().query(
                &cx, "SELECT name FROM collated_records WHERE id='first'", &[],
            ).await);
            assert_eq!(rows[0].get_named::<String>("name").unwrap(), changed_first.name);
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));

            ok(session.rollback(&cx).await);
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(ok(session.get::<CollatedRecord>(&cx, "first").await), Some(first));
            assert_eq!(ok(session.get::<CollatedRecord>(&cx, "victim").await),
                suppress_with_trigger.then_some(victim));

            changed_first.name = "recovered first".into();
            session.mark_dirty(&changed_first);
            ok(session.commit(&cx).await);
            let rows = ok(session.connection().query(
                &cx, "SELECT name FROM collated_records WHERE id='first'", &[],
            ).await);
            assert_eq!(rows[0].get_named::<String>("name").unwrap(), changed_first.name);
        }
    });
}

#[derive(sqlmodel::Model, Debug)]
#[sqlmodel(table = "main.collated_records")]
struct QualifiedRecordUpdate {
    #[sqlmodel(primary_key)]
    id: String,
    name: String,
}

#[test]
fn bulk_update_returning_resolves_stored_keys_and_preserves_pending_edits() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE collated_records (id TEXT COLLATE NOCASE PRIMARY KEY, name TEXT NOT NULL)",
            "INSERT INTO collated_records VALUES ('Alpha', 'original'), ('Beta', 'other')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::with_config(
            connection,
            SessionConfig { auto_begin: false, ..SessionConfig::default() },
        );
        let updated = |id: &str, name: &str| QualifiedRecordUpdate { id: id.into(), name: name.into() };
        let changes = [
            updated("ALPHA", "first"),
            updated("not present", "unmatched"),
            updated("alpha", "second"),
            updated("beta", "from bulk"),
        ];
        assert!(ok(session.bulk_update_returning::<QualifiedRecordUpdate>(&cx, &[]).await).is_empty());
        assert!(!session.in_transaction());
        assert!(matches!(session.bulk_update_returning(&cx, &changes).await, Outcome::Err(_)));
        let alpha = ok(session.get::<CollatedRecord>(&cx, "Alpha").await).unwrap();
        let mut beta = ok(session.get::<CollatedRecord>(&cx, "Beta").await).unwrap();
        beta.name = "pending edit".into();
        session.mark_dirty(&beta);

        ok(session.begin(&cx).await);
        let returned = ok(session.bulk_update_returning(&cx, &changes).await);
        assert_eq!(
            returned.iter().map(|row| (row.id.as_str(), row.name.as_str())).collect::<Vec<_>>(),
            [("Alpha", "first"), ("Alpha", "second"), ("Beta", "from bulk")]
        );
        assert!(session.in_transaction() && session.is_expired(&alpha));
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "Alpha").await).unwrap().name, "second");
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "Beta").await), Some(beta.clone()));
        ok(session.flush(&cx).await);
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "Alpha").await), Some(alpha));
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "Beta").await).unwrap().name, "other");
    });
}

#[test]
fn bulk_update_collated_aliases_invalidate_cached_rows_without_losing_pending_state() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE collated_records (id TEXT COLLATE NOCASE PRIMARY KEY NOT NULL, name TEXT NOT NULL)",
            "INSERT INTO collated_records VALUES ('Alpha', 'stored alpha'), ('Beta', 'stored beta'), ('Gamma', 'stored gamma')",
            "CREATE TABLE parents (id INTEGER PRIMARY KEY)",
            "INSERT INTO parents VALUES (1)",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::with_config(
            connection,
            SessionConfig {
                expire_on_commit: false,
                ..SessionConfig::default()
            },
        );
        let alpha = ok(session.get::<CollatedRecord>(&cx, "Alpha").await).unwrap();
        let mut beta = ok(session.get::<CollatedRecord>(&cx, "Beta").await).unwrap();
        let gamma = ok(session.get::<CollatedRecord>(&cx, "Gamma").await).unwrap();
        let unrelated = ok(session.get::<Parent>(&cx, 1_i64).await).unwrap();
        beta.name = "pending local beta".into();
        session.mark_dirty(&beta);
        session.delete(&gamma);
        let pending = CollatedRecord {
            id: "Delta".into(),
            name: "pending insert".into(),
        };
        let token = session.add(&pending);

        assert_eq!(ok(session.bulk_update(&cx, &[
            CollatedRecord { id: "ALPHA".into(), name: "bulk alpha".into() },
            CollatedRecord { id: "BETA".into(), name: "bulk beta".into() },
        ]).await), 2);
        assert!(session.is_expired(&alpha));
        assert!(session.is_expired(&beta));
        assert!(!session.is_expired(&unrelated));
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.pending_delete_count(), 1);
        assert_eq!(session.pending_new_count(), 1);
        assert_eq!(session.tracked::<CollatedRecord>(&token), Some(pending.clone()));
        assert!(ok(session.get::<CollatedRecord>(&cx, "Gamma").await).is_none());
        let updated = ok(session.get::<CollatedRecord>(&cx, "Alpha").await).unwrap();
        assert_eq!(updated.id, "Alpha");
        assert_eq!(updated.name, "bulk alpha");
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "Beta").await), Some(beta.clone()));

        ok(session.flush(&cx).await);
        let rows = ok(session.connection().query(
            &cx, "SELECT name FROM collated_records WHERE id='Beta'", &[],
        ).await);
        assert_eq!(rows[0].get_named::<String>("name").unwrap(), beta.name);
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "Alpha").await), Some(alpha));
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "Beta").await).unwrap().name, "stored beta");
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "Gamma").await), Some(gamma));
        assert!(ok(session.get::<CollatedRecord>(&cx, "Delta").await).is_none());

        assert_eq!(ok(session.bulk_update(&cx, &[
            CollatedRecord { id: "aLpHa".into(), name: "durable alpha".into() },
        ]).await), 1);
        ok(session.commit(&cx).await);
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "Alpha").await).unwrap().name, "durable alpha");
    });
}

#[test]
fn primary_key_collation_aliases_share_tracking_edits_and_refresh_history() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("SQLite");
        for sql in [
            "CREATE TABLE collated_records (id TEXT COLLATE NOCASE PRIMARY KEY NOT NULL, name TEXT NOT NULL)",
            "INSERT INTO collated_records VALUES ('Alpha', 'stored')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(conn);
        let mut record = ok(session.get::<CollatedRecord>(&cx, "ALPHA").await).expect("record");
        assert_eq!(record.id, "Alpha");
        assert!(session.contains(&record));
        assert_eq!(session.tracked_count(), 1);
        record.name = "edited through alias".into();
        session.mark_dirty(&record);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "alpha").await), Some(record.clone()));
        assert_eq!(session.tracked_count(), 1);
        ok(session.commit(&cx).await);
        let rows = ok(session.connection().query(&cx, "SELECT name FROM collated_records", &[]).await);
        assert_eq!(rows[0].get_named::<String>("name").unwrap(), record.name);
        record = ok(session.get::<CollatedRecord>(&cx, "aLpHa").await).expect("committed record");
        assert_eq!(session.tracked_count(), 1);

        ok(session.begin(&cx).await);
        ok(session.connection().execute(&cx, "UPDATE collated_records SET name='transactional value'", &[]).await);
        let mut dirty = record.clone();
        dirty.name = "discard this edit".into();
        session.mark_dirty(&dirty);
        let alias = CollatedRecord { id: "ALPHA".into(), name: String::new() };
        let refreshed = ok(session.refresh(&cx, &alias).await).expect("refreshed record");
        assert_eq!(refreshed.id, "Alpha");
        assert_eq!(refreshed.name, "transactional value");
        assert_eq!(session.pending_dirty_count(), 0);
        assert_eq!(session.tracked_count(), 1);
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<CollatedRecord>(&cx, "alpha").await).expect("rolled back record");
        assert_eq!(restored, record);

        session.delete(&restored);
        assert!(ok(session.get::<CollatedRecord>(&cx, "ALPHA").await).is_none());
        assert!(matches!(session.refresh(&cx, &alias).await, Outcome::Err(Error::Custom(message)) if message.contains("pending deletion")));
        assert_eq!(session.pending_delete_count(), 1);
        assert_eq!(session.tracked_count(), 1);
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "ALPHA").await), Some(record.clone()));

        // A detached identity with a baseline reattaches as a pending UPDATE.
        session.expunge(&record);
        session.add(&CollatedRecord { id: record.id.clone(), name: "reattached".into() });
        assert_eq!(session.pending_new_count(), 0);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(ok(session.refresh(&cx, &alias).await), Some(record.clone()));
        assert_eq!(session.pending_dirty_count(), 0);

        // The stored row is visible to SQLite, but new to this Session.
        let mut session = Session::new(session.into_connection());
        let new = CollatedRecord { id: "Alpha".into(), name: "unflushed replacement".into() };
        let token = session.add(&new);
        assert_eq!(session.pending_new_count(), 1);
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "ALPHA").await), Some(new.clone()));
        assert!(matches!(session.refresh(&cx, &alias).await, Outcome::Err(Error::Custom(message)) if message.contains("pending INSERT")));
        assert_eq!(session.tracked::<CollatedRecord>(&token), Some(new));
        assert_eq!(session.pending_new_count(), 1);
        session.delete_tracked(&token);
        assert_eq!(ok(session.get::<CollatedRecord>(&cx, "alpha").await), Some(record));
        assert_eq!(session.tracked_count(), 1);
    });
}

#[test]
fn primary_key_batches_resolve_collated_aliases_without_losing_pending_changes() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let conn = SqliteConnection::open_memory().expect("SQLite");
        for sql in [
            "CREATE TABLE collated_records (id TEXT COLLATE NOCASE PRIMARY KEY NOT NULL, name TEXT NOT NULL)",
            "INSERT INTO collated_records VALUES ('Alpha', 'stored alpha'), ('Beta', 'stored beta')",
        ] {
            ok(conn.execute(&cx, sql, &[]).await);
        }
        let owners = |keys: &[&str]| -> Vec<CollatedOwner> {
            keys.iter().enumerate().map(|(index, key)| CollatedOwner {
                id: index as i64,
                record_id: (*key).into(),
                record: Lazy::from_fk(*key),
            }).collect()
        };
        let mut session = Session::new(conn);
        let initial = owners(&["ALPHA", "alpha", "ALPHA", "missing"]);
        assert_eq!(ok(session.load_many(&cx, &initial, |owner| &owner.record).await), 3);
        assert_eq!(session.tracked_count(), 1, "three aliases enroll one stored identity");
        let mut alpha = initial[0].record.get().unwrap().clone();
        assert_eq!(alpha.id, "Alpha");
        assert!(initial[..3].iter().all(|owner| owner.record.get() == Some(&alpha)));
        assert!(initial[3].record.is_loaded() && initial[3].record.get().is_none());

        alpha.name = "pending alpha".into();
        session.mark_dirty(&alpha);
        let edited = owners(&["alpha", "ALPHA", "BETA"]);
        assert_eq!(ok(session.load_many(&cx, &edited, |owner| &owner.record).await), 3);
        assert_eq!(edited[0].record.get(), Some(&alpha));
        assert_eq!(edited[1].record.get(), Some(&alpha));
        let beta = edited[2].record.get().unwrap().clone();
        assert_eq!(beta.id, "Beta");
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.tracked_count(), 2);

        let collision = session.add(&CollatedRecord {
            id: "ALpha".into(), name: "colliding pending INSERT".into(),
        });
        let ambiguous = owners(&["BETA", "ALPHA"]);
        assert!(matches!(session.load_many(&cx, &ambiguous, |owner| &owner.record).await,
            Outcome::Err(Error::Custom(message)) if message.contains("ambiguous to-one relationship")));
        assert!(ambiguous.iter().all(|owner| !owner.record.is_loaded()));
        assert_eq!(session.tracked_count(), 3);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.pending_new_count(), 1);
        session.delete_tracked(&collision);

        session.delete(&beta);
        let gamma = CollatedRecord { id: "Gamma".into(), name: "pending gamma".into() };
        session.add(&gamma);
        let pending = owners(&["ALPHA", "alpha", "BETA", "Gamma"]);
        assert_eq!(ok(session.load_many(&cx, &pending, |owner| &owner.record).await), 3);
        assert_eq!(pending[0].record.get(), Some(&alpha));
        assert_eq!(pending[1].record.get(), Some(&alpha));
        assert!(pending[2].record.get().is_none(), "a collated alias must not resurrect a deletion");
        assert_eq!(pending[3].record.get(), Some(&gamma));
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.pending_delete_count(), 1);
        assert_eq!(session.pending_new_count(), 1);

        let unresolved = owners(&["ALPHA", "GAMMA"]);
        assert_eq!(ok(session.load_many(&cx, &unresolved, |owner| &owner.record).await), 2);
        assert_eq!(unresolved[0].record.get(), Some(&alpha));
        assert_eq!(unresolved[1].record.get(), Some(&gamma));
        assert_eq!(session.pending_new_count(), 1, "native matching must not force a flush");
        assert_eq!(session.tracked_count(), 3);
        ok(session.commit(&cx).await);
        let stored = ok(session.connection().query(&cx, "SELECT id, name FROM collated_records ORDER BY id", &[]).await);
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].get_named::<String>("name").unwrap(), alpha.name);
        assert_eq!(stored[1].get_named::<String>("name").unwrap(), gamma.name);
        let durable = owners(&["alpha", "GAMMA", "gamma"]);
        assert_eq!(ok(session.load_many(&cx, &durable, |owner| &owner.record).await), 3);
        assert_eq!(durable[0].record.get(), Some(&alpha));
        assert_eq!(durable[1].record.get(), Some(&gamma));
        assert_eq!(durable[2].record.get(), Some(&gamma));
        assert_eq!(session.tracked_count(), 2);
    });
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "tenant_targets")]
struct TenantTarget {
    #[sqlmodel(primary_key)]
    id: i64,
    tenant: i64,
    slug: String,
    name: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "tenant_owners")]
struct TenantOwner {
    #[sqlmodel(primary_key)]
    id: i64,
    tenant: i64,
    slug: String,
    #[sqlmodel(relationship(model = "TenantTarget", local_keys = ["tenant", "slug"], remote_keys = ["tenant", "slug"]))]
    target: Lazy<TenantTarget>,
}

fn tenant_owner(id: i64, tenant: i64, slug: &str) -> TenantOwner {
    TenantOwner {
        id,
        tenant,
        slug: slug.into(),
        target: Lazy::from_fk_columns(
            Value::Array(vec![Value::BigInt(tenant), Value::from(slug)]),
            &["tenant", "slug"],
        ),
    }
}

#[test]
fn pending_collated_tenant_keys_load_without_flush_across_bounded_batches() {
    let rt = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    rt.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE tenant_targets (id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, slug TEXT COLLATE NOCASE NOT NULL, name TEXT NOT NULL, UNIQUE(tenant, slug))",
            "INSERT INTO tenant_targets VALUES (1, 7, 'stored', 'baseline')",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let baseline = ok(session.get::<TenantTarget>(&cx, 1_i64).await).unwrap();
        ok(session.begin(&cx).await);
        ok(session.connection().execute(&cx, "UPDATE tenant_targets SET name='uncommitted' WHERE id=1", &[]).await);
        let first = TenantTarget { id: 2, tenant: 7, slug: "Alpha".into(), name: "tenant seven".into() };
        let second = TenantTarget { id: 3, tenant: 8, slug: "alpha".into(), name: "tenant eight".into() };
        session.add(&first);
        session.add(&second);
        let owners = [
            tenant_owner(0, 7, "stored"), tenant_owner(1, 7, "ALPHA"),
            tenant_owner(2, 8, "ALPHA"), tenant_owner(3, 9, "ALPHA"),
        ];
        assert_eq!(ok(session.load_many(&cx, &owners, |owner| &owner.target).await), 3);
        assert_eq!(owners[0].target.get().unwrap().name, "uncommitted");
        assert_eq!(owners[1].target.get(), Some(&first));
        assert_eq!(owners[2].target.get(), Some(&second));
        assert!(owners[3].target.is_loaded() && owners[3].target.get().is_none());
        assert_eq!(session.pending_new_count(), 2);
        assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM tenant_targets", &[]).await).len(), 1);

        let mixed = Lazy::<TenantTarget>::from_fk_columns(
            Value::Array(vec![Value::from("7"), Value::from("ALPHA")]), &["tenant", "slug"],
        );
        assert!(matches!(session.load_lazy(&mixed, &cx).await,
            Outcome::Err(Error::Custom(message)) if message.contains("mixed parameter domains")));
        assert!(!mixed.is_loaded());
        ok(session.rollback(&cx).await);
        assert_eq!(ok(session.get::<TenantTarget>(&cx, 1_i64).await), Some(baseline.clone()));
        assert_eq!(session.pending_new_count(), 0);

        let mut moved = baseline.clone();
        moved.slug = "Moved".into();
        session.mark_dirty(&moved);
        let moved_owner = tenant_owner(4, 7, "moved");
        assert!(ok(session.load_lazy(&moved_owner.target, &cx).await));
        assert_eq!(moved_owner.target.get(), Some(&moved));
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(ok(session.connection().query(&cx, "SELECT slug FROM tenant_targets", &[]).await)[0].get_named::<String>("slug").unwrap(), "stored");
        ok(session.rollback(&cx).await);

        let pending = TenantTarget { id: 4, tenant: 7, slug: "NewName".into(), name: "pending".into() };
        session.add(&pending);
        let owners: Vec<_> = (0..1001_i64).map(|index| {
            tenant_owner(index, 7, &if index == 1000 { "NEWNAME".into() } else { format!("missing-{index}") })
        }).collect();
        assert_eq!(ok(session.load_many(&cx, &owners, |owner| &owner.target).await), 1);
        assert!(owners[..1000].iter().all(|owner| owner.target.is_loaded() && owner.target.get().is_none()));
        assert_eq!(owners[1000].target.get(), Some(&pending));
        assert_eq!(session.pending_new_count(), 1);
        assert!(!session.in_transaction(), "bounded reads must not flush or begin a write transaction");

        session.add(&TenantTarget { id: 5, slug: "newname".into(), ..pending });
        let ambiguous = [tenant_owner(0, 7, "stored"), tenant_owner(1, 7, "NEWNAME")];
        let tracked = session.tracked_count();
        assert!(matches!(session.load_many(&cx, &ambiguous, |owner| &owner.target).await,
            Outcome::Err(Error::Custom(message)) if message.contains("ambiguous to-one relationship")));
        assert!(ambiguous.iter().all(|owner| !owner.target.is_loaded()));
        assert_eq!(session.tracked_count(), tracked);
        assert_eq!(session.pending_new_count(), 2);
        assert_eq!(ok(session.connection().query(&cx, "SELECT id FROM tenant_targets", &[]).await).len(), 1);
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "computed_collection_children")]
struct ComputedCollectionChild {
    #[sqlmodel(primary_key)]
    id: i64,
    tenant: i64,
    slug: String,
    #[sqlmodel(computed)]
    computed_label: String,
}

const COMPUTED_COLLECTION_LINK: LinkTableInfo = LinkTableInfo::composite(
    "computed_collection_links",
    &["parent_tenant", "parent_slug"],
    &["child_id"],
);

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "computed_collection_parents")]
struct ComputedCollectionParent {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    slug: String,
    #[sqlmodel(relationship(model = "ComputedCollectionChild", local_keys = ["tenant", "slug"], remote_keys = ["tenant", "slug"]))]
    children: RelatedMany<ComputedCollectionChild>,
    #[sqlmodel(relationship(
        model = "ComputedCollectionChild", many_to_many,
        link_table(table = "computed_collection_links", local_columns = ["parent_tenant", "parent_slug"], remote_columns = ["child_id"])
    ))]
    linked: RelatedMany<ComputedCollectionChild>,
}

#[test]
fn computed_collection_fields_survive_native_batches_with_unflushed_children() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE computed_collection_children (id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, slug TEXT COLLATE NOCASE NOT NULL)",
            "CREATE TABLE computed_collection_links (parent_tenant INTEGER NOT NULL, parent_slug TEXT COLLATE NOCASE NOT NULL, child_id INTEGER NOT NULL REFERENCES computed_collection_children(id))",
            "INSERT INTO computed_collection_children VALUES (1, 7, 'Alpha')",
            "INSERT INTO computed_collection_links VALUES (7, 'aLpHa', 1)",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        session.add(&ComputedCollectionChild {
            id: 2,
            tenant: 7,
            slug: "Needle".into(),
            computed_label: "pending Rust value".into(),
        });
        let mut parents: Vec<_> = (0..1001)
            .map(|index| ComputedCollectionParent {
                tenant: 7,
                slug: match index {
                    0 => "ALPHA".into(),
                    1000 => "NEEDLE".into(),
                    _ => format!("missing-{index}"),
                },
                children: RelatedMany::with_key_columns(&["tenant", "slug"], &["tenant", "slug"]),
                linked: RelatedMany::with_link_table(COMPUTED_COLLECTION_LINK),
            })
            .collect();
        assert_eq!(ok(session.load_one_to_many(
            &cx, &mut parents, |parent| &mut parent.children,
            |parent| Value::Array(parent.primary_key_value()),
        ).await), 2);
        let stored = parents[0].children.get().unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].id, 1);
        assert!(stored[0].computed_label.is_empty());
        assert!(parents[1..1000].iter().all(|parent| parent.children.is_loaded() && parent.children.is_empty()));
        let pending = parents[1000].children.get().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, 2);
        assert_eq!(pending[0].computed_label, "pending Rust value");

        assert_eq!(ok(session.load_many_to_many_pk(
            &cx, &mut parents, |parent| &mut parent.linked,
            Model::primary_key_value, &COMPUTED_COLLECTION_LINK,
        ).await), 1);
        let linked = parents[0].linked.get().unwrap();
        assert_eq!(linked.len(), 1);
        assert_eq!(linked[0].id, 1);
        assert!(linked[0].computed_label.is_empty());
        assert!(parents[1..].iter().all(|parent| parent.linked.is_loaded() && parent.linked.is_empty()));
        assert_eq!(session.pending_new_count(), 1);
        assert!(!session.in_transaction(), "collection reads must not flush pending values");
        let stored = ok(session.connection().query(&cx, "SELECT id FROM computed_collection_children", &[]).await);
        assert_eq!(stored.len(), 1);
        ok(session.rollback(&cx).await);
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "mapped_owner_bases", inheritance = "joined")]
struct MappedOwnerBase {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    owner_code: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "mapped_owners", inherits = "MappedOwnerBase")]
struct MappedOwner {
    #[sqlmodel(parent)]
    base: MappedOwnerBase,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    tenant: i64,
    #[sqlmodel(relationship(
        model = "MappedTag", many_to_many,
        local_keys = ["owner_code", "tenant"], remote_keys = ["tag_code", "tenant"],
        link_table(table = "main.mapped_associations", local_columns = ["owner_code", "tenant"], remote_columns = ["tag_code", "tenant"])
    ))]
    tags: RelatedMany<MappedTag>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "mapped_tag_bases", inheritance = "joined")]
struct MappedTagBase {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    tag_code: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "mapped_tags", inherits = "MappedTagBase")]
struct MappedTag {
    #[sqlmodel(parent)]
    base: MappedTagBase,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    tenant: i64,
    label: String,
}

#[test]
fn bulk_insert_returning_hydrates_both_joined_tables_and_rolls_them_back() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE mapped_tag_bases (id INTEGER PRIMARY KEY, tag_code TEXT NOT NULL)",
            "CREATE TABLE mapped_tags (id INTEGER PRIMARY KEY REFERENCES mapped_tag_bases(id), tenant INTEGER NOT NULL, label TEXT NOT NULL)",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut session = Session::new(connection);
        let inputs = [(None, "first"), (Some(87), "explicit")].map(|(id, label)| MappedTag {
            base: MappedTagBase { id, tag_code: format!("code-{label}") },
            id,
            tenant: 9,
            label: label.into(),
        });
        let result = ok(session.bulk_insert_returning_with_batch_size(&cx, &inputs, 1).await);
        assert_eq!(result.len(), 2);
        for (row, id, label) in [(&result[0], 1, "first"), (&result[1], 87, "explicit")] {
            assert_eq!((row.id, row.base.id), (Some(id), Some(id)));
            assert_eq!(row.base.tag_code, format!("code-{label}"));
            assert_eq!((row.tenant, row.label.as_str()), (9, label));
        }
        ok(session.rollback(&cx).await);
        for table in ["mapped_tag_bases", "mapped_tags"] {
            let count = ok(session.connection().query_one(&cx, &format!("SELECT count(*) AS n FROM {table}"), &[]).await)
                .unwrap().get_named::<i64>("n").unwrap();
            assert_eq!(count, 0);
        }
    });
}

const MAPPED_ASSOCIATIONS: LinkTableInfo = LinkTableInfo::composite(
    "main.mapped_associations",
    &["owner_code", "tenant"],
    &["tag_code", "tenant"],
);

async fn mapped_association_fixture(
    cx: &Cx,
) -> (Session<SqliteConnection>, Vec<MappedOwner>, Vec<MappedTag>) {
    let connection = SqliteConnection::open_memory().unwrap();
    for sql in [
        "CREATE TABLE mapped_owner_bases (id INTEGER PRIMARY KEY, owner_code TEXT COLLATE NOCASE NOT NULL)",
        "CREATE TABLE mapped_owners (id INTEGER PRIMARY KEY REFERENCES mapped_owner_bases(id), tenant INTEGER NOT NULL)",
        "CREATE TABLE mapped_tag_bases (id INTEGER PRIMARY KEY, tag_code TEXT COLLATE NOCASE NOT NULL)",
        "CREATE TABLE mapped_tags (id INTEGER PRIMARY KEY REFERENCES mapped_tag_bases(id), tenant INTEGER NOT NULL, label TEXT NOT NULL)",
        "CREATE TABLE main.mapped_associations (owner_code TEXT COLLATE NOCASE NOT NULL, tenant INTEGER NOT NULL, tag_code TEXT COLLATE NOCASE NOT NULL, PRIMARY KEY (owner_code, tenant, tag_code))",
        "INSERT INTO mapped_owner_bases VALUES (1, 'Alpha'), (2, 'ALPHA'), (3, 'empty')",
        "INSERT INTO mapped_owners VALUES (1, 10), (2, 20), (3, 10)",
        "INSERT INTO mapped_tag_bases VALUES (11, 'red'), (12, 'RED'), (13, 'blue')",
        "INSERT INTO mapped_tags VALUES (11, 10, 'first tenant'), (12, 20, 'second tenant'), (13, 10, 'extra')",
        "INSERT INTO main.mapped_associations VALUES ('alpha', 10, 'RED'), ('aLpHa', 20, 'red')",
    ] {
        ok(connection.execute(cx, sql, &[]).await);
    }
    let owners = ok(sqlmodel::select!(MappedOwner)
        .order_by(OrderBy::asc(Expr::qualified(MappedOwner::TABLE_NAME, "id")))
        .all(cx, &connection)
        .await);
    let tags = ok(sqlmodel::select!(MappedTag)
        .order_by(OrderBy::asc(Expr::qualified(MappedTag::TABLE_NAME, "id")))
        .all(cx, &connection)
        .await);
    (Session::new(connection), owners, tags)
}

#[test]
fn bulk_update_returning_hydrates_joined_fields_and_expires_tracked_base() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let (mut session, _, tags) = mapped_association_fixture(&cx).await;
        let original = ok(session.get::<MappedTagBase>(&cx, 11_i64).await).unwrap();
        let mut changed = tags[0].clone();
        changed.base.tag_code = "changed base".into();
        changed.label = "changed child".into();
        let returned = ok(session.bulk_update_returning(&cx, &[changed]).await);
        assert_eq!(returned.len(), 1);
        assert_eq!((returned[0].id, returned[0].base.id), (Some(11), Some(11)));
        assert_eq!(returned[0].base.tag_code, "changed base");
        assert_eq!(returned[0].label, "changed child");
        assert!(session.is_expired(&original));
        assert_eq!(
            ok(session.get::<MappedTagBase>(&cx, 11_i64).await)
                .unwrap()
                .tag_code,
            "changed base"
        );
        ok(session.rollback(&cx).await);
        let restored = ok(session.get::<MappedTag>(&cx, 11_i64).await).unwrap();
        assert_eq!(
            (restored.base.tag_code, restored.label),
            ("red".into(), "first tenant".into())
        );
    });
}

#[test]
fn inherited_alternate_associations_load_reset_and_write_the_declared_keys() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let (mut session, mut owners, tags) = mapped_association_fixture(&cx).await;
        assert_eq!(owners[0].tags.local_columns(), &["owner_code", "tenant"]);
        assert_eq!(owners[0].tags.link_remote_columns(), &["tag_code", "tenant"]);
        assert_eq!(ok(session.load_many_to_many_pk(
            &cx, &mut owners, |owner| &mut owner.tags, Model::primary_key_value, &MAPPED_ASSOCIATIONS,
        ).await), 2);
        assert_eq!(owners[0].tags.get().unwrap()[0].id, Some(11));
        assert_eq!(owners[1].tags.get().unwrap()[0].id, Some(12));
        assert!(owners[2].tags.is_loaded() && owners[2].tags.is_empty());
        assert_eq!(owners[0].tags.parent_pk(), Some(&Value::BigInt(1)));
        assert_eq!(session.tracked_count(), 2, "track actual IDs, not alternate lookup tuples");

        let eager = ok(sqlmodel::select!(MappedOwner)
            .eager(EagerLoader::new().include("tags"))
            .order_by(OrderBy::asc(Expr::qualified(MappedOwner::TABLE_NAME, "id")))
            .limit(3).all_eager(&cx, session.connection()).await);
        assert_eq!(eager.iter().map(|owner| owner.tags.get().unwrap().iter().map(|tag| tag.id).collect::<Vec<_>>()).collect::<Vec<_>>(),
            vec![vec![Some(11)], vec![Some(12)], vec![]]);
        owners = eager;
        for owner in &mut owners {
            owner.tags.reset();
            assert_eq!(owner.tags.link_remote_columns(), &["tag_code", "tenant"]);
        }
        assert_eq!(ok(session.load_many_to_many_pk(
            &cx, &mut owners, |owner| &mut owner.tags, Model::primary_key_value, &MAPPED_ASSOCIATIONS,
        ).await), 2);

        // Manually created collections recover unambiguous derive metadata too.
        owners[0].tags = RelatedMany::with_link_table(MAPPED_ASSOCIATIONS);
        let mut blue = tags[2].clone();
        owners[0].tags.link(&blue);
        blue.base.tag_code = "edited after queueing".into();
        assert_ne!(owners[0].tags.pending_changes_for_columns(&["tag_code", "tenant"], Dialect::Sqlite).unwrap()[0].1[0], Value::from(blue.base.tag_code.clone()));
        assert_eq!(owners[0].tags.pending_links(), [vec![Value::BigInt(13)]]);
        assert_eq!(ok(session.flush_related_many_pk(
            &cx, &mut owners, |owner| &mut owner.tags, Model::primary_key_value, &MAPPED_ASSOCIATIONS,
        ).await), 1);
        assert!(!owners[0].tags.has_pending_ops());
        assert!(!owners[0].tags.is_loaded());
        let rows = ok(session.connection().query(&cx,
            "SELECT owner_code, tenant, tag_code FROM main.mapped_associations WHERE tag_code = 'blue'", &[],
        ).await);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<String>("owner_code").unwrap(), "Alpha");
        assert_eq!(rows[0].get_named::<i64>("tenant").unwrap(), 10);

        assert_eq!(ok(session.load_many_to_many_pk(
            &cx, &mut owners, |owner| &mut owner.tags, Model::primary_key_value, &MAPPED_ASSOCIATIONS,
        ).await), 2);
        owners[0].tags.unlink(&tags[2]);
        assert_eq!(ok(session.flush_related_many_pk(
            &cx, &mut owners, |owner| &mut owner.tags, Model::primary_key_value, &MAPPED_ASSOCIATIONS,
        ).await), 1);
        ok(session.commit(&cx).await);
        let remaining = ok(session.connection().query(&cx,
            "SELECT tenant FROM main.mapped_associations ORDER BY tenant", &[],
        ).await);
        assert_eq!(remaining.iter().map(|row| row.get_named::<i64>("tenant").unwrap()).collect::<Vec<_>>(), [10, 20]);
    });
}

#[test]
fn association_flush_retains_the_batch_when_triggers_reverse_or_suppress_membership() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for (link, trigger, expected) in [
            (true, "CREATE TRIGGER refuse BEFORE INSERT ON mapped_associations WHEN NEW.owner_code='empty' BEGIN SELECT RAISE(IGNORE); END", "affected 0"),
            (true, "CREATE TRIGGER refuse AFTER INSERT ON mapped_associations WHEN NEW.owner_code='empty' BEGIN DELETE FROM mapped_associations WHERE owner_code=NEW.owner_code AND tenant=NEW.tenant AND tag_code=NEW.tag_code; END", "absent after INSERT"),
            (false, "CREATE TRIGGER refuse BEFORE DELETE ON mapped_associations WHEN OLD.tenant=20 BEGIN SELECT RAISE(IGNORE); END", "still present after DELETE"),
            (false, "CREATE TRIGGER refuse AFTER DELETE ON mapped_associations WHEN OLD.tenant=20 BEGIN INSERT INTO mapped_associations VALUES (OLD.owner_code,OLD.tenant,OLD.tag_code); END", "still present after DELETE"),
        ] {
            let (mut session, mut owners, tags) = mapped_association_fixture(&cx).await;
            ok(session.connection().execute(&cx, trigger, &[]).await);
            owners[0].tags.link(&tags[2]);
            let victim = if link { 2 } else { 1 };
            if link {
                owners[victim].tags.link(&tags[2]);
            } else {
                owners[victim].tags.unlink(&tags[1]);
            }
            let result = session.flush_related_many_pk(
                &cx, &mut owners, |owner| &mut owner.tags, Model::primary_key_value, &MAPPED_ASSOCIATIONS,
            ).await;
            assert!(matches!(result, Outcome::Err(Error::Custom(ref message)) if message.contains(expected)), "{result:?}");
            assert!(owners[0].tags.has_pending_ops() && owners[victim].tags.has_pending_ops());
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback(&cx).await);
            let rows = ok(session.connection().query(&cx,
                "SELECT owner_code FROM main.mapped_associations WHERE tag_code='blue'", &[],
            ).await);
            assert!(rows.is_empty(), "rollback must undo the acknowledged prefix");
            ok(session.connection().execute(&cx, "DROP TRIGGER refuse", &[]).await);
            assert_eq!(ok(session.flush_related_many_pk(
                &cx, &mut owners, |owner| &mut owner.tags, Model::primary_key_value, &MAPPED_ASSOCIATIONS,
            ).await), 2);
            ok(session.commit(&cx).await);
            assert!(!owners[0].tags.has_pending_ops() && !owners[victim].tags.has_pending_ops());
            if link {
                ok(session.connection().execute(&cx,
                    "CREATE TRIGGER ignore_duplicate BEFORE INSERT ON mapped_associations WHEN EXISTS (SELECT 1 FROM mapped_associations WHERE owner_code=NEW.owner_code AND tenant=NEW.tenant AND tag_code=NEW.tag_code) BEGIN SELECT RAISE(IGNORE); END", &[],
                ).await);
                owners[victim].tags.link(&tags[2]);
                assert_eq!(ok(session.flush_related_many_pk(
                    &cx, &mut owners, |owner| &mut owner.tags, Model::primary_key_value, &MAPPED_ASSOCIATIONS,
                ).await), 1, "an ignored INSERT may confirm existing membership");
            } else {
                owners[victim].tags.unlink(&tags[1]);
                assert_eq!(ok(session.flush_related_many_pk(
                    &cx, &mut owners, |owner| &mut owner.tags, Model::primary_key_value, &MAPPED_ASSOCIATIONS,
                ).await), 1, "an already absent association is a successful unlink");
            }
        }
    });
}

#[test]
fn mapped_association_preflight_and_failed_flush_retain_every_pending_snapshot() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let (mut session, mut owners, tags) = mapped_association_fixture(&cx).await;
        for invalid in [vec![], vec![Value::BigInt(2); 3]] {
            assert!(matches!(
                session
                    .load_many_to_many_pk(
                        &cx,
                        &mut owners,
                        |owner| &mut owner.tags,
                        |owner| if owner.id == Some(2) {
                            invalid.clone()
                        } else {
                            owner.primary_key_value()
                        },
                        &MAPPED_ASSOCIATIONS,
                    )
                    .await,
                Outcome::Err(_)
            ));
            assert!(owners.iter().all(|owner| !owner.tags.is_loaded()));
            assert_eq!(owners[0].tags.parent_pk(), Some(&Value::BigInt(1)));
            assert_eq!(owners[1].tags.parent_pk(), Some(&Value::BigInt(2)));
            assert_eq!(
                session.tracked_count(),
                0,
                "invalid callback must not enroll a valid prefix"
            );
        }
        // Existing callers that supplied the link-local tuple remain valid,
        // even though this model's actual primary key has only one component.
        let mut legacy = owners.clone();
        assert_eq!(
            ok(session
                .load_many_to_many_pk(
                    &cx,
                    &mut legacy,
                    |owner| &mut owner.tags,
                    |owner| vec![
                        Value::from(owner.base.owner_code.clone()),
                        Value::BigInt(owner.tenant)
                    ],
                    &MAPPED_ASSOCIATIONS,
                )
                .await),
            2
        );
        assert_eq!(legacy[0].tags.get().unwrap()[0].id, Some(11));
        owners[0].tags.link(&tags[2]);
        owners[1].tags.link(&tags[2]); // A shared tenant column cannot name both 20 and 10.
        let before = ok(session
            .connection()
            .query_one(&cx, "SELECT total_changes() AS changes", &[])
            .await)
        .unwrap()
        .get_named::<i64>("changes")
        .unwrap();
        assert!(matches!(
            session
                .flush_related_many_pk(
                    &cx,
                    &mut owners,
                    |owner| &mut owner.tags,
                    Model::primary_key_value,
                    &MAPPED_ASSOCIATIONS,
                )
                .await,
            Outcome::Err(_)
        ));
        assert!(
            !session.in_transaction(),
            "invalid suffix must reject before BEGIN or a valid prefix write"
        );
        let after = ok(session
            .connection()
            .query_one(&cx, "SELECT total_changes() AS changes", &[])
            .await)
        .unwrap()
        .get_named::<i64>("changes")
        .unwrap();
        assert_eq!(before, after);
        assert!(
            owners[..2]
                .iter()
                .all(|owner| owner.tags.pending_links() == [vec![Value::BigInt(13)]])
        );
        let _ = owners[1].tags.take_pending_links();

        let mut transient = tags[2].clone();
        transient.id = None;
        transient.base.id = None;
        owners[1].tags.link(&transient);
        assert!(matches!(
            session
                .flush_related_many_pk(
                    &cx,
                    &mut owners,
                    |owner| &mut owner.tags,
                    Model::primary_key_value,
                    &MAPPED_ASSOCIATIONS,
                )
                .await,
            Outcome::Err(_)
        ));
        assert!(!session.in_transaction());
        assert_eq!(owners[0].tags.pending_links(), [vec![Value::BigInt(13)]]);
        assert_eq!(owners[1].tags.pending_links(), [vec![Value::Null]]);
        let _ = owners[1].tags.take_pending_links();

        // The first INSERT succeeds; the second hits an already-existing link.
        owners[0].tags.link(&tags[0]);
        assert!(matches!(
            session
                .flush_related_many_pk(
                    &cx,
                    &mut owners,
                    |owner| &mut owner.tags,
                    Model::primary_key_value,
                    &MAPPED_ASSOCIATIONS,
                )
                .await,
            Outcome::Err(_)
        ));
        let expected = vec![vec![Value::BigInt(13)], vec![Value::BigInt(11)]];
        assert_eq!(owners[0].tags.pending_links(), expected);
        assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
        ok(session.rollback(&cx).await);
        assert_eq!(owners[0].tags.pending_links(), expected);
        let rows = ok(session
            .connection()
            .query(
                &cx,
                "SELECT tag_code FROM main.mapped_associations WHERE tenant = 10",
                &[],
            )
            .await);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<String>("tag_code").unwrap(), "RED");
        let snapshot = owners[0]
            .tags
            .pending_changes_for_columns(&["tag_code", "tenant"], Dialect::Sqlite)
            .unwrap();
        assert_eq!(snapshot[0].1, [Value::from("blue"), Value::BigInt(10)]);
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "permuted_children")]
struct PermutedAssociationChild {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    number: i64,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "permuted_owners")]
struct PermutedAssociationOwner {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    number: i64,
    #[sqlmodel(relationship(
        model = "PermutedAssociationChild", many_to_many,
        local_keys = ["number", "tenant"], remote_keys = ["number", "tenant"],
        link_table(table = "main.permuted_links", local_columns = ["owner_number", "owner_tenant"], remote_columns = ["child_number", "child_tenant"])
    ))]
    children: RelatedMany<PermutedAssociationChild>,
}

#[test]
fn association_primary_key_permutations_preserve_tenant_boundaries() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        for sql in [
            "CREATE TABLE permuted_owners (tenant INTEGER, number INTEGER, PRIMARY KEY (tenant, number))",
            "CREATE TABLE permuted_children (tenant INTEGER, number INTEGER, PRIMARY KEY (tenant, number))",
            "CREATE TABLE main.permuted_links (owner_number INTEGER, owner_tenant INTEGER, child_number INTEGER, child_tenant INTEGER, PRIMARY KEY (owner_number, owner_tenant, child_number, child_tenant))",
            "INSERT INTO permuted_owners VALUES (1, 7), (2, 7)",
            "INSERT INTO permuted_children VALUES (1, 9), (2, 9), (1, 10)",
            "INSERT INTO main.permuted_links VALUES (7, 1, 9, 1), (7, 2, 9, 2)",
        ] {
            ok(connection.execute(&cx, sql, &[]).await);
        }
        let mut owners = ok(sqlmodel::select!(PermutedAssociationOwner)
            .order_by(OrderBy::asc(Expr::col("tenant"))).all(&cx, &connection).await);
        let link = PermutedAssociationOwner::RELATIONSHIPS[0].link_table.unwrap();
        let mut session = Session::new(connection);
        assert_eq!(ok(session.load_many_to_many_pk(
            &cx, &mut owners, |owner| &mut owner.children, Model::primary_key_value, &link,
        ).await), 2);
        assert_eq!(owners[0].children.get().unwrap()[0].primary_key_value(), [Value::BigInt(1), Value::BigInt(9)]);
        assert_eq!(owners[1].children.get().unwrap()[0].primary_key_value(), [Value::BigInt(2), Value::BigInt(9)]);
        let child = PermutedAssociationChild { tenant: 1, number: 10 };
        owners[0].children.link(&child);
        assert_eq!(ok(session.flush_related_many_pk(
            &cx, &mut owners, |owner| &mut owner.children, Model::primary_key_value, &link,
        ).await), 1);
        let row = ok(session.connection().query_one(&cx,
            "SELECT owner_number, owner_tenant, child_number, child_tenant FROM main.permuted_links WHERE child_number = 10", &[],
        ).await).unwrap();
        assert_eq!(row.get_named::<i64>("owner_number").unwrap(), 7);
        assert_eq!(row.get_named::<i64>("owner_tenant").unwrap(), 1);
        assert_eq!(row.get_named::<i64>("child_number").unwrap(), 10);
        assert_eq!(row.get_named::<i64>("child_tenant").unwrap(), 1);
        owners[0].children.unlink(&child);
        assert_eq!(ok(session.flush_related_many_pk(
            &cx, &mut owners, |owner| &mut owner.children, Model::primary_key_value, &link,
        ).await), 1);
        ok(session.commit(&cx).await);
        let rows = ok(session.connection().query(&cx, "SELECT child_tenant FROM main.permuted_links ORDER BY child_tenant", &[]).await);
        assert_eq!(rows.iter().map(|row| row.get_named::<i64>("child_tenant").unwrap()).collect::<Vec<_>>(), [1, 2]);
    });
}

#[test]
fn trigger_removed_generated_inserts_cannot_publish_a_missing_identity() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for (case, trigger) in [
            ("deleted", "CREATE TRIGGER alter_insert AFTER INSERT ON acknowledged_inserts WHEN NEW.label='victim' BEGIN DELETE FROM acknowledged_inserts WHERE id=NEW.id; END"),
            ("rekeyed", "CREATE TRIGGER alter_insert AFTER INSERT ON acknowledged_inserts WHEN NEW.label='victim' BEGIN UPDATE acknowledged_inserts SET id=id+100 WHERE id=NEW.id; END"),
        ] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE acknowledged_inserts (id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL)",
                "INSERT INTO acknowledged_inserts VALUES (41, 'durable')",
                trigger,
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::new(connection);
            let prefix = session.add(&AcknowledgedInsert { id: None, label: "prefix".into() });
            ok(session.flush(&cx).await);
            assert_eq!(session.tracked::<AcknowledgedInsert>(&prefix).unwrap().id, Some(42));
            let victim = session.add(&AcknowledgedInsert { id: None, label: "victim".into() });
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)), "{case}");
            assert_eq!(session.pending_new_count(), 1);
            assert_eq!(session.tracked::<AcknowledgedInsert>(&victim).unwrap().id, Some(43));
            assert_eq!(session.tracked::<AcknowledgedInsert>(&prefix).unwrap().label, "prefix");
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback(&cx).await);
            assert!(session.tracked::<AcknowledgedInsert>(&prefix).is_none());
            assert!(session.tracked::<AcknowledgedInsert>(&victim).is_none());
            let rows = ok(session.connection().query(&cx,
                "SELECT id, label FROM acknowledged_inserts ORDER BY id", &[],
            ).await);
            assert_eq!(rows.len(), 1, "rollback must remove the successful prefix and trigger effects: {case}");
            assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 41);
            assert_eq!(rows[0].get_named::<String>("label").unwrap(), "durable");
        }
    });
}

#[test]
fn sqlite_returning_can_acknowledge_a_generated_zero_primary_key() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let connection = SqliteConnection::open_memory().unwrap();
        ok(connection
            .execute(
                &cx,
                "CREATE TABLE acknowledged_inserts (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
                &[],
            )
            .await);
        ok(connection
            .execute(
                &cx,
                "INSERT INTO acknowledged_inserts VALUES (-1, 'negative seed')",
                &[],
            )
            .await);
        let mut session = Session::new(connection);
        let token = session.add(&AcknowledgedInsert {
            id: None,
            label: "zero".into(),
        });
        ok(session.flush(&cx).await);
        assert_eq!(
            session.tracked::<AcknowledgedInsert>(&token).unwrap().id,
            Some(0)
        );
        ok(session.commit(&cx).await);
        let row = ok(session.get::<AcknowledgedInsert>(&cx, 0_i64).await).unwrap();
        assert_eq!(row.label, "zero");
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(
    table = "main.insert_ack_composites",
    inheritance = "single",
    discriminator = "kind"
)]
struct InsertAckBase {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    code: String,
    name: String,
    kind: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(inherits = "InsertAckBase", discriminator_value = "owned")]
struct InsertAckSubtype {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    code: String,
    name: String,
}

#[test]
fn trigger_removed_or_rekeyed_updates_preserve_pending_edits_and_prefix_rollback() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for (case, trigger) in [
            ("deleted", "CREATE TRIGGER alter_update AFTER UPDATE OF name ON collated_records WHEN OLD.id='victim' BEGIN DELETE FROM collated_records WHERE id=NEW.id; END"),
            ("rekeyed", "CREATE TRIGGER alter_update AFTER UPDATE OF name ON collated_records WHEN OLD.id='victim' BEGIN UPDATE collated_records SET id=id||'_moved' WHERE id=NEW.id; END"),
        ] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE collated_records (id TEXT PRIMARY KEY NOT NULL, name TEXT NOT NULL)",
                "INSERT INTO collated_records VALUES ('first','stored first'),('victim','stored victim')",
                trigger,
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::with_config(connection, SessionConfig {
                expire_on_commit: false,
                ..SessionConfig::default()
            });
            let first = ok(session.get::<CollatedRecord>(&cx, "first").await).unwrap();
            let victim = ok(session.get::<CollatedRecord>(&cx, "victim").await).unwrap();
            let mut changed_first = first.clone();
            let mut changed_victim = victim.clone();
            changed_first.name = "acknowledged prefix".into();
            changed_victim.name = "unverified suffix".into();
            session.mark_dirty(&changed_first);
            session.mark_dirty(&changed_victim);

            assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                if message.contains("expected one surviving typed row")), "{case}");
            assert_eq!(session.pending_dirty_count(), 2);
            assert!(!session.is_modified(&changed_first));
            assert!(session.is_modified(&changed_victim));
            let affected = ok(session.connection().query_one(&cx,
                "SELECT changes() AS affected", &[],
            ).await).unwrap();
            assert_eq!(affected.get_named::<i64>("affected").unwrap(), 1, "the final UPDATE was acknowledged: {case}");
            let stored_prefix = ok(session.connection().query_one(&cx,
                "SELECT name FROM collated_records WHERE id='first'", &[],
            ).await).unwrap();
            assert_eq!(stored_prefix.get_named::<String>("name").unwrap(), changed_first.name);
            assert!(ok(session.connection().query(&cx,
                "SELECT id FROM collated_records WHERE id='victim'", &[],
            ).await).is_empty(), "the trigger removed the original identity: {case}");
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));

            ok(session.rollback(&cx).await);
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(ok(session.get::<CollatedRecord>(&cx, "first").await), Some(first));
            assert_eq!(ok(session.get::<CollatedRecord>(&cx, "victim").await), Some(victim));
            assert!(ok(session.connection().query(&cx,
                "SELECT id FROM collated_records WHERE id='victim_moved'", &[],
            ).await).is_empty());
        }
    });
}

#[test]
fn update_verification_uses_complete_native_keys_namespaces_and_subtype_ownership() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for (case, trigger) in [
            ("normal", None),
            ("deleted", Some("CREATE TRIGGER main.alter_update AFTER UPDATE OF name ON insert_ack_composites WHEN NEW.tenant=7 BEGIN DELETE FROM insert_ack_composites WHERE tenant=NEW.tenant AND code=NEW.code; END")),
            ("rekeyed", Some("CREATE TRIGGER main.alter_update AFTER UPDATE OF name ON insert_ack_composites WHEN NEW.tenant=7 BEGIN UPDATE insert_ack_composites SET code=code||'_moved' WHERE tenant=NEW.tenant AND code=NEW.code; END")),
            ("reclassified", Some("CREATE TRIGGER main.alter_update AFTER UPDATE OF name ON insert_ack_composites WHEN NEW.tenant=7 BEGIN UPDATE insert_ack_composites SET kind='other' WHERE tenant=NEW.tenant AND code=NEW.code; END")),
            ("native alias", Some("CREATE TRIGGER main.alter_update AFTER UPDATE OF name ON insert_ack_composites WHEN NEW.tenant=7 BEGIN UPDATE insert_ack_composites SET code=upper(code) WHERE tenant=NEW.tenant AND code=NEW.code; END")),
        ] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE main.insert_ack_composites (tenant INTEGER, code TEXT COLLATE NOCASE, name TEXT, kind TEXT, PRIMARY KEY (tenant,code))",
                "INSERT INTO main.insert_ack_composites VALUES (7,'alpha','stored','owned'),(9,'alpha','other tenant','owned')",
                "CREATE TEMP TABLE insert_ack_composites (tenant INTEGER, code TEXT, name TEXT, kind TEXT)",
                "INSERT INTO temp.insert_ack_composites VALUES (7,'alpha','shadow','owned')",
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            if let Some(trigger) = trigger {
                ok(connection.execute(&cx, trigger, &[]).await);
            }
            let mut session = Session::with_config(connection, SessionConfig {
                expire_on_commit: false,
                ..SessionConfig::default()
            });
            let key = [Value::BigInt(7), Value::from("alpha")];
            let mut model = ok(session.get_by_pk::<InsertAckSubtype>(&cx, &key).await).unwrap();
            model.name = "requested".into();
            session.mark_dirty(&model);
            let result = session.flush(&cx).await;
            if matches!(case, "normal" | "native alias") {
                ok(result);
                assert_eq!(session.pending_dirty_count(), 0);
                assert!(!session.is_modified(&model));
                let stored = ok(session.connection().query_one(&cx,
                    "SELECT code,name,kind FROM main.insert_ack_composites WHERE tenant=7", &[],
                ).await).unwrap();
                assert_eq!(stored.get_named::<String>("code").unwrap(), if case == "native alias" { "ALPHA" } else { "alpha" });
                assert_eq!(stored.get_named::<String>("name").unwrap(), "requested");
                assert_eq!(stored.get_named::<String>("kind").unwrap(), "owned");
            } else {
                assert!(matches!(result, Outcome::Err(Error::Custom(message))
                    if message.contains("expected one surviving typed row")), "{case}");
                assert_eq!(session.pending_dirty_count(), 1);
                assert!(session.is_modified(&model));
                assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                    if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            }
            ok(session.rollback(&cx).await);
            let restored = ok(session.get_by_pk::<InsertAckSubtype>(&cx, &key).await).unwrap();
            assert_eq!(restored.code, "alpha");
            assert_eq!(restored.name, "stored");
            let untouched = ok(session.connection().query_one(&cx,
                "SELECT name FROM main.insert_ack_composites WHERE tenant=9", &[],
            ).await).unwrap();
            assert_eq!(untouched.get_named::<String>("name").unwrap(), "other tenant");
            let shadow = ok(session.connection().query_one(&cx,
                "SELECT name FROM temp.insert_ack_composites", &[],
            ).await).unwrap();
            assert_eq!(shadow.get_named::<String>("name").unwrap(), "shadow");
        }
    });
}

#[test]
fn joined_updates_verify_both_rows_after_the_final_physical_acknowledgement() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for (case, edit_parent, edit_child, trigger) in [
            ("parent-only removes child", true, false, "CREATE TRIGGER alter_update AFTER UPDATE OF tag_code ON mapped_tag_bases WHEN NEW.id=1 BEGIN DELETE FROM mapped_tags WHERE id=NEW.id; END"),
            ("child-only removes parent", false, true, "CREATE TRIGGER alter_update AFTER UPDATE OF label ON mapped_tags WHEN NEW.id=1 BEGIN DELETE FROM mapped_tag_bases WHERE id=NEW.id; END"),
            ("child-only rekeys parent", false, true, "CREATE TRIGGER alter_update AFTER UPDATE OF label ON mapped_tags WHEN NEW.id=1 BEGIN UPDATE mapped_tag_bases SET id=101 WHERE id=NEW.id; END"),
            ("both removes parent last", true, true, "CREATE TRIGGER alter_update AFTER UPDATE OF label ON mapped_tags WHEN NEW.id=1 BEGIN DELETE FROM mapped_tag_bases WHERE id=NEW.id; END"),
        ] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE mapped_tag_bases (id INTEGER PRIMARY KEY, tag_code TEXT NOT NULL)",
                "CREATE TABLE mapped_tags (id INTEGER PRIMARY KEY REFERENCES mapped_tag_bases(id) ON DELETE CASCADE ON UPDATE CASCADE, tenant INTEGER NOT NULL, label TEXT NOT NULL)",
                "INSERT INTO mapped_tag_bases VALUES (1,'red'),(2,'blue')",
                "INSERT INTO mapped_tags VALUES (1,7,'stored'),(2,9,'unrelated')",
                trigger,
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::with_config(connection, SessionConfig {
                expire_on_commit: false,
                ..SessionConfig::default()
            });
            let mut model = ok(session.get::<MappedTag>(&cx, 1_i64).await).unwrap();
            if edit_parent {
                model.base.tag_code = "requested code".into();
            }
            if edit_child {
                model.label = "requested label".into();
            }
            session.mark_dirty(&model);
            assert!(matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                if message.contains("no longer has both its child and parent")), "{case}");
            assert_eq!(session.pending_dirty_count(), 1);
            assert!(session.is_modified(&model));
            let affected = ok(session.connection().query_one(&cx,
                "SELECT changes() AS affected", &[],
            ).await).unwrap();
            assert_eq!(affected.get_named::<i64>("affected").unwrap(), 1, "{case}");
            assert!(ok(session.connection().query(&cx,
                "SELECT mapped_tags.id FROM mapped_tags JOIN mapped_tag_bases ON mapped_tag_bases.id=mapped_tags.id WHERE mapped_tags.id=1", &[],
            ).await).is_empty(), "the typed identity disappeared after its final UPDATE: {case}");
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
            ok(session.rollback(&cx).await);
            let restored = ok(session.get::<MappedTag>(&cx, 1_i64).await).unwrap();
            assert_eq!(restored.id, Some(1));
            assert_eq!(restored.base.id, Some(1));
            assert_eq!(restored.base.tag_code, "red");
            assert_eq!(restored.label, "stored");
            let unrelated = ok(session.get::<MappedTag>(&cx, 2_i64).await).unwrap();
            assert_eq!(unrelated.base.tag_code, "blue");
            assert_eq!(unrelated.label, "unrelated");
            assert!(ok(session.connection().query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
        }
    });
}

#[test]
fn explicit_insert_verification_uses_complete_native_keys_and_subtype_ownership() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for (case, trigger) in [
            ("ignored", "CREATE TRIGGER main.alter_insert BEFORE INSERT ON insert_ack_composites WHEN NEW.name='victim' BEGIN SELECT RAISE(IGNORE); END"),
            ("deleted", "CREATE TRIGGER main.alter_insert AFTER INSERT ON insert_ack_composites WHEN NEW.name='victim' BEGIN DELETE FROM insert_ack_composites WHERE tenant=NEW.tenant AND code=NEW.code; END"),
            ("rekeyed", "CREATE TRIGGER main.alter_insert AFTER INSERT ON insert_ack_composites WHEN NEW.name='victim' BEGIN UPDATE insert_ack_composites SET code=code||'_moved' WHERE tenant=NEW.tenant AND code=NEW.code; END"),
            ("reclassified", "CREATE TRIGGER main.alter_insert AFTER INSERT ON insert_ack_composites WHEN NEW.name='victim' BEGIN UPDATE insert_ack_composites SET kind='other' WHERE tenant=NEW.tenant AND code=NEW.code; END"),
            ("native alias", "CREATE TRIGGER main.alter_insert AFTER INSERT ON insert_ack_composites WHEN NEW.name='victim' BEGIN UPDATE insert_ack_composites SET code=upper(code) WHERE tenant=NEW.tenant AND code=NEW.code; END"),
        ] {
            let connection = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE main.insert_ack_composites (tenant INTEGER, code TEXT COLLATE NOCASE, name TEXT, kind TEXT, PRIMARY KEY (tenant, code))",
                "INSERT INTO main.insert_ack_composites VALUES (9, 'alpha', 'different tenant', 'owned')",
                trigger,
                "CREATE TEMP TABLE insert_ack_composites (tenant INTEGER, code TEXT, name TEXT, kind TEXT)",
                "INSERT INTO temp.insert_ack_composites VALUES (7, 'alpha', 'shadow', 'owned')",
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::new(connection);
            let prefix = session.add(&InsertAckSubtype { tenant: 1, code: "prefix".into(), name: "prefix".into() });
            ok(session.flush(&cx).await);
            let victim = session.add(&InsertAckSubtype { tenant: 7, code: "alpha".into(), name: "victim".into() });
            let result = session.flush(&cx).await;
            if case == "native alias" {
                ok(result);
                assert_eq!(session.pending_new_count(), 0);
                let row = ok(session.connection().query_one(&cx,
                    "SELECT code FROM main.insert_ack_composites WHERE tenant=7", &[],
                ).await).unwrap();
                assert_eq!(row.get_named::<String>("code").unwrap(), "ALPHA");
                ok(session.commit(&cx).await);
            } else {
                assert!(matches!(result, Outcome::Err(_)), "{case}");
                assert_eq!(session.pending_new_count(), 1);
                assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                    if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));
                ok(session.rollback(&cx).await);
                assert!(session.tracked::<InsertAckSubtype>(&prefix).is_none());
                assert!(session.tracked::<InsertAckSubtype>(&victim).is_none());
            }
            let rows = ok(session.connection().query(&cx,
                "SELECT tenant, code FROM main.insert_ack_composites ORDER BY tenant", &[],
            ).await);
            assert_eq!(rows.len(), if case == "native alias" { 3 } else { 1 }, "{case}");
            let shadow = ok(session.connection().query_one(&cx,
                "SELECT name FROM temp.insert_ack_composites", &[],
            ).await).unwrap();
            assert_eq!(shadow.get_named::<String>("name").unwrap(), "shadow");
        }
    });
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_early_targets")]
struct BoundEarlyTarget {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "bound_nodes.id")]
    region_id: Option<i64>,
    #[sqlmodel(unique)]
    code: i64,
    #[sqlmodel(relationship(model = "BoundNode", foreign_key = "region_id"))]
    region: Lazy<BoundNode>,
    #[sqlmodel(skip)]
    #[serde(skip)]
    change_code: bool,
    #[sqlmodel(skip)]
    #[serde(skip)]
    before_calls: usize,
}

impl sqlmodel_core::ModelEvents for BoundEarlyTarget {
    fn before_insert(&mut self) -> sqlmodel_core::Result<()> {
        self.before_calls += 1;
        if self.change_code {
            self.code = 30;
        }
        Ok(())
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_early_movers")]
struct BoundEarlyFieldMover {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "bound_early_targets.code")]
    owner_code: i64,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "bound_early_movers")]
struct BoundEarlyRelationshipMover {
    #[sqlmodel(primary_key)]
    id: i64,
    owner_code: i64,
    #[sqlmodel(relationship(
        model = "BoundEarlyTarget",
        local_keys = ["owner_code"],
        remote_keys = ["code"]
    ))]
    owner: Lazy<BoundEarlyTarget>,
}

#[test]
fn deferred_hooks_preserve_alternate_keys_needed_by_dirty_predelete_moves() {
    let runtime = RuntimeBuilder::current_thread().build().unwrap();
    let cx = Cx::for_testing();
    runtime.block_on(async {
        for relationship_only in [false, true] {
            let connection = bound_connection(&cx).await;
            for sql in [
                "CREATE TABLE bound_early_targets (id INTEGER PRIMARY KEY, region_id INTEGER REFERENCES bound_nodes(id), code INTEGER NOT NULL UNIQUE)",
                "CREATE TABLE bound_early_movers (id INTEGER PRIMARY KEY, owner_code INTEGER NOT NULL REFERENCES bound_early_targets(code) ON DELETE CASCADE)",
                "INSERT INTO bound_early_targets VALUES (1,NULL,10)",
                "INSERT INTO bound_early_movers VALUES (100,10)",
            ] {
                ok(connection.execute(&cx, sql, &[]).await);
            }
            let mut session = Session::new(connection);
            session.enable_model_events::<BoundEarlyTarget>();
            let old = ok(session.get::<BoundEarlyTarget>(&cx, 1_i64).await).unwrap();
            if relationship_only {
                let mut mover = ok(session
                    .get::<BoundEarlyRelationshipMover>(&cx, 100_i64)
                    .await)
                .unwrap();
                mover.owner_code = 20;
                session.mark_dirty(&mover);
            } else {
                let mut mover = ok(session
                    .get::<BoundEarlyFieldMover>(&cx, 100_i64)
                    .await)
                .unwrap();
                mover.owner_code = 20;
                session.mark_dirty(&mover);
            }
            let mut target = BoundEarlyTarget {
                id: 2,
                region_id: None,
                code: 20,
                region: Lazy::empty(),
                change_code: true,
                before_calls: 0,
            };
            let target_token = session.add(&target);
            let region_token = session.add(&BoundNode::new("early region"));
            session
                .bind_relationship::<BoundEarlyTarget, BoundNode>(
                    &target_token,
                    "region",
                    &region_token,
                    |target, region| {
                        target.region_id = region.id;
                        target.region = Lazy::from_fk(region.id.unwrap());
                        Ok(())
                    },
                )
                .unwrap();
            session.delete(&old);
            ok(session.savepoint(&cx, "early_graph").await);
            assert!(
                matches!(session.flush(&cx).await, Outcome::Err(Error::Custom(message))
                    if message.contains("cannot change planned relationship columns")),
                "relationship-only mapping: {relationship_only}"
            );
            let pending = session.tracked::<BoundEarlyTarget>(&target_token).unwrap();
            assert_eq!((pending.region_id, pending.code, pending.before_calls), (None, 20, 0));
            assert!(session.tracked::<BoundNode>(&region_token).unwrap().id.is_some());
            assert_eq!(session.pending_new_count(), 1);
            let mover = ok(session.connection().query_one(
                &cx,
                "SELECT owner_code FROM bound_early_movers WHERE id=100",
                &[],
            ).await).unwrap();
            assert_eq!(mover.get_named::<i64>("owner_code").unwrap(), 10);
            assert!(ok(session.connection().query(
                &cx,
                "SELECT id FROM bound_early_targets WHERE id=2",
                &[],
            ).await).is_empty());
            assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error))
                if error.kind == sqlmodel_core::TransactionErrorKind::RollbackRequired));

            ok(session.rollback_to(&cx, "early_graph").await);
            assert_eq!(session.pending_new_count(), 2);
            assert_eq!(session.tracked::<BoundNode>(&region_token).unwrap().id, None);
            target.change_code = false;
            assert_eq!(session.add(&target), target_token);
            ok(session.flush(&cx).await);
            let saved = session.tracked::<BoundEarlyTarget>(&target_token).unwrap();
            assert_eq!((saved.code, saved.before_calls), (20, 1));
            assert_eq!(saved.region_id, session.tracked::<BoundNode>(&region_token).unwrap().id);
            let mover = ok(session.connection().query_one(
                &cx,
                "SELECT owner_code FROM bound_early_movers WHERE id=100",
                &[],
            ).await).unwrap();
            assert_eq!(mover.get_named::<i64>("owner_code").unwrap(), 20);
            assert!(ok(session.connection().query(
                &cx,
                "SELECT id FROM bound_early_targets WHERE id=1",
                &[],
            ).await).is_empty());
            ok(session.release(&cx, "early_graph").await);
            ok(session.commit(&cx).await);
            assert!(ok(session.connection().query(&cx, "PRAGMA foreign_key_check", &[]).await).is_empty());
        }
    });
}
