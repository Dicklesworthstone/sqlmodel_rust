//! Exhaustive cancellation-injection sweeps (`bd-x6jl.2`).
//!
//! Every operation below is run once with no cancellation to discover its
//! checkpoint count `K_max` (one checkpoint per delegated connection call),
//! then once per checkpoint `k = 1..=K_max` with cancellation injected into
//! the `Cx` immediately before the k-th call. Because the injection only
//! flips the `Cx` flag, the driver's own `cancel_requested(cx)` pre-flight
//! guard is what must return `Outcome::Cancelled` — a sweep failure means a
//! checkpoint that silently proceeded, which is exactly the class of bug the
//! "cancel-correct operations" claim forbids.
//!
//! Oracles per cancelled run:
//! 1. the outcome is `Outcome::Cancelled` (never `Ok`, `Err`, or `Panicked`);
//! 2. the call log marks checkpoint `k` as `cancelled_before`;
//! 3. no `commit` runs after the cancellation point (a dropped transaction
//!    must roll back, never commit);
//! 4. unless the operation is non-atomic by design, the database state
//!    matches the oracle: `Snapshot` (equal to the pre-operation snapshot —
//!    transactional operations restore it by rollback, single-call
//!    operations never executed their mutation), `FirstKApplied` (exactly
//!    the first `k - 1` statements applied), or `AllowedExtra` (one of a
//!    documented set of partial states).
//!
//! Runs on C SQLite in memory (per the bead): every iteration gets a fresh
//! `Cx` and a fresh database, so cancellation stickiness and leftover state
//! cannot leak between checkpoints.

#![allow(clippy::result_large_err)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use asupersync::lab::{LabConfig, LabRuntime};
use asupersync::runtime::RuntimeBuilder;
use asupersync::time::{TimerDriverHandle, VirtualClock};
use asupersync::{Budget, Cx, Outcome, Time};
use serde::{Deserialize, Serialize};
use sqlmodel::Session;
use sqlmodel::prelude::*;
use sqlmodel_core::test_support::{CallRecord, CancelAt};
use sqlmodel_core::{
    Lazy, LinkTableInfo, RelatedMany, RetryPolicy, TransactionOptions, retry_transaction,
};
use sqlmodel_e2e::expect_outcome;
use sqlmodel_schema::diff::SchemaOperation;
use sqlmodel_schema::{
    Introspector, Migration, MigrationRunner, create_all, generator_for_dialect,
};
use sqlmodel_sqlite::SqliteConnection;

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

/// Simple row for builder-operation sweeps.
#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cancel_items")]
struct Item {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    name: String,
    #[sqlmodel(nullable)]
    owner: Option<i64>,
}

fn item_of(id: i64, name: &str) -> Item {
    Item {
        id: Some(id),
        name: name.to_owned(),
        owner: None,
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cancel_bound_nodes")]
struct BoundCancelNode {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(foreign_key = "e2e_cancel_bound_nodes.id")]
    parent_id: Option<i64>,
    label: String,
    #[sqlmodel(relationship(model = "BoundCancelNode", foreign_key = "parent_id"))]
    parent: Lazy<BoundCancelNode>,
}

impl BoundCancelNode {
    fn new(label: &str) -> Self {
        Self {
            id: None,
            parent_id: None,
            label: label.into(),
            parent: Lazy::empty(),
        }
    }
}

fn assign_cancel_graph_parent(
    child: &mut BoundCancelNode,
    parent: &BoundCancelNode,
) -> sqlmodel_core::Result<()> {
    let id = parent
        .id
        .ok_or_else(|| Error::Custom("missing acknowledged graph identity".into()))?;
    child.parent_id = Some(id);
    child.parent = Lazy::from_fk(id);
    Ok(())
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(
    table = "e2e_cancel_subtypes",
    inheritance = "single",
    discriminator = "kind"
)]
struct SubtypeItemBase {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    name: String,
    kind: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(inherits = "SubtypeItemBase", discriminator_value = "owned")]
struct SubtypeItem {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    name: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cancel_pending_keys")]
struct PendingKey {
    #[sqlmodel(primary_key)]
    code: String,
    label: String,
}

/// One-to-many + many-to-many fixture for session sweeps.
#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cancel_parents")]
struct Parent {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    #[sqlmodel(relationship(model = "Child", foreign_key = "parent_id"))]
    children: RelatedMany<Child>,
    #[sqlmodel(relationship(
        model = "Tag",
        many_to_many,
        link_table(
            table = "e2e_cancel_parent_tags",
            local_column = "parent_id",
            remote_column = "tag_id"
        )
    ))]
    tags: RelatedMany<Tag>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cancel_children")]
struct Child {
    #[sqlmodel(primary_key)]
    id: i64,
    title: String,
    #[sqlmodel(primary_key, foreign_key = "e2e_cancel_parents.id")]
    parent_id: i64,
    /// Many-to-one, loaded on demand through `Session::load_lazy` /
    /// `Session::load_many`.
    #[sqlmodel(relationship(model = "Parent", foreign_key = "parent_id"))]
    parent: Lazy<Parent>,
}

fn child(id: i64, parent_id: i64, title: &str) -> Child {
    Child {
        id,
        title: title.to_owned(),
        parent_id,
        parent: Lazy::from_fk(parent_id),
    }
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cancel_tags")]
struct Tag {
    #[sqlmodel(primary_key)]
    id: i64,
    label: String,
}

/// Joined-table inheritance fixture for the polymorphic sweeps. The models
/// use the bare `table` attribute on purpose: with an explicit
/// `table = "..."` the derive's joined-child inference (parse.rs) does not
/// fire and the polymorphic select rejects the model pair.
#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table, inheritance = "joined")]
struct Person {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table, inherits = "Person")]
struct Student {
    #[sqlmodel(parent)]
    person: Person,
    #[sqlmodel(primary_key)]
    id: i64,
    grade: String,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cancel_link_owners")]
struct TrackedLinkOwner {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    tenant: i64,
    #[sqlmodel(column = "owner_code", skip_insert)]
    code: String,
    #[sqlmodel(relationship(
        model = "TrackedLinkTarget", many_to_many,
        local_keys = ["owner_code", "tenant"], remote_keys = ["tenant", "target_code"],
        link_table(table = "e2e_cancel_tracked_links", local_columns = ["owner_key", "tenant"], remote_columns = ["tenant", "target_key"])
    ))]
    targets: RelatedMany<TrackedLinkTarget>,
}

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_cancel_link_targets")]
struct TrackedLinkTarget {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    tenant: i64,
    #[sqlmodel(column = "target_code")]
    code: String,
}

struct Fixture {
    ddl: Vec<&'static str>,
    seed: Vec<&'static str>,
}

fn items_fixture() -> Fixture {
    Fixture {
        ddl: vec![
            "CREATE TABLE e2e_cancel_items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, owner INTEGER)",
        ],
        seed: vec![
            "INSERT INTO e2e_cancel_items (id, name, owner) VALUES (1, 'alpha', 10)",
            "INSERT INTO e2e_cancel_items (id, name, owner) VALUES (2, 'beta', NULL)",
        ],
    }
}

fn family_fixture() -> Fixture {
    Fixture {
        ddl: vec![
            "CREATE TABLE e2e_cancel_parents (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE e2e_cancel_children (id INTEGER PRIMARY KEY, title TEXT NOT NULL, parent_id INTEGER NOT NULL REFERENCES e2e_cancel_parents(id))",
            "CREATE TABLE e2e_cancel_tags (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
            "CREATE TABLE e2e_cancel_parent_tags (parent_id INTEGER NOT NULL REFERENCES e2e_cancel_parents(id), tag_id INTEGER NOT NULL REFERENCES e2e_cancel_tags(id))",
        ],
        seed: vec![
            "INSERT INTO e2e_cancel_parents (id, name) VALUES (1, 'ann'), (2, 'bob')",
            "INSERT INTO e2e_cancel_children (id, title, parent_id) VALUES (11, 'first', 1), (12, 'second', 1), (13, 'third', 2)",
            "INSERT INTO e2e_cancel_tags (id, label) VALUES (7, 'rust'), (8, 'sql')",
            "INSERT INTO e2e_cancel_parent_tags (parent_id, tag_id) VALUES (1, 7), (1, 8)",
        ],
    }
}

fn inheritance_fixture() -> Fixture {
    Fixture {
        ddl: vec![
            "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT NOT NULL)",
            "CREATE TABLE students (id INTEGER PRIMARY KEY, grade TEXT NOT NULL)",
        ],
        seed: vec![
            "INSERT INTO people (id, name) VALUES (1, 'ada'), (2, 'bob'), (3, 'cyd')",
            "INSERT INTO students (id, grade) VALUES (2, 'A')",
        ],
    }
}

fn tracked_link_fixture() -> Fixture {
    Fixture {
        ddl: vec![
            "PRAGMA foreign_keys=ON",
            "CREATE TABLE e2e_cancel_link_owners(id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, owner_code TEXT COLLATE NOCASE NOT NULL DEFAULT 'stored-owner', UNIQUE(tenant, owner_code))",
            "CREATE TABLE e2e_cancel_link_targets(id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, target_code TEXT COLLATE NOCASE NOT NULL, UNIQUE(tenant, target_code))",
            "CREATE TABLE e2e_cancel_tracked_links(tenant INTEGER NOT NULL, owner_key TEXT NOT NULL, target_key TEXT NOT NULL, PRIMARY KEY(tenant, owner_key, target_key), FOREIGN KEY(tenant, owner_key) REFERENCES e2e_cancel_link_owners(tenant, owner_code) ON UPDATE CASCADE, FOREIGN KEY(tenant, target_key) REFERENCES e2e_cancel_link_targets(tenant, target_code) ON UPDATE CASCADE)",
            "CREATE TRIGGER normalize_tracked_link_target AFTER INSERT ON e2e_cancel_link_targets BEGIN UPDATE e2e_cancel_link_targets SET target_code=upper(NEW.target_code) WHERE id=NEW.id; END",
        ],
        seed: Vec::new(),
    }
}

async fn seeded_db(cx: &Cx, fixture: &Fixture) -> SqliteConnection {
    let conn = SqliteConnection::open_memory().expect("open :memory:");
    for sql in fixture.ddl.iter().chain(fixture.seed.iter()) {
        expect_outcome(conn.execute(cx, sql, &[]).await, "fixture statement");
    }
    conn
}

// ---------------------------------------------------------------------------
// State snapshots (the oracle's notion of "the database")
// ---------------------------------------------------------------------------

async fn items_state(cx: &Cx, conn: &SqliteConnection) -> Vec<String> {
    let rows = expect_outcome(
        conn.query(
            cx,
            "SELECT id, name, owner FROM e2e_cancel_items ORDER BY id",
            &[],
        )
        .await,
        "snapshot items",
    );
    rows.iter()
        .map(|r| {
            format!(
                "{}|{}|{:?}",
                r.get_as::<i64>(0).expect("id"),
                r.get_as::<String>(1).expect("name"),
                r.get_as::<Option<i64>>(2).expect("owner")
            )
        })
        .collect()
}

async fn snapshot_table(cx: &Cx, conn: &SqliteConnection, sql: &str) -> Vec<String> {
    expect_outcome(conn.query(cx, sql, &[]).await, "snapshot table")
        .iter()
        .map(|r| {
            (0..r.len())
                .map(|i| r.get_as::<String>(i).unwrap_or_else(|_| "?".to_owned()))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

async fn family_state(cx: &Cx, conn: &SqliteConnection) -> Vec<String> {
    // get_as::<String> on integers is driver-dependent, so every column is
    // read through a CAST to TEXT here.
    let mut out = Vec::new();
    for sql in [
        "SELECT CAST(id AS TEXT), name FROM e2e_cancel_parents ORDER BY id",
        "SELECT CAST(id AS TEXT), title, CAST(parent_id AS TEXT) FROM e2e_cancel_children ORDER BY id",
        "SELECT CAST(id AS TEXT), label FROM e2e_cancel_tags ORDER BY id",
        "SELECT CAST(parent_id AS TEXT), CAST(tag_id AS TEXT) FROM e2e_cancel_parent_tags ORDER BY parent_id, tag_id",
    ] {
        out.extend(snapshot_table(cx, conn, sql).await);
    }
    out
}

async fn inheritance_state(cx: &Cx, conn: &SqliteConnection) -> Vec<String> {
    let mut out = Vec::new();
    for sql in [
        "SELECT CAST(id AS TEXT), name FROM people ORDER BY id",
        "SELECT CAST(id AS TEXT), grade FROM students ORDER BY id",
    ] {
        out.extend(snapshot_table(cx, conn, sql).await);
    }
    out
}

async fn tracked_link_state(cx: &Cx, conn: &SqliteConnection) -> Vec<String> {
    let mut out = Vec::new();
    for sql in [
        "SELECT CAST(id AS TEXT), CAST(tenant AS TEXT), owner_code FROM e2e_cancel_link_owners ORDER BY id",
        "SELECT CAST(id AS TEXT), CAST(tenant AS TEXT), target_code FROM e2e_cancel_link_targets ORDER BY id",
        "SELECT CAST(tenant AS TEXT), owner_key, target_key FROM e2e_cancel_tracked_links ORDER BY tenant, owner_key, target_key",
    ] {
        out.extend(snapshot_table(cx, conn, sql).await);
    }
    out
}

async fn schema_state(cx: &Cx, conn: &SqliteConnection) -> Vec<String> {
    let rows = expect_outcome(
        conn.query(
            cx,
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name",
            &[],
        )
        .await,
        "snapshot schema",
    );
    rows.iter()
        .map(|r| r.get_as::<String>(0).expect("table name"))
        .collect()
}

fn rebuild_fixture(foreign_keys: bool, applied: bool) -> Fixture {
    let mut fixture = Fixture {
        ddl: vec![
            if foreign_keys {
                "PRAGMA foreign_keys=ON"
            } else {
                "PRAGMA foreign_keys=OFF"
            },
            if applied {
                "CREATE TABLE e2e_cancel_rebuild (id INTEGER PRIMARY KEY, name TEXT)"
            } else {
                "CREATE TABLE e2e_cancel_rebuild (id INTEGER PRIMARY KEY, name TEXT NOT NULL)"
            },
            "CREATE TABLE e2e_cancel_rebuild_child (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES e2e_cancel_rebuild(id))",
            "CREATE TABLE e2e_cancel_rebuild_audit (id INTEGER PRIMARY KEY, name TEXT)",
            "CREATE VIEW e2e_cancel_rebuild_view AS SELECT id, name FROM e2e_cancel_rebuild",
            "CREATE TRIGGER e2e_cancel_rebuild_trigger AFTER INSERT ON e2e_cancel_rebuild BEGIN INSERT INTO e2e_cancel_rebuild_audit VALUES (NEW.id, NEW.name); UPDATE e2e_cancel_rebuild_audit SET name = name || ';checked' WHERE id = NEW.id; END",
            "CREATE TABLE _sqlmodel_migrations (id VARCHAR(255) PRIMARY KEY, description TEXT NOT NULL, applied_at BIGINT NOT NULL, checksum VARCHAR(64) NOT NULL DEFAULT '')",
        ],
        seed: vec![
            "INSERT INTO e2e_cancel_rebuild VALUES (1, 'retained')",
            "INSERT INTO e2e_cancel_rebuild_child VALUES (1, 1)",
        ],
    };
    if applied {
        // An empty checksum is the supported pre-checksum history format.
        fixture.seed.push(
            "INSERT INTO _sqlmodel_migrations VALUES ('001_rebuild', 'relax nullability', 1, '')",
        );
    }
    fixture
}

async fn rebuild_state(cx: &Cx, conn: &SqliteConnection) -> Vec<String> {
    let mut state = Vec::new();
    for sql in [
        "PRAGMA foreign_keys",
        "SELECT type, name, sql FROM sqlite_master ORDER BY type, name",
        "SELECT * FROM e2e_cancel_rebuild ORDER BY id",
        "SELECT * FROM e2e_cancel_rebuild_child ORDER BY id",
        "SELECT * FROM e2e_cancel_rebuild_audit ORDER BY id",
        "SELECT * FROM e2e_cancel_rebuild_view ORDER BY id",
        "SELECT * FROM _sqlmodel_migrations ORDER BY id",
        "PRAGMA foreign_key_check",
    ] {
        let rows = expect_outcome(conn.query(cx, sql, &[]).await, "snapshot rebuild state");
        state.push(sql.to_string());
        for row in rows {
            state.push(format!("{:?}", row.iter().collect::<Vec<_>>()));
        }
    }
    // A leaked transaction can leave the same visible rows as the snapshot.
    // Verify the connection can begin another transaction after cleanup too.
    let tx = expect_outcome(conn.begin(cx).await, "begin after rebuild cleanup");
    expect_outcome(tx.rollback(cx).await, "rollback cleanup probe");
    state
}

// ---------------------------------------------------------------------------
// The sweep driver
// ---------------------------------------------------------------------------

/// What a cancelled run must leave behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Oracle {
    /// Database state equals the pre-operation snapshot for every checkpoint.
    Snapshot,
    /// Non-atomic by design: exactly the first `k - 1` statements of the
    /// operation were applied. `state` must return the sorted list of applied
    /// schema object names, and `applied_by_op` lists the names the operation
    /// adds in order.
    FirstKApplied {
        applied_by_op: &'static [&'static str],
    },
    /// Non-atomic by design with multiple committed steps: every entry names
    /// one documented partial state as the set of schema objects that may
    /// additionally exist relative to the pre-operation snapshot. Any other
    /// extra set fails the sweep.
    AllowedExtra {
        allowed: &'static [&'static [&'static str]],
    },
}

fn is_commit_call(record: &CallRecord) -> bool {
    matches!(record.call, "tx.commit" | "commit_transaction")
        || record.sql.as_deref().is_some_and(|sql| {
            sql.trim_start()
                .split(|ch: char| ch.is_whitespace() || ch == ';')
                .next()
                .is_some_and(|keyword| keyword.eq_ignore_ascii_case("COMMIT"))
        })
}

async fn sweep(
    name: &str,
    fixture: &Fixture,
    oracle: Oracle,
    state: impl AsyncFn(&Cx, &SqliteConnection) -> Vec<String>,
    op: impl AsyncFn(&Cx, &CancelAt<SqliteConnection>) -> Outcome<(), Error>,
) {
    // Baseline run: no cancellation. Discovers K_max and proves the seeded
    // fixture supports the operation.
    let cx = Cx::for_testing();
    let conn = seeded_db(&cx, fixture).await;
    let probe = CancelAt::new(conn, 0);
    match op(&cx, &probe).await {
        Outcome::Ok(()) => {}
        other => panic!("{name}: baseline run did not succeed: {other:?}"),
    }
    let k_max = usize::try_from(probe.calls_made()).expect("call count fits usize");
    assert!(
        k_max >= 1,
        "{name}: operation made no delegated connection calls"
    );
    eprintln!("cancel-sweep {name}: K_max={k_max}");

    for k in 1..=k_max {
        let cx = Cx::for_testing();
        let conn = seeded_db(&cx, fixture).await;
        let before = state(&cx, &conn).await;
        let wrapped = CancelAt::new(conn, u64::try_from(k).expect("checkpoint index fits u64"));
        let outcome = op(&cx, &wrapped).await;
        let log = wrapped.log();
        match outcome {
            Outcome::Cancelled(_) => {}
            Outcome::Ok(()) => panic!(
                "{name}: cancellation at checkpoint {k}/{k_max} was not observed (operation completed); log {log:?}"
            ),
            Outcome::Err(e) => panic!(
                "{name}: checkpoint {k}/{k_max} produced Err({e:?}) instead of Cancelled; log {log:?}"
            ),
            Outcome::Panicked(p) => {
                panic!("{name}: checkpoint {k}/{k_max} panicked ({p:?}); log {log:?}")
            }
        }
        assert!(
            wrapped.cancellation_injected(),
            "{name}: checkpoint {k} never injected cancellation"
        );
        assert!(
            log.get(k - 1).is_some_and(|r| r.cancelled_before),
            "{name}: checkpoint {k} is not marked cancelled-before; log {log:?}"
        );
        assert!(
            !log.iter().any(|r| is_commit_call(r) && !r.cancelled_before),
            "{name}: a commit ran at or after the cancellation point; log {log:?}"
        );
        // The run Cx is cancelled by the sweep; state reads need a clean one.
        let snap_cx = Cx::for_testing();
        let after = state(&snap_cx, wrapped.inner()).await;
        match oracle {
            Oracle::Snapshot => {
                assert_eq!(
                    after, before,
                    "{name}: partial state after cancellation at checkpoint {k}/{k_max}; log {log:?}"
                );
            }
            Oracle::FirstKApplied { applied_by_op } => {
                for (i, object) in applied_by_op.iter().enumerate() {
                    let applied = after.iter().any(|line| line.contains(object));
                    let want = i < k - 1;
                    assert_eq!(
                        applied, want,
                        "{name}: checkpoint {k}/{k_max}: schema object {object:?} applied={applied}, want applied={want}; state {after:?}"
                    );
                }
            }
            Oracle::AllowedExtra { allowed } => {
                let extras: Vec<&str> = after
                    .iter()
                    .filter(|line| !before.contains(*line))
                    .map(String::as_str)
                    .collect();
                assert!(
                    allowed.iter().any(|state| state == &extras.as_slice()),
                    "{name}: checkpoint {k}/{k_max} left an undocumented partial state {extras:?}; allowed {allowed:?}; full state {after:?}"
                );
            }
        }
    }
    eprintln!("cancel-sweep {name}: k=1..={k_max} all Cancelled, oracle {oracle:?} OK");
}

// ---------------------------------------------------------------------------
// Sweeps
// ---------------------------------------------------------------------------

#[test]
fn cancellation_sweep_builder_and_schema_ops_on_c_sqlite_memory() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("asupersync runtime");
    rt.block_on(async {
        let items = items_fixture();

        sweep(
            "insert! execute",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| {
                insert!(&item_of(99, "inserted"))
                    .execute(cx, conn)
                    .await
                    .map(|_| ())
            },
        )
        .await;

        sweep(
            "insert_many! execute with mixed generated keys",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| {
                let rows = [
                    item_of(99, "explicit"),
                    Item {
                        id: None,
                        name: "generated".into(),
                        owner: None,
                    },
                ];
                insert_many!(&rows).execute(cx, conn).await.map(|_| ())
            },
        )
        .await;

        sweep(
            "insert_many! RETURNING with mixed generated keys",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| {
                let rows = [
                    item_of(99, "explicit"),
                    Item {
                        id: None,
                        name: "generated".into(),
                        owner: None,
                    },
                ];
                insert_many!(&rows)
                    .execute_returning(cx, conn)
                    .await
                    .map(|_| ())
            },
        )
        .await;

        let subtypes = Fixture {
            ddl: vec!["CREATE TABLE e2e_cancel_subtypes (id INTEGER PRIMARY KEY, name TEXT NOT NULL, kind TEXT NOT NULL)"],
            seed: vec!["INSERT INTO e2e_cancel_subtypes VALUES (1, 'first', 'owned'), (2, 'sibling', 'other')"],
        };
        for operation in 0..4 {
            let name = match operation {
                0 => "subtype upsert execute",
                1 => "subtype upsert RETURNING",
                2 => "bulk subtype upsert execute",
                _ => "bulk subtype upsert RETURNING",
            };
            sweep(
                name,
                &subtypes,
                Oracle::Snapshot,
                async |cx, conn| {
                    snapshot_table(cx, conn, "SELECT CAST(id AS TEXT), name, kind FROM e2e_cancel_subtypes ORDER BY id").await
                },
                async |cx, conn| {
                    let values = [
                        SubtypeItem { id: Some(1), name: "updated".into() },
                        SubtypeItem { id: None, name: "inserted".into() },
                    ];
                    match operation {
                        0 => insert!(&values[0]).on_conflict_do_update(&["name"]).execute(cx, conn).await.map(|_| ()),
                        1 => insert!(&values[0]).on_conflict_do_update(&["name"]).execute_returning(cx, conn).await.map(|_| ()),
                        2 => insert_many!(&values).on_conflict_do_update(&["name"]).execute(cx, conn).await.map(|_| ()),
                        _ => insert_many!(&values).on_conflict_do_update(&["name"]).execute_returning(cx, conn).await.map(|_| ()),
                    }
                },
            )
            .await;
        }

        sweep(
            "select all",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| select!(Item).all(cx, conn).await.map(|_| ()),
        )
        .await;

        sweep(
            "select first",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| select!(Item).first(cx, conn).await.map(|_| ()),
        )
        .await;

        sweep(
            "derived model select all",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| select!(Item).derived("items").all(cx, conn).await.map(|_| ()),
        ).await;
        sweep(
            "derived scalar values",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| select!(Item).project("id", Expr::col("id"))
                .derived("items").values::<i64>(cx, conn).await.map(|_| ()),
        ).await;
        sweep(
            "derived projected rows",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| select!(Item).derived("items")
                .project("id", Expr::qualified("items", "id"))
                .all(cx, conn).await.map(|_| ()),
        ).await;
        sweep(
            "derived projected values",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| select!(Item).derived("items")
                .project("id", Expr::qualified("items", "id"))
                .values::<i64>(cx, conn).await.map(|_| ()),
        ).await;

        sweep(
            "select one_or_none",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| {
                select!(Item)
                    .filter(Expr::col("id").eq(1))
                    .one_or_none(cx, conn)
                    .await
                    .map(|_| ())
            },
        )
        .await;

        sweep(
            "select count",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| select!(Item).count(cx, conn).await.map(|_| ()),
        )
        .await;

        sweep(
            "select exists",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| select!(Item).exists(cx, conn).await.map(|_| ()),
        )
        .await;

        sweep(
            "update! execute",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| {
                update!(&item_of(1, "updated"))
                    .execute(cx, conn)
                    .await
                    .map(|_| ())
            },
        )
        .await;

        sweep(
            "delete! execute",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| {
                delete!(Item)
                    .filter(Expr::col("id").eq(1))
                    .execute(cx, conn)
                    .await
                    .map(|_| ())
            },
        )
        .await;

        // `create_all` applies each DDL statement in its own implicit
        // transaction (autocommit): it is non-atomic by design. The exact
        // partial state after a cancellation at checkpoint k is "the first
        // k-1 tables exist".
        let create_all_ddl = [
            "CREATE TABLE e2e_cancel_a (id INTEGER PRIMARY KEY)",
            "CREATE TABLE e2e_cancel_b (id INTEGER PRIMARY KEY)",
            "CREATE TABLE e2e_cancel_c (id INTEGER PRIMARY KEY)",
        ];
        let create_fixture = Fixture {
            ddl: vec![],
            seed: vec![],
        };
        let schemas: Vec<&str> = create_all_ddl.to_vec();
        let applied: &'static [&'static str] = &["e2e_cancel_a", "e2e_cancel_b", "e2e_cancel_c"];
        sweep(
            "create_all",
            &create_fixture,
            Oracle::FirstKApplied {
                applied_by_op: applied,
            },
            schema_state,
            async |cx, conn| create_all(cx, conn, &schemas).await,
        )
        .await;

        // Migration runner: one migration whose up-SQL creates a table. The
        // runner is non-atomic by design: the tracking table is created in
        // its own committed step before any migration runs. The documented
        // partial states after a cancellation are: nothing yet, only the
        // tracking table, or tracking table plus the fully applied migration.
        let migration_fixture = Fixture {
            ddl: vec![],
            seed: vec![],
        };
        let runner = MigrationRunner::new(vec![Migration {
            id: "001".to_owned(),
            description: "create migrated table".to_owned(),
            up: "CREATE TABLE e2e_cancel_migrated (id INTEGER PRIMARY KEY)".to_owned(),
            down: "DROP TABLE e2e_cancel_migrated".to_owned(),
        }]);
        sweep(
            "MigrationRunner::migrate",
            &migration_fixture,
            Oracle::AllowedExtra {
                allowed: &[
                    &[],
                    &["_sqlmodel_migrations"],
                    &["_sqlmodel_migrations", "e2e_cancel_migrated"],
                ],
            },
            schema_state,
            async |cx, conn| runner.migrate(cx, conn).await.map(|_| ()),
        )
        .await;
    });
}

#[test]
fn cancellation_sweep_generated_sqlite_rebuild_apply_and_rollback() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("asupersync runtime");
    rt.block_on(async {
        let template_cx = Cx::for_testing();
        let template = seeded_db(&template_cx, &rebuild_fixture(true, false)).await;
        let table = expect_outcome(
            Introspector::new(Dialect::Sqlite)
                .table_info(&template_cx, &template, "e2e_cancel_rebuild")
                .await,
            "introspect cancellation template",
        );
        let operation = SchemaOperation::AlterColumnNullable {
            table: table.name.clone(),
            column: table.column("name").expect("name column").clone(),
            from_nullable: false,
            to_nullable: true,
            table_info: Some(table),
        };
        let ddl = generator_for_dialect(Dialect::Sqlite);
        let mut migration = Migration::from_operations(&[operation], &*ddl, "relax nullability");
        migration.id = "001_rebuild".into();
        let runner = MigrationRunner::new(vec![migration]);

        for foreign_keys in [false, true] {
            sweep(
                &format!("generated rebuild apply, foreign_keys={foreign_keys}"),
                &rebuild_fixture(foreign_keys, false),
                Oracle::Snapshot,
                rebuild_state,
                async |cx, conn| runner.migrate(cx, conn).await.map(|_| ()),
            )
            .await;
            sweep(
                &format!("generated rebuild rollback, foreign_keys={foreign_keys}"),
                &rebuild_fixture(foreign_keys, true),
                Oracle::Snapshot,
                rebuild_state,
                async |cx, conn| runner.rollback(cx, conn).await.map(|_| ()),
            )
            .await;
        }
    });
}

#[test]
fn cancellation_sweep_transaction_and_inheritance_ops_on_c_sqlite_memory() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("asupersync runtime");
    rt.block_on(async {
        let items = items_fixture();

        sweep(
            "retry_transaction",
            &items,
            Oracle::Snapshot,
            items_state,
            async |cx, conn| {
                retry_transaction(
                    cx,
                    conn,
                    TransactionOptions::new(),
                    &RetryPolicy::default(),
                    async |cx: &Cx, tx| {
                        tx.execute(
                            cx,
                            "INSERT INTO e2e_cancel_items (id, name, owner) VALUES (50, 'retried', NULL)",
                            &[],
                        )
                        .await
                        .map(|_| ())
                    },
                )
                .await
            },
        )
        .await;

        // The caller's earlier write, generated identity retrieval and every
        // mixed-shape batch share one transaction. Cancellation at any of those
        // checkpoints must leave cleanup to the owner and restore its prefix.
        for bulk in [false, true] {
            sweep(
                &format!("caller-owned INSERT RETURNING with generated identity, bulk={bulk}"),
                &items,
                Oracle::Snapshot,
                items_state,
                async |cx, conn| {
                    let tx = match conn.begin(cx).await {
                        Outcome::Ok(tx) => tx,
                        Outcome::Err(error) => return Outcome::Err(error),
                        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                        Outcome::Panicked(info) => return Outcome::Panicked(info),
                    };
                    let result = match tx
                        .execute(
                            cx,
                            "UPDATE e2e_cancel_items SET name = 'application prefix' WHERE id = 1",
                            &[],
                        )
                        .await
                    {
                        Outcome::Ok(_) => {
                            let inputs = [
                                item_of(99, "explicit identity"),
                                Item {
                                    id: None,
                                    name: "generated identity".to_owned(),
                                    owner: Some(20),
                                },
                            ];
                            if bulk {
                                insert_many!(&inputs)
                                    .execute_returning_in_transaction(cx, &tx, conn.dialect())
                                    .await
                                    .map(|rows| {
                                        assert_eq!(rows.len(), 2);
                                        let explicit = Item::from_row(&rows[0])
                                            .expect("explicit identity post-image");
                                        let generated = Item::from_row(&rows[1])
                                            .expect("generated identity post-image");
                                        assert_eq!(explicit.id, Some(99));
                                        assert_eq!(explicit.name, "explicit identity");
                                        assert_eq!(explicit.owner, None);
                                        assert!(generated.id.is_some_and(|id| id > 99));
                                        assert_eq!(generated.name, "generated identity");
                                        assert_eq!(generated.owner, Some(20));
                                    })
                            } else {
                                insert!(&inputs[1])
                                    .execute_returning_in_transaction(cx, &tx, conn.dialect())
                                    .await
                                    .map(|row| {
                                        let inserted = Item::from_row(
                                            &row.expect("generated identity row"),
                                        )
                                        .expect("generated identity post-image");
                                        assert!(inserted.id.is_some_and(|id| id > 2));
                                        assert_eq!(inserted.name, "generated identity");
                                        assert_eq!(inserted.owner, Some(20));
                                    })
                            }
                        }
                        failure => failure.map(|_| ()),
                    };
                    match result {
                        Outcome::Ok(()) => tx.commit(cx).await,
                        failure => {
                            let _ = tx.rollback(&Cx::for_testing()).await;
                            failure
                        }
                    }
                },
            )
            .await;
        }

        let people = inheritance_fixture();

        sweep(
            "select polymorphic_joined all",
            &people,
            Oracle::Snapshot,
            inheritance_state,
            async |cx, conn| {
                select!(Person)
                    .polymorphic_joined::<Student>()
                    .all(cx, conn)
                    .await
                    .map(|_| ())
            },
        )
        .await;

        sweep(
            "select joined child all",
            &people,
            Oracle::Snapshot,
            inheritance_state,
            async |cx, conn| select!(Student).all(cx, conn).await.map(|_| ()),
        )
        .await;

        // Inserting through joined inheritance writes both the parent and the
        // child table; every checkpoint must leave either both or neither.
        sweep(
            "insert! joined-inheritance execute",
            &people,
            Oracle::Snapshot,
            inheritance_state,
            async |cx, conn| {
                let enrollment = Student {
                    person: Person {
                        id: 9,
                        name: "new student".to_owned(),
                    },
                    id: 9,
                    grade: "B".to_owned(),
                };
                insert!(&enrollment).execute(cx, conn).await.map(|_| ())
            },
        )
        .await;

        // The verification read after each child write is an atomicity
        // checkpoint too. Include a completed prefix, a real upsert, returned
        // post-images and an explicitly caller-owned transaction.
        for operation in ["insert", "upsert", "returning upsert", "borrowed upsert"] {
            sweep(
                &format!("joined bulk {operation} including post-write verification"),
                &people,
                Oracle::Snapshot,
                inheritance_state,
                async |cx, conn| {
                    let first = if operation == "insert" { 8 } else { 2 };
                    let enrollments = [
                        Student {
                            person: Person { id: first, name: "changed prefix".into() },
                            id: first,
                            grade: "B".into(),
                        },
                        Student {
                            person: Person { id: 9, name: "new suffix".into() },
                            id: 9,
                            grade: "C".into(),
                        },
                    ];
                    if operation == "insert" {
                        return insert_many!(&enrollments).execute(cx, conn).await.map(|_| ());
                    }
                    let builder = insert_many!(&enrollments).on_conflict_do_update(&[]);
                    if operation == "returning upsert" {
                        return builder.execute_returning(cx, conn).await.map(|_| ());
                    }
                    if operation == "borrowed upsert" {
                        let tx = match conn.begin(cx).await {
                            Outcome::Ok(tx) => tx,
                            Outcome::Err(error) => return Outcome::Err(error),
                            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                            Outcome::Panicked(info) => return Outcome::Panicked(info),
                        };
                        let result = builder
                            .execute_in_transaction(cx, &tx, conn.dialect())
                            .await
                            .map(|_| ());
                        return match result {
                            Outcome::Ok(()) => tx.commit(cx).await,
                            failure => {
                                let _ = tx.rollback(cx).await;
                                failure
                            }
                        };
                    }
                    builder.execute(cx, conn).await.map(|_| ())
                },
            )
            .await;
        }

        // Joined returning-upserts add parent/child writes, verification and
        // complete-model readback to the same owner-controlled boundary. A
        // completed input must also disappear when a later input is cancelled.
        for bulk in [false, true] {
            sweep(
                &format!("caller-owned joined INSERT RETURNING upsert, bulk={bulk}"),
                &people,
                Oracle::Snapshot,
                inheritance_state,
                async |cx, conn| {
                    let tx = match conn.begin(cx).await {
                        Outcome::Ok(tx) => tx,
                        Outcome::Err(error) => return Outcome::Err(error),
                        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                        Outcome::Panicked(info) => return Outcome::Panicked(info),
                    };
                    let result = match tx
                        .execute(
                            cx,
                            "UPDATE people SET name = 'application prefix' WHERE id = 1",
                            &[],
                        )
                        .await
                    {
                        Outcome::Ok(_) => {
                            let inputs = [
                                Student {
                                    person: Person {
                                        id: 2,
                                        name: "updated parent".to_owned(),
                                    },
                                    id: 2,
                                    grade: "updated child".to_owned(),
                                },
                                Student {
                                    person: Person {
                                        id: 9,
                                        name: "new parent".to_owned(),
                                    },
                                    id: 9,
                                    grade: "new child".to_owned(),
                                },
                            ];
                            if bulk {
                                insert_many!(&inputs)
                                    .on_conflict_do_update(&[])
                                    .execute_returning_in_transaction(cx, &tx, conn.dialect())
                                    .await
                                    .map(|rows| {
                                        assert_eq!(rows.len(), inputs.len());
                                        for (row, expected) in rows.iter().zip(&inputs) {
                                            let returned = Student::from_row(row)
                                                .expect("complete joined upsert post-image");
                                            assert_eq!(returned.id, expected.id);
                                            assert_eq!(returned.person.id, expected.person.id);
                                            assert_eq!(returned.person.name, expected.person.name);
                                            assert_eq!(returned.grade, expected.grade);
                                        }
                                    })
                            } else {
                                insert!(&inputs[0])
                                    .on_conflict_do_update(&[])
                                    .execute_returning_in_transaction(cx, &tx, conn.dialect())
                                    .await
                                    .map(|row| {
                                        let returned = Student::from_row(
                                            &row.expect("joined upsert returned row"),
                                        )
                                        .expect("complete joined upsert post-image");
                                        assert_eq!(returned.id, 2);
                                        assert_eq!(returned.person.id, 2);
                                        assert_eq!(returned.person.name, "updated parent");
                                        assert_eq!(returned.grade, "updated child");
                                    })
                            }
                        }
                        failure => failure.map(|_| ()),
                    };
                    match result {
                        Outcome::Ok(()) => tx.commit(cx).await,
                        failure => {
                            let _ = tx.rollback(&Cx::for_testing()).await;
                            failure
                        }
                    }
                },
            )
            .await;
        }

        // The application owns this transaction and has already made a write.
        // A cancelled bulk joined UPDATE must leave that entire transaction
        // recoverable, including cancellation at its post-write identity check.
        for returning in [false, true] {
        sweep(
            if returning { "caller-owned joined expression UPDATE RETURNING with preceding write" } else { "caller-owned joined expression UPDATE with preceding write" },
            &people,
            Oracle::Snapshot,
            inheritance_state,
            async |cx, conn| {
                let tx = match conn.begin(cx).await {
                    Outcome::Ok(tx) => tx,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                };
                let result = match tx
                    .execute(cx, "UPDATE people SET name = 'application prefix' WHERE id = 1", &[])
                    .await
                {
                    Outcome::Ok(_) => {
                        let update = sqlmodel::UpdateBuilder::<Student>::empty()
                            .set_expr("name", Expr::col("name").upper())
                            .set("grade", "updated child");
                        if returning {
                            update.execute_returning_in_transaction(cx, &tx, conn.dialect()).await.map(|rows| {
                                assert_eq!(rows.len(), 1);
                                let student = Student::from_row(&rows[0]).expect("returned student");
                                assert_eq!(student.grade, "updated child");
                            })
                        } else {
                            update.execute_in_transaction(cx, &tx, conn.dialect()).await.map(|count| assert_eq!(count, 2))
                        }
                    }
                    failure => failure.map(|_| ()),
                };
                match result {
                    Outcome::Ok(()) => tx.commit(cx).await,
                    failure => {
                        let _ = tx.rollback(&Cx::for_testing()).await;
                        failure
                    }
                }
            },
        )
        .await;
        }

        // Native key capture, each physical write and the final identity
        // verification all participate in the same rollback boundary.
        for operation in [
            "instance update", "explicit update", "explicit update returning",
            "delete", "delete returning", "borrowed delete", "borrowed delete returning",
        ] {
            sweep(
                &format!("joined mutation {operation}"),
                &people,
                Oracle::Snapshot,
                inheritance_state,
                async |cx, conn| {
                    if operation == "instance update" {
                        let enrollment = Student {
                            person: Person { id: 2, name: "updated parent".into() },
                            id: 2,
                            grade: "updated child".into(),
                        };
                        return update!(&enrollment).execute(cx, conn).await.map(|count| assert_eq!(count, 2));
                    }
                    if operation.starts_with("explicit update") {
                        let update = sqlmodel::UpdateBuilder::<Student>::empty()
                            .set("name", "updated parent")
                            .set("grade", "updated child");
                        return if operation.ends_with("returning") {
                            update.execute_returning(cx, conn).await.map(|rows| assert_eq!(rows.len(), 1))
                        } else {
                            update.execute(cx, conn).await.map(|count| assert_eq!(count, 2))
                        };
                    }
                    let delete = sqlmodel::DeleteBuilder::<Student>::new();
                    if operation.starts_with("borrowed delete") {
                        let tx = match conn.begin(cx).await {
                            Outcome::Ok(tx) => tx,
                            Outcome::Err(error) => return Outcome::Err(error),
                            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                            Outcome::Panicked(info) => return Outcome::Panicked(info),
                        };
                        let result = if operation.ends_with("returning") {
                            delete.execute_returning_in_transaction(cx, &tx, conn.dialect()).await.map(|rows| assert_eq!(rows.len(), 1))
                        } else {
                            delete.execute_in_transaction(cx, &tx, conn.dialect()).await.map(|count| assert_eq!(count, 2))
                        };
                        return match result {
                            Outcome::Ok(()) => tx.commit(cx).await,
                            failure => {
                                let _ = tx.rollback(&Cx::for_testing()).await;
                                failure
                            }
                        };
                    }
                    if operation.ends_with("returning") {
                        delete.execute_returning(cx, conn).await.map(|rows| assert_eq!(rows.len(), 1))
                    } else {
                        delete.execute(cx, conn).await.map(|count| assert_eq!(count, 2))
                    }
                },
            ).await;
        }

        // UPDATE RETURNING must reconstruct both halves of the model after
        // writing them. Cancelling at either write, the joined readback, or
        // commit must restore both tables, including for one-table updates.
        for selected in [None, Some("name"), Some("grade")] {
            sweep(
                &format!("update! joined-inheritance returning {selected:?}"),
                &people,
                Oracle::Snapshot,
                inheritance_state,
                async |cx, conn| {
                    let enrollment = Student {
                        person: Person {
                            id: 2,
                            name: "updated parent".to_owned(),
                        },
                        id: 2,
                        grade: "updated child".to_owned(),
                    };
                    let mut update = update!(&enrollment);
                    if let Some(column) = selected {
                        update = update.set_only(&[column]);
                    }
                    update.execute_returning(cx, conn).await.map(|rows| {
                        assert_eq!(rows.len(), 1);
                        let returned = Student::from_row(&rows[0])
                            .expect("complete joined UPDATE RETURNING model");
                        assert_eq!(returned.id, 2);
                        assert_eq!(returned.person.id, 2);
                        assert_eq!(
                            returned.person.name,
                            if selected == Some("grade") {
                                "bob"
                            } else {
                                "updated parent"
                            }
                        );
                        assert_eq!(
                            returned.grade,
                            if selected == Some("name") {
                                "A"
                            } else {
                                "updated child"
                            }
                        );
                    })
                },
            )
            .await;
        }
    });
}

/// Session owns its connection, so this variant hands the wrapper to
/// `Session::new` by value and reaches it again through
/// `Session::connection` for the call log and snapshots.
async fn sweep_session<State, Op>(name: &str, fixture: &Fixture, state: State, op: Op)
where
    State: AsyncFn(&Cx, &SqliteConnection) -> Vec<String>,
    Op: AsyncFn(&mut Session<CancelAt<SqliteConnection>>, &Cx) -> Outcome<(), Error>,
{
    let cx = Cx::for_testing();
    let conn = seeded_db(&cx, fixture).await;
    let mut s = Session::new(CancelAt::new(conn, 0));
    match op(&mut s, &cx).await {
        Outcome::Ok(()) => {}
        other => panic!("{name}: baseline run did not succeed: {other:?}"),
    }
    let k_max = usize::try_from(s.connection().calls_made()).expect("call count fits usize");
    assert!(k_max >= 1, "{name}: operation made no connection calls");
    eprintln!("cancel-sweep {name}: K_max={k_max}");

    for k in 1..=k_max {
        let cx = Cx::for_testing();
        let conn = seeded_db(&cx, fixture).await;
        let before = state(&cx, &conn).await;
        let mut s = Session::new(CancelAt::new(
            conn,
            u64::try_from(k).expect("checkpoint index fits u64"),
        ));
        let outcome = op(&mut s, &cx).await;
        let log = s.connection().log();
        match outcome {
            Outcome::Cancelled(_) => {}
            Outcome::Ok(()) => panic!(
                "{name}: cancellation at checkpoint {k}/{k_max} was not observed; log {log:?}"
            ),
            Outcome::Err(e) => panic!(
                "{name}: checkpoint {k}/{k_max} produced Err({e:?}) instead of Cancelled; log {log:?}"
            ),
            Outcome::Panicked(p) => {
                panic!("{name}: checkpoint {k}/{k_max} panicked ({p:?}); log {log:?}")
            }
        }
        assert!(
            log.get(k - 1).is_some_and(|r| r.cancelled_before),
            "{name}: checkpoint {k} is not marked cancelled-before; log {log:?}"
        );
        assert!(
            !log.iter().any(|r| is_commit_call(r) && !r.cancelled_before),
            "{name}: a commit ran at or after the cancellation point; log {log:?}"
        );
        // A cancelled op leaves the session's transaction open (the caller
        // owns the rollback, as in tests/session.rs). Close it with a clean
        // Cx; the rollback then restores the snapshot.
        let snap_cx = Cx::for_testing();
        if s.in_transaction() {
            match s.rollback(&snap_cx).await {
                Outcome::Ok(()) => {}
                Outcome::Err(e) => panic!(
                    "{name}: rollback after cancellation at checkpoint {k}/{k_max} failed: {e:?}; log {log:?}"
                ),
                Outcome::Cancelled(_) => panic!(
                    "{name}: rollback after cancellation at checkpoint {k}/{k_max} was itself cancelled; log {log:?}"
                ),
                Outcome::Panicked(p) => panic!(
                    "{name}: rollback after cancellation at checkpoint {k}/{k_max} panicked ({p:?}); log {log:?}"
                ),
            }
        }
        let after = state(&snap_cx, s.connection().inner()).await;
        assert_eq!(
            after, before,
            "{name}: partial state after cancellation at checkpoint {k}/{k_max}; log {log:?}"
        );
    }
    eprintln!("cancel-sweep {name}: k=1..={k_max} all Cancelled, oracle Snapshot OK");
}

fn parent(id: i64, name: &str) -> Parent {
    Parent {
        id,
        name: name.to_owned(),
        children: RelatedMany::new("parent_id"),
        tags: RelatedMany::with_link_table(LinkTableInfo::new(
            "e2e_cancel_parent_tags",
            "parent_id",
            "tag_id",
        )),
    }
}

#[test]
fn session_tracked_alternate_links_cancel_at_each_database_call() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        for (remove, delete_target) in [(false, false), (true, false), (true, true)] {
            let mut fixture = tracked_link_fixture();
            if remove {
                fixture.seed = vec![
                    "INSERT INTO e2e_cancel_link_owners(id, tenant) VALUES(1, 7)",
                    "INSERT INTO e2e_cancel_link_targets VALUES(1, 7, 'first'), (2, 7, 'second')",
                    "INSERT INTO e2e_cancel_tracked_links VALUES(7, 'stored-owner', 'FIRST')",
                ];
            }
            sweep_session(
                if delete_target { "session tracked alternate-key unlink-delete and changed owner" }
                else if remove { "session tracked alternate-key unlink and changed owner" }
                else { "session tracked alternate-key generated graph links" },
                &fixture,
                tracked_link_state,
                async |session, cx| {
                    let owner = if remove {
                        let mut owner = match session.get::<TrackedLinkOwner>(cx, 1).await {
                            Outcome::Ok(Some(owner)) => owner,
                            Outcome::Ok(None) => panic!("missing seeded owner"),
                            failure => return failure.map(|_| ()),
                        };
                        owner.code = "changed-owner".into();
                        session.mark_dirty(&owner);
                        ObjectKey::from_model(&owner)
                    } else {
                        session.add(&TrackedLinkOwner {
                            id: None,
                            tenant: 7,
                            code: "ignored client key".into(),
                            targets: RelatedMany::default(),
                        })
                    };
                    for (index, code) in ["first", "second"].into_iter().enumerate() {
                        let target = if remove {
                            match session.get::<TrackedLinkTarget>(cx, i64::try_from(index + 1).unwrap()).await {
                                Outcome::Ok(Some(target)) => ObjectKey::from_model(&target),
                                Outcome::Ok(None) => panic!("missing seeded target"),
                                failure => return failure.map(|_| ()),
                            }
                        } else {
                            session.add(&TrackedLinkTarget {
                                id: None,
                                tenant: 7,
                                code: code.into(),
                            })
                        };
                        let queued = if remove && index == 0 {
                            session.unlink_tracked::<TrackedLinkOwner, TrackedLinkTarget>(&owner, "targets", &target)
                        } else {
                            session.link_tracked::<TrackedLinkOwner, TrackedLinkTarget>(&owner, "targets", &target)
                        };
                        if let Err(error) = queued {
                            return Outcome::Err(error);
                        }
                        if delete_target && index == 0 {
                            session.delete_tracked(&target);
                        }
                    }
                    match session.flush(cx).await {
                        Outcome::Ok(()) => {}
                        failure => return failure,
                    }
                    let rows = match session.connection().query(
                        cx,
                        "SELECT tenant, owner_key, target_key FROM e2e_cancel_tracked_links ORDER BY target_key",
                        &[],
                    ).await {
                        Outcome::Ok(rows) => rows,
                        failure => return failure.map(|_| ()),
                    };
                    let expected: &[&str] = if remove { &["SECOND"] } else { &["FIRST", "SECOND"] };
                    assert_eq!(rows.len(), expected.len());
                    for (row, expected) in rows.iter().zip(expected) {
                        assert_eq!(row.get_as::<i64>(0).unwrap(), 7);
                        assert_eq!(row.get_as::<String>(1).unwrap(), if remove { "changed-owner" } else { "stored-owner" });
                        assert_eq!(row.get_as::<String>(2).unwrap(), *expected);
                    }
                    if delete_target {
                        let rows = match session.connection().query(cx,
                            "SELECT id FROM e2e_cancel_link_targets ORDER BY id", &[]).await {
                            Outcome::Ok(rows) => rows,
                            failure => return failure.map(|_| ()),
                        };
                        assert_eq!(rows.len(), 1);
                        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 2);
                    }
                    session.commit(cx).await
                },
            ).await;
        }
    });
}

#[test]
fn session_with_retry_rejects_exactly_expired_budget_before_attempt_work() {
    for already_active in [false, true] {
        let clock = Arc::new(VirtualClock::new());
        let mut runtime = LabRuntime::new(LabConfig::new(0x43_0051));
        runtime
            .state
            .set_timer_driver(TimerDriverHandle::with_virtual_clock(Arc::clone(&clock)));
        let region = runtime.state.create_root_region(Budget::INFINITE);
        let deadline = Time::from_millis(50);
        let completed = Arc::new(AtomicUsize::new(0));
        let completion = Arc::clone(&completed);
        let (task, _) = runtime
            .state
            .create_task(
                region,
                Budget::INFINITE.with_deadline(deadline),
                async move {
                    let cx = Cx::current().expect("lab task context");
                    let recovery_cx = Cx::for_testing();
                    let conn = seeded_db(&recovery_cx, &family_fixture()).await;
                    let original = family_state(&recovery_cx, &conn).await;
                    let mut session = Session::new(CancelAt::new(conn, 0));
                    if already_active {
                        expect_outcome(session.begin(&recovery_cx).await, "preexisting BEGIN");
                        session.add(&parent(8, "uncommitted before retry"));
                        expect_outcome(session.flush(&recovery_cx).await, "preexisting write");
                    }
                    session.add(&parent(9, "pending before retry"));
                    let prior_state = session.debug_state();
                    let prior_calls = session.connection().calls_made();

                    // Expire within this poll, before the runtime can request
                    // cancellation. The retry loop must enforce the deadline
                    // itself, even when immediate backoff has no timer await.
                    clock.advance_to(deadline);
                    assert_eq!(cx.now(), deadline);
                    assert_eq!(cx.budget().deadline, Some(deadline));
                    assert!(!cx.is_cancel_requested());
                    let mut body_calls = 0;
                    let outcome = {
                        let policy = RetryPolicy::immediate().max_attempts(2);
                        let mut retry = Box::pin(session.with_retry(&cx, &policy, async |_, _| {
                            body_calls += 1;
                            Outcome::Ok(())
                        }));
                        // Expiry must complete in one poll. Keep this lending
                        // future out of the Lab task's suspension points; the
                        // public retry API does not require its body to be Send.
                        let mut poll_context =
                            std::task::Context::from_waker(std::task::Waker::noop());
                        match std::future::Future::poll(retry.as_mut(), &mut poll_context) {
                            std::task::Poll::Ready(outcome) => outcome,
                            std::task::Poll::Pending => {
                                panic!("already-expired retry must complete in its first poll")
                            }
                        }
                    };
                    let after_state = session.debug_state();
                    let after_calls = session.connection().calls_made();
                    let log = session.connection().log();

                    // Recover any preexisting transaction before asserting;
                    // refusing a new attempt must not forget its ownership.
                    expect_outcome(session.rollback(&recovery_cx).await, "explicit recovery");
                    let recovered = family_state(&recovery_cx, session.connection().inner()).await;

                    assert!(
                        matches!(&outcome, Outcome::Err(Error::Timeout)),
                        "expired retry must report Timeout before work, got {outcome:?}"
                    );
                    assert_eq!(body_calls, 0, "expired retry must not enter its body");
                    assert_eq!(
                        after_calls, prior_calls,
                        "expired retry must not BEGIN, finish, or query a transaction: {log:?}"
                    );
                    assert_eq!(after_state.in_transaction, already_active);
                    assert_eq!(after_state.tracked, prior_state.tracked);
                    assert_eq!(after_state.pending_new, prior_state.pending_new);
                    assert_eq!(after_state.pending_dirty, prior_state.pending_dirty);
                    assert_eq!(after_state.pending_delete, prior_state.pending_delete);
                    assert_eq!(recovered, original);
                    completion.store(1, Ordering::Release);
                },
            )
            .expect("spawn retry deadline regression");
        runtime.scheduler.lock().schedule(task, 0);
        runtime.run_with_auto_advance();
        assert_eq!(
            completed.load(Ordering::Acquire),
            1,
            "retry deadline assertions must finish (already_active={already_active})"
        );
    }
}

#[test]
fn session_batch_writes_reject_an_exactly_expired_budget_before_begin() {
    for operation in ["bulk insert", "bulk update", "relationships"] {
        let clock = Arc::new(VirtualClock::new());
        let mut runtime = LabRuntime::new(LabConfig::new(0x43_0052));
        runtime
            .state
            .set_timer_driver(TimerDriverHandle::with_virtual_clock(Arc::clone(&clock)));
        let region = runtime.state.create_root_region(Budget::INFINITE);
        let deadline = Time::from_millis(50);
        let completed = Arc::new(AtomicUsize::new(0));
        let completion = Arc::clone(&completed);
        let (task, _) = runtime
            .state
            .create_task(
                region,
                Budget::INFINITE.with_deadline(deadline),
                async move {
                    let cx = Cx::current().expect("lab task context");
                    let conn = seeded_db(&Cx::for_testing(), &family_fixture()).await;
                    let mut session = Session::new(CancelAt::new(conn, 0));
                    let mut parents = [parent(1, "ann")];
                    parents[0].tags.link(&Tag {
                        id: 1,
                        label: "rust".into(),
                    });
                    let link = LinkTableInfo::new("e2e_cancel_parent_tags", "parent_id", "tag_id");
                    clock.advance_to(deadline);
                    assert_eq!(cx.now(), deadline);
                    assert!(!cx.is_cancel_requested());
                    let outcome = match operation {
                        "bulk insert" => session
                            .bulk_insert(&cx, &[parent(99, "new")])
                            .await
                            .map(|_| ()),
                        "bulk update" => session
                            .bulk_update(&cx, &[parent(1, "changed")])
                            .await
                            .map(|_| ()),
                        "relationships" => session
                            .flush_related_many(
                                &cx,
                                &mut parents,
                                |p| &mut p.tags,
                                |p| Value::from(p.id),
                                &link,
                            )
                            .await
                            .map(|_| ()),
                        _ => unreachable!(),
                    };
                    assert!(
                        matches!(outcome, Outcome::Err(Error::Timeout)),
                        "{operation}: {outcome:?}"
                    );
                    assert_eq!(
                        session.connection().calls_made(),
                        0,
                        "{operation} must not BEGIN after expiry"
                    );
                    assert!(!session.in_transaction());
                    assert!(
                        parents[0].tags.has_pending_ops(),
                        "expired writes retain pending links"
                    );
                    completion.store(1, Ordering::Release);
                },
            )
            .expect("spawn batch deadline regression");
        runtime.scheduler.lock().schedule(task, 0);
        runtime.run_with_auto_advance();
        assert_eq!(
            completed.load(Ordering::Acquire),
            1,
            "{operation}: deadline assertions must finish"
        );
    }
}

#[test]
fn cancellation_sweep_tracked_membership_changes_on_c_sqlite_memory() {
    RuntimeBuilder::current_thread()
        .build()
        .expect("asupersync runtime")
        .block_on(async {
            let family = family_fixture();
            for replay in [false, true] {
                for keep_existing in [false, true] {
                    sweep_session(
                        &format!(
                            "Session tracked memberships replay={replay} keep_existing={keep_existing}"
                        ),
                        &family,
                        family_state,
                        async |session, cx| {
                            let owner = match session.get::<Parent>(cx, 1_i64).await {
                                Outcome::Ok(Some(parent)) => ObjectKey::from_model(&parent),
                                Outcome::Ok(None) => panic!("seeded parent is missing"),
                                failure => return failure.map(|_| ()),
                            };
                            let old = match session.get::<Tag>(cx, 7_i64).await {
                                Outcome::Ok(Some(tag)) => ObjectKey::from_model(&tag),
                                Outcome::Ok(None) => panic!("seeded tag is missing"),
                                failure => return failure.map(|_| ()),
                            };
                            let new = session.add(&Tag {
                                id: 99,
                                label: "replacement tag".into(),
                            });
                            // Both actions target one existing membership. The
                            // final request wins, while a sibling INSERT must
                            // remain in the same recoverable transaction.
                            let intents = if keep_existing {
                                [false, true]
                            } else {
                                [true, false]
                            };
                            for link in intents {
                                let result = if link {
                                    session.link_tracked::<Parent, Tag>(&owner, "tags", &old)
                                } else {
                                    session.unlink_tracked::<Parent, Tag>(&owner, "tags", &old)
                                };
                                if let Err(error) = result {
                                    return Outcome::Err(error);
                                }
                            }
                            if let Err(error) =
                                session.link_tracked::<Parent, Tag>(&owner, "tags", &new)
                            {
                                return Outcome::Err(error);
                            }
                            if replay {
                                match session.savepoint(cx, "memberships").await {
                                    Outcome::Ok(()) => {}
                                    failure => return failure,
                                }
                            }
                            match session.flush(cx).await {
                                Outcome::Ok(()) => {}
                                failure => return failure,
                            }
                            if replay {
                                match session.rollback_to(cx, "memberships").await {
                                    Outcome::Ok(()) => {}
                                    failure => return failure,
                                }
                                match session.flush(cx).await {
                                    Outcome::Ok(()) => {}
                                    failure => return failure,
                                }
                                match session.release(cx, "memberships").await {
                                    Outcome::Ok(()) => {}
                                    failure => return failure,
                                }
                            }
                            let rows = match session
                                .connection()
                                .query(
                                    cx,
                                    "SELECT tag_id FROM e2e_cancel_parent_tags WHERE parent_id=1 ORDER BY tag_id",
                                    &[],
                                )
                                .await
                            {
                                Outcome::Ok(rows) => rows,
                                failure => return failure.map(|_| ()),
                            };
                            let actual: Vec<i64> = rows
                                .iter()
                                .map(|row| row.get_as(0).expect("tag id"))
                                .collect();
                            assert_eq!(
                                actual,
                                if keep_existing { vec![7, 8, 99] } else { vec![8, 99] }
                            );
                            Outcome::Ok(())
                        },
                    )
                    .await;
                }
            }
        });
}

#[test]
fn cancellation_sweep_unlink_before_endpoint_delete_on_c_sqlite_memory() {
    RuntimeBuilder::current_thread().build().unwrap().block_on(async {
        let family = family_fixture();
        for replay in [false, true] {
            sweep_session(
                &format!("Session unlink before endpoint deletion replay={replay}"),
                &family,
                family_state,
                async |session, cx| {
                    let owner = match session.get::<Parent>(cx, 1_i64).await {
                        Outcome::Ok(Some(parent)) => ObjectKey::from_model(&parent),
                        Outcome::Ok(None) => panic!("seeded parent is missing"),
                        failure => return failure.map(|_| ()),
                    };
                    let target = match session.get::<Tag>(cx, 7_i64).await {
                        Outcome::Ok(Some(tag)) => ObjectKey::from_model(&tag),
                        Outcome::Ok(None) => panic!("seeded tag is missing"),
                        failure => return failure.map(|_| ()),
                    };
                    if let Err(error) = session.unlink_tracked::<Parent, Tag>(&owner, "tags", &target) {
                        return Outcome::Err(error);
                    }
                    session.delete_tracked(&target);
                    if replay {
                        match session.savepoint(cx, "unlink_delete").await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                    }
                    match session.flush(cx).await {
                        Outcome::Ok(()) => {}
                        failure => return failure,
                    }
                    if replay {
                        match session.rollback_to(cx, "unlink_delete").await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                        match session.flush(cx).await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                        match session.release(cx, "unlink_delete").await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                    }
                    let rows = match session.connection().query(cx,
                        "SELECT tag_id FROM e2e_cancel_parent_tags WHERE parent_id=1 ORDER BY tag_id", &[]).await {
                        Outcome::Ok(rows) => rows,
                        failure => return failure.map(|_| ()),
                    };
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 8);
                    let deleted = match session
                        .connection()
                        .query(cx, "SELECT id FROM e2e_cancel_tags WHERE id = 7", &[])
                        .await
                    {
                        Outcome::Ok(rows) => rows,
                        failure => return failure.map(|_| ()),
                    };
                    assert!(deleted.is_empty(), "the same flush must delete the endpoint");
                    Outcome::Ok(())
                },
            ).await;
        }
    });
}

#[test]
fn cancellation_sweep_session_ops_on_c_sqlite_memory() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("asupersync runtime");
    rt.block_on(async {
        let graph = Fixture {
            ddl: vec![
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE e2e_cancel_bound_nodes (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES e2e_cancel_bound_nodes(id), label TEXT NOT NULL)",
            ],
            seed: vec!["INSERT INTO e2e_cancel_bound_nodes VALUES (1, NULL, 'durable row')"],
        };
        for replay in [false, true] {
            sweep_session(
                if replay { "Session bound graph savepoint replay" } else { "Session generated-key relationship graph" },
                &graph,
                async |cx, conn| snapshot_table(cx, conn,
                    "SELECT CAST(id AS TEXT), COALESCE(CAST(parent_id AS TEXT), 'NULL'), label FROM e2e_cancel_bound_nodes ORDER BY id",
                ).await,
                async |session, cx| {
                    let leaf = session.add(&BoundCancelNode::new("leaf"));
                    let middle = session.add(&BoundCancelNode::new("middle"));
                    let root = session.add(&BoundCancelNode::new("root"));
                    for (child, parent) in [(&leaf, &middle), (&middle, &root)] {
                        if let Err(error) = session.bind_relationship::<BoundCancelNode, BoundCancelNode>(
                            child, "parent", parent, assign_cancel_graph_parent,
                        ) {
                            return Outcome::Err(error);
                        }
                    }
                    if replay {
                        match session.savepoint(cx, "graph").await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                    }
                    match session.flush(cx).await {
                        Outcome::Ok(()) => {}
                        failure => return failure,
                    }
                    assert_eq!(session.tracked::<BoundCancelNode>(&leaf).unwrap().parent_id,
                        session.tracked::<BoundCancelNode>(&middle).unwrap().id);
                    if replay {
                        match session.rollback_to(cx, "graph").await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                        assert_eq!(session.tracked::<BoundCancelNode>(&leaf).unwrap().parent_id, None);
                        match session.flush(cx).await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                        session.release(cx, "graph").await
                    } else {
                        Outcome::Ok(())
                    }
                },
            ).await;
        }
        let reparent = Fixture {
            ddl: vec![
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE e2e_cancel_bound_nodes (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES e2e_cancel_bound_nodes(id) ON DELETE CASCADE, label TEXT NOT NULL)",
            ],
            seed: vec!["INSERT INTO e2e_cancel_bound_nodes VALUES (1, NULL, 'old parent'), (2, 1, 'durable child')"],
        };
        for replay in [false, true] {
            sweep_session(
                if replay { "Session persistent binding savepoint replay" } else { "Session persistent binding rescue before cascade" },
                &reparent,
                async |cx, conn| snapshot_table(cx, conn,
                    "SELECT CAST(id AS TEXT), COALESCE(CAST(parent_id AS TEXT), 'NULL'), label FROM e2e_cancel_bound_nodes ORDER BY id",
                ).await,
                async |session, cx| {
                    let mut child = match session.get::<BoundCancelNode>(cx, 2_i64).await {
                        Outcome::Ok(Some(child)) => child,
                        Outcome::Ok(None) => panic!("durable child disappeared before reparenting"),
                        failure => return failure.map(|_| ()),
                    };
                    let old = match session.get::<BoundCancelNode>(cx, 1_i64).await {
                        Outcome::Ok(Some(old)) => old,
                        Outcome::Ok(None) => panic!("old parent disappeared before reparenting"),
                        failure => return failure.map(|_| ()),
                    };
                    child.label = "rescued edit".into();
                    session.mark_dirty(&child);
                    let child_key = sqlmodel_session::ObjectKey::from_model(&child);
                    let parent = session.add(&BoundCancelNode::new("generated parent"));
                    let root = session.add(&BoundCancelNode::new("generated root"));
                    for (child, parent) in [(&child_key, &parent), (&parent, &root)] {
                        if let Err(error) = session.bind_relationship::<BoundCancelNode, BoundCancelNode>(
                            child, "parent", parent, assign_cancel_graph_parent,
                        ) {
                            return Outcome::Err(error);
                        }
                    }
                    session.delete(&old);
                    if replay {
                        match session.savepoint(cx, "reparent").await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                    }
                    match session.flush(cx).await {
                        Outcome::Ok(()) => {}
                        failure => return failure,
                    }
                    let saved = session.tracked::<BoundCancelNode>(&child_key).unwrap();
                    assert_eq!(saved.id, Some(2));
                    assert_eq!(saved.parent_id, session.tracked::<BoundCancelNode>(&parent).unwrap().id);
                    assert_eq!(saved.label, "rescued edit");
                    if replay {
                        match session.rollback_to(cx, "reparent").await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                        assert_eq!(session.tracked::<BoundCancelNode>(&child_key).unwrap().parent_id, Some(1));
                        assert!(session.tracked::<BoundCancelNode>(&parent).unwrap().id.is_none());
                        match session.flush(cx).await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                        session.release(cx, "reparent").await
                    } else {
                        Outcome::Ok(())
                    }
                },
            ).await;
        }
        let family = family_fixture();
        let link = LinkTableInfo::new("e2e_cancel_parent_tags", "parent_id", "tag_id");

        let items = items_fixture();
        for operation in ["create", "rollback", "release"] {
            sweep_session(
                &format!("session savepoint {operation}"),
                &items,
                items_state,
                async |session, cx| {
                    session.add(&Item { id: None, name: "saved pending row".into(), owner: None });
                    match session.savepoint(cx, "outer").await {
                        Outcome::Ok(()) => {}
                        failure => return failure,
                    }
                    if operation == "create" {
                        return Outcome::Ok(());
                    }
                    match session.savepoint(cx, "inner").await {
                        Outcome::Ok(()) => {}
                        failure => return failure,
                    }
                    session.add(&item_of(99, "inside savepoint"));
                    match session.flush(cx).await {
                        Outcome::Ok(()) => {}
                        failure => return failure,
                    }
                    if operation == "rollback" {
                        session.rollback_to(cx, "outer").await
                    } else {
                        match session.release(cx, "inner").await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                        session.release(cx, "outer").await
                    }
                },
            )
            .await;
        }
        sweep_session("session chunked bulk insert", &items, items_state, async |s, cx| {
            let rows = [item_of(99, "first chunk"), item_of(100, "second chunk")];
            s.bulk_insert_with_batch_size(cx, &rows, 1).await.map(|_| ())
        })
        .await;

        sweep_session("session mixed-shape bulk insert", &items, items_state, async |s, cx| {
            let rows = [
                item_of(99, "explicit"),
                Item { id: None, name: "generated".into(), owner: None },
            ];
            s.bulk_insert(cx, &rows).await.map(|_| ())
        })
        .await;

        sweep_session("session bulk update", &items, items_state, async |s, cx| {
            let rows = [item_of(1, "first update"), item_of(2, "second update")];
            s.bulk_update(cx, &rows).await.map(|_| ())
        })
        .await;

        // The second identity read happens after an acknowledged UPDATE
        // prefix. Cancellation must retain ownership of that prefix until
        // rollback, including the final read immediately before COMMIT.
        sweep_session("session tracked UPDATE identity verification", &items, items_state, async |session, cx| {
            for (id, name) in [(1_i64, "first updated"), (2_i64, "second updated")] {
                let mut item = match session.get::<Item>(cx, id).await {
                    Outcome::Ok(Some(item)) => item,
                    Outcome::Ok(None) => panic!("seeded update row is missing"),
                    failure => return failure.map(|_| ()),
                };
                item.name = name.into();
                session.mark_dirty(&item);
            }
            assert_eq!(session.pending_dirty_count(), 2);
            session.commit(cx).await
        })
        .await;

        let inheritance = inheritance_fixture();
        for selected in ["parent", "child", "both"] {
            sweep_session(
                &format!("session joined {selected} UPDATE identity verification"),
                &inheritance,
                inheritance_state,
                async |session, cx| {
                    let mut prefix = match session.get::<Person>(cx, 1_i64).await {
                        Outcome::Ok(Some(person)) => person,
                        Outcome::Ok(None) => panic!("seeded update prefix is missing"),
                        failure => return failure.map(|_| ()),
                    };
                    prefix.name = "updated prefix".into();
                    session.mark_dirty(&prefix);
                    let mut student = match session.get::<Student>(cx, 2_i64).await {
                        Outcome::Ok(Some(student)) => student,
                        Outcome::Ok(None) => panic!("seeded joined update row is missing"),
                        failure => return failure.map(|_| ()),
                    };
                    if selected != "child" {
                        student.person.name = "updated parent".into();
                    }
                    if selected != "parent" {
                        student.grade = "updated child".into();
                    }
                    session.mark_dirty(&student);
                    assert_eq!(session.pending_dirty_count(), 2);
                    session.commit(cx).await
                },
            )
            .await;
        }

        sweep_session("session relationship flush", &family, family_state, async |s, cx| {
            let tag = Tag { id: 99, label: "new linked tag".into() };
            s.add(&tag);
            match s.flush(cx).await {
                Outcome::Ok(()) => {}
                other => return other,
            }
            let mut parents = [parent(1, "ann")];
            parents[0].tags.link(&tag);
            parents[0].tags.unlink(&Tag { id: 7, label: "old tag".into() });
            let outcome = s
                .flush_related_many(
                    cx,
                    &mut parents,
                    |p| &mut p.tags,
                    |p| Value::from(p.id),
                    &link,
                )
                .await;
            if outcome.is_ok() {
                assert!(!parents[0].tags.has_pending_ops());
            } else {
                assert_eq!(parents[0].tags.pending_links(), vec![vec![Value::BigInt(99)]]);
                assert_eq!(parents[0].tags.pending_unlinks(), vec![vec![Value::BigInt(7)]]);
            }
            outcome.map(|_| ())
        })
        .await;

        sweep_session("session get", &family, family_state, async |s, cx| {
            s.get::<Parent>(cx, 1).await.map(|_| ())
        })
        .await;

        sweep_session("session add+flush", &family, family_state, async |s, cx| {
            s.add(&parent(9, "new parent"));
            s.flush(cx).await
        })
        .await;

        sweep_session("session commit", &family, family_state, async |s, cx| {
            s.add(&parent(9, "committed parent"));
            s.commit(cx).await
        })
        .await;

        // Cross the generated-key RETURNING read and the post-trigger identity
        // check after a completed INSERT prefix. Every cancellation point must
        // preserve rollback ownership and restore the original database rows.
        let generated_items = items_fixture();
        sweep_session(
            "session generated INSERTs and surviving-identity verification",
            &generated_items,
            items_state,
            async |session, cx| {
                session.add(&Item { id: None, name: "first generated".into(), owner: None });
                session.add(&Item { id: None, name: "second generated".into(), owner: None });
                session.commit(cx).await
            },
        )
        .await;

        sweep_session("session rollback", &family, family_state, async |s, cx| {
            s.add(&parent(9, "rolled back parent"));
            match s.flush(cx).await {
                Outcome::Ok(()) => {}
                other => return other,
            }
            s.rollback(cx).await
        })
        .await;

        sweep_session("session with_retry cleanup", &family, family_state, async |s, cx| {
            let policy = RetryPolicy::immediate().max_attempts(2);
            let mut attempts = 0;
            // The first attempt writes, then fails before COMMIT. The healthy
            // path crosses ROLLBACK before beginning a second transaction, so
            // the sweep includes cancellation of cleanup itself.
            let outcome = s
                .with_retry(cx, &policy, async |cx, session| {
                    assert!(
                        !cx.is_cancel_requested(),
                        "retry work must not restart after cancellation"
                    );
                    attempts += 1;
                    session.add(&parent(9, "retried parent"));
                    match session.flush(cx).await {
                        Outcome::Ok(()) => {}
                        other => return other,
                    }
                    if attempts == 1 {
                        Outcome::Err(Error::Timeout)
                    } else {
                        Outcome::Ok(())
                    }
                })
                .await;
            let log = s.connection().log();
            if let Some(cancelled_at) = log.iter().position(|record| record.cancelled_before) {
                assert!(
                    !log[cancelled_at + 1..]
                        .iter()
                        .any(|record| record.sql.as_deref() == Some("BEGIN")),
                    "retry must not begin another attempt after cancellation: {log:?}"
                );
                if log[cancelled_at].sql.as_deref() == Some("ROLLBACK") {
                    assert_eq!(attempts, 1, "cancelled cleanup stops before the next body");
                    assert!(
                        s.in_transaction(),
                        "cancelled rollback must retain ownership for fresh-context recovery: {log:?}"
                    );
                }
            } else {
                assert!(matches!(&outcome, Outcome::Ok(())));
                assert_eq!(attempts, 2, "the baseline must exercise an actual retry");
                assert!(
                    log.iter().any(|record| record.sql.as_deref() == Some("ROLLBACK")),
                    "the baseline must include acknowledged retry cleanup"
                );
            }
            // sweep_session checks every cancellation outcome and the commit
            // log, then uses a fresh Cx to roll back retained ownership before
            // requiring the original database snapshot.
            outcome
        })
        .await;

        sweep_session("session refresh", &family, family_state, async |s, cx| {
            let ann = parent(1, "ann");
            s.refresh(cx, &ann).await.map(|_| ())
        })
        .await;

        sweep_session("session merge", &family, family_state, async |s, cx| {
            s.merge(cx, parent(1, "merged ann"), true).await.map(|_| ())
        })
        .await;

        let pending_keys = Fixture {
            ddl: vec!["CREATE TABLE e2e_cancel_pending_keys (code TEXT COLLATE NOCASE PRIMARY KEY, label TEXT)"],
            seed: vec!["INSERT INTO e2e_cancel_pending_keys VALUES ('durable','stored')"],
        };
        for batch in [false, true] {
            sweep_session(
                if batch { "get_many with an unflushed alias" } else { "merge an unflushed alias" },
                &pending_keys,
                async |cx, conn| snapshot_table(cx, conn,
                    "SELECT code, label FROM e2e_cancel_pending_keys ORDER BY code",
                ).await,
                async |session, cx| {
                    let token = session.add(&PendingKey { code: "Alpha".into(), label: "original".into() });
                    let result = if batch {
                        session.get_many_by_pk::<PendingKey>(cx, &[
                            vec!["durable".into()], vec!["ALPHA".into()],
                        ]).await.map(|rows| {
                            assert_eq!(rows[0].as_ref().unwrap().label, "stored");
                            assert_eq!(rows[1].as_ref().unwrap().code, "Alpha");
                        })
                    } else {
                        session.merge(cx, PendingKey { code: "ALPHA".into(), label: "changed".into() }, true)
                            .await.map(|merged| assert_eq!(merged.code, "Alpha"))
                    };
                    if !result.is_ok() {
                        assert_eq!(session.tracked_count(), 1, "no stored prefix enrolled");
                    }
                    assert_eq!(session.pending_new_count(), 1);
                    assert_eq!(session.pending_dirty_count(), 0);
                    let expected = if !batch && result.is_ok() { "changed" } else { "original" };
                    assert_eq!(session.tracked::<PendingKey>(&token).unwrap().label, expected);
                    result
                },
            ).await;
        }

        sweep_session("session load_lazy", &family, family_state, async |s, cx| {
            // The child was seeded with parent_id = 1; `load_lazy` must fetch
            // exactly that parent row through the wrapper.
            let kid = child(11, 1, "first");
            s.load_lazy(&kid.parent, cx).await.map(|_| ())
        })
        .await;

        sweep_session("session load_many", &family, family_state, async |s, cx| {
            let kids = vec![child(11, 1, "first"), child(13, 2, "third")];
            s.load_many(cx, &kids, |c: &Child| &c.parent)
                .await
                .map(|_| ())
        })
        .await;

        let mut alternate_family = family_fixture();
        alternate_family.ddl[0] = "CREATE TABLE e2e_cancel_parents (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE NOT NULL UNIQUE)";
        sweep_session("session alternate lazy lookup", &alternate_family, family_state, async |s, cx| {
            let mut related = Lazy::<Parent>::from_fk_columns("ANN", &["name"]);
            let outcome = related.load(cx, s).await.map(|value| {
                let value = value.expect("case-insensitive unique-name target");
                assert_eq!(value.id, 1);
                assert_eq!(value.name, "ann");
            });
            if !outcome.is_ok() {
                assert!(!related.is_loaded());
                assert_eq!(s.tracked_count(), 0);
            }
            outcome
        }).await;

        sweep_session("session bounded alternate relationship batch", &alternate_family, family_state, async |s, cx| {
            let kids: Vec<_> = (0..501).map(|index| {
                let mut kid = child(index, 1, "lookup owner");
                let name = match index {
                    0 => "ANN".to_owned(),
                    1 => "ann".to_owned(),
                    500 => "BOB".to_owned(),
                    _ => format!("missing-{index}"),
                };
                kid.parent = Lazy::from_fk_columns(name, &["name"]);
                kid
            }).collect();
            let outcome = s.load_many(cx, &kids, |kid| &kid.parent).await;
            if let Outcome::Ok(loaded) = &outcome {
                assert_eq!(*loaded, 3);
                assert_eq!(kids[0].parent.get().unwrap().id, 1);
                assert_eq!(kids[1].parent.get().unwrap().id, 1);
                assert_eq!(kids[500].parent.get().unwrap().id, 2);
                assert_eq!(s.tracked_count(), 2);
            } else {
                assert!(kids.iter().all(|kid| !kid.parent.is_loaded()));
                assert_eq!(s.tracked_count(), 0, "a cancelled suffix must not enroll a valid prefix");
            }
            outcome.map(|_| ())
        }).await;

        sweep_session("session alternate pending collated collision", &alternate_family, family_state, async |s, cx| {
            s.add(&parent(90, "ANN"));
            let mut kids = [child(11, 2, "valid prefix"), child(12, 1, "collision")];
            kids[0].parent = Lazy::from_fk_columns("bob", &["name"]);
            kids[1].parent = Lazy::from_fk_columns("ann", &["name"]);
            let outcome = s.load_many(cx, &kids, |kid| &kid.parent).await;
            assert!(kids.iter().all(|kid| !kid.parent.is_loaded()));
            assert_eq!(s.tracked_count(), 1, "the valid database prefix must not be enrolled");
            assert_eq!(s.pending_new_count(), 1);
            match outcome {
                Outcome::Err(Error::Custom(message)) => {
                    assert!(message.contains("ambiguous to-one relationship"), "{message}");
                    Outcome::Ok(())
                }
                Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
                other => panic!("pending ANN must collide with stored ann under NOCASE: {other:?}"),
            }
        }).await;

        let mut empty_alternate_family = family_fixture();
        empty_alternate_family.ddl[0] = alternate_family.ddl[0];
        empty_alternate_family.seed.clear();
        sweep_session("session alternate native pending collation", &empty_alternate_family, family_state, async |s, cx| {
            s.add(&parent(90, "ann"));
            let unresolved = Lazy::<Parent>::from_fk_columns("ANN", &["name"]);
            let outcome = s.load_lazy(&unresolved, cx).await;
            assert_eq!(s.tracked_count(), 1);
            assert_eq!(s.pending_new_count(), 1);
            match outcome {
                Outcome::Ok(true) => assert_eq!(unresolved.get().unwrap().id, 90),
                Outcome::Cancelled(reason) => {
                    assert!(!unresolved.is_loaded());
                    return Outcome::Cancelled(reason);
                }
                other => panic!("native NOCASE comparison must resolve the pending row without flushing: {other:?}"),
            }
            let exact = Lazy::<Parent>::from_fk_columns("ann", &["name"]);
            let outcome = s.load_lazy(&exact, cx).await;
            if let Outcome::Ok(true) = &outcome {
                assert_eq!(exact.get().unwrap().id, 90, "exact pending lookups still work before flush");
            } else if outcome.is_ok() {
                panic!("exact pending lookup was lost");
            } else {
                assert!(!exact.is_loaded());
            }
            assert_eq!(s.pending_new_count(), 1);
            outcome.map(|_| ())
        }).await;

        sweep_session("session alternate collated pending edit", &alternate_family, family_state, async |s, cx| {
            let mut ann = match s.get::<Parent>(cx, 1_i64).await {
                Outcome::Ok(Some(ann)) => ann,
                Outcome::Ok(None) => panic!("seeded parent missing"),
                failure => return failure.map(|_| ()),
            };
            ann.name = "ANN".into();
            s.mark_dirty(&ann);
            let related = Lazy::<Parent>::from_fk_columns("ann", &["name"]);
            let outcome = s.load_lazy(&related, cx).await;
            if let Outcome::Ok(true) = &outcome {
                let found = related.get().unwrap();
                assert_eq!((found.id, found.name.as_str()), (1, "ANN"));
            } else if outcome.is_ok() {
                panic!("a case-only pending key edit must retain native membership");
            } else {
                assert!(!related.is_loaded());
            }
            assert_eq!(s.tracked_count(), 1);
            assert_eq!(s.pending_dirty_count(), 1);
            outcome.map(|_| ())
        }).await;

        sweep_session(
            "session load_one_to_many",
            &family,
            family_state,
            async |s, cx| {
                let mut parents = vec![parent(1, "ann")];
                s.load_one_to_many(cx, &mut parents, |p| &mut p.children, |p| Value::from(p.id))
                    .await
                    .map(|_| ())
            },
        )
        .await;

        sweep_session(
            "session load_many_to_many",
            &family,
            family_state,
            async |s, cx| {
                let mut parents = vec![parent(1, "ann")];
                s.load_many_to_many_pk(
                    cx,
                    &mut parents,
                    |p| &mut p.tags,
                    |p| vec![Value::from(p.id)],
                    &link,
                )
                .await
                .map(|_| ())
            },
        )
        .await;
    });
}

#[test]
fn cancellation_sweep_pool_ops_on_c_sqlite_memory() {
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("asupersync runtime");
    rt.block_on(async {
        // Already-cancelled entry must not call the factory. Checkout validation
        // delegates to the real driver and is swept separately below;
        // checkpoint-exhaustive timing lives in the pool's lab tests.
        let cancelled = Cx::for_testing();
        cancelled.cancel_with(asupersync::CancelKind::User, Some("pool acquire sweep"));
        let pool: sqlmodel_pool::Pool<CancelAt<SqliteConnection>> =
            sqlmodel_pool::Pool::new(sqlmodel_pool::PoolConfig::new(2).test_on_checkout(false));
        match pool
            .acquire(&cancelled, || async {
                // Never executed for an already-cancelled Cx; the Err keeps
                // the factory's type honest if that ever changes.
                Outcome::Err(Error::Custom(
                    "pool acquire factory ran for a cancelled Cx".to_owned(),
                ))
            })
            .await
        {
            Outcome::Cancelled(_) => {}
            Outcome::Ok(_) => panic!("cancelled acquire must not hand out a lease"),
            Outcome::Err(_) => panic!("cancelled acquire must be Cancelled, not Err"),
            Outcome::Panicked(_) => panic!("cancelled acquire must be Cancelled, not Panicked"),
        }
        assert_eq!(pool.stats().acquires, 0, "no lease was handed out");
        assert_eq!(pool.stats().connections_created, 0, "factory never ran");

        for check_connection in [true, false] {
            let checkpoints = sweep_pool_checkout_validation(0, check_connection).await;
            assert_eq!(checkpoints, 3, "three successive idle validations recorded");
            for cancel_from in 1..=checkpoints {
                sweep_pool_checkout_validation(cancel_from, check_connection).await;
            }
            eprintln!(
                "cancel-sweep pool checkout (health probe={check_connection}): k=1..={checkpoints} all Cancelled, retired exactly once, capacity recovered"
            );
        }
    });
}

/// Cancel each successive checkout validation of a real SQLite connection. The
/// connection is owned by the pool, so a failed validation destroys its log;
/// observe every successful prefix through the lease, then check cancellation
/// and ownership through the Cx, factory calls and pool counters.
async fn sweep_pool_checkout_validation(cancel_from: u64, check_connection: bool) -> u64 {
    let cx = Cx::for_testing();
    let factory_calls = AtomicUsize::new(0);
    let pool = sqlmodel_pool::Pool::new(
        sqlmodel_pool::PoolConfig::new(1)
            .min_connections(0)
            .test_on_checkout(check_connection),
    );
    let factory = || async {
        factory_calls.fetch_add(1, Ordering::SeqCst);
        Outcome::Ok(CancelAt::new(
            SqliteConnection::open_memory().expect("checkout sweep database"),
            cancel_from,
        ))
    };
    let first = expect_outcome(pool.acquire(&cx, &factory).await, "checkout sweep seed");
    assert_eq!(
        first.calls_made(),
        0,
        "new connections need no idle validation"
    );
    drop(first);

    let mut checkpoints = 0;
    for checkpoint in 1..=3 {
        match pool.acquire(&cx, &factory).await {
            Outcome::Ok(lease) => {
                assert!(
                    cancel_from == 0 || checkpoint < cancel_from,
                    "checkout {checkpoint} handed out a cancelled connection"
                );
                checkpoints = lease.calls_made();
                assert_eq!(checkpoints, checkpoint, "one validation per checkout");
                let log = lease.log();
                assert!(
                    log.iter().all(|entry| {
                        entry.call == "validate_for_pool" && !entry.cancelled_before
                    }),
                    "checkout sweep prefix: {log:?}"
                );
                assert!(!cx.is_cancel_requested());
                drop(lease);
            }
            Outcome::Cancelled(_) => {
                assert_eq!(checkpoint, cancel_from, "correct cancellation checkpoint");
                assert!(
                    cx.is_cancel_requested(),
                    "driver wrapper injected cancellation"
                );
                let stats = pool.stats();
                assert_eq!(stats.total_connections, 0, "cancelled validation retired");
                assert_eq!(stats.active_connections, 0, "no leaked lease");
                assert_eq!(stats.idle_connections, 0, "cancelled connection not reused");
                assert_eq!(stats.pending_requests, 0, "no leaked waiter");
                assert_eq!(stats.connections_closed, 1, "retired exactly once");
                assert_eq!(
                    stats.acquires, checkpoint,
                    "no lease for cancelled validation"
                );
                assert_eq!(stats.timeouts, 0, "cancellation is not a timeout");
                assert_eq!(
                    factory_calls.load(Ordering::SeqCst),
                    1,
                    "no retry after cancellation"
                );
                break;
            }
            Outcome::Err(error) => {
                panic!("checkout sweep returned Err instead of Cancelled: {error}")
            }
            Outcome::Panicked(info) => panic!("checkout sweep panicked: {info:?}"),
        }
    }
    assert_eq!(
        factory_calls.load(Ordering::SeqCst),
        1,
        "only the original factory ran"
    );

    let fresh_cx = Cx::for_testing();
    if cancel_from != 0 {
        assert!(
            cx.is_cancel_requested(),
            "cancellation checkpoint was reached"
        );
        let fresh = expect_outcome(
            pool.acquire(&fresh_cx, || async {
                Outcome::Ok(CancelAt::new(
                    SqliteConnection::open_memory().expect("replacement sweep database"),
                    0,
                ))
            })
            .await,
            "replacement after checkout cancellation",
        );
        let rows = expect_outcome(
            fresh.query(&fresh_cx, "SELECT 1", &[]).await,
            "replacement query",
        );
        assert_eq!(rows[0].get_as::<i64>(0).expect("SELECT 1"), 1);
        assert_eq!(
            pool.stats().connections_created,
            2,
            "retired slot was reusable"
        );
        drop(fresh);
    }
    expect_outcome(
        pool.close_and_drain(&fresh_cx).await,
        "checkout sweep drain",
    );
    let drained = pool.stats();
    assert_eq!(drained.total_connections, 0);
    assert_eq!(drained.active_connections, 0);
    assert_eq!(drained.pending_requests, 0);
    assert_eq!(drained.connections_created, drained.connections_closed);
    checkpoints
}

#[test]
fn native_scoped_introspection_cancels_at_every_catalog_read() {
    let runtime = RuntimeBuilder::current_thread()
        .build()
        .expect("namespace sweep runtime");
    let mut exercised = false;
    for driver in sqlmodel_e2e::DriverUnderTest::available() {
        match driver {
            sqlmodel_e2e::DriverUnderTest::Postgres(config) => {
                exercised = true;
                runtime.block_on(async {
                    let conn = expect_outcome(
                        sqlmodel_postgres::SharedPgConnection::connect(&Cx::for_testing(), config)
                            .await,
                        "namespace sweep connection",
                    );
                    sweep_scoped_introspection(conn).await;
                });
            }
            sqlmodel_e2e::DriverUnderTest::MySql(config)
            | sqlmodel_e2e::DriverUnderTest::MariaDb(config) => {
                exercised = true;
                runtime.block_on(async {
                    let conn = expect_outcome(
                        sqlmodel_mysql::SharedMySqlConnection::connect(&Cx::for_testing(), config)
                            .await,
                        "namespace sweep connection",
                    );
                    sweep_scoped_introspection(conn).await;
                });
            }
            _ => {}
        }
    }
    if !exercised {
        eprintln!("Native namespace cancellation sweep not exercised: no network test URL");
    }
}

async fn sweep_scoped_introspection<C: Connection + Clone>(conn: C) {
    let setup = Cx::for_testing();
    let dialect = conn.dialect();
    let namespace = sqlmodel_e2e::unique_table("e2e_cancel_scope");
    let quoted = dialect.quote_identifier(&namespace);
    let kind = if dialect == Dialect::Postgres {
        "SCHEMA"
    } else {
        "DATABASE"
    };
    for sql in [
        format!("CREATE {kind} {quoted}"),
        format!("CREATE TABLE {quoted}.first_table (id INTEGER PRIMARY KEY)"),
        format!(
            "CREATE TABLE {quoted}.second_table (id INTEGER PRIMARY KEY, first_id INTEGER, FOREIGN KEY (first_id) REFERENCES {quoted}.first_table(id))"
        ),
        format!("INSERT INTO {quoted}.first_table VALUES (1)"),
        format!("INSERT INTO {quoted}.second_table VALUES (2,1)"),
    ] {
        expect_outcome(
            conn.execute(&setup, &sql, &[]).await,
            "namespace sweep setup",
        );
    }
    let inspector = Introspector::new(dialect);
    for operation in 0..2 {
        let mut checkpoints = 0;
        let mut checkpoint = 0;
        loop {
            let cx = Cx::for_testing();
            let wrapped = CancelAt::new(conn.clone(), checkpoint);
            let result = if operation == 0 {
                inspector
                    .table_names_in(&cx, &wrapped, &quoted)
                    .await
                    .map(|names| names.len())
            } else {
                inspector
                    .introspect_namespaces(&cx, &wrapped, &[&quoted])
                    .await
                    .map(|schema| schema.tables.len())
            };
            if checkpoint == 0 {
                assert_eq!(expect_outcome(result, "namespace sweep baseline"), 2);
                checkpoints = wrapped.calls_made();
                assert!(checkpoints > 0);
            } else {
                assert!(
                    matches!(result, Outcome::Cancelled(_)),
                    "operation {operation}, checkpoint {checkpoint}: {result:?}"
                );
                assert!(wrapped.cancellation_injected());
                assert!(
                    wrapped
                        .log()
                        .iter()
                        .all(|record| record.call == "query" || record.call == "query_one")
                );
                let rows = expect_outcome(
                    conn.query(
                        &setup,
                        &format!("SELECT COUNT(*) FROM {quoted}.second_table WHERE first_id=1"),
                        &[],
                    )
                    .await,
                    "namespace sweep state",
                );
                assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 1);
            }
            if checkpoint == checkpoints {
                break;
            }
            checkpoint += 1;
        }
    }
    let cancelled = Cx::for_testing();
    cancelled.set_cancel_requested(true);
    assert!(matches!(
        inspector
            .introspect_namespaces(&cancelled, &conn, &[])
            .await,
        Outcome::Cancelled(_)
    ));
    for sql in [
        format!("DROP TABLE {quoted}.second_table"),
        format!("DROP TABLE {quoted}.first_table"),
        format!("DROP {kind} {quoted}"),
    ] {
        expect_outcome(
            conn.execute(&setup, &sql, &[]).await,
            "namespace sweep cleanup",
        );
    }
}

#[test]
fn mysql_returning_mutations_cancel_atomically_at_every_driver_call() {
    let drivers = sqlmodel_e2e::DriverUnderTest::available();
    let runtime = RuntimeBuilder::current_thread()
        .build()
        .expect("returning sweep runtime");
    let mut exercised = false;
    for driver in drivers {
        let config = match driver {
            sqlmodel_e2e::DriverUnderTest::MySql(config)
            | sqlmodel_e2e::DriverUnderTest::MariaDb(config) => config,
            _ => continue,
        };
        exercised = true;
        runtime.block_on(async {
            // UPDATE, key-changing UPDATE, DELETE, and bulk upsert each discover
            // their own call count on the actual network driver.
            for operation in 0..4 {
                let count = mysql_returning_cancel_once(&config, operation, 0).await;
                assert!(
                    count >= 4,
                    "RETURNING must include capture, mutation and finalization"
                );
                for checkpoint in 1..=count {
                    mysql_returning_cancel_once(&config, operation, checkpoint).await;
                }
            }
        });
    }
    if !exercised {
        eprintln!("MySQL/MariaDB RETURNING cancellation sweep not exercised: no network test URL");
    }
}

async fn mysql_returning_cancel_once(
    config: &sqlmodel_mysql::MySqlConfig,
    operation: u8,
    cancel_from: u64,
) -> u64 {
    use sqlmodel::{DeleteBuilder, UpdateBuilder};
    use sqlmodel_mysql::SharedMySqlConnection;

    let setup = Cx::for_testing();
    let conn = expect_outcome(
        SharedMySqlConnection::connect(&setup, config.clone()).await,
        "connect returning sweep",
    );
    for sql in [
        "DROP TABLE IF EXISTS e2e_cancel_items",
        "CREATE TABLE e2e_cancel_items (id BIGINT PRIMARY KEY, name VARCHAR(100) NOT NULL, owner BIGINT)",
        "INSERT INTO e2e_cancel_items VALUES (1, 'alpha', 10), (2, 'beta', NULL)",
    ] {
        expect_outcome(
            conn.execute(&setup, sql, &[]).await,
            "prepare returning sweep",
        );
    }
    let wrapped = CancelAt::new(conn, cancel_from);
    let cx = Cx::for_testing();
    let outcome = match operation {
        0 => {
            UpdateBuilder::<Item>::empty()
                .set("name", "changed")
                .filter(Expr::col("id").le(2_i64))
                .execute_returning(&cx, &wrapped)
                .await
        }
        1 => {
            UpdateBuilder::<Item>::empty()
                .set("id", 42_i64)
                .filter(Expr::col("id").eq(1_i64))
                .execute_returning(&cx, &wrapped)
                .await
        }
        2 => {
            DeleteBuilder::<Item>::new()
                .filter(Expr::col("id").eq(1_i64))
                .execute_returning(&cx, &wrapped)
                .await
        }
        3 => {
            let values = [item_of(1, "upserted"), item_of(99, "inserted")];
            insert_many!(&values)
                .on_conflict_do_update(&["name"])
                .execute_returning(&cx, &wrapped)
                .await
        }
        _ => unreachable!(),
    };
    let count = wrapped.calls_made();
    let log = wrapped.log();
    if cancel_from == 0 {
        let rows = expect_outcome(outcome, "returning sweep baseline");
        assert_eq!(
            rows.len(),
            if operation == 0 || operation == 3 {
                2
            } else {
                1
            }
        );
    } else {
        assert!(
            matches!(outcome, Outcome::Cancelled(_)),
            "operation {operation} checkpoint {cancel_from}: {outcome:?}"
        );
        assert!(wrapped.cancellation_injected());
        let cancelled = usize::try_from(cancel_from - 1).unwrap();
        assert!(log[cancelled].cancelled_before);
        assert!(
            log.iter()
                .skip(cancelled + 1)
                .all(|call| call.call != "tx.commit"),
            "commit after cancellation: {log:?}"
        );
    }
    // CancelAt injects before delegation, including before COMMIT dispatch;
    // this sweep does not simulate a lost commit acknowledgement. Close the
    // sole connection owner before independently checking durable state.
    wrapped
        .close(&setup)
        .await
        .expect("close returning sweep connection");
    let observer = expect_outcome(
        SharedMySqlConnection::connect(&setup, config.clone()).await,
        "connect returning sweep observer",
    );
    let rows = expect_outcome(
        observer
            .query(
                &setup,
                "SELECT id, name, owner FROM e2e_cancel_items ORDER BY id FOR UPDATE",
                &[],
            )
            .await,
        "observe durable returning sweep state",
    );
    let state: Vec<(i64, String, Option<i64>)> = rows
        .iter()
        .map(|row| {
            (
                row.get_as(0).unwrap(),
                row.get_as(1).unwrap(),
                row.get_as(2).unwrap(),
            )
        })
        .collect();
    let expected = if cancel_from != 0 {
        vec![(1, "alpha".into(), Some(10)), (2, "beta".into(), None)]
    } else {
        match operation {
            0 => vec![(1, "changed".into(), Some(10)), (2, "changed".into(), None)],
            1 => vec![(2, "beta".into(), None), (42, "alpha".into(), Some(10))],
            2 => vec![(2, "beta".into(), None)],
            3 => vec![
                (1, "upserted".into(), Some(10)),
                (2, "beta".into(), None),
                (99, "inserted".into(), None),
            ],
            _ => unreachable!(),
        }
    };
    assert_eq!(
        state, expected,
        "operation {operation} checkpoint {cancel_from}: durable state"
    );
    expect_outcome(
        observer
            .execute(&setup, "DROP TABLE e2e_cancel_items", &[])
            .await,
        "cleanup returning sweep",
    );
    observer
        .close(&setup)
        .await
        .expect("close returning observer");
    count
}
