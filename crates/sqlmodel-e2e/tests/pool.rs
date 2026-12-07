//! `Pool` holding real driver connections (it had only ever held a mock).
//!
//! Every driver that can open more than one connection to the same database
//! gets the same script: fill the pool to `max_connections`, run a statement
//! on every lease, prove the next acquire times out, prove a release makes it
//! succeed again without creating a connection, cycle leases, then
//! `close_and_drain` and prove the pool refuses further acquires.
//!
//! A second script uses OS threads as real waiters: `max_lifetime` retirement,
//! waiters queued behind a full pool that are served in turn once leases
//! return (never by creating an extra connection), and `close_and_drain`
//! refusing queued waiters promptly while still waiting for active leases.

// The all-driver fan-out witness nests the cancellation-aware acquisition
// future inside spawned tasks. Allow the compiler to prove its Send bounds
// without suppressing the recursion-depth warning or changing the witness.
#![recursion_limit = "256"]

use std::future::Future;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use asupersync::runtime::{Runtime, RuntimeBuilder};
use asupersync::{Budget, Cx, Outcome};
use sqlmodel::prelude::*;
use sqlmodel::{
    ModuloShardChooser, Pool, PoolConfig, QueryHints, ReplicaPool, ReplicaTarget, ShardedPool,
};
use sqlmodel_core::error::PoolErrorKind;
use sqlmodel_e2e::{DriverUnderTest, expect_outcome, parse_postgres_url};
use sqlmodel_frankensqlite::FrankenConnection;
use sqlmodel_mysql::SharedMySqlConnection;
use sqlmodel_postgres::{PgConfig, SharedPgConnection};
use sqlmodel_sqlite::SqliteConnection;

const MAX: usize = 3;
const ACQUIRE_TIMEOUT_MS: u64 = 250;

#[derive(sqlmodel::Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
#[sqlmodel(table = "routed_items", shard_key = "tenant_id")]
struct RoutedItem {
    #[sqlmodel(primary_key)]
    id: i64,
    tenant_id: i64,
}

async fn open_routed_database(cx: &Cx, name: String) -> Outcome<SqliteConnection, Error> {
    let conn = SqliteConnection::open_memory().expect("open routed database");
    expect_outcome(
        conn.execute(cx, "CREATE TABLE route (name TEXT NOT NULL)", &[])
            .await,
        "create database marker",
    );
    expect_outcome(
        conn.execute(cx, "INSERT INTO route VALUES (?1)", &[Value::Text(name)])
            .await,
        "insert database marker",
    );
    expect_outcome(
        conn.execute(
            cx,
            "CREATE TABLE routed_items (id INTEGER PRIMARY KEY, tenant_id INTEGER NOT NULL)",
            &[],
        )
        .await,
        "create routed data",
    );
    Outcome::Ok(conn)
}

async fn database_route(cx: &Cx, conn: &impl Connection) -> String {
    expect_outcome(
        conn.query_one(cx, "SELECT name FROM route", &[]).await,
        "read database marker",
    )
    .expect("database marker")
    .get_named("name")
    .expect("text marker")
}

#[test]
fn sqlite_pool_opens_its_minimum_before_serving_callers() {
    let runtime = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    runtime.block_on(async {
        let opens = std::cell::Cell::new(0);
        let factory = || {
            let id = opens.get() + 1;
            opens.set(id);
            open_routed_database(&cx, id.to_string())
        };
        assert!(matches!(
            Pool::connect(&cx, PoolConfig::new(1).min_connections(2), &factory).await,
            Outcome::Err(Error::Pool(error)) if error.kind == PoolErrorKind::Config
        ));
        let lazy = expect_outcome(
            Pool::connect(&cx, PoolConfig::new(1).min_connections(0), &factory).await,
            "empty pool",
        );
        assert_eq!(lazy.total_count(), 0);
        assert_eq!(opens.get(), 0);
        let pool = expect_outcome(
            Pool::connect(&cx, PoolConfig::new(3).min_connections(2), &factory).await,
            "open the minimum",
        );
        let stats = pool.stats();
        assert_eq!(
            (
                stats.idle_connections,
                stats.active_connections,
                stats.acquires
            ),
            (2, 0, 0)
        );
        let a = expect_outcome(pool.acquire(&cx, &factory).await, "first warm connection");
        let b = expect_outcome(pool.acquire(&cx, &factory).await, "second warm connection");
        assert_ne!(database_route(&cx, &a).await, database_route(&cx, &b).await);
        assert_eq!(opens.get(), 2);
        let c = expect_outcome(pool.acquire(&cx, &factory).await, "grow pool");
        assert_eq!(database_route(&cx, &c).await, "3");
        assert_eq!(opens.get(), 3);
        drop((a, b, c));
        assert_eq!((pool.idle_count(), pool.stats().acquires), (3, 3));
    });
}

#[test]
fn session_owns_a_sqlite_lease_until_commit_or_abandonment() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let pool = Pool::new(PoolConfig::new(1).test_on_checkout(false));
        let factory = || open_routed_database(&cx, "primary".into());
        let lease = expect_outcome(pool.acquire(&cx, &factory).await, "lease");
        let mut session = Session::new(lease);
        session.add(&RoutedItem {
            id: 11,
            tenant_id: 22,
        });
        expect_outcome(session.commit(&cx).await, "commit tracked item");
        assert_eq!(pool.active_count(), 1);
        drop(session);
        assert_eq!(pool.idle_count(), 1);

        let lease = expect_outcome(pool.acquire(&cx, &factory).await, "reuse lease");
        let rows = expect_outcome(
            sqlmodel::select!(RoutedItem).all(&cx, &lease).await,
            "typed read",
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].tenant_id, 22);
        assert_eq!(pool.stats().connections_created, 1);
        let tx = expect_outcome(lease.begin_schema_change(&cx).await, "native schema guard");
        expect_outcome(tx.rollback(&cx).await, "restore schema settings");
        let mut abandoned = Session::new(lease);
        expect_outcome(abandoned.begin(&cx).await, "start abandoned transaction");
        drop(abandoned);

        // Driver validation rejects the abandoned transaction even with the
        // optional health probe disabled. The new in-memory database is empty.
        let lease = expect_outcome(pool.acquire(&cx, &factory).await, "replace abandoned lease");
        assert!(
            expect_outcome(
                sqlmodel::select!(RoutedItem).all(&cx, &lease).await,
                "fresh database"
            )
            .is_empty()
        );
        assert_eq!(pool.stats().connections_closed, 1);
        Connection::close(lease, &cx)
            .await
            .expect("retire physical connection");
        assert_eq!(pool.total_count(), 0);
        let lease = expect_outcome(pool.acquire(&cx, &factory).await, "final lease");
        let closing = Connection::close(lease, &cx);
        assert_eq!(pool.active_count(), 1);
        drop(closing);
        assert_eq!(pool.total_count(), 0);
        assert_eq!(pool.stats().connections_closed, 3);
    });
}

#[test]
fn routed_pools_preserve_actual_database_identity_and_complete_results() {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    rt.block_on(async {
        let mut shards = ShardedPool::new(ModuloShardChooser::new(3));
        for name in ["shard_0", "shard_1", "shard_2"] {
            shards.add_shard(name, Pool::new(PoolConfig::new(1)));
        }
        let opens = std::sync::atomic::AtomicUsize::new(0);
        let open_shard = |name: &str| {
            opens.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // Own the selected configuration before returning its future.
            open_routed_database(&cx, name.to_string())
        };
        for tenant_id in 0..6 {
            let item = RoutedItem {
                id: tenant_id + 1,
                tenant_id,
            };
            let lease = expect_outcome(
                shards.acquire_for_model(&cx, &item, &open_shard).await,
                "route model insert",
            );
            assert_eq!(
                database_route(&cx, &*lease).await,
                format!("shard_{}", tenant_id % 3)
            );
            expect_outcome(
                sqlmodel::insert!(item).execute(&cx, &*lease).await,
                "insert into selected database",
            );
        }
        let hints = QueryHints::new().target(vec![
            "shard_2".into(),
            "shard_0".into(),
            "shard_1".into(),
            "shard_2".into(),
        ]);
        let leases = expect_outcome(
            shards.acquire_for_query(&cx, &hints, &open_shard).await,
            "complete scatter acquisition",
        );
        assert_eq!(leases.len(), 3);
        let mut seen = Vec::new();
        for (name, lease) in &leases {
            assert_eq!(database_route(&cx, &**lease).await, *name);
            let rows = expect_outcome(
                lease
                    .query(&cx, "SELECT tenant_id FROM routed_items", &[])
                    .await,
                "read routed rows",
            );
            assert_eq!(rows.len(), 2);
            for row in rows {
                let tenant: i64 = row.get_named("tenant_id").expect("tenant id");
                assert_eq!(*name, format!("shard_{}", tenant % 3));
                seen.push(tenant);
            }
        }
        seen.sort_unstable();
        assert_eq!(seen, vec![0, 1, 2, 3, 4, 5]);
        assert_eq!(opens.load(std::sync::atomic::Ordering::Relaxed), 3);
        drop(leases);
        shards.get_shard("shard_1").expect("known shard").close();
        assert!(
            matches!(
                shards
                    .acquire_for_query(&cx, &QueryHints::new(), &open_shard)
                    .await,
                Outcome::Err(_)
            ),
            "a closed shard must not produce a successful partial result"
        );
        assert_eq!(shards.stats().active_connections, 0);

        let replicas = ReplicaPool::new(
            Pool::new(PoolConfig::new(1)),
            vec![Pool::new(PoolConfig::new(1)), Pool::new(PoolConfig::new(1))],
        );
        let open_replica = |target| {
            let name = match target {
                ReplicaTarget::Primary => "primary".to_string(),
                ReplicaTarget::Replica(index) => format!("replica_{index}"),
            };
            open_routed_database(&cx, name)
        };
        for expected in ["replica_0", "replica_1", "replica_0", "replica_1"] {
            let lease = expect_outcome(
                replicas.acquire_read(&cx, &open_replica).await,
                "replica route",
            );
            assert_eq!(database_route(&cx, &*lease).await, expected);
        }
        let write = expect_outcome(
            replicas.acquire_write(&cx, &open_replica).await,
            "primary route",
        );
        assert_eq!(database_route(&cx, &*write).await, "primary");
        drop(write);
        let read = expect_outcome(
            replicas.acquire_primary(&cx, &open_replica).await,
            "consistent primary read",
        );
        assert_eq!(database_route(&cx, &*read).await, "primary");
        drop(read);
        let primary_only = ReplicaPool::new(Pool::new(PoolConfig::new(1)), vec![]);
        let fallback = expect_outcome(
            primary_only.acquire_read(&cx, &open_replica).await,
            "primary fallback",
        );
        assert_eq!(database_route(&cx, &*fallback).await, "primary");
    });
}

fn pool_error_kind(e: &Error) -> Option<PoolErrorKind> {
    match e {
        Error::Pool(p) => Some(p.kind),
        _ => None,
    }
}

async fn exercise_abandoned_transaction<C, F, Fut>(cx: &Cx, factory: &F)
where
    C: Connection + 'static,
    F: Fn() -> Fut,
    Fut: Future<Output = Outcome<C, Error>>,
{
    let table = format!("pool_abandoned_{}", std::process::id());
    for probe in [false, true] {
        let pool = Pool::new(PoolConfig::new(1).test_on_checkout(probe));
        let first = expect_outcome(pool.acquire(cx, factory).await, "acquire first lease");
        let create = format!("CREATE TABLE {table} (id INTEGER PRIMARY KEY)");
        let write = format!("INSERT INTO {table} VALUES (1)");
        let count = format!("SELECT COUNT(*) FROM {table}");
        expect_outcome(first.execute(cx, &create, &[]).await, "create marker table");
        expect_outcome(
            first.execute(cx, "BEGIN", &[]).await,
            "begin raw transaction",
        );
        expect_outcome(
            first.execute(cx, &write, &[]).await,
            "insert uncommitted marker",
        );
        drop(first);

        let next = expect_outcome(pool.acquire(cx, factory).await, "replace dirty lease");
        assert_eq!(
            scalar_i64(cx, &*next, &count, &[], "count uncommitted markers").await,
            0
        );
        assert_eq!(pool.stats().connections_created, 2);
        expect_outcome(
            next.execute(cx, &write, &[]).await,
            "commit replacement write",
        );
        drop(next);

        let clean = expect_outcome(pool.acquire(cx, factory).await, "reuse clean lease");
        assert_eq!(
            scalar_i64(cx, &*clean, &count, &[], "count committed markers").await,
            1
        );
        assert_eq!(pool.stats().connections_created, 2);
        expect_outcome(
            clean.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
            "drop marker table",
        );
        drop(clean);
        expect_outcome(pool.close_and_drain(cx).await, "drain pool");
    }
}

async fn exercise<C, F, Fut>(cx: &Cx, name: &str, factory: F)
where
    C: Connection + 'static,
    F: Fn() -> Fut,
    Fut: Future<Output = Outcome<C, Error>>,
{
    let pool: Pool<C> = Pool::new(
        PoolConfig::new(MAX)
            .min_connections(0)
            .acquire_timeout(ACQUIRE_TIMEOUT_MS)
            .test_on_checkout(true),
    );

    // Fill the pool and use every lease.
    let mut leases = Vec::new();
    for i in 0..MAX {
        let lease = expect_outcome(
            pool.acquire(cx, &factory).await,
            &format!("{name}: acquire {i}"),
        );
        let rows = expect_outcome(
            lease.query(cx, "SELECT 1", &[]).await,
            &format!("{name}: query through lease {i}"),
        );
        assert_eq!(rows.len(), 1, "{name}");
        leases.push(lease);
    }
    let stats = pool.stats();
    eprintln!("{name}: full {stats:?}");
    assert_eq!(stats.total_connections, MAX, "{name}: total at capacity");
    assert_eq!(stats.active_connections, MAX, "{name}: all active");
    assert_eq!(stats.idle_connections, 0, "{name}: none idle");
    assert!(pool.at_capacity(), "{name}");

    // One more acquire must time out, and only after the configured wait.
    let started = Instant::now();
    match pool.acquire(cx, &factory).await {
        Outcome::Err(e) => assert_eq!(
            pool_error_kind(&e),
            Some(PoolErrorKind::Timeout),
            "{name}: expected a pool timeout, got {e}"
        ),
        Outcome::Ok(_) => panic!("{name}: acquire beyond capacity must fail, but succeeded"),
        Outcome::Cancelled(r) => panic!("{name}: acquire beyond capacity was cancelled: {r:?}"),
        Outcome::Panicked(p) => panic!("{name}: acquire beyond capacity panicked: {p:?}"),
    }
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_millis(ACQUIRE_TIMEOUT_MS - 50),
        "{name}: timed out after only {waited:?}"
    );
    assert_eq!(pool.stats().timeouts, 1, "{name}: timeout counted");

    // Releasing one lease makes the next acquire succeed by reuse, not creation.
    let created_before = pool.stats().connections_created;
    drop(leases.pop());
    let lease = expect_outcome(
        pool.acquire(cx, &factory).await,
        &format!("{name}: acquire after release"),
    );
    assert_eq!(
        pool.stats().connections_created,
        created_before,
        "{name}: a released connection is reused"
    );
    leases.push(lease);

    // Return everything; the connections stay pooled.
    leases.clear();
    let stats = pool.stats();
    eprintln!("{name}: released {stats:?}");
    assert_eq!(stats.active_connections, 0, "{name}");
    assert_eq!(
        stats.idle_connections + stats.active_connections,
        stats.total_connections,
        "{name}: accounting adds up"
    );

    // Churn: many sequential acquire/release cycles never create more than MAX.
    for i in 0..20 {
        let lease = expect_outcome(
            pool.acquire(cx, &factory).await,
            &format!("{name}: churn {i}"),
        );
        expect_outcome(
            lease.execute(cx, "SELECT 1", &[]).await,
            &format!("{name}: churn query {i}"),
        );
    }
    assert!(
        pool.stats().connections_created <= MAX as u64,
        "{name}: churn created {} connections",
        pool.stats().connections_created
    );

    // Close and drain: idle connections are closed, the pool refuses new work.
    expect_outcome(
        pool.close_and_drain(cx).await,
        &format!("{name}: close_and_drain"),
    );
    assert!(pool.is_closed(), "{name}");
    let stats = pool.stats();
    eprintln!("{name}: closed {stats:?}");
    assert_eq!(
        stats.total_connections, 0,
        "{name}: nothing left after drain"
    );
    match pool.acquire(cx, &factory).await {
        Outcome::Err(e) => assert_eq!(
            pool_error_kind(&e),
            Some(PoolErrorKind::Closed),
            "{name}: acquire after close must report Closed, got {e}"
        ),
        Outcome::Ok(_) => panic!("{name}: acquire after close must fail, but succeeded"),
        Outcome::Cancelled(r) => panic!("{name}: acquire after close was cancelled: {r:?}"),
        Outcome::Panicked(p) => panic!("{name}: acquire after close panicked: {p:?}"),
    }
}

/// Acquire a lease, run one statement through it, release it; returns the
/// row count so a waiter thread can report success without holding a lease.
fn acquire_and_query<C, F, Fut>(pool: &Pool<C>, factory: &F) -> (Duration, Outcome<usize, Error>)
where
    C: Connection + 'static,
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = Outcome<C, Error>> + Send,
{
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("asupersync runtime");
    let cx = Cx::for_testing();
    let started = Instant::now();
    let outcome = rt.block_on(async {
        match pool.acquire(&cx, factory).await {
            Outcome::Ok(lease) => match lease.query(&cx, "SELECT 1", &[]).await {
                Outcome::Ok(rows) => Outcome::Ok(rows.len()),
                Outcome::Err(e) => Outcome::Err(e),
                Outcome::Cancelled(r) => Outcome::Cancelled(r),
                Outcome::Panicked(p) => Outcome::Panicked(p),
            },
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    });
    (started.elapsed(), outcome)
}

/// Lifetime retirement, real waiters behind a full pool, and `close_and_drain`
/// with waiters queued and leases still active.
fn exercise_contention<C, F, Fut>(rt: &Runtime, cx: &Cx, name: &str, factory: &F)
where
    C: Connection + 'static,
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = Outcome<C, Error>> + Send,
{
    // max_lifetime: a connection older than the limit is replaced on the next
    // acquire instead of being handed out again.
    let short: Pool<C> = Pool::new(
        PoolConfig::new(1)
            .min_connections(0)
            .acquire_timeout(ACQUIRE_TIMEOUT_MS)
            .max_lifetime(1),
    );
    rt.block_on(async {
        drop(expect_outcome(
            short.acquire(cx, factory).await,
            &format!("{name}: acquire (lifetime)"),
        ));
        std::thread::sleep(Duration::from_millis(5));
        let lease = expect_outcome(
            short.acquire(cx, factory).await,
            &format!("{name}: acquire after lifetime expiry"),
        );
        expect_outcome(
            lease.query(cx, "SELECT 1", &[]).await,
            &format!("{name}: query on replacement"),
        );
        drop(lease);
        let stats = short.stats();
        eprintln!("{name}: lifetime {stats:?}");
        assert_eq!(
            stats.connections_created, 2,
            "{name}: the expired connection must be replaced, not reused"
        );
        assert!(stats.connections_closed >= 1, "{name}: expired one closed");
        // With a 1 ms lifetime the replacement may itself age out during its
        // query and be retired on return; either way the pool never exceeds max.
        assert!(stats.total_connections <= 1, "{name}: never more than max");
        expect_outcome(
            short.close_and_drain(cx).await,
            &format!("{name}: close lifetime pool"),
        );
    });

    // Waiters: MAX leases held here while two threads queue; they are served
    // after the release, in turn, without a fourth connection.
    let pool: Arc<Pool<C>> = Arc::new(Pool::new(
        PoolConfig::new(MAX)
            .min_connections(0)
            .acquire_timeout(2_000),
    ));
    let mut leases = Vec::new();
    rt.block_on(async {
        for i in 0..MAX {
            leases.push(expect_outcome(
                pool.acquire(cx, factory).await,
                &format!("{name}: fill {i}"),
            ));
        }
    });
    std::thread::scope(|scope| {
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let pool = Arc::clone(&pool);
                scope.spawn(move || acquire_and_query(&pool, factory))
            })
            .collect();
        std::thread::sleep(Duration::from_millis(150));
        let stats = pool.stats();
        eprintln!("{name}: waiters queued {stats:?}");
        assert_eq!(stats.pending_requests, 2, "{name}: both waiters queued");
        assert_eq!(stats.active_connections, MAX, "{name}");
        leases.clear();
        for w in waiters {
            let (elapsed, outcome) = w.join().expect("waiter thread");
            let rows = expect_outcome(outcome, &format!("{name}: waiter acquire"));
            assert_eq!(rows, 1, "{name}");
            assert!(
                elapsed >= Duration::from_millis(100),
                "{name}: a waiter got a lease before any was released ({elapsed:?})"
            );
        }
    });
    let stats = pool.stats();
    eprintln!("{name}: after waiters {stats:?}");
    assert_eq!(stats.pending_requests, 0, "{name}");
    assert!(
        stats.connections_created <= MAX as u64,
        "{name}: waiters were served by reuse, created {}",
        stats.connections_created
    );
    assert_eq!(stats.timeouts, 0, "{name}: nobody timed out");

    // close_and_drain with waiters queued and leases active: waiters are
    // refused promptly with Closed; the drain itself waits for the leases.
    rt.block_on(async {
        for i in 0..MAX {
            leases.push(expect_outcome(
                pool.acquire(cx, factory).await,
                &format!("{name}: refill {i}"),
            ));
        }
    });
    std::thread::scope(|scope| {
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let pool = Arc::clone(&pool);
                scope.spawn(move || acquire_and_query(&pool, factory))
            })
            .collect();
        std::thread::sleep(Duration::from_millis(100));
        let holder = scope.spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            drop(leases);
        });
        let drain_started = Instant::now();
        rt.block_on(async {
            expect_outcome(
                pool.close_and_drain(cx).await,
                &format!("{name}: close_and_drain with waiters"),
            );
        });
        let drained_after = drain_started.elapsed();
        holder.join().expect("holder thread");
        assert!(
            drained_after >= Duration::from_millis(200),
            "{name}: drain returned before the active leases did ({drained_after:?})"
        );
        for w in waiters {
            let (elapsed, outcome) = w.join().expect("waiter thread");
            match outcome {
                Outcome::Err(e) => assert_eq!(
                    pool_error_kind(&e),
                    Some(PoolErrorKind::Closed),
                    "{name}: queued waiter must see Closed, got {e}"
                ),
                Outcome::Ok(_) => panic!("{name}: a queued waiter got a lease from a closing pool"),
                Outcome::Cancelled(r) => panic!("{name}: waiter cancelled: {r:?}"),
                Outcome::Panicked(p) => panic!("{name}: waiter panicked: {p:?}"),
            }
            assert!(
                elapsed < Duration::from_millis(1_500),
                "{name}: waiter was not refused promptly ({elapsed:?}); it waited for its own timeout"
            );
        }
    });
    assert!(pool.is_closed(), "{name}");
    let stats = pool.stats();
    eprintln!("{name}: drained {stats:?}");
    assert_eq!(stats.total_connections, 0, "{name}: everything retired");
}

/// The single integer a scalar query returns (MySQL reports unsigned and
/// COUNT values as text/decimal on the text protocol).
async fn scalar_i64<C: Connection>(
    cx: &Cx,
    conn: &C,
    sql: &str,
    params: &[Value],
    label: &str,
) -> i64 {
    let rows = expect_outcome(conn.query(cx, sql, params).await, label);
    let value = rows[0]
        .get(0)
        .unwrap_or_else(|| panic!("{label}: no value"));
    match value {
        Value::Text(s) | Value::Decimal(s) => s.parse().unwrap_or_else(|_| panic!("{label}: {s}")),
        other => other
            .as_i64()
            .unwrap_or_else(|| panic!("{label}: not an integer: {other:?}")),
    }
}

/// A server session id as reported by `SELECT pg_backend_pid()` /
/// `SELECT CONNECTION_ID()`.
async fn session_id<C: Connection>(cx: &Cx, conn: &C, sql: &str, label: &str) -> i64 {
    scalar_i64(cx, conn, sql, &[], label).await
}

/// How a control connection counts this pool's sessions on the server.
struct ServerCount<C> {
    control: C,
    sql: String,
    params: Vec<Value>,
    /// Sessions the count includes besides the pool's (the control
    /// connection itself when it cannot be told apart).
    extra: usize,
}

/// 4 x MAX acquirers as tasks under one asupersync runtime (the pool's
/// intended use), every one served without a timeout and without a
/// connection beyond MAX; while MAX leases are held the server itself
/// reports exactly MAX sessions for the pool.
fn exercise_fan_out<C, F, Fut>(
    rt: &Runtime,
    cx: &Cx,
    name: &str,
    factory: F,
    server_count: Option<ServerCount<C>>,
) where
    C: Connection + 'static,
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: Future<Output = Outcome<C, Error>> + Send + 'static,
{
    let pool: Arc<Pool<C>> = Arc::new(Pool::new(
        PoolConfig::new(MAX)
            .min_connections(0)
            .acquire_timeout(10_000),
    ));

    // Server-side count while every lease is out.
    rt.block_on(async {
        let mut leases = Vec::new();
        for i in 0..MAX {
            leases.push(expect_outcome(
                pool.acquire(cx, &factory).await,
                &format!("{name}: fan-out fill {i}"),
            ));
        }
        if let Some(count) = &server_count {
            let seen = scalar_i64(
                cx,
                &count.control,
                &count.sql,
                &count.params,
                &format!("{name}: server-side session count"),
            )
            .await;
            eprintln!(
                "{name}: server reports {seen} sessions with {MAX} leases held (+{} control)",
                count.extra
            );
            assert_eq!(
                seen,
                i64::try_from(MAX + count.extra).expect("small"),
                "{name}: the server must see exactly max connections for the pool"
            );
        } else {
            eprintln!(
                "{name}: no server sessions to count; the pool's own stats are the only observable"
            );
        }
        drop(leases);
    });

    // 4 x MAX tasks, each acquiring, holding the lease across two statements,
    // releasing. Structured under one runtime: no OS threads involved.
    let handle = rt.handle();
    let tasks: Vec<_> = (0..4 * MAX)
        .map(|i| {
            let pool = Arc::clone(&pool);
            let factory = factory.clone();
            handle.spawn(async move {
                let cx = Cx::for_testing();
                let lease = match pool.acquire(&cx, &factory).await {
                    Outcome::Ok(lease) => lease,
                    Outcome::Err(e) => return Err(format!("task {i}: acquire: {e}")),
                    Outcome::Cancelled(r) => {
                        return Err(format!("task {i}: acquire cancelled: {r:?}"));
                    }
                    Outcome::Panicked(p) => {
                        return Err(format!("task {i}: acquire panicked: {p:?}"));
                    }
                };
                for sql in ["SELECT 1", "SELECT 2"] {
                    match lease.query(&cx, sql, &[]).await {
                        Outcome::Ok(rows) if rows.len() == 1 => {}
                        other => return Err(format!("task {i}: {sql}: {other:?}")),
                    }
                }
                Ok(())
            })
        })
        .collect();
    let results = rt.block_on(async {
        let mut results = Vec::with_capacity(tasks.len());
        for task in tasks {
            results.push(task.await);
        }
        results
    });
    // (`Result::err` would resolve to the prelude's `sqlmodel::Result` alias.)
    let failures: Vec<String> = results.into_iter().filter_map(|r| r.err()).collect();
    assert!(
        failures.is_empty(),
        "{name}: fan-out failures: {failures:#?}"
    );
    let stats = pool.stats();
    eprintln!("{name}: fan-out {stats:?}");
    assert_eq!(
        stats.acquires,
        (5 * MAX) as u64,
        "{name}: every acquire counted"
    );
    assert_eq!(stats.timeouts, 0, "{name}: no task timed out");
    assert!(
        stats.connections_created <= MAX as u64,
        "{name}: fan-out created {} connections",
        stats.connections_created
    );
    assert_eq!(stats.active_connections, 0, "{name}: every lease returned");
    rt.block_on(async {
        expect_outcome(
            pool.close_and_drain(cx).await,
            &format!("{name}: close fan-out pool"),
        );
        if let Some(count) = server_count {
            drop(count.control);
        }
    });
}

/// Server-side proof for the network drivers, observed through backend ids:
/// lifetime retirement opens a different server session; an idle connection
/// killed on the server is replaced transparently when checkout validation
/// is on; without it the dead lease fails its first statement and must be
/// detached rather than returned (the rule the pool documents).
fn exercise_server_sessions<C, F, Fut>(
    rt: &Runtime,
    cx: &Cx,
    name: &str,
    factory: &F,
    session_sql: &str,
    kill_sql: impl Fn(i64) -> String,
) where
    C: Connection + 'static,
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = Outcome<C, Error>> + Send,
{
    rt.block_on(async {
        let control = expect_outcome(factory().await, &format!("{name}: control connection"));

        // 1. Retirement is a new server session, not the same one again.
        let short: Pool<C> = Pool::new(
            PoolConfig::new(1)
                .min_connections(0)
                .acquire_timeout(ACQUIRE_TIMEOUT_MS)
                .max_lifetime(1),
        );
        let first = {
            let lease = expect_outcome(
                short.acquire(cx, factory).await,
                &format!("{name}: acquire (session 1)"),
            );
            session_id(cx, &*lease, session_sql, &format!("{name}: session 1")).await
        };
        std::thread::sleep(Duration::from_millis(5));
        let second = {
            let lease = expect_outcome(
                short.acquire(cx, factory).await,
                &format!("{name}: acquire (session 2)"),
            );
            session_id(cx, &*lease, session_sql, &format!("{name}: session 2")).await
        };
        eprintln!("{name}: lifetime retirement moved session {first} -> {second}");
        assert_ne!(
            first, second,
            "{name}: retirement must open a new server session"
        );
        expect_outcome(
            short.close_and_drain(cx).await,
            &format!("{name}: close retirement pool"),
        );

        // 2. With checkout validation, a killed idle connection is replaced
        //    transparently: the next acquire succeeds on a new session.
        let pool: Pool<C> = Pool::new(
            PoolConfig::new(1)
                .min_connections(0)
                .acquire_timeout(2_000)
                .test_on_checkout(true),
        );
        let doomed = {
            let lease = expect_outcome(
                pool.acquire(cx, factory).await,
                &format!("{name}: acquire (doomed)"),
            );
            session_id(cx, &*lease, session_sql, &format!("{name}: doomed session")).await
        };
        expect_outcome(
            control.query(cx, &kill_sql(doomed), &[]).await,
            &format!("{name}: kill session {doomed}"),
        );
        std::thread::sleep(Duration::from_millis(200));
        let closed_before = pool.stats().connections_closed;
        let lease = expect_outcome(
            pool.acquire(cx, factory).await,
            &format!("{name}: acquire after the server killed the idle connection"),
        );
        let replacement = session_id(
            cx,
            &*lease,
            session_sql,
            &format!("{name}: replacement session"),
        )
        .await;
        eprintln!(
            "{name}: killed session {doomed}; checkout validation replaced it with {replacement}"
        );
        assert_ne!(replacement, doomed, "{name}: a new server session");
        expect_outcome(
            lease.query(cx, "SELECT 1", &[]).await,
            &format!("{name}: query on the replacement"),
        );
        drop(lease);
        let stats = pool.stats();
        eprintln!("{name}: after replacement {stats:?}");
        assert_eq!(
            stats.connections_closed,
            closed_before + 1,
            "{name}: the dead connection was closed"
        );
        assert_eq!(
            stats.connections_created, 2,
            "{name}: exactly one reconnect"
        );
        assert!(stats.total_connections <= 1, "{name}: never more than max");
        expect_outcome(
            pool.close_and_drain(cx).await,
            &format!("{name}: close validation pool"),
        );

        // 3. Without checkout validation the dead connection is handed out
        //    again and its first statement fails; detaching it (instead of
        //    dropping it back) makes the next acquire open a fresh session.
        let pool: Pool<C> = Pool::new(
            PoolConfig::new(1)
                .min_connections(0)
                .acquire_timeout(2_000)
                .test_on_checkout(false),
        );
        let doomed = {
            let lease = expect_outcome(
                pool.acquire(cx, factory).await,
                &format!("{name}: acquire (doomed, no validation)"),
            );
            session_id(
                cx,
                &*lease,
                session_sql,
                &format!("{name}: doomed session 2"),
            )
            .await
        };
        expect_outcome(
            control.query(cx, &kill_sql(doomed), &[]).await,
            &format!("{name}: kill session {doomed} (no validation)"),
        );
        std::thread::sleep(Duration::from_millis(200));
        let lease = expect_outcome(
            pool.acquire(cx, factory).await,
            &format!("{name}: acquire the dead connection (no validation)"),
        );
        assert_eq!(
            pool.stats().connections_created,
            1,
            "{name}: without validation the pool cannot know the connection is dead"
        );
        let error = match lease.query(cx, "SELECT 1", &[]).await {
            Outcome::Err(e) => e,
            other => panic!("{name}: a dead lease must fail its first statement, got {other:?}"),
        };
        eprintln!("{name}: dead lease failed with: {error}");
        assert!(
            matches!(error, Error::Connection(_)),
            "{name}: the driver's connection error, not a pool error: {error}"
        );
        drop(lease.detach());
        let stats = pool.stats();
        assert_eq!(
            stats.total_connections, 0,
            "{name}: detached connection left the pool"
        );
        assert_eq!(stats.active_connections, 0, "{name}");
        let lease = expect_outcome(
            pool.acquire(cx, factory).await,
            &format!("{name}: acquire after detaching the dead lease"),
        );
        let fresh = session_id(cx, &*lease, session_sql, &format!("{name}: fresh session")).await;
        assert_ne!(fresh, doomed, "{name}: a new server session after detach");
        expect_outcome(
            lease.query(cx, "SELECT 1", &[]).await,
            &format!("{name}: query on the fresh session"),
        );
        drop(lease);
        assert_eq!(pool.stats().connections_created, 2, "{name}");
        expect_outcome(
            pool.close_and_drain(cx).await,
            &format!("{name}: close no-validation pool"),
        );
        drop(control);
    });
}

/// A lease holder that panics returns its connection during unwinding: the
/// pool keeps serving with consistent accounting and still drains.
fn exercise_panicking_holder<C, F, Fut>(rt: &Runtime, cx: &Cx, name: &str, factory: &F)
where
    C: Connection + 'static,
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = Outcome<C, Error>> + Send,
{
    let pool: Arc<Pool<C>> = Arc::new(Pool::new(
        PoolConfig::new(MAX)
            .min_connections(0)
            .acquire_timeout(2_000),
    ));
    let joined = std::thread::scope(|scope| {
        let pool = Arc::clone(&pool);
        scope
            .spawn(move || {
                let rt = RuntimeBuilder::current_thread()
                    .build()
                    .expect("asupersync runtime");
                let cx = Cx::for_testing();
                rt.block_on(async {
                    let lease = expect_outcome(
                        pool.acquire(&cx, factory).await,
                        "panicking holder: acquire",
                    );
                    expect_outcome(
                        lease.query(&cx, "SELECT 1", &[]).await,
                        "panicking holder: query",
                    );
                    assert_eq!(pool.stats().active_connections, 1);
                    panic!("lease holder panics on purpose (expected in this test)");
                });
            })
            .join()
    });
    assert!(
        joined.is_err(),
        "{name}: the holder thread must have panicked"
    );
    let stats = pool.stats();
    eprintln!("{name}: after a panicking holder {stats:?}");
    assert_eq!(
        stats.active_connections, 0,
        "{name}: the lease was returned during unwinding"
    );
    assert_eq!(stats.total_connections, 1, "{name}: still pooled");
    assert!(stats.total_connections <= MAX, "{name}");
    rt.block_on(async {
        let lease = expect_outcome(
            pool.acquire(cx, factory).await,
            &format!("{name}: acquire after the panic"),
        );
        let rows = expect_outcome(
            lease.query(cx, "SELECT 1", &[]).await,
            &format!("{name}: query after the panic"),
        );
        assert_eq!(rows.len(), 1, "{name}");
        drop(lease);
        assert_eq!(
            pool.stats().connections_created,
            1,
            "{name}: the returned connection was reused, not replaced"
        );
        expect_outcome(
            pool.close_and_drain(cx).await,
            &format!("{name}: close_and_drain after the panic"),
        );
    });
    assert_eq!(pool.stats().total_connections, 0, "{name}: drained");
}

/// Production-context witnesses for GH#43. These deliberately do not use
/// `Cx::for_testing`: each connect, checkout and query belongs to the runtime
/// that actually polls it. The original all-driver success contract below is
/// retained, including its current-thread handoff after a holder panic.
#[derive(Clone, Copy, Debug)]
enum HandoffRuntime {
    CurrentThread,
    TwoWorkers,
}

impl HandoffRuntime {
    fn build(self) -> Runtime {
        match self {
            Self::CurrentThread => RuntimeBuilder::current_thread(),
            Self::TwoWorkers => RuntimeBuilder::new().worker_threads(2),
        }
        .build()
        .expect("production handoff runtime")
    }
}

/// An independent wall-clock watchdog catches a regression even if the
/// runtime's own timer stops progressing. Completion cancels and joins it;
/// no detached sleeping watchdog survives a successful case.
struct HandoffWatchdog {
    done: mpsc::Sender<()>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl HandoffWatchdog {
    fn start(label: String) -> Self {
        let (done, completion) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            if completion.recv_timeout(Duration::from_secs(30))
                == Err(mpsc::RecvTimeoutError::Timeout)
            {
                eprintln!("{label}: production pool regression exceeded the 30-second watchdog");
                std::process::abort();
            }
        });
        Self {
            done,
            thread: Some(thread),
        }
    }
}

impl Drop for HandoffWatchdog {
    fn drop(&mut self) {
        let _ = self.done.send(());
        if let Some(thread) = self.thread.take() {
            thread.join().expect("handoff watchdog");
        }
    }
}

fn postgres_handoff_config() -> Option<PgConfig> {
    match std::env::var("SQLMODEL_TEST_POSTGRES_URL") {
        Ok(url) => Some(parse_postgres_url(&url).expect("valid SQLMODEL_TEST_POSTGRES_URL")),
        Err(std::env::VarError::NotPresent) => {
            eprintln!(
                "skipping Postgres integration tests (production pool handoff): set SQLMODEL_TEST_POSTGRES_URL"
            );
            assert_ne!(
                std::env::var("SQLMODEL_TEST_REQUIRE_SERVICES").as_deref(),
                Ok("1"),
                "PostgreSQL production pool witnesses require SQLMODEL_TEST_POSTGRES_URL"
            );
            None
        }
        Err(error) => panic!("invalid SQLMODEL_TEST_POSTGRES_URL: {error}"),
    }
}

async fn assert_postgres_backend_retired(cx: &Cx, observer: &SharedPgConnection, backend: i64) {
    // Take a fresh server snapshot on each query. This timeout is a test
    // watchdog, independent of the pool's acquisition or drain deadlines.
    asupersync::time::timeout(
        asupersync::time::wall_now(),
        Duration::from_secs(5),
        async {
            loop {
                let live = scalar_i64(
                    cx,
                    observer,
                    "SELECT count(*) FROM pg_stat_activity WHERE pid = $1::bigint",
                    &[Value::BigInt(backend)],
                    "retired backend count",
                )
                .await;
                if live == 0 {
                    break;
                }
                asupersync::runtime::yield_now::yield_now().await;
            }
        },
    )
    .await
    .expect("retired connection must disappear from pg_stat_activity");
}

/// A timeout proves bounded acquisition and retirement, never successful
/// handoff. On Asupersync 0.5.0 the current-thread cases take that branch;
/// a runtime carrying the upstream fix must reuse the original backend.
fn exercise_postgres_production_handoff(
    cfg: &PgConfig,
    flavor: HandoffRuntime,
    panic_holder: bool,
) {
    const TIMEOUT_MS: u64 = 2_000;
    const HOLDER_PANIC: &str = "production pool holder panics intentionally";

    let label = format!("postgres production {flavor:?}, panic_holder={panic_holder}");
    let _watchdog = HandoffWatchdog::start(label.clone());
    let pool: Arc<Pool<SharedPgConnection>> = Arc::new(Pool::new(
        PoolConfig::new(MAX)
            .min_connections(0)
            .acquire_timeout(TIMEOUT_MS),
    ));
    let (backend_tx, backend_rx) = mpsc::channel();
    let holder_pool = Arc::clone(&pool);
    let holder_cfg = cfg.clone();
    let holder = std::thread::spawn(move || {
        let rt = flavor.build();
        let cx = rt.request_cx_with_budget(Budget::INFINITE);
        rt.block_on(async {
            let lease = expect_outcome(
                holder_pool
                    .acquire(&cx, || SharedPgConnection::connect(&cx, holder_cfg.clone()))
                    .await,
                "production holder: acquire",
            );
            let backend =
                session_id(&cx, &*lease, "SELECT pg_backend_pid()", "holder backend").await;
            // Force the read to park under the holder's reactor before it
            // exits; an already-readable socket must not hide a handoff bug.
            let rows = expect_outcome(
                lease.query(&cx, "SELECT 1 FROM pg_sleep(0.02)", &[]).await,
                "holder SELECT 1 with a readiness-registration witness",
            );
            assert_eq!(rows[0].get_as::<i64>(0).expect("SELECT 1"), 1);
            backend_tx.send(backend).expect("report holder backend");
            assert_eq!(holder_pool.stats().active_connections, 1);
            if panic_holder {
                std::panic::panic_any(HOLDER_PANIC);
            }
        });
    });
    let joined = holder.join();
    if panic_holder {
        let payload = joined.expect_err("holder must panic intentionally");
        assert_eq!(
            payload.downcast_ref::<&str>().copied(),
            Some(HOLDER_PANIC),
            "{label}: an unrelated holder failure is not the expected panic"
        );
    } else {
        joined.expect("holder must return normally");
    }
    let original_backend = backend_rx.recv().expect("holder reached its query");
    let returned = pool.stats();
    eprintln!("{label}: holder joined, runtime dropped; {returned:?}");
    assert_eq!(returned.total_connections, 1, "{label}");
    assert_eq!(returned.idle_connections, 1, "{label}");
    assert_eq!(returned.active_connections, 0, "{label}");
    assert_eq!(returned.pending_requests, 0, "{label}");
    assert_eq!(returned.connections_created, 1, "{label}");
    assert_eq!(returned.connections_closed, 0, "{label}");

    let rt = flavor.build();
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    rt.block_on(async {
        let started = Instant::now();
        let acquired = pool
            .acquire(&cx, || SharedPgConnection::connect(&cx, cfg.clone()))
            .await;
        let waited = started.elapsed();
        let checkout_state = match &acquired {
            Outcome::Ok(_) => "lease",
            Outcome::Err(_) => "error",
            Outcome::Cancelled(_) => "cancelled",
            Outcome::Panicked(_) => "panicked",
        };
        eprintln!(
            "{label}: checkout returned {checkout_state} after {waited:?}; {:?}",
            pool.stats()
        );
        assert!(
            waited < Duration::from_secs(5),
            "{label}: acquire exceeded its {TIMEOUT_MS} ms deadline: {waited:?}"
        );
        match acquired {
            Outcome::Ok(lease) => {
                // An already-readable ping does not prove that another socket
                // wait can progress after handoff. Bound the separate reuse
                // proof too, and never label a failed proof as successful reuse.
                let proof_cx = rt.request_cx_with_budget(
                    Budget::INFINITE.with_deadline(
                        cx.now() + Duration::from_millis(TIMEOUT_MS),
                    ),
                );
                eprintln!("{label}: querying the reused backend after checkout");
                let backend = session_id(&proof_cx, &*lease, "SELECT pg_backend_pid()", "reused backend")
                    .await;
                assert_eq!(backend, original_backend, "{label}: same physical connection");
                let rows = expect_outcome(
                    lease.query(&proof_cx, "SELECT 1", &[]).await,
                    "production consumer SELECT 1",
                );
                assert_eq!(rows[0].get_as::<i64>(0).expect("SELECT 1"), 1);
                drop(lease);
                let stats = pool.stats();
                assert_eq!(stats.connections_created, 1, "{label}: actual reuse");
                assert_eq!(stats.connections_closed, 0, "{label}");
                assert_eq!(stats.acquires, 2, "{label}");
                assert_eq!(stats.timeouts, 0, "{label}");
                eprintln!("{label}: SUCCESSFUL REUSE of backend {backend} after {waited:?}");
            }
            Outcome::Err(error) if matches!(flavor, HandoffRuntime::CurrentThread) => {
                assert_eq!(pool_error_kind(&error), Some(PoolErrorKind::Timeout), "{label}: {error}");
                assert!(waited >= Duration::from_millis(TIMEOUT_MS), "{label}: early timeout");
                let stats = pool.stats();
                assert_eq!(stats.total_connections, 0, "{label}: failed validation retired");
                assert_eq!(stats.idle_connections, 0, "{label}: no unusable idle connection");
                assert_eq!(stats.active_connections, 0, "{label}: no leaked lease");
                assert_eq!(stats.pending_requests, 0, "{label}: no leaked waiter");
                assert_eq!(stats.connections_created, 1, "{label}");
                assert_eq!(stats.connections_closed, 1, "{label}: retired exactly once");
                assert_eq!(stats.acquires, 1, "{label}: failed checkout is not an acquire");
                assert_eq!(stats.timeouts, 1, "{label}: timeout counted exactly once");
                eprintln!(
                    "{label}: BOUNDED FAILURE after {waited:?}; backend {original_backend} retired. This is not successful runtime handoff (GH#43 / asupersync#85)."
                );

                let fresh = expect_outcome(
                    pool.acquire(&cx, || SharedPgConnection::connect(&cx, cfg.clone())).await,
                    "acquire after timed-out validation",
                );
                let backend = session_id(&cx, &*fresh, "SELECT pg_backend_pid()", "replacement backend").await;
                assert_ne!(backend, original_backend, "{label}: stale socket was not returned");
                let rows = expect_outcome(fresh.query(&cx, "SELECT 1", &[]).await, "replacement SELECT 1");
                assert_eq!(rows[0].get_as::<i64>(0).expect("SELECT 1"), 1);
                assert_eq!(pool.stats().connections_created, 2, "{label}");

                assert_postgres_backend_retired(&cx, &fresh, original_backend).await;
                drop(fresh);
            }
            other => panic!("{label}: successful handoff required, got {other:?}"),
        }
        expect_outcome(pool.close_and_drain(&cx).await, "production handoff drain");
        let drained = pool.stats();
        assert_eq!(drained.total_connections, 0, "{label}");
        assert_eq!(drained.active_connections, 0, "{label}");
        assert_eq!(drained.idle_connections, 0, "{label}");
        assert_eq!(drained.pending_requests, 0, "{label}");
        assert_eq!(drained.connections_created, drained.connections_closed, "{label}");
    });
}

#[test]
fn postgres_current_thread_handoff_has_bounded_acquisition_and_retirement() {
    let Some(cfg) = postgres_handoff_config() else {
        return;
    };
    for panic_holder in [false, true] {
        exercise_postgres_production_handoff(&cfg, HandoffRuntime::CurrentThread, panic_holder);
    }
}

#[test]
fn postgres_two_worker_handoff_successfully_reuses_connection_after_return_and_panic() {
    let Some(cfg) = postgres_handoff_config() else {
        return;
    };
    for panic_holder in [false, true] {
        exercise_postgres_production_handoff(&cfg, HandoffRuntime::TwoWorkers, panic_holder);
    }
}

#[test]
fn postgres_current_thread_same_runtime_successfully_reuses_connection() {
    let Some(cfg) = postgres_handoff_config() else {
        return;
    };
    let _watchdog = HandoffWatchdog::start("postgres same-runtime reuse".into());
    let rt = HandoffRuntime::CurrentThread.build();
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    let pool: Pool<SharedPgConnection> =
        Pool::new(PoolConfig::new(1).min_connections(0).acquire_timeout(2_000));
    rt.block_on(async {
        let mut original_backend = None;
        for _ in 0..3 {
            let lease = expect_outcome(
                pool.acquire(&cx, || SharedPgConnection::connect(&cx, cfg.clone()))
                    .await,
                "same-runtime acquire",
            );
            let backend = session_id(
                &cx,
                &*lease,
                "SELECT pg_backend_pid()",
                "same-runtime backend",
            )
            .await;
            assert_eq!(*original_backend.get_or_insert(backend), backend);
            let rows = expect_outcome(
                lease.query(&cx, "SELECT 1", &[]).await,
                "same-runtime SELECT 1",
            );
            assert_eq!(rows[0].get_as::<i64>(0).expect("SELECT 1"), 1);
        }
        let stats = pool.stats();
        assert_eq!(stats.connections_created, 1);
        assert_eq!(stats.acquires, 3);
        assert_eq!(stats.timeouts, 0);
        expect_outcome(pool.close_and_drain(&cx).await, "same-runtime drain");
        assert_eq!(pool.stats().total_connections, 0);
        assert_eq!(pool.stats().connections_closed, 1);
    });
}

#[test]
fn postgres_production_checkout_retires_expired_and_server_terminated_connections() {
    let Some(cfg) = postgres_handoff_config() else {
        return;
    };
    let _watchdog = HandoffWatchdog::start("postgres production retirement and replacement".into());
    let rt = HandoffRuntime::CurrentThread.build();
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    let factory = || SharedPgConnection::connect(&cx, cfg.clone());

    // Run independently of the all-driver handoff contract: Asupersync 0.5's
    // known current-thread handoff failure must not prevent the existing
    // server-side retirement and replacement assertions from being reached.
    exercise_server_sessions(
        &rt,
        &cx,
        "postgres production retirement",
        &factory,
        "SELECT pg_backend_pid()",
        |id| format!("SELECT pg_terminate_backend({id})"),
    );
}

#[test]
fn postgres_pool_retires_connection_after_dropped_query_future() {
    let Some(cfg) = postgres_handoff_config() else {
        return;
    };
    let _watchdog = HandoffWatchdog::start("postgres interrupted query replacement".into());
    let rt = HandoffRuntime::CurrentThread.build();
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    let pool = Pool::new(PoolConfig::new(1).min_connections(0).acquire_timeout(2_000));
    let factory = || SharedPgConnection::connect(&cx, cfg.clone());

    rt.block_on(async {
        let lease = expect_outcome(
            pool.acquire(&cx, &factory).await,
            "lease before interrupted query",
        );
        let original = session_id(
            &cx,
            &*lease,
            "SELECT pg_backend_pid()",
            "interrupted backend",
        )
        .await;
        let incomplete = asupersync::time::timeout(
            asupersync::time::wall_now(),
            Duration::from_millis(20),
            lease.query(
                &cx,
                "SELECT 424242 AS abandoned_marker FROM pg_sleep(0.2)",
                &[],
            ),
        )
        .await;
        assert!(incomplete.is_err(), "query must still await its response");
        drop(lease);

        let replacement = expect_outcome(
            pool.acquire(&cx, &factory).await,
            "replacement after interrupted query",
        );
        let rows = expect_outcome(
            replacement
                .query(&cx, "SELECT 7 AS fresh_marker", &[])
                .await,
            "fresh query response",
        );
        assert_eq!(
            rows[0].get_as::<i64>(0).expect("fresh marker"),
            7,
            "must not receive abandoned query or checkout-ping rows"
        );
        let backend = session_id(
            &cx,
            &*replacement,
            "SELECT pg_backend_pid()",
            "replacement backend",
        )
        .await;
        assert_ne!(
            backend, original,
            "unfinished protocol connection must be retired"
        );
        drop(replacement);
        let stats = pool.stats();
        assert_eq!(stats.connections_created, 2);
        assert_eq!(stats.connections_closed, 1);
        assert_eq!(stats.acquires, 2);
        assert_eq!(
            stats.timeouts, 0,
            "query timeout is separate from pool acquisition"
        );
        assert_eq!(stats.active_connections, 0);
        assert_eq!(stats.pending_requests, 0);
        expect_outcome(
            pool.close_and_drain(&cx).await,
            "interrupted-query pool drain",
        );
        assert_eq!(pool.stats().total_connections, 0);
    });
}

#[test]
fn postgres_pool_retires_abandoned_transactions_after_return_and_panic() {
    const HOLDER_PANIC: &str = "pooled PostgreSQL transaction holder panics intentionally";
    let Some(cfg) = postgres_handoff_config() else {
        return;
    };
    for (panic_holder, raw_commit) in [(false, false), (true, false), (true, true)] {
        let label = format!(
            "postgres abandoned transaction: panic_holder={panic_holder}, raw_commit={raw_commit}"
        );
        let _watchdog = HandoffWatchdog::start(label.clone());
        let rt = HandoffRuntime::CurrentThread.build();
        let cx = rt.request_cx_with_budget(Budget::INFINITE);
        let pool = Pool::new(PoolConfig::new(1).min_connections(0).acquire_timeout(2_000));
        let factory = || SharedPgConnection::connect(&cx, cfg.clone());
        let table = sqlmodel_e2e::unique_table("pool_abandoned_tx");
        let mut original_backend = None;
        let mut escaped = None;

        // Keep the runtime alive across the holder's exit. These assertions
        // exercise transaction cleanup independently of runtime handoff.
        let holder = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rt.block_on(async {
                let lease = expect_outcome(
                    pool.acquire(&cx, &factory).await,
                    "lease before abandoned transaction",
                );
                original_backend = Some(
                    session_id(
                        &cx,
                        &*lease,
                        "SELECT pg_backend_pid()",
                        "original transaction backend",
                    )
                    .await,
                );
                escaped = Some((*lease).clone());
                expect_outcome(
                    lease
                        .execute(&cx, &format!("CREATE TABLE {table} (marker INTEGER)"), &[])
                        .await,
                    "create transaction marker table",
                );
                let tx = expect_outcome(lease.begin(&cx).await, "begin abandoned transaction");
                expect_outcome(
                    tx.execute(&cx, &format!("INSERT INTO {table} VALUES (1)"), &[])
                        .await,
                    "insert transaction marker",
                );
                if raw_commit {
                    expect_outcome(
                        tx.execute(&cx, "COMMIT", &[]).await,
                        "raw commit before holder panic",
                    );
                }
                assert!(!panic_holder, "{HOLDER_PANIC}");
                drop(tx);
                drop(lease);
            });
        }));
        match holder {
            Ok(()) => assert!(!panic_holder, "{label}: holder must panic"),
            Err(payload) => {
                assert!(panic_holder, "{label}: unexpected holder panic");
                let message = payload
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
                assert_eq!(message, Some(HOLDER_PANIC), "{label}");
            }
        }
        let original_backend = original_backend.expect("holder recorded its backend");
        let escaped = escaped.expect("shared clone survives transaction abandonment");
        let returned = pool.stats();
        assert_eq!(returned.active_connections, 0, "{label}");
        assert_eq!(returned.total_connections, 1, "{label}");
        assert_eq!(returned.idle_connections, 1, "{label}");
        assert_eq!(returned.pending_requests, 0, "{label}");

        rt.block_on(async {
            // The first checkout must retire and replace in one acquisition.
            // Merely releasing capacity after a retirement error is insufficient.
            let replacement = expect_outcome(
                pool.acquire(&cx, &factory).await,
                "first replacement after abandoned transaction",
            );
            let backend = session_id(
                &cx,
                &*replacement,
                "SELECT pg_backend_pid()",
                "replacement transaction backend",
            )
            .await;
            assert_ne!(
                backend, original_backend,
                "{label}: abandoned session was reused"
            );
            assert_postgres_backend_retired(&cx, &replacement, original_backend).await;
            let markers = scalar_i64(
                &cx,
                &*replacement,
                &format!("SELECT count(*) FROM {table}"),
                &[],
                "transaction marker persistence",
            )
            .await;
            assert_eq!(markers, i64::from(raw_commit), "{label}");

            // The retained clone must not keep a poisoned session alive.
            // Perform this idempotent close only after proving server-side
            // retirement, so it cannot be what actually cleans up the socket.
            escaped
                .clone()
                .close(&cx)
                .await
                .expect("closing an already retired shared clone succeeds despite poison");
            expect_outcome(
                replacement
                    .execute(&cx, &format!("DROP TABLE {table}"), &[])
                    .await,
                "drop transaction marker table",
            );
            drop(replacement);
            let reused = pool.stats();
            assert_eq!(reused.connections_created, 2, "{label}");
            assert_eq!(reused.connections_closed, 1, "{label}");
            assert_eq!(reused.acquires, 2, "{label}");
            assert_eq!(reused.timeouts, 0, "{label}");
            assert_eq!(reused.total_connections, 1, "{label}");
            assert_eq!(reused.idle_connections, 1, "{label}");
            assert_eq!(reused.active_connections, 0, "{label}");
            assert_eq!(reused.pending_requests, 0, "{label}");

            expect_outcome(
                pool.close_and_drain(&cx).await,
                "abandoned transaction pool drains without sticky retirement failure",
            );
            let drained = pool.stats();
            assert_eq!(drained.connections_created, 2, "{label}");
            assert_eq!(drained.connections_closed, 2, "{label}");
            assert_eq!(drained.acquires, 2, "{label}");
            assert_eq!(drained.timeouts, 0, "{label}");
            assert_eq!(drained.total_connections, 0, "{label}");
            assert_eq!(drained.active_connections, 0, "{label}");
            assert_eq!(drained.idle_connections, 0, "{label}");
            assert_eq!(drained.pending_requests, 0, "{label}");
        });
        drop(escaped);
    }
}

#[derive(Clone, Copy, Debug)]
enum SessionReturn {
    Abandoned,
    Panicked,
    Failed,
    Committed,
    RolledBack,
}

fn exercise_postgres_session_return(
    cfg: &PgConfig,
    test_on_checkout: bool,
    returned: SessionReturn,
) {
    const HOLDER_PANIC: &str = "pooled PostgreSQL Session holder panics intentionally";
    let label =
        format!("postgres Session return: {returned:?}, test_on_checkout={test_on_checkout}");
    let retires = matches!(
        returned,
        SessionReturn::Abandoned | SessionReturn::Panicked | SessionReturn::Failed
    );
    let _watchdog = HandoffWatchdog::start(label.clone());
    let rt = HandoffRuntime::CurrentThread.build();
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    let pool = Pool::new(
        PoolConfig::new(1)
            .min_connections(0)
            .acquire_timeout(2_000)
            .test_on_checkout(test_on_checkout),
    );
    let factory = || SharedPgConnection::connect(&cx, cfg.clone());
    let table = sqlmodel_e2e::unique_table("pool_session_return");
    let mut original_backend = None;
    let mut escaped = None;

    // Session starts its transaction through raw SQL. Keep the original
    // runtime and a shared clone alive across its return to isolate checkout
    // suitability from runtime handoff and last-Arc destruction.
    let holder = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(async {
            let lease = expect_outcome(pool.acquire(&cx, &factory).await, "Session holder lease");
            original_backend =
                Some(session_id(&cx, &*lease, "SELECT pg_backend_pid()", "Session backend").await);
            escaped = Some((*lease).clone());
            expect_outcome(
                lease
                    .execute(&cx, &format!("CREATE TABLE {table} (marker INTEGER)"), &[])
                    .await,
                "create Session marker table",
            );
            let mut session = Session::new((*lease).clone());
            expect_outcome(session.begin(&cx).await, "Session begins raw transaction");
            expect_outcome(
                session
                    .connection()
                    .execute(&cx, &format!("INSERT INTO {table} VALUES (1)"), &[])
                    .await,
                "Session uncommitted marker",
            );
            // Public ping is a liveness operation and remains valid within
            // the caller's own active transaction.
            expect_outcome(
                session.connection().ping(&cx).await,
                "ping inside active Session transaction",
            );
            match returned {
                SessionReturn::Committed => {
                    expect_outcome(session.commit(&cx).await, "commit Session");
                }
                SessionReturn::RolledBack => {
                    expect_outcome(session.rollback(&cx).await, "rollback Session");
                }
                SessionReturn::Failed => assert!(
                    matches!(
                        session.connection().execute(&cx, "SELECT 1 / 0", &[]).await,
                        Outcome::Err(Error::Query(_))
                    ),
                    "create a failed raw transaction"
                ),
                SessionReturn::Panicked => std::panic::panic_any(HOLDER_PANIC),
                SessionReturn::Abandoned => {}
            }
            drop(session);
            drop(lease);
        });
    }));
    match holder {
        Ok(()) => assert!(
            !matches!(returned, SessionReturn::Panicked),
            "{label}: holder must panic"
        ),
        Err(payload) => {
            assert!(
                matches!(returned, SessionReturn::Panicked),
                "{label}: unexpected holder panic"
            );
            assert_eq!(
                payload.downcast_ref::<&str>().copied(),
                Some(HOLDER_PANIC),
                "{label}"
            );
        }
    }
    let original_backend = original_backend.expect("holder recorded Session backend");
    let escaped = escaped.expect("shared clone survives Session return");
    assert_eq!(pool.stats().active_connections, 0, "{label}");
    assert_eq!(pool.stats().idle_connections, 1, "{label}");

    rt.block_on(async {
        let lease = expect_outcome(
            pool.acquire(&cx, &factory).await,
            "first checkout after Session return",
        );
        let markers = scalar_i64(
            &cx,
            &*lease,
            &format!("SELECT count(*) FROM {table}"),
            &[],
            "Session marker persistence",
        )
        .await;
        assert_eq!(
            markers,
            i64::from(matches!(returned, SessionReturn::Committed)),
            "{label}: checkout must not inherit the prior borrower's uncommitted marker"
        );
        let backend = session_id(
            &cx,
            &*lease,
            "SELECT pg_backend_pid()",
            "backend after Session return",
        )
        .await;
        if retires {
            assert_ne!(
                backend, original_backend,
                "{label}: dirty Session connection was reused"
            );
            assert_postgres_backend_retired(&cx, &lease, original_backend).await;
            escaped
                .clone()
                .close(&cx)
                .await
                .expect("retired shared clone closes idempotently");
        } else {
            assert_eq!(
                backend, original_backend,
                "{label}: completed Session transaction must preserve the healthy backend"
            );
        }
        expect_outcome(
            lease
                .execute(&cx, &format!("DROP TABLE {table}"), &[])
                .await,
            "remove Session marker table",
        );
        drop(lease);
        let created = if retires { 2 } else { 1 };
        let stats = pool.stats();
        assert_eq!(stats.connections_created, created, "{label}");
        assert_eq!(stats.connections_closed, created - 1, "{label}");
        assert_eq!(stats.acquires, 2, "{label}");
        assert_eq!(stats.timeouts, 0, "{label}");
        assert_eq!(stats.total_connections, 1, "{label}");
        assert_eq!(stats.idle_connections, 1, "{label}");
        assert_eq!(stats.active_connections, 0, "{label}");
        assert_eq!(stats.pending_requests, 0, "{label}");
        expect_outcome(
            pool.close_and_drain(&cx).await,
            "drain after Session return",
        );
        let drained = pool.stats();
        assert_eq!(drained.connections_created, created, "{label}");
        assert_eq!(drained.connections_closed, created, "{label}");
        assert_eq!(drained.total_connections, 0, "{label}");
        assert_eq!(drained.active_connections, 0, "{label}");
        assert_eq!(drained.idle_connections, 0, "{label}");
        assert_eq!(drained.pending_requests, 0, "{label}");
        eprintln!("{label}: completed with {drained:?}");
    });
    drop(escaped);
}

#[test]
fn postgres_pool_session_checkout_retires_dirty_transactions_with_or_without_ping() {
    let Some(cfg) = postgres_handoff_config() else {
        return;
    };
    for test_on_checkout in [true, false] {
        for returned in [
            SessionReturn::Abandoned,
            SessionReturn::Panicked,
            SessionReturn::Failed,
        ] {
            exercise_postgres_session_return(&cfg, test_on_checkout, returned);
        }
    }
}

#[test]
fn postgres_pool_session_checkout_preserves_clean_transaction_reuse() {
    let Some(cfg) = postgres_handoff_config() else {
        return;
    };
    for test_on_checkout in [true, false] {
        for returned in [SessionReturn::Committed, SessionReturn::RolledBack] {
            exercise_postgres_session_return(&cfg, test_on_checkout, returned);
        }
    }
}

#[test]
fn postgres_pool_return_bounds_retirement_while_escaped_transaction_holds_connection() {
    const RETIREMENT_MS: u64 = 50;
    let Some(cfg) = postgres_handoff_config() else {
        return;
    };
    let _watchdog = HandoffWatchdog::start("postgres bounded synchronous retirement".to_owned());
    let rt = HandoffRuntime::CurrentThread.build();
    let cx = rt.request_cx_with_budget(Budget::INFINITE);
    let pool = Pool::new(
        PoolConfig::new(1)
            .min_connections(0)
            .acquire_timeout(RETIREMENT_MS),
    );
    let lease = rt.block_on(async {
        expect_outcome(
            pool.acquire(&cx, || SharedPgConnection::connect(&cx, cfg.clone()))
                .await,
            "lease before synchronous retirement",
        )
    });
    let original_backend = rt.block_on(session_id(
        &cx,
        &*lease,
        "SELECT pg_backend_pid()",
        "backend before synchronous retirement",
    ));
    let escaped = (*lease).clone();
    let transaction = rt.block_on(async {
        expect_outcome(
            escaped.begin(&cx).await,
            "escaped transaction holds the connection lock",
        )
    });
    pool.close();
    assert!(pool.is_closed());
    assert_eq!(pool.stats().active_connections, 1);

    let (completed, completion) = mpsc::channel();
    let holder = std::thread::spawn(move || {
        let started = Instant::now();
        drop(lease);
        let elapsed = started.elapsed();
        let _ = completed.send(elapsed);
        elapsed
    });
    // The original runtime stays alive. This isolates a close hook waiting
    // for a transaction-owned mutex from the runtime-handoff regression.
    let before_transaction_release = completion.recv_timeout(Duration::from_millis(500));
    let retained_owner = before_transaction_release.is_ok().then(|| {
        let owner_cx = rt.request_cx_with_budget(
            Budget::new().with_deadline(asupersync::time::wall_now() + Duration::from_millis(250)),
        );
        // Cancelling a separate close waiter must preserve the transaction's
        // ownership and live backend. Record the result before cleanup, but
        // defer every assertion until the worker has been joined.
        rt.block_on(transaction.query(&owner_cx, "SELECT pg_backend_pid()", &[]))
    });

    // Always release the blocking owner and join the worker before asserting.
    // The unfixed implementation then fails this test without leaving a
    // deadlocked worker or an idle-in-transaction backend behind.
    drop(transaction);
    let elapsed = holder.join().expect("lease-return worker must join");
    let stats = pool.stats();
    let (first_drain, repeated_drain) = rt.block_on(async {
        let first = pool.close_and_drain(&cx).await;
        let repeated = pool.close_and_drain(&cx).await;
        let observer = expect_outcome(
            SharedPgConnection::connect(&cx, cfg).await,
            "observer after transaction release",
        );
        // The escaped clone remains alive, so disappearance proves that the
        // transaction release physically closed the socket. The pool's grace
        // expiry alone cannot close a socket still owned by that transaction.
        assert_postgres_backend_retired(&cx, &observer, original_backend).await;
        observer
            .close(&cx)
            .await
            .expect("close retirement observer");
        (first, repeated)
    });
    drop(escaped);

    eprintln!(
        "postgres synchronous retirement: before_release={before_transaction_release:?}, \
         elapsed={elapsed:?}, stats={stats:?}, first_drain={first_drain:?}, \
         repeated_drain={repeated_drain:?}"
    );
    assert!(
        before_transaction_release.is_ok(),
        "returning a lease must finish within its retirement grace while the escaped transaction still holds the connection"
    );
    assert!(elapsed >= Duration::from_millis(RETIREMENT_MS));
    assert!(elapsed < Duration::from_millis(400));
    let owner_rows = expect_outcome(
        retained_owner.expect("bounded retirement allows the retained-owner query"),
        "retirement cancellation preserves the external transaction owner",
    );
    assert_eq!(owner_rows.len(), 1);
    assert_eq!(
        owner_rows[0]
            .get_as::<i64>(0)
            .expect("retained backend PID"),
        original_backend,
        "the escaped transaction must still own its original backend"
    );
    assert_eq!(stats.connections_created, 1);
    assert_eq!(stats.connections_closed, 1);
    assert_eq!(stats.acquires, 1);
    assert_eq!(
        stats.timeouts, 0,
        "retirement is not an acquisition timeout"
    );
    assert_eq!(stats.total_connections, 0);
    assert_eq!(stats.active_connections, 0);
    assert_eq!(stats.idle_connections, 0);
    assert_eq!(stats.pending_requests, 0);
    let Outcome::Err(first_error) = first_drain else {
        panic!("exhausted retirement grace must remain a reported drain failure");
    };
    let Outcome::Err(repeated_error) = repeated_drain else {
        panic!("repeated drain must retain the incomplete-retirement failure");
    };
    assert_eq!(first_error.to_string(), repeated_error.to_string());
}

/// A cancelled `close_and_drain` reports `Cancelled` but leaves the pool
/// closed: acquires are refused, the active lease still returns, and a
/// later drain completes.
fn exercise_cancelled_drain<C, F, Fut>(rt: &Runtime, cx: &Cx, name: &str, factory: &F)
where
    C: Connection + 'static,
    F: Fn() -> Fut + Sync,
    Fut: Future<Output = Outcome<C, Error>> + Send,
{
    let pool: Pool<C> = Pool::new(
        PoolConfig::new(MAX)
            .min_connections(0)
            .acquire_timeout(ACQUIRE_TIMEOUT_MS),
    );
    rt.block_on(async {
        let lease = expect_outcome(
            pool.acquire(cx, factory).await,
            &format!("{name}: acquire before the cancelled drain"),
        );
        let cancelled = Cx::for_testing();
        cancelled.set_cancel_requested(true);
        match pool.close_and_drain(&cancelled).await {
            Outcome::Cancelled(reason) => {
                eprintln!("{name}: drain cancelled as requested: {reason:?}");
            }
            Outcome::Ok(()) => {
                panic!("{name}: a cancelled drain with an active lease must not report Ok")
            }
            Outcome::Err(e) => panic!("{name}: cancelled drain failed: {e}"),
            Outcome::Panicked(p) => panic!("{name}: cancelled drain panicked: {p:?}"),
        }
        assert!(pool.is_closed(), "{name}: the pool stays closed");
        match pool.acquire(cx, factory).await {
            Outcome::Err(e) => assert_eq!(
                pool_error_kind(&e),
                Some(PoolErrorKind::Closed),
                "{name}: acquire after a cancelled drain must report Closed, got {e}"
            ),
            Outcome::Ok(_) => panic!("{name}: acquire after a cancelled drain succeeded"),
            Outcome::Cancelled(r) => panic!("{name}: acquire cancelled: {r:?}"),
            Outcome::Panicked(p) => panic!("{name}: acquire panicked: {p:?}"),
        }
        expect_outcome(
            lease.query(cx, "SELECT 1", &[]).await,
            &format!("{name}: the active lease still works while the pool drains"),
        );
        drop(lease);
        expect_outcome(
            pool.close_and_drain(cx).await,
            &format!("{name}: drain after the cancelled one"),
        );
    });
    let stats = pool.stats();
    eprintln!("{name}: after the cancelled drain {stats:?}");
    assert_eq!(stats.total_connections, 0, "{name}: drained");
    assert_eq!(stats.active_connections, 0, "{name}");
}

#[test]
fn pool_holds_real_connections_on_every_multi_connection_driver() {
    let cx = Cx::for_testing();
    let rt = RuntimeBuilder::current_thread()
        .build()
        .expect("asupersync runtime");
    let mut ran = Vec::new();
    for driver in DriverUnderTest::available_multi_connection() {
        let name = driver.name();
        eprintln!("sqlmodel-e2e: pool on {name}");
        match &driver {
            DriverUnderTest::CSqliteMemory => unreachable!("filtered out"),
            DriverUnderTest::CSqliteFile(path) => {
                let p = path.to_string_lossy().into_owned();
                let factory = move || {
                    let p = p.clone();
                    async move {
                        match SqliteConnection::open_file(p) {
                            Ok(c) => Outcome::Ok(c),
                            Err(e) => Outcome::Err(e),
                        }
                    }
                };
                rt.block_on(exercise(&cx, name, &factory));
                rt.block_on(exercise_abandoned_transaction(&cx, &factory));
                exercise_contention(&rt, &cx, name, &factory);
                exercise_panicking_holder(&rt, &cx, name, &factory);
                exercise_cancelled_drain(&rt, &cx, name, &factory);
                exercise_fan_out(&rt, &cx, name, factory.clone(), None);
            }
            DriverUnderTest::Franken(path) => {
                let p = path.to_string_lossy().into_owned();
                let factory = move || {
                    let p = p.clone();
                    async move {
                        match FrankenConnection::open_file(p) {
                            Ok(c) => Outcome::Ok(c),
                            Err(e) => Outcome::Err(e),
                        }
                    }
                };
                rt.block_on(exercise(&cx, name, &factory));
                rt.block_on(exercise_abandoned_transaction(&cx, &factory));
                exercise_contention(&rt, &cx, name, &factory);
                exercise_panicking_holder(&rt, &cx, name, &factory);
                exercise_cancelled_drain(&rt, &cx, name, &factory);
                exercise_fan_out(&rt, &cx, name, factory.clone(), None);
            }
            DriverUnderTest::Postgres(cfg) => {
                let cfg = cfg.clone();
                let factory_cfg = cfg.clone();
                let cx2 = cx.clone();
                let factory = move || {
                    let cfg = factory_cfg.clone();
                    let cx = cx2.clone();
                    async move { SharedPgConnection::connect(&cx, cfg).await }
                };
                rt.block_on(exercise(&cx, name, &factory));
                exercise_contention(&rt, &cx, name, &factory);
                exercise_panicking_holder(&rt, &cx, name, &factory);
                exercise_cancelled_drain(&rt, &cx, name, &factory);
                exercise_server_sessions(
                    &rt,
                    &cx,
                    name,
                    &factory,
                    "SELECT pg_backend_pid()",
                    |id| format!("SELECT pg_terminate_backend({id})"),
                );
                // The pool's sessions carry an application_name so
                // pg_stat_activity can count exactly them.
                let tag = format!("sqlmodel-e2e-pool-{}", std::process::id());
                let tagged_cfg = cfg.clone().application_name(tag.clone());
                let cx3 = cx.clone();
                let tagged = move || {
                    let cfg = tagged_cfg.clone();
                    let cx = cx3.clone();
                    async move { SharedPgConnection::connect(&cx, cfg).await }
                };
                let control = rt.block_on(async {
                    expect_outcome(
                        SharedPgConnection::connect(&cx, cfg.clone()).await,
                        &format!("{name}: control connection for counting"),
                    )
                });
                exercise_fan_out(
                    &rt,
                    &cx,
                    name,
                    tagged,
                    Some(ServerCount {
                        control,
                        sql: "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1"
                            .into(),
                        params: vec![Value::Text(tag)],
                        extra: 0,
                    }),
                );
            }
            DriverUnderTest::MySql(cfg) | DriverUnderTest::MariaDb(cfg) => {
                let cfg = cfg.clone();
                let factory_cfg = cfg.clone();
                let cx2 = cx.clone();
                let factory = move || {
                    let cfg = factory_cfg.clone();
                    let cx = cx2.clone();
                    async move { SharedMySqlConnection::connect(&cx, cfg).await }
                };
                rt.block_on(exercise(&cx, name, &factory));
                rt.block_on(exercise_abandoned_transaction(&cx, &factory));
                exercise_contention(&rt, &cx, name, &factory);
                exercise_panicking_holder(&rt, &cx, name, &factory);
                exercise_cancelled_drain(&rt, &cx, name, &factory);
                exercise_server_sessions(
                    &rt,
                    &cx,
                    name,
                    &factory,
                    "SELECT CONNECTION_ID()",
                    |id| format!("KILL CONNECTION {id}"),
                );
                // MySQL sessions are counted by user and database; the control
                // connection is one of them.
                let control = rt.block_on(async {
                    expect_outcome(
                        SharedMySqlConnection::connect(&cx, cfg.clone()).await,
                        &format!("{name}: control connection for counting"),
                    )
                });
                let database = cfg.database.clone().unwrap_or_default();
                exercise_fan_out(
                    &rt,
                    &cx,
                    name,
                    factory.clone(),
                    Some(ServerCount {
                        control,
                        sql: "SELECT count(*) FROM information_schema.processlist \
                              WHERE user = ? AND db = ?"
                            .into(),
                        params: vec![Value::Text(cfg.user.clone()), Value::Text(database)],
                        extra: 1,
                    }),
                );
            }
        }
        ran.push(name);
    }
    eprintln!("sqlmodel-e2e: pool ran on {}", ran.join(", "));
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(file)"), "{ran:?}");
}
