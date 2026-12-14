//! Concurrent writers through the public API: `TransactionOptions::concurrent()`
//! + `retry_transaction`, two OS threads, one shared row, no lost updates.
//!
//! * FrankenSQLite: `BEGIN CONCURRENT` (page-level MVCC); conflicting writers
//!   get a retryable error and the combinator retries them.
//! * PostgreSQL / MySQL: their native MVCC (Concurrent == default).
//! * C SQLite: `Concurrent` is refused with `UnsupportedMode` and the scenario
//!   asserts exactly that instead of silently downgrading.

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use asupersync::runtime::RuntimeBuilder;
use asupersync::{Cx, Outcome};
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel::{Session, SessionConfig, TransactionMode};
use sqlmodel_core::TransactionOps;
use sqlmodel_core::error::TransactionErrorKind;
use sqlmodel_e2e::{
    ConnectionPair, DriverUnderTest, expect_outcome, open_connection_pair, unique_table,
};

const INCREMENTS_PER_WRITER: u32 = 25;

/// The counter row as a model, for the `Session::with_retry` variant.
#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_session_counter")]
struct SessionCounter {
    #[sqlmodel(primary_key)]
    id: i64,
    counter: i64,
}

/// The same increments through the unit of work: `Session::with_retry` around
/// a read-modify-write of the counter row (`get` + `mark_dirty` + commit).
/// FrankenSQLite detects the conflicting page at commit and the session
/// retries; PostgreSQL/MySQL take a row lock (`SELECT ... FOR UPDATE`) so the
/// read-modify-write serializes instead of losing updates. Returns the number
/// of attempts and hands the connection back.
fn hammer_session<C: Connection>(conn: C, for_update: bool) -> (u32, C) {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    let mut session = Session::with_config(
        conn,
        SessionConfig::default().with_transaction_mode(TransactionMode::Concurrent),
    );
    let policy = RetryPolicy::default()
        .max_attempts(50)
        .base_delay(Duration::from_millis(2))
        .max_delay(Duration::from_millis(40));
    let options = GetOptions::new().with_for_update(for_update);
    let attempts = AtomicU32::new(0);
    for i in 0..INCREMENTS_PER_WRITER {
        let out = rt.block_on(session.with_retry(&cx, &policy, async |cx, s| {
            attempts.fetch_add(1, Ordering::Relaxed);
            let mut row: SessionCounter =
                match s.get_with_options(cx, &[Value::BigInt(1)], &options).await {
                    Outcome::Ok(Some(row)) => row,
                    Outcome::Ok(None) => {
                        return Outcome::Err(Error::Custom("counter row missing".into()));
                    }
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                };
            row.counter += 1;
            s.mark_dirty(&row);
            Outcome::Ok(())
        }));
        expect_outcome(out, &format!("session increment {i}"));
    }
    (attempts.load(Ordering::Relaxed), session.into_connection())
}

fn run_pair_sessions<C: Connection>(a: C, b: C, for_update: bool) -> (u32, i64) {
    let cx = Cx::for_testing();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let quoted = a
        .dialect()
        .quote_identifier(<SessionCounter as Model>::TABLE_NAME);
    rt.block_on(async {
        expect_outcome(
            a.execute(&cx, &format!("DROP TABLE IF EXISTS {quoted}"), &[])
                .await,
            "drop stale session counter",
        );
        expect_outcome(
            a.execute(
                &cx,
                &format!("CREATE TABLE {quoted} (id BIGINT PRIMARY KEY, counter BIGINT NOT NULL)"),
                &[],
            )
            .await,
            "create session counter",
        );
        expect_outcome(
            a.execute(
                &cx,
                &format!("INSERT INTO {quoted} (id, counter) VALUES (1, 0)"),
                &[],
            )
            .await,
            "seed session counter",
        );
    });

    let ((attempts_a, a), (attempts_b, _b)) = std::thread::scope(|s| {
        let ta = s.spawn(move || hammer_session(a, for_update));
        let tb = s.spawn(move || hammer_session(b, for_update));
        (
            ta.join().expect("session writer a"),
            tb.join().expect("session writer b"),
        )
    });

    let final_value = rt.block_on(async {
        let rows = expect_outcome(
            a.query(
                &cx,
                &format!("SELECT counter FROM {quoted} WHERE id = 1"),
                &[],
            )
            .await,
            "read final session counter",
        );
        let v = rows[0].get_as::<i64>(0).unwrap();
        expect_outcome(
            a.execute(&cx, &format!("DROP TABLE {quoted}"), &[]).await,
            "drop session counter",
        );
        v
    });
    (attempts_a + attempts_b, final_value)
}

/// Run `INCREMENTS_PER_WRITER` retried increments on `conn` from one thread.
/// Returns the number of retry-loop bodies executed (>= increments; the excess
/// is the number of conflicts that were retried).
fn hammer<C: Connection + Sync>(conn: &C, table: &str, quoted: &str) -> u32 {
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let cx = Cx::for_testing();
    let bodies = AtomicU32::new(0);
    let policy = RetryPolicy::default()
        .max_attempts(50)
        .base_delay(Duration::from_millis(2))
        .max_delay(Duration::from_millis(40));
    let sql = format!("UPDATE {quoted} SET counter = counter + 1 WHERE id = 1");
    for i in 0..INCREMENTS_PER_WRITER {
        let out = rt.block_on(retry_transaction(
            &cx,
            conn,
            TransactionOptions::concurrent(),
            &policy,
            async |cx, tx| {
                bodies.fetch_add(1, Ordering::Relaxed);
                match tx.execute(cx, &sql, &[]).await {
                    Outcome::Ok(_) => Outcome::Ok(()),
                    Outcome::Err(e) => Outcome::Err(e),
                    Outcome::Cancelled(r) => Outcome::Cancelled(r),
                    Outcome::Panicked(p) => Outcome::Panicked(p),
                }
            },
        ));
        expect_outcome(out, &format!("{table}: increment {i}"));
    }
    bodies.load(Ordering::Relaxed)
}

fn run_pair<C: Connection + Sync>(a: &C, b: &C, table: &str, quoted: &str) -> (u32, i64) {
    let cx = Cx::for_testing();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    rt.block_on(async {
        expect_outcome(
            a.execute(&cx, &format!("DROP TABLE IF EXISTS {quoted}"), &[])
                .await,
            "drop stale",
        );
        expect_outcome(
            a.execute(
                &cx,
                &format!(
                    "CREATE TABLE {quoted} (id INTEGER PRIMARY KEY, counter INTEGER NOT NULL)"
                ),
                &[],
            )
            .await,
            "create",
        );
        expect_outcome(
            a.execute(
                &cx,
                &format!("INSERT INTO {quoted} (id, counter) VALUES (1, 0)"),
                &[],
            )
            .await,
            "seed",
        );
    });

    let bodies = std::thread::scope(|s| {
        let ta = s.spawn(|| hammer(a, table, quoted));
        let tb = s.spawn(|| hammer(b, table, quoted));
        ta.join().expect("writer a") + tb.join().expect("writer b")
    });

    let final_value = rt.block_on(async {
        let rows = expect_outcome(
            a.query(
                &cx,
                &format!("SELECT counter FROM {quoted} WHERE id = 1"),
                &[],
            )
            .await,
            "read final",
        );
        let v = rows[0].get_as::<i64>(0).unwrap();
        expect_outcome(
            a.execute(&cx, &format!("DROP TABLE {quoted}"), &[]).await,
            "drop",
        );
        v
    });
    (bodies, final_value)
}

#[test]
fn two_writers_never_lose_an_update_and_conflicts_are_retried() {
    let cx = Cx::for_testing();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let mut exercised = Vec::new();

    for driver in DriverUnderTest::available_multi_connection() {
        let table = unique_table("e2e_counter");
        let quoted = driver.dialect().quote_identifier(&table);
        let Some(pair) = open_connection_pair(&cx, &rt, &driver) else {
            continue;
        };

        if !driver.supports_concurrent_transactions() {
            // C SQLite: the mode must be refused explicitly, not downgraded.
            let ConnectionPair::CSqlite(a, _) = &pair else {
                unreachable!()
            };
            let out = rt.block_on(Connection::begin_with_options(
                a,
                &cx,
                TransactionOptions::concurrent(),
            ));
            match out {
                Outcome::Err(Error::Transaction(t)) => {
                    assert_eq!(
                        t.kind,
                        TransactionErrorKind::UnsupportedMode,
                        "{}",
                        driver.name()
                    );
                }
                Outcome::Err(e) => {
                    panic!("{}: expected UnsupportedMode, got error {e}", driver.name())
                }
                Outcome::Ok(_) => panic!(
                    "{}: Concurrent mode was accepted but C SQLite has no such mode",
                    driver.name()
                ),
                Outcome::Cancelled(r) => panic!("{}: unexpected cancellation {r:?}", driver.name()),
                Outcome::Panicked(p) => panic!("{}: unexpected panic {p:?}", driver.name()),
            }
            exercised.push(format!("{} (refused Concurrent)", driver.name()));
            continue;
        }

        let (bodies, final_value) = match &pair {
            ConnectionPair::Franken(a, b) => run_pair(a, b, &table, &quoted),
            ConnectionPair::Postgres(a, b) => run_pair(a, b, &table, &quoted),
            ConnectionPair::MySql(a, b) => run_pair(a, b, &table, &quoted),
            ConnectionPair::CSqlite(..) => unreachable!("handled above"),
        };
        let expected = i64::from(INCREMENTS_PER_WRITER) * 2;
        assert_eq!(
            final_value,
            expected,
            "{}: every increment must land exactly once (bodies run: {bodies})",
            driver.name()
        );
        assert!(bodies >= INCREMENTS_PER_WRITER * 2, "{}", driver.name());
        eprintln!(
            "sqlmodel-e2e: {} final={final_value} bodies={bodies} retried={}",
            driver.name(),
            bodies - INCREMENTS_PER_WRITER * 2
        );

        // The same contention through `Session::with_retry`.
        let for_update = matches!(driver.dialect(), Dialect::Postgres | Dialect::Mysql);
        let (attempts, final_value) = match pair {
            ConnectionPair::Franken(a, b) => run_pair_sessions(a, b, for_update),
            ConnectionPair::Postgres(a, b) => run_pair_sessions(a, b, for_update),
            ConnectionPair::MySql(a, b) => run_pair_sessions(a, b, for_update),
            ConnectionPair::CSqlite(..) => unreachable!("handled above"),
        };
        assert_eq!(
            final_value,
            expected,
            "{}: Session::with_retry must land every increment exactly once (attempts: {attempts})",
            driver.name()
        );
        eprintln!(
            "sqlmodel-e2e: {} session final={final_value} attempts={attempts} retried={}",
            driver.name(),
            attempts - INCREMENTS_PER_WRITER * 2
        );
        exercised.push(driver.name().to_string());
        driver_cleanup(&driver);
    }

    assert!(
        exercised.iter().any(|e| e == "frankensqlite"),
        "FrankenSQLite concurrent writers must be exercised: {exercised:?}"
    );
    eprintln!("sqlmodel-e2e: concurrent writers exercised on {exercised:?}");
}

fn driver_cleanup(driver: &DriverUnderTest) {
    if let DriverUnderTest::Franken(p) | DriverUnderTest::CSqliteFile(p) = driver {
        sqlmodel_e2e::remove_db_family(p);
    }
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
#[sqlmodel(table = "e2e_row_lock_jobs")]
struct LockJob {
    #[sqlmodel(primary_key)]
    id: i64,
    state: String,
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_poly_lock_jobs", inheritance = "joined")]
struct PolymorphicLockJob {
    #[sqlmodel(primary_key)]
    id: i64,
    state: String,
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_poly_lock_emails", inherits = "PolymorphicLockJob")]
struct EmailLockJob {
    #[sqlmodel(parent)]
    job: PolymorphicLockJob,
    #[sqlmodel(primary_key)]
    id: i64,
    recipient: String,
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "e2e_poly_lock_batches", inherits = "PolymorphicLockJob")]
struct BatchLockJob {
    #[sqlmodel(parent)]
    job: PolymorphicLockJob,
    #[sqlmodel(primary_key)]
    id: i64,
    batch_size: i64,
}

fn assert_native_lock_refusal<T>(outcome: Outcome<T, Error>, dialect: Dialect) {
    let Outcome::Err(Error::Query(error)) = outcome else {
        panic!("NOWAIT must return the database's row-lock error");
    };
    if dialect == Dialect::Postgres {
        assert_eq!(error.sqlstate.as_deref(), Some("55P03"), "{error:?}");
    } else {
        let code = error
            .source
            .as_deref()
            .and_then(|source| source.downcast_ref::<sqlmodel_core::error::MySqlServerErrorCode>())
            .map(|code| code.0);
        // MySQL uses ER_LOCK_NOWAIT; MariaDB reports ER_LOCK_WAIT_TIMEOUT.
        assert!(matches!(code, Some(3572 | 1205)), "{error:?}");
    }
}

fn run_row_lock_pair<C: Connection>(a: &C, b: &C) {
    let cx = Cx::for_testing();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let dialect = a.dialect();
    let table = dialect.quote_table(LockJob::TABLE_NAME);
    rt.block_on(async {
        let timeout = if dialect == Dialect::Postgres {
            "SET lock_timeout = '2s'"
        } else {
            "SET SESSION innodb_lock_wait_timeout = 2"
        };
        expect_outcome(
            a.execute(&cx, timeout, &[]).await,
            "set lock test timeout a",
        );
        expect_outcome(
            b.execute(&cx, timeout, &[]).await,
            "set lock test timeout b",
        );
        expect_outcome(
            a.execute(&cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            "drop stale lock jobs",
        );
        expect_outcome(
            a.execute(
                &cx,
                &format!(
                    "CREATE TABLE {table} (id BIGINT PRIMARY KEY, state VARCHAR(32) NOT NULL)"
                ),
                &[],
            )
            .await,
            "create lock jobs",
        );
        expect_outcome(
            a.execute(
                &cx,
                &format!("INSERT INTO {table} VALUES (1, 'ready'), (2, 'ready'), (3, 'ready')"),
                &[],
            )
            .await,
            "seed lock jobs",
        );

        let claim = || {
            select!(LockJob)
                .filter(Expr::col("state").eq("ready"))
                .order_by(Expr::col("id").asc())
                .limit(1)
                .lock_rows(RowLock::update().skip_locked())
        };
        let tx_a = expect_outcome(a.begin(&cx).await, "begin first worker");
        let reader_a = TransactionReader::new(&tx_a, dialect);
        let first = expect_outcome(claim().one(&cx, &reader_a).await, "claim first job");
        assert_eq!(first.id, 1);
        expect_outcome(
            sqlmodel::UpdateBuilder::<LockJob>::empty()
                .set("state", "running")
                .filter(Expr::col("id").eq(first.id))
                .execute_in_transaction(&cx, &tx_a, dialect)
                .await,
            "mark first job running",
        );

        let tx_b = expect_outcome(b.begin(&cx).await, "begin second worker");
        let reader_b = TransactionReader::new(&tx_b, dialect);
        let second = expect_outcome(claim().one(&cx, &reader_b).await, "skip locked first job");
        assert_eq!(second.id, 2, "LIMIT must apply after SKIP LOCKED");
        expect_outcome(
            sqlmodel::UpdateBuilder::<LockJob>::empty()
                .set("state", "running")
                .filter(Expr::col("id").eq(second.id))
                .execute_in_transaction(&cx, &tx_b, dialect)
                .await,
            "mark second job running",
        );
        expect_outcome(tx_b.commit(&cx).await, "commit second worker");

        let tx_b = expect_outcome(b.begin(&cx).await, "begin NOWAIT contender");
        let reader_b = TransactionReader::new(&tx_b, dialect);
        assert_native_lock_refusal(
            select!(LockJob)
                .filter(Expr::col("id").eq(1_i64))
                .lock_rows(RowLock::update().nowait())
                .one(&cx, &reader_b)
                .await,
            dialect,
        );
        expect_outcome(tx_b.rollback(&cx).await, "recover NOWAIT transaction");
        expect_outcome(tx_a.rollback(&cx).await, "release failed worker's claim");

        let tx_b = expect_outcome(b.begin(&cx).await, "begin reclaimed worker");
        let reader_b = TransactionReader::new(&tx_b, dialect);
        let reclaimed = expect_outcome(claim().one(&cx, &reader_b).await, "reclaim released job");
        assert_eq!(reclaimed.id, 1);
        assert_eq!(reclaimed.state, "ready");
        expect_outcome(tx_b.rollback(&cx).await, "release reclaimed job");
        let rows = expect_outcome(
            select!(LockJob)
                .order_by(Expr::col("id").asc())
                .all(&cx, a)
                .await,
            "read committed job states",
        );
        assert_eq!(
            rows.iter()
                .map(|row| row.state.as_str())
                .collect::<Vec<_>>(),
            ["ready", "running", "ready"]
        );

        // A completed result can be combined only after the locking SELECT
        // receives its own source scope. Both workers must retain the locks
        // even when projections, CTEs, derived tables and UNION are composed.
        let tx_a = expect_outcome(a.begin(&cx).await, "begin CTE claim worker");
        let tx_b = expect_outcome(b.begin(&cx).await, "begin derived claim worker");
        let absent = || {
            select!(LockJob)
                .filter(Expr::col("id").eq(99_i64))
                .project("id", Expr::col("id"))
        };
        let cte_claim = select!(LockJob)
            .filter(Expr::col("id").eq(1_i64))
            .lock_rows(RowLock::update().nowait())
            .project("id", Expr::col("id"))
            .cte("claimed_job")
            .select()
            .union_all(absent());
        let rows = expect_outcome(
            cte_claim
                .all(&cx, &TransactionReader::new(&tx_a, dialect))
                .await,
            "retain the CTE source lock through a compound result",
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 1);
        let derived_claim = claim()
            .project("id", Expr::col("id"))
            .derived("claimed_job")
            .union_all(absent());
        let rows = expect_outcome(
            derived_claim
                .all(&cx, &TransactionReader::new(&tx_b, dialect))
                .await,
            "skip CTE-owned row and retain derived source lock",
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 3);
        assert_native_lock_refusal(
            select!(LockJob)
                .filter(Expr::col("id").eq(3_i64))
                .lock_rows(RowLock::update().nowait())
                .one(&cx, &TransactionReader::new(&tx_a, dialect))
                .await,
            dialect,
        );
        expect_outcome(tx_a.rollback(&cx).await, "release CTE claim after NOWAIT");
        expect_outcome(tx_b.rollback(&cx).await, "release derived claim");

        // The portable shared-lock form allows another shared reader but
        // continues to exclude an updating worker on either database family.
        let tx_a = expect_outcome(a.begin(&cx).await, "begin shared reader a");
        let tx_b = expect_outcome(b.begin(&cx).await, "begin shared reader b");
        let shared = || {
            select!(LockJob)
                .filter(Expr::col("id").eq(1_i64))
                .for_share()
        };
        expect_outcome(
            shared()
                .one(&cx, &TransactionReader::new(&tx_a, dialect))
                .await,
            "first shared row lock",
        );
        expect_outcome(
            shared()
                .one(&cx, &TransactionReader::new(&tx_b, dialect))
                .await,
            "compatible shared row lock",
        );
        expect_outcome(tx_b.rollback(&cx).await, "release second shared lock");
        let tx_b = expect_outcome(b.begin(&cx).await, "begin writer against shared lock");
        assert_native_lock_refusal(
            select!(LockJob)
                .filter(Expr::col("id").eq(1_i64))
                .lock_rows(RowLock::update().nowait())
                .one(&cx, &TransactionReader::new(&tx_b, dialect))
                .await,
            dialect,
        );
        expect_outcome(
            tx_b.rollback(&cx).await,
            "recover writer against shared lock",
        );
        expect_outcome(tx_a.rollback(&cx).await, "release first shared lock");

        if dialect == Dialect::Postgres {
            let tx_a = expect_outcome(a.begin(&cx).await, "begin referenced key reader");
            let tx_b = expect_outcome(b.begin(&cx).await, "begin non-key updater");
            expect_outcome(
                select!(LockJob)
                    .filter(Expr::col("id").eq(1_i64))
                    .for_key_share()
                    .one(&cx, &TransactionReader::new(&tx_a, dialect))
                    .await,
                "protect referenced key",
            );
            expect_outcome(
                select!(LockJob)
                    .filter(Expr::col("id").eq(1_i64))
                    .lock_rows(RowLock::no_key_update().nowait())
                    .one(&cx, &TransactionReader::new(&tx_b, dialect))
                    .await,
                "allow compatible non-key updater",
            );
            expect_outcome(tx_b.rollback(&cx).await, "release non-key updater");
            expect_outcome(tx_a.rollback(&cx).await, "release referenced key");
        }
        expect_outcome(
            a.execute(&cx, &format!("DROP TABLE {table}"), &[]).await,
            "drop lock jobs",
        );
    });
}

fn run_polymorphic_row_lock_pair<C: Connection>(a: &C, b: &C) {
    let cx = Cx::for_testing();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let dialect = a.dialect();
    assert_eq!(dialect, Dialect::Postgres);
    rt.block_on(async {
        for sql in [
            "DROP TABLE IF EXISTS e2e_poly_lock_batches",
            "DROP TABLE IF EXISTS e2e_poly_lock_emails",
            "DROP TABLE IF EXISTS e2e_poly_lock_jobs",
            "CREATE TABLE e2e_poly_lock_jobs (id BIGINT PRIMARY KEY, state TEXT NOT NULL)",
            "CREATE TABLE e2e_poly_lock_emails (id BIGINT PRIMARY KEY REFERENCES e2e_poly_lock_jobs(id), recipient TEXT NOT NULL)",
            "CREATE TABLE e2e_poly_lock_batches (id BIGINT PRIMARY KEY REFERENCES e2e_poly_lock_jobs(id), batch_size BIGINT NOT NULL)",
            "INSERT INTO e2e_poly_lock_jobs VALUES (1, 'ready'), (2, 'ready'), (3, 'ready')",
            "INSERT INTO e2e_poly_lock_emails VALUES (2, 'worker@example.test')",
            "INSERT INTO e2e_poly_lock_batches VALUES (3, 25)",
        ] {
            expect_outcome(a.execute(&cx, sql, &[]).await, "prepare polymorphic jobs");
        }
        let claim = || {
            select!(PolymorphicLockJob)
                .polymorphic_joined2::<EmailLockJob, BatchLockJob>()
                .filter(Expr::qualified(PolymorphicLockJob::TABLE_NAME, "state").eq("ready"))
                .order_by(Expr::qualified(PolymorphicLockJob::TABLE_NAME, "id").asc())
                .limit(1)
                .lock_rows(RowLock::update().skip_locked())
        };
        let tx_a = expect_outcome(a.begin(&cx).await, "begin base worker");
        let first = expect_outcome(
            claim().all(&cx, &TransactionReader::new(&tx_a, dialect)).await,
            "claim polymorphic base without locking nullable children",
        );
        assert!(matches!(
            first.as_slice(),
            [PolymorphicJoined2::Base(job)] if job.id == 1 && job.state == "ready"
        ));

        let tx_b = expect_outcome(b.begin(&cx).await, "begin email worker");
        let second = expect_outcome(
            claim().all(&cx, &TransactionReader::new(&tx_b, dialect)).await,
            "skip claimed base and hydrate email child",
        );
        assert!(matches!(
            second.as_slice(),
            [PolymorphicJoined2::C1(email)] if email.id == 2
                && email.job.id == 2 && email.recipient == "worker@example.test"
        ));
        expect_outcome(
            sqlmodel::UpdateBuilder::<PolymorphicLockJob>::empty()
                .set("state", "running")
                .filter(Expr::col("id").eq(2_i64))
                .execute_in_transaction(&cx, &tx_b, dialect)
                .await,
            "persist email claim",
        );
        expect_outcome(tx_b.commit(&cx).await, "commit email worker");

        let tx_b = expect_outcome(b.begin(&cx).await, "begin polymorphic NOWAIT contender");
        assert_native_lock_refusal(
            claim()
                .filter(Expr::qualified(PolymorphicLockJob::TABLE_NAME, "id").eq(1_i64))
                .lock_rows(RowLock::update().nowait())
                .all(&cx, &TransactionReader::new(&tx_b, dialect))
                .await,
            dialect,
        );
        expect_outcome(tx_b.rollback(&cx).await, "recover polymorphic NOWAIT");

        let tx_b = expect_outcome(b.begin(&cx).await, "begin batch worker");
        let third = expect_outcome(
            claim().all(&cx, &TransactionReader::new(&tx_b, dialect)).await,
            "skip locked base and completed email to hydrate batch child",
        );
        assert!(matches!(
            third.as_slice(),
            [PolymorphicJoined2::C2(batch)] if batch.id == 3
                && batch.job.id == 3 && batch.batch_size == 25
        ));
        expect_outcome(tx_b.rollback(&cx).await, "release batch claim");
        expect_outcome(tx_a.rollback(&cx).await, "release base claim");

        let tx_b = expect_outcome(b.begin(&cx).await, "begin reclaimed base worker");
        let reclaimed = expect_outcome(
            claim().all(&cx, &TransactionReader::new(&tx_b, dialect)).await,
            "reclaim rolled-back polymorphic base",
        );
        assert!(matches!(
            reclaimed.as_slice(),
            [PolymorphicJoined2::Base(job)] if job.id == 1
        ));
        expect_outcome(tx_b.rollback(&cx).await, "release reclaimed base");
        for sql in [
            "DROP TABLE e2e_poly_lock_batches",
            "DROP TABLE e2e_poly_lock_emails",
            "DROP TABLE e2e_poly_lock_jobs",
        ] {
            expect_outcome(a.execute(&cx, sql, &[]).await, "remove polymorphic fixture");
        }
    });
}

#[test]
fn typed_row_locks_claim_distinct_jobs_and_release_after_rollback() {
    let cx = Cx::for_testing();
    let rt = RuntimeBuilder::current_thread().build().expect("runtime");
    let mut exercised = Vec::new();
    for driver in DriverUnderTest::available_multi_connection() {
        if !matches!(driver.dialect(), Dialect::Postgres | Dialect::Mysql) {
            continue;
        }
        let pair = open_connection_pair(&cx, &rt, &driver).expect("network connection pair");
        match &pair {
            ConnectionPair::Postgres(a, b) => {
                run_row_lock_pair(a, b);
                run_polymorphic_row_lock_pair(a, b);
            }
            ConnectionPair::MySql(a, b) => run_row_lock_pair(a, b),
            _ => unreachable!("network drivers only"),
        }
        exercised.push(driver.name());
    }
    eprintln!("sqlmodel-e2e: typed row locks exercised on {exercised:?}");
}
