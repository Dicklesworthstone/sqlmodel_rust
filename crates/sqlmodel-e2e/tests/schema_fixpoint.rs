//! Schema round trip on every driver: introspect the database, diff it
//! against the models, turn the diff into a migration, apply it, introspect
//! again, and require the diff to be empty. Then evolve a model and repeat.
//!
//! This is the fixpoint relation the schema tooling promises, across
//! `schema_diff`, `Migration::from_operations`, `MigrationRunner`, and
//! `Introspector`; the unit tests only ever compared SQL strings.

use asupersync::Cx;
use sqlmodel::prelude::*;
use sqlmodel_e2e::{
    DriverUnderTest, Scenario, expect_outcome, run_on_drivers, run_on_every_driver, unique_table,
};
use sqlmodel_schema::diff::{SchemaOperation, schema_diff};
use sqlmodel_schema::{
    DatabaseSchema, Introspector, Migration, MigrationRunner, ModelTuple, generator_for_dialect,
};

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_fix_teams")]
struct Team {
    #[sqlmodel(primary_key, auto_increment)]
    id: i64,
    #[sqlmodel(unique)]
    name: String,
    #[sqlmodel(nullable)]
    motto: Option<String>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_fix_players")]
struct Player {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_fix_teams.id")]
    team_id: i64,
    #[sqlmodel(index = "e2e_fix_players_name_idx")]
    name: String,
    #[sqlmodel(column_constraints = ["CHECK (score >= 0)"])]
    score: i32,
    active: bool,
}

/// The same table as `Player` after a release: one more nullable column.
#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_fix_players")]
struct PlayerV2 {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_fix_teams.id")]
    team_id: i64,
    #[sqlmodel(index = "e2e_fix_players_name_idx")]
    name: String,
    #[sqlmodel(column_constraints = ["CHECK (score >= 0)"])]
    score: i32,
    active: bool,
    #[sqlmodel(nullable)]
    nickname: Option<String>,
}

/// One release later: `name` becomes nullable. On SQLite that is a table
/// recreation (copy, drop, rename) which must preserve the rows and the
/// index; on the others it is an `ALTER COLUMN`.
#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_fix_players")]
struct PlayerV3 {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_fix_teams.id")]
    team_id: i64,
    #[sqlmodel(index = "e2e_fix_players_name_idx", nullable)]
    name: Option<String>,
    #[sqlmodel(column_constraints = ["CHECK (score >= 0)"])]
    score: i32,
    active: bool,
    #[sqlmodel(nullable)]
    nickname: Option<String>,
}

/// And one more: a nullable `captain_id` referencing teams. Adding a foreign
/// key is a table recreation on SQLite too (with rows and a NULL column).
#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_fix_players")]
struct PlayerV4 {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_fix_teams.id")]
    team_id: i64,
    #[sqlmodel(index = "e2e_fix_players_name_idx", nullable)]
    name: Option<String>,
    #[sqlmodel(column_constraints = ["CHECK (score >= 0)"])]
    score: i32,
    active: bool,
    #[sqlmodel(nullable)]
    nickname: Option<String>,
    #[sqlmodel(foreign_key = "e2e_fix_teams.id", nullable)]
    captain_id: Option<i64>,
}

/// The key moves from `id` to (`id`, `team_id`): a DropPrimaryKey followed by
/// an AddPrimaryKey, each a table recreation on SQLite and an `ALTER TABLE`
/// elsewhere. Rows must survive and the change must roll back.
#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_fix_players")]
struct PlayerV5 {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(primary_key, foreign_key = "e2e_fix_teams.id")]
    team_id: i64,
    #[sqlmodel(index = "e2e_fix_players_name_idx", nullable)]
    name: Option<String>,
    #[sqlmodel(column_constraints = ["CHECK (score >= 0)"])]
    score: i32,
    active: bool,
    #[sqlmodel(nullable)]
    nickname: Option<String>,
    #[sqlmodel(foreign_key = "e2e_fix_teams.id", nullable)]
    captain_id: Option<i64>,
}

/// A log table created without any primary key (an append-only log) ...
#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_fix_log")]
struct LogV1 {
    at: i64,
    message: String,
}

/// ... which gains one once it holds rows.
#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_fix_log")]
struct LogV2 {
    #[sqlmodel(primary_key)]
    at: i64,
    message: String,
}

/// The primary-key operations of a diff, in order, for readable assertions.
fn key_ops(diff: &sqlmodel_schema::diff::SchemaDiff) -> Vec<&'static str> {
    use sqlmodel_schema::diff::SchemaOperation;
    diff.operations
        .iter()
        .map(|op| match op {
            SchemaOperation::DropPrimaryKey { .. } => "drop-pk",
            SchemaOperation::AddPrimaryKey { .. } => "add-pk",
            SchemaOperation::CreateTable { .. } => "create-table",
            _ => "other",
        })
        .collect()
}

async fn count<C: Connection>(cx: &Cx, conn: &C, table: &str, label: &str) -> i64 {
    let rows = expect_outcome(
        conn.query(cx, &format!("SELECT COUNT(*) FROM {table}"), &[])
            .await,
        label,
    );
    rows[0].get_as::<i64>(0).expect("count")
}

async fn assert_score_check<C: Connection>(cx: &Cx, conn: &C, table: &str, phase: &str) {
    assert!(
        matches!(
            conn.execute(
                cx,
                &format!("UPDATE {table} SET score = -1 WHERE id = 1"),
                &[]
            )
            .await,
            Outcome::Err(_)
        ),
        "{phase}: the migrated table must enforce the model's score check"
    );
}

/// Introspect only the tables this scenario owns (the network databases are
/// shared with other tests), as a schema the differ can compare.
async fn introspect_ours<C: Connection>(
    cx: &Cx,
    conn: &C,
    dialect: Dialect,
    names: &[&str],
    label: &str,
) -> DatabaseSchema {
    let introspector = Introspector::new(dialect);
    let present = expect_outcome(
        introspector.table_names(cx, conn).await,
        &format!("{label}: table_names"),
    );
    let mut schema = DatabaseSchema::new(dialect);
    for name in names {
        if present.iter().any(|t| t == name) {
            let info = expect_outcome(
                introspector.table_info(cx, conn, name).await,
                &format!("{label}: table_info {name}"),
            );
            schema.tables.insert((*name).to_string(), info);
        }
    }
    schema
}

struct Fixpoint;

impl Scenario for Fixpoint {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let q = |name: &str| dialect.quote_identifier(name);
        let tracking = "e2e_fix_history";
        let ours = [<Team as Model>::TABLE_NAME, <Player as Model>::TABLE_NAME];
        for t in [
            <LogV1 as Model>::TABLE_NAME,
            <Player as Model>::TABLE_NAME,
            <Team as Model>::TABLE_NAME,
            tracking,
        ] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {}", q(t)), &[])
                    .await,
                &format!("{d}: drop stale {t}"),
            );
        }
        let ddl = generator_for_dialect(dialect);

        // 1. Empty database -> the diff creates both tables.
        let expected = <(Team, Player) as ModelTuple>::database_schema(dialect);
        let current = introspect_ours(cx, conn, dialect, &ours, &format!("{d}: before")).await;
        let diff = schema_diff(&current, &expected);
        assert_eq!(
            diff.operations.len(),
            2,
            "{d}: two CREATE TABLE operations expected, got {:?}",
            diff.operations
        );
        let mut initial = Migration::from_operations(&diff.operations, &*ddl, "initial schema");
        initial.id = "0001_initial".into();
        eprintln!("{d}: initial migration up:\n{}", initial.up);
        let runner = MigrationRunner::new(vec![initial.clone()]).table_name(tracking);
        let applied = expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: migrate"));
        assert_eq!(applied, vec!["0001_initial"], "{d}");

        // 2. Fixpoint: what the database now reports diffs to nothing.
        let current = introspect_ours(cx, conn, dialect, &ours, &format!("{d}: after")).await;
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: introspected schema must match the models after applying the generated migration; \
             leftover operations: {:#?}\nwarnings: {:?}",
            diff.operations,
            diff.warnings
        );

        // Rows that every later step must preserve.
        let teams_q = q(<Team as Model>::TABLE_NAME);
        let players_q = q(<Player as Model>::TABLE_NAME);
        for stmt in [
            format!("INSERT INTO {teams_q} (name) VALUES ('red'), ('blue')"),
            format!(
                "INSERT INTO {players_q} (id, team_id, name, score, active) \
                 VALUES (1, 1, 'ann', 10, TRUE), (2, 2, 'bob', 20, FALSE)"
            ),
        ] {
            expect_outcome(conn.execute(cx, &stmt, &[]).await, &format!("{d}: seed"));
        }

        assert_score_check(cx, conn, &players_q, "after create").await;

        // 3. Evolve: a new nullable column on players -> exactly one AddColumn.
        let expected = <(Team, PlayerV2) as ModelTuple>::database_schema(dialect);
        let diff = schema_diff(&current, &expected);
        assert_eq!(
            diff.operations.len(),
            1,
            "{d}: one ADD COLUMN expected, got {:?}",
            diff.operations
        );
        let mut evolve = Migration::from_operations(&diff.operations, &*ddl, "add nickname");
        evolve.id = "0002_nickname".into();
        eprintln!("{d}: evolve migration up:\n{}", evolve.up);
        let runner =
            MigrationRunner::new(vec![initial.clone(), evolve.clone()]).table_name(tracking);
        let applied = expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: evolve"));
        assert_eq!(applied, vec!["0002_nickname"], "{d}");
        let current = introspect_ours(cx, conn, dialect, &ours, &format!("{d}: evolved")).await;
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after evolving; leftover operations: {:#?}",
            diff.operations
        );

        // 4. Evolve again: `name` becomes nullable. On SQLite this is the
        // table-recreation path (create, copy, drop, rename, re-index).
        let expected = <(Team, PlayerV3) as ModelTuple>::database_schema(dialect);
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.iter().any(|op| matches!(
                op,
                sqlmodel_schema::diff::SchemaOperation::AlterColumnNullable { .. }
            )),
            "{d}: expected an AlterColumnNullable, got {:?}",
            diff.operations
        );
        let mut relax = Migration::from_operations(&diff.operations, &*ddl, "name nullable");
        relax.id = "0003_name_nullable".into();
        eprintln!("{d}: relax migration up:\n{}", relax.up);
        let runner = MigrationRunner::new(vec![initial.clone(), evolve.clone(), relax.clone()])
            .table_name(tracking);
        let applied = expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: relax"));
        assert_eq!(applied, vec!["0003_name_nullable"], "{d}");
        let current = introspect_ours(cx, conn, dialect, &ours, &format!("{d}: relaxed")).await;
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after relaxing; leftover operations: {:#?}",
            diff.operations
        );
        assert_eq!(
            count(cx, conn, &players_q, "players after recreate").await,
            2,
            "{d}"
        );
        assert_score_check(cx, conn, &players_q, "after rebuild").await;
        let bob = expect_outcome(
            conn.query(
                cx,
                &format!(
                    "SELECT {} FROM {players_q} WHERE {} = 2",
                    q("name"),
                    q("id")
                ),
                &[],
            )
            .await,
            &format!("{d}: read bob"),
        );
        assert_eq!(
            bob[0].get_as::<String>(0).unwrap(),
            "bob",
            "{d}: data survived"
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!(
                    "INSERT INTO {players_q} (id, team_id, name, score, active) \
                     VALUES (3, 1, NULL, 0, TRUE)"
                ),
                &[],
            )
            .await,
            &format!("{d}: NULL name accepted after relaxing"),
        );
        // A NULL name cannot survive the rollback to NOT NULL; remove it first.
        expect_outcome(
            conn.execute(
                cx,
                &format!("DELETE FROM {players_q} WHERE {} = 3", q("id")),
                &[],
            )
            .await,
            &format!("{d}: remove null-name row"),
        );

        // 4b. A new nullable column with a foreign key: ADD COLUMN plus ADD
        // FOREIGN KEY, the latter a table recreation on SQLite. Rows survive,
        // the key is enforced, and rolling it back reaches the fixpoint again.
        let expected = <(Team, PlayerV4) as ModelTuple>::database_schema(dialect);
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.iter().any(|op| matches!(
                op,
                sqlmodel_schema::diff::SchemaOperation::AddForeignKey { .. }
            )),
            "{d}: expected an AddForeignKey, got {:?}",
            diff.operations
        );
        let mut captain = Migration::from_operations(&diff.operations, &*ddl, "captain fk");
        captain.id = "0004_captain".into();
        eprintln!("{d}: captain migration up:\n{}", captain.up);
        let runner = MigrationRunner::new(vec![
            initial.clone(),
            evolve.clone(),
            relax.clone(),
            captain.clone(),
        ])
        .table_name(tracking);
        let applied = expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: captain"));
        assert_eq!(applied, vec!["0004_captain"], "{d}");
        let current = introspect_ours(cx, conn, dialect, &ours, &format!("{d}: captained")).await;
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after adding the foreign key; leftover operations: {:#?}",
            diff.operations
        );
        assert_eq!(
            count(cx, conn, &players_q, "players after fk recreate").await,
            2,
            "{d}"
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!(
                    "UPDATE {players_q} SET {} = 2 WHERE {} = 1",
                    q("captain_id"),
                    q("id")
                ),
                &[],
            )
            .await,
            &format!("{d}: valid captain"),
        );
        if dialect == Dialect::Sqlite {
            expect_outcome(
                conn.execute(cx, "PRAGMA foreign_keys = ON", &[]).await,
                &format!("{d}: enable foreign keys"),
            );
        }
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!(
                        "UPDATE {players_q} SET {} = 99 WHERE {} = 1",
                        q("captain_id"),
                        q("id")
                    ),
                    &[],
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: the new foreign key must be enforced"
        );

        // 4c. The key moves from `id` to (`id`, `team_id`): DropPrimaryKey then
        // AddPrimaryKey on a populated table (two recreations on SQLite, two
        // ALTER TABLEs elsewhere). Rows survive.
        let current =
            introspect_ours(cx, conn, dialect, &ours, &format!("{d}: before key change")).await;
        let expected = <(Team, PlayerV5) as ModelTuple>::database_schema(dialect);
        let diff = schema_diff(&current, &expected);
        assert_eq!(
            key_ops(&diff),
            ["drop-pk", "add-pk"],
            "{d}: {:?}",
            diff.operations
        );
        let mut composite = Migration::from_operations(&diff.operations, &*ddl, "composite key");
        composite.id = "0005_composite_key".into();
        eprintln!(
            "{d}: composite key migration up:\n{}\ndown:\n{}",
            composite.up, composite.down
        );
        let runner = MigrationRunner::new(vec![
            initial.clone(),
            evolve.clone(),
            relax.clone(),
            captain.clone(),
            composite.clone(),
        ])
        .table_name(tracking);
        let applied = expect_outcome(
            runner.migrate(cx, conn).await,
            &format!("{d}: composite key"),
        );
        assert_eq!(applied, vec!["0005_composite_key"], "{d}");
        let current =
            introspect_ours(cx, conn, dialect, &ours, &format!("{d}: composite key")).await;
        assert_eq!(
            current.tables[<Player as Model>::TABLE_NAME].primary_key,
            vec!["id".to_string(), "team_id".to_string()],
            "{d}: composite key introspected"
        );
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after the key change; leftover operations: {:#?}",
            diff.operations
        );
        assert_eq!(
            count(cx, conn, &players_q, "players after key change").await,
            2,
            "{d}"
        );

        // 4d. A keyless log table gets rows, then a primary key.
        let ours_with_log = [
            <Team as Model>::TABLE_NAME,
            <Player as Model>::TABLE_NAME,
            <LogV1 as Model>::TABLE_NAME,
        ];
        let log_q = q(<LogV1 as Model>::TABLE_NAME);
        let expected = <(Team, PlayerV5, LogV1) as ModelTuple>::database_schema(dialect);
        let diff = schema_diff(&current, &expected);
        assert_eq!(
            key_ops(&diff),
            ["create-table"],
            "{d}: {:?}",
            diff.operations
        );
        let mut log = Migration::from_operations(&diff.operations, &*ddl, "keyless log");
        log.id = "0006_log".into();
        let runner = MigrationRunner::new(vec![
            initial.clone(),
            evolve.clone(),
            relax.clone(),
            captain.clone(),
            composite.clone(),
            log.clone(),
        ])
        .table_name(tracking);
        let applied = expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: log"));
        assert_eq!(applied, vec!["0006_log"], "{d}");
        expect_outcome(
            conn.execute(
                cx,
                &format!(
                    "INSERT INTO {log_q} ({}, {}) VALUES (1, 'boot'), (2, 'ready')",
                    q("at"),
                    q("message")
                ),
                &[],
            )
            .await,
            &format!("{d}: seed log"),
        );
        let current = introspect_ours(
            cx,
            conn,
            dialect,
            &ours_with_log,
            &format!("{d}: keyless log"),
        )
        .await;
        assert!(
            current.tables[<LogV1 as Model>::TABLE_NAME]
                .primary_key
                .is_empty(),
            "{d}: log created without a key"
        );
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint with the keyless log; leftover operations: {:#?}",
            diff.operations
        );
        let expected = <(Team, PlayerV5, LogV2) as ModelTuple>::database_schema(dialect);
        let diff = schema_diff(&current, &expected);
        assert_eq!(key_ops(&diff), ["add-pk"], "{d}: {:?}", diff.operations);
        let mut log_key = Migration::from_operations(&diff.operations, &*ddl, "log key");
        log_key.id = "0007_log_key".into();
        eprintln!(
            "{d}: log key migration up:\n{}\ndown:\n{}",
            log_key.up, log_key.down
        );
        let runner = MigrationRunner::new(vec![
            initial.clone(),
            evolve.clone(),
            relax.clone(),
            captain.clone(),
            composite.clone(),
            log.clone(),
            log_key.clone(),
        ])
        .table_name(tracking);
        let applied = expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: log key"));
        assert_eq!(applied, vec!["0007_log_key"], "{d}");
        let current = introspect_ours(
            cx,
            conn,
            dialect,
            &ours_with_log,
            &format!("{d}: keyed log"),
        )
        .await;
        assert_eq!(
            current.tables[<LogV1 as Model>::TABLE_NAME].primary_key,
            vec!["at".to_string()],
            "{d}: log key introspected"
        );
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint with the keyed log; leftover operations: {:#?}",
            diff.operations
        );
        assert_eq!(count(cx, conn, &log_q, "log after key").await, 2, "{d}");
        let duplicate = format!(
            "INSERT INTO {log_q} ({}, {}) VALUES (1, 'again')",
            q("at"),
            q("message")
        );
        assert!(
            matches!(conn.execute(cx, &duplicate, &[]).await, Outcome::Err(_)),
            "{d}: the new key must be enforced"
        );

        // 4e. Rolling the key changes back restores each fixpoint, rows intact,
        // and really removes the key (the duplicate is accepted again).
        let rolled = expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback 7"));
        assert_eq!(rolled.as_deref(), Some("0007_log_key"), "{d}");
        let expected = <(Team, PlayerV5, LogV1) as ModelTuple>::database_schema(dialect);
        let current = introspect_ours(
            cx,
            conn,
            dialect,
            &ours_with_log,
            &format!("{d}: unkeyed log"),
        )
        .await;
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after dropping the log key; leftover operations: {:#?}",
            diff.operations
        );
        assert_eq!(
            count(cx, conn, &log_q, "log after key rollback").await,
            2,
            "{d}"
        );
        expect_outcome(
            conn.execute(cx, &duplicate, &[]).await,
            &format!("{d}: duplicate accepted once the key is gone"),
        );
        assert_eq!(
            count(cx, conn, &log_q, "log with duplicate").await,
            3,
            "{d}"
        );

        let rolled = expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback 6"));
        assert_eq!(rolled.as_deref(), Some("0006_log"), "{d}");
        let expected = <(Team, PlayerV5) as ModelTuple>::database_schema(dialect);
        let current =
            introspect_ours(cx, conn, dialect, &ours_with_log, &format!("{d}: no log")).await;
        assert!(
            !current.tables.contains_key(<LogV1 as Model>::TABLE_NAME),
            "{d}: the log table is gone"
        );
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after dropping the log; leftover operations: {:#?}",
            diff.operations
        );

        let rolled = expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback 5"));
        assert_eq!(rolled.as_deref(), Some("0005_composite_key"), "{d}");
        let expected = <(Team, PlayerV4) as ModelTuple>::database_schema(dialect);
        let current = introspect_ours(cx, conn, dialect, &ours, &format!("{d}: single key")).await;
        assert_eq!(
            current.tables[<Player as Model>::TABLE_NAME].primary_key,
            vec!["id".to_string()],
            "{d}: the original key is back"
        );
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after restoring the key; leftover operations: {:#?}",
            diff.operations
        );
        assert_eq!(
            count(cx, conn, &players_q, "players after key rollback").await,
            2,
            "{d}"
        );

        let rolled = expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback 4"));
        assert_eq!(rolled.as_deref(), Some("0004_captain"), "{d}");
        let expected = <(Team, PlayerV3) as ModelTuple>::database_schema(dialect);
        let current = introspect_ours(cx, conn, dialect, &ours, &format!("{d}: uncaptained")).await;
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after rolling back the foreign key; leftover operations: {:#?}",
            diff.operations
        );
        assert_eq!(
            count(cx, conn, &players_q, "players after fk rollback").await,
            2,
            "{d}"
        );

        // 5. Rolling back twice restores the earlier fixpoints, rows intact.
        let rolled = expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback 3"));
        assert_eq!(rolled.as_deref(), Some("0003_name_nullable"), "{d}");
        let expected = <(Team, PlayerV2) as ModelTuple>::database_schema(dialect);
        let current = introspect_ours(cx, conn, dialect, &ours, &format!("{d}: unrelaxed")).await;
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after rolling back the recreate; leftover operations: {:#?}",
            diff.operations
        );
        assert_eq!(
            count(cx, conn, &players_q, "players after rollback").await,
            2,
            "{d}"
        );

        assert_score_check(cx, conn, &players_q, "after rebuild rollback").await;
        let rolled = expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback"));
        assert_eq!(rolled.as_deref(), Some("0002_nickname"), "{d}");
        let expected = <(Team, Player) as ModelTuple>::database_schema(dialect);
        let current = introspect_ours(cx, conn, dialect, &ours, &format!("{d}: rolled")).await;
        let diff = schema_diff(&current, &expected);
        assert!(
            diff.operations.is_empty(),
            "{d}: fixpoint after rollback; leftover operations: {:#?}",
            diff.operations
        );
        assert_eq!(
            count(cx, conn, &players_q, "players at the end").await,
            2,
            "{d}"
        );
        assert_eq!(
            count(cx, conn, &teams_q, "teams at the end").await,
            2,
            "{d}"
        );

        for t in [
            <Player as Model>::TABLE_NAME,
            <Team as Model>::TABLE_NAME,
            tracking,
        ] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {}", q(t)), &[]).await,
                &format!("{d}: drop {t}"),
            );
        }
    }
}

#[test]
fn schema_diff_migration_and_introspection_reach_a_fixpoint_on_every_available_driver() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &Fixpoint);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
}

/// Rebuilding a referenced table must leave both incoming and self-referential
/// foreign keys pointing to its public name, on both apply and rollback.
struct ReferencedTableRebuild;

impl Scenario for ReferencedTableRebuild {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let parents = unique_table("e2e_rebuild_parents");
        let children = unique_table("e2e_rebuild_children");
        let history = unique_table("e2e_rebuild_history");
        for sql in [
            "PRAGMA foreign_keys=ON".to_string(),
            format!(
                "CREATE TABLE {parents} (id INTEGER PRIMARY KEY, \
                 parent_id INTEGER REFERENCES {parents}(id) ON DELETE CASCADE, \
                 name TEXT NOT NULL)"
            ),
            format!(
                "CREATE TABLE {children} (id INTEGER PRIMARY KEY, \
                 parent_id INTEGER NOT NULL REFERENCES {parents}(id) ON DELETE CASCADE)"
            ),
            format!("INSERT INTO {parents} VALUES (1, NULL, 'root'), (2, 1, 'leaf')"),
            format!("INSERT INTO {children} VALUES (1, 1)"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, &format!("{d}: {sql}"));
        }

        let before = expect_outcome(
            Introspector::new(Dialect::Sqlite)
                .table_info(cx, conn, &parents)
                .await,
            &format!("{d}: introspect referenced parent"),
        );
        let column = before
            .columns
            .iter()
            .find(|column| column.name == "name")
            .expect("name column")
            .clone();
        let operation = SchemaOperation::AlterColumnNullable {
            table: parents.clone(),
            column,
            from_nullable: false,
            to_nullable: true,
            table_info: Some(before),
        };
        let ddl = generator_for_dialect(Dialect::Sqlite);
        let mut migration =
            Migration::from_operations(&[operation], &*ddl, "relax referenced parent");
        migration.id = "0001_rebuild".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: rebuild"));

        for phase in ["after apply", "after rollback"] {
            if phase == "after rollback" {
                expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback"));
            }
            for table in [&parents, &children] {
                let keys = expect_outcome(
                    conn.query(cx, &format!("PRAGMA foreign_key_list({table})"), &[])
                        .await,
                    &format!("{d}: {phase}: foreign keys on {table}"),
                );
                assert_eq!(keys.len(), 1, "{d}: {phase}: {table}");
                assert_eq!(
                    keys[0].get_as::<String>(2).unwrap(),
                    parents,
                    "{d}: {phase}: foreign key must not reference the discarded table"
                );
            }
            let violations = expect_outcome(
                conn.query(cx, "PRAGMA foreign_key_check", &[]).await,
                &format!("{d}: {phase}: foreign key check"),
            );
            assert!(violations.is_empty(), "{d}: {phase}: {violations:?}");
            assert_eq!(count(cx, conn, &parents, phase).await, 2, "{d}: {phase}");
            assert_eq!(count(cx, conn, &children, phase).await, 1, "{d}: {phase}");

            // Exercise the constraint rather than only comparing introspection.
            expect_outcome(
                conn.execute(cx, &format!("INSERT INTO {children} VALUES (2, 1)"), &[])
                    .await,
                &format!("{d}: {phase}: valid child insert"),
            );
            assert!(
                matches!(
                    conn.execute(cx, &format!("INSERT INTO {children} VALUES (3, 999)"), &[])
                        .await,
                    Outcome::Err(_)
                ),
                "{d}: {phase}: orphan child must still be rejected"
            );
            expect_outcome(
                conn.execute(cx, &format!("DELETE FROM {children} WHERE id=2"), &[])
                    .await,
                &format!("{d}: {phase}: remove probe child"),
            );
        }

        expect_outcome(
            conn.execute(cx, &format!("DELETE FROM {parents} WHERE id=1"), &[])
                .await,
            &format!("{d}: delete root with cascades"),
        );
        assert_eq!(count(cx, conn, &parents, "self cascade").await, 0, "{d}");
        assert_eq!(
            count(cx, conn, &children, "incoming cascade").await,
            0,
            "{d}"
        );
        for table in [&children, &parents, &history] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                &format!("{d}: cleanup {table}"),
            );
        }
    }
}

#[test]
fn sqlite_table_rebuild_preserves_incoming_and_self_references() {
    let cx = Cx::for_testing();
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Sqlite)
        .collect();
    let ran = run_on_drivers(&cx, &drivers, &ReferencedTableRebuild);
    assert_eq!(ran.len(), 3, "{ran:?}");
}

/// Explicit AUTOINCREMENT remembers deleted IDs. An ordinary rowid alias
/// deliberately does not; rebuilding must preserve both allocation modes.
struct AutoincrementTableRebuild;

impl Scenario for AutoincrementTableRebuild {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        for (explicit, empty) in [(false, false), (false, true), (true, false), (true, true)] {
            // Apostrophes distinguish identifier quoting from sequence-name
            // string-literal quoting in the generated preservation statements.
            let table = unique_table("e2e_allocator's_rows");
            let quoted = Dialect::Sqlite.quote_identifier(&table);
            let history = unique_table("e2e_allocator_history");
            let allocator = if explicit { " AUTOINCREMENT" } else { "" };
            for sql in [
                format!(
                    "CREATE TABLE {quoted} (id INTEGER PRIMARY KEY{allocator}, name TEXT NOT NULL)"
                ),
                format!("INSERT INTO {quoted} VALUES (1, 'survivor'), (42, 'deleted')"),
                format!(
                    "DELETE FROM {quoted}{}",
                    if empty { "" } else { " WHERE id=42" }
                ),
            ] {
                expect_outcome(conn.execute(cx, &sql, &[]).await, &format!("{d}: {sql}"));
            }

            let introspector = Introspector::new(Dialect::Sqlite);
            let before = expect_outcome(
                introspector.table_info(cx, conn, &table).await,
                &format!("{d}: inspect allocator before rebuild"),
            );
            assert!(before.has_auto_pk(), "{d}: both key modes auto-assign");
            assert_eq!(before.sqlite_autoincrement, explicit, "{d}");
            assert_eq!(before.has_sqlite_autoincrement(), explicit, "{d}");
            let operation = SchemaOperation::AlterColumnNullable {
                table: table.clone(),
                column: before.column("name").unwrap().clone(),
                from_nullable: false,
                to_nullable: true,
                table_info: Some(before),
            };
            let ddl = generator_for_dialect(Dialect::Sqlite);
            let mut migration =
                Migration::from_operations(&[operation], &*ddl, "preserve rowid allocator");
            migration.id = "0001_allocator".into();

            // A failure after rebuilding must restore the schema, rows, and
            // original sequence together, with no applied history entry.
            let mut failing = migration.clone();
            failing
                .up
                .push_str(";\nSELECT __sqlmodel_allocator_failure__();");
            let failing_runner = MigrationRunner::new(vec![failing]).table_name(&history);
            assert!(
                matches!(failing_runner.migrate(cx, conn).await, Outcome::Err(_)),
                "{d}: planted failure must reject the migration"
            );
            assert_eq!(
                count(cx, conn, &history, "failed allocator history").await,
                0,
                "{d}"
            );
            let restored = expect_outcome(
                introspector.table_info(cx, conn, &table).await,
                &format!("{d}: inspect failed rebuild restoration"),
            );
            assert!(!restored.column("name").unwrap().nullable, "{d}");
            assert_eq!(restored.sqlite_autoincrement, explicit, "{d}");
            if explicit {
                let rows = expect_outcome(
                    conn.query(
                        cx,
                        "SELECT seq FROM sqlite_sequence WHERE name=?1",
                        &[Value::Text(table.clone())],
                    )
                    .await,
                    &format!("{d}: original high-water mark after failed rebuild"),
                );
                assert_eq!(rows.len(), 1, "{d}");
                assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 42, "{d}");
            }

            let runner = MigrationRunner::new(vec![migration]).table_name(&history);
            for (phase, expected_explicit_id) in [("apply", 43), ("rollback", 44)] {
                if phase == "apply" {
                    assert_eq!(
                        expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: apply")),
                        vec!["0001_allocator"],
                        "{d}"
                    );
                } else {
                    assert_eq!(
                        expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback")),
                        Some("0001_allocator".to_string()),
                        "{d}"
                    );
                }
                let after = expect_outcome(
                    introspector.table_info(cx, conn, &table).await,
                    &format!("{d}: {phase}: introspect"),
                );
                assert_eq!(after.sqlite_autoincrement, explicit, "{d}: {phase}");
                assert_eq!(
                    after.column("name").unwrap().nullable,
                    phase == "apply",
                    "{d}"
                );
                assert_eq!(
                    count(cx, conn, &quoted, "surviving allocator rows").await,
                    if empty { 0 } else { 1 },
                    "{d}: {phase}"
                );
                expect_outcome(
                    conn.execute(
                        cx,
                        &format!("INSERT INTO {quoted} (name) VALUES ('probe')"),
                        &[],
                    )
                    .await,
                    &format!("{d}: {phase}: allocate a fresh ID"),
                );
                let rows = expect_outcome(
                    conn.query(
                        cx,
                        &format!("SELECT id FROM {quoted} WHERE name='probe'"),
                        &[],
                    )
                    .await,
                    &format!("{d}: {phase}: read allocated ID"),
                );
                let expected = if explicit {
                    expected_explicit_id
                } else if empty {
                    1
                } else {
                    2
                };
                assert_eq!(rows[0].get_as::<i64>(0).unwrap(), expected, "{d}: {phase}");
                expect_outcome(
                    conn.execute(cx, &format!("DELETE FROM {quoted} WHERE name='probe'"), &[])
                        .await,
                    &format!("{d}: {phase}: remove newly issued ID"),
                );
            }
            for name in [&table, &history] {
                expect_outcome(
                    conn.execute(
                        cx,
                        &format!("DROP TABLE {}", Dialect::Sqlite.quote_identifier(name)),
                        &[],
                    )
                    .await,
                    &format!("{d}: cleanup {name}"),
                );
            }
        }
    }
}

#[test]
fn sqlite_table_rebuild_preserves_autoincrement_history_and_plain_rowid_reuse() {
    let cx = Cx::for_testing();
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Sqlite)
        .collect();
    let ran = run_on_drivers(&cx, &drivers, &AutoincrementTableRebuild);
    assert_eq!(ran.len(), 3, "{ran:?}");
}

struct SqliteStorageOptions;

impl Scenario for SqliteStorageOptions {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let table = unique_table("e2e_strict_without_rowid");
        let history = unique_table("e2e_strict_history");
        let introspector = Introspector::new(Dialect::Sqlite);
        for sql in [
            format!(
                "CREATE TABLE {table} (id INTEGER PRIMARY KEY, qty INTEGER, note TEXT NOT NULL) WITHOUT ROWID, STRICT"
            ),
            format!("INSERT INTO {table} VALUES (9, 3, 'saved')"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let before = expect_outcome(introspector.table_info(cx, conn, &table).await, d);
        assert!(before.sqlite_without_rowid && before.sqlite_strict, "{d}");
        assert!(!before.has_auto_pk(), "{d}");
        let operation = SchemaOperation::AlterColumnNullable {
            table: table.clone(),
            column: before.column("note").unwrap().clone(),
            from_nullable: false,
            to_nullable: true,
            table_info: Some(before),
        };
        let ddl = generator_for_dialect(Dialect::Sqlite);
        let migration = Migration::from_operations(&[operation], &*ddl, "preserve storage options");
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        for apply in [true, false] {
            if apply {
                expect_outcome(runner.migrate(cx, conn).await, d);
            } else {
                expect_outcome(runner.rollback(cx, conn).await, d);
            }
            let info = expect_outcome(introspector.table_info(cx, conn, &table).await, d);
            assert_eq!(info.column("note").unwrap().nullable, apply, "{d}");
            assert!(info.sqlite_strict && info.sqlite_without_rowid, "{d}");
            assert!(!info.has_auto_pk(), "{d}");
            for sql in [
                format!("INSERT INTO {table} VALUES (10, 'wrong type', 'probe')"),
                format!("INSERT INTO {table} (qty, note) VALUES (4, 'no key')"),
            ] {
                assert!(
                    matches!(conn.execute(cx, &sql, &[]).await, Outcome::Err(_)),
                    "{d}: {sql}"
                );
            }
            assert!(
                matches!(
                    conn.query(cx, &format!("SELECT rowid FROM {table}"), &[])
                        .await,
                    Outcome::Err(_)
                ),
                "{d}"
            );
            let rows = expect_outcome(
                conn.query(cx, &format!("SELECT qty FROM {table} WHERE id=9"), &[])
                    .await,
                d,
            );
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 3, "{d}");
        }

        // STRICT ANY preserves storage classes, including numeric-looking
        // text. A later BLOB must prevent rollback to TEXT without altering
        // either the stored bytes or the migration history.
        expect_outcome(
            conn.execute(cx, &format!("UPDATE {table} SET note='00042'"), &[])
                .await,
            d,
        );
        let snapshot = expect_outcome(introspector.table_info(cx, conn, &table).await, d);
        let change = SchemaOperation::AlterColumnType {
            table: table.clone(),
            column: "note".into(),
            from_type: "TEXT".into(),
            to_type: "ANY".into(),
            table_info: Some(snapshot),
        };
        let migration =
            Migration::from_operations(&[change], &*ddl, "accept arbitrary storage classes");
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        let value = format!("SELECT typeof(note) || ':' || quote(note) FROM {table} ORDER BY id");
        let rows = expect_outcome(conn.query(cx, &value, &[]).await, d);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "text:'00042'", "{d}");
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {table} VALUES (10, 1, X'FF00')"),
                &[],
            )
            .await,
            d,
        );
        assert!(
            matches!(runner.rollback(cx, conn).await, Outcome::Err(_)),
            "{d}"
        );
        assert_eq!(count(cx, conn, &history, d).await, 1, "{d}");
        let rows = expect_outcome(conn.query(cx, &value, &[]).await, d);
        assert_eq!(rows.len(), 2, "{d}");
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "text:'00042'", "{d}");
        assert_eq!(rows[1].get_as::<String>(0).unwrap(), "blob:X'FF00'", "{d}");
        expect_outcome(
            conn.execute(cx, &format!("DELETE FROM {table} WHERE id=10"), &[])
                .await,
            d,
        );
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = expect_outcome(introspector.table_info(cx, conn, &table).await, d);
        assert_eq!(restored.column("note").unwrap().sql_type, "TEXT", "{d}");
        assert_eq!(count(cx, conn, &history, d).await, 0, "{d}");
    }
}

#[test]
fn sqlite_rebuild_retains_strict_and_without_rowid() {
    let drivers = [DriverUnderTest::CSqliteMemory];
    run_on_drivers(&Cx::for_testing(), &drivers, &SqliteStorageOptions);
}

struct SqliteRowidRebuild;

impl Scenario for SqliteRowidRebuild {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        // Vary the physical primary key and the built-in name that can
        // address rowid when declared columns shadow its other names.
        for (decl, rowid, names, first, second, alias) in [
            (
                "v TEXT NOT NULL",
                "rowid",
                "rowid, v",
                "-9, 'a'",
                "43, 'b'",
                false,
            ),
            (
                "RowID TEXT, _ROWID_ TEXT, v TEXT NOT NULL, PRIMARY KEY (_ROWID_, RowID)",
                "oid",
                "oid, RowID, _ROWID_, v",
                "-9, 'r', 'x', 'a'",
                "43, 'r', 'y', 'b'",
                false,
            ),
            (
                "id INTEGER PRIMARY /* comment */ KEY DESC, v TEXT NOT NULL",
                "rowid",
                "rowid, id, v",
                "-9, NULL, 'a'",
                "43, 101, 'b'",
                false,
            ),
            (
                "id INTEGER, v TEXT NOT NULL, PRIMARY KEY (id DESC)",
                "rowid",
                "id, v",
                "-9, 'a'",
                "43, 'b'",
                true,
            ),
        ] {
            let table = unique_table("e2e_rowid_rebuild");
            let history = unique_table("e2e_rowid_history");
            for sql in [
                format!("CREATE TABLE {table} ({decl})"),
                format!("INSERT INTO {table} ({names}) VALUES ({first}), ({second})"),
            ] {
                expect_outcome(conn.execute(cx, &sql, &[]).await, d);
            }
            let introspector = Introspector::new(Dialect::Sqlite);
            let before = expect_outcome(introspector.table_info(cx, conn, &table).await, d);
            assert_eq!(before.has_auto_pk(), alias, "{d}: {decl}");
            let operation = SchemaOperation::AlterColumnNullable {
                table: table.clone(),
                column: before.column("v").unwrap().clone(),
                from_nullable: false,
                to_nullable: true,
                table_info: Some(before),
            };
            let ddl = generator_for_dialect(Dialect::Sqlite);
            let migration = Migration::from_operations(&[operation], &*ddl, "retain rowids");
            let runner = MigrationRunner::new(vec![migration]).table_name(&history);
            let select = format!("SELECT {rowid}, * FROM {table} ORDER BY v");
            let expected = expect_outcome(conn.query(cx, &select, &[]).await, d);
            for apply in [true, false] {
                if apply {
                    expect_outcome(runner.migrate(cx, conn).await, d);
                } else {
                    expect_outcome(runner.rollback(cx, conn).await, d);
                }
                let after = expect_outcome(introspector.table_info(cx, conn, &table).await, d);
                assert_eq!(after.has_auto_pk(), alias, "{d}: {decl}");
                assert_eq!(after.column("v").unwrap().nullable, apply, "{d}");
                let actual = expect_outcome(conn.query(cx, &select, &[]).await, d);
                assert_eq!(actual.len(), expected.len(), "{d}: {decl}");
                for (actual, expected) in actual.iter().zip(&expected) {
                    assert!(actual.values().eq(expected.values()), "{d}: {decl}");
                }
            }
        }
    }
}

#[test]
fn sqlite_rebuild_retains_physical_row_keys() {
    run_on_drivers(
        &Cx::for_testing(),
        &[DriverUnderTest::CSqliteMemory],
        &SqliteRowidRebuild,
    );
}

struct GeneratedColumnRebuild;

impl Scenario for GeneratedColumnRebuild {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let table = unique_table("e2e_generated");
        let history = unique_table("e2e_generated_history");
        let index = unique_table("e2e_generated_idx");
        let expression = "printf('),%d', (qty + 1)) /* commas, parentheses ) */";
        for sql in [
            format!(
                "CREATE TABLE {table} (qty INTEGER NOT NULL, rowid TEXT AS ({expression}) STORED, v TEXT NOT NULL, doubled INTEGER GENERATED ALWAYS AS (qty * 2) VIRTUAL)"
            ),
            format!("CREATE INDEX {index} ON {table} (rowid)"),
            format!("INSERT INTO {table} (_rowid_, qty, v) VALUES (52, 3, 'saved')"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let introspector = Introspector::new(Dialect::Sqlite);
        let before = expect_outcome(introspector.table_info(cx, conn, &table).await, d);
        let mut expected = before.clone();
        expected
            .columns
            .retain(|column| column.sqlite_generated.is_none());
        expected
            .columns
            .iter_mut()
            .find(|column| column.name == "v")
            .unwrap()
            .nullable = true;
        let mut current_schema = DatabaseSchema::new(Dialect::Sqlite);
        current_schema.tables.insert(table.clone(), before);
        let mut expected_schema = DatabaseSchema::new(Dialect::Sqlite);
        expected_schema.tables.insert(table.clone(), expected);
        let diff = schema_diff(&current_schema, &expected_schema);
        assert_eq!(diff.operations.len(), 1, "{d}: {:?}", diff.operations);
        let ddl = generator_for_dialect(Dialect::Sqlite);
        let migration =
            Migration::from_operations(&diff.operations, &*ddl, "keep generated columns");
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        let mut qty = 3i64;
        for apply in [true, false] {
            if apply {
                expect_outcome(runner.migrate(cx, conn).await, d);
            } else {
                expect_outcome(runner.rollback(cx, conn).await, d);
            }
            let info = expect_outcome(introspector.table_info(cx, conn, &table).await, d);
            assert_eq!(
                info.columns
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>(),
                ["qty", "rowid", "v", "doubled"]
            );
            assert_eq!(
                info.column("rowid").unwrap().sqlite_generated,
                Some(format!("GENERATED ALWAYS AS ({expression}) STORED"))
            );
            assert_eq!(
                info.column("doubled").unwrap().sqlite_generated.as_deref(),
                Some("GENERATED ALWAYS AS (qty * 2) VIRTUAL")
            );
            assert_eq!(info.column("v").unwrap().nullable, apply);
            qty += 1;
            expect_outcome(
                conn.execute(cx, &format!("UPDATE {table} SET qty = qty + 1"), &[])
                    .await,
                d,
            );
            let rows = expect_outcome(
                conn.query(
                    cx,
                    &format!("SELECT _rowid_, rowid, doubled FROM {table} INDEXED BY {index}"),
                    &[],
                )
                .await,
                d,
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 52);
            assert_eq!(
                rows[0].get_as::<String>(1).unwrap(),
                format!("),{}", qty + 1)
            );
            assert_eq!(rows[0].get_as::<i64>(2).unwrap(), qty * 2);
        }
    }
}

#[test]
fn sqlite_rebuild_recomputes_generated_columns_and_retains_their_ordinal() {
    run_on_drivers(
        &Cx::for_testing(),
        &[DriverUnderTest::CSqliteMemory],
        &GeneratedColumnRebuild,
    );
}

struct PartialExpressionIndex;

impl Scenario for PartialExpressionIndex {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let table = unique_table("indexed_accounts");
        let index = unique_table("active_email");
        let trigger = unique_table("account_trigger");
        let history = unique_table("indexed_history");
        let terms = "(tenant, lower(email) COLLATE NOCASE DESC) WHERE active = 1";
        for sql in [
            format!("CREATE TABLE {table} (tenant INTEGER, email TEXT NOT NULL, active INTEGER)"),
            format!("CREATE UNIQUE INDEX {index} ON {table}{terms} -- retained in sqlite_master"),
            format!("CREATE TRIGGER {trigger} AFTER DELETE ON {table} BEGIN SELECT 1; END"),
            format!("INSERT INTO {table} VALUES (1, 'First', 1), (1, 'First', 0), (1, 'First', 0)"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }

        let dialect = Dialect::Sqlite;
        let before = introspect_ours(cx, conn, dialect, &[&table], d).await;
        let snapshot = &before.tables[&table];
        let inspected = snapshot.indexes.iter().find(|i| i.name == index).unwrap();
        assert!(inspected.unique);
        assert_eq!(inspected.columns, ["tenant"]);
        assert_eq!(inspected.sqlite_terms.as_deref(), Some(terms));
        assert!(snapshot.unique_constraints.is_empty());

        let mut alternative = before.clone();
        let alternative_index = alternative
            .tables
            .get_mut(&table)
            .unwrap()
            .indexes
            .iter_mut()
            .find(|i| i.name == index)
            .unwrap();
        alternative_index.sqlite_terms = Some(terms.replace("= 1", "= 0"));
        assert!(matches!(
            schema_diff(&before, &alternative).operations.as_slice(),
            [
                SchemaOperation::DropIndex { .. },
                SchemaOperation::CreateIndex { .. }
            ]
        ));
        let mut expected = before.clone();
        expected
            .tables
            .get_mut(&table)
            .unwrap()
            .columns
            .iter_mut()
            .find(|column| column.name == "email")
            .unwrap()
            .nullable = true;
        let ops = schema_diff(&before, &expected).operations;
        assert!(matches!(
            ops.as_slice(),
            [SchemaOperation::AlterColumnNullable { .. }]
        ));
        let ddl = generator_for_dialect(dialect);
        let migration = Migration::from_operations(&ops, &*ddl, "change account nullability");
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        for up in [true, false] {
            if up {
                expect_outcome(runner.migrate(cx, conn).await, d);
            } else {
                expect_outcome(runner.rollback(cx, conn).await, d);
            }
            let actual = introspect_ours(cx, conn, dialect, &[&table], d).await;
            assert!(schema_diff(&actual, if up { &expected } else { &before }).is_empty());
            let sql = format!("INSERT INTO {table} VALUES (1, 'FIRST', 1)");
            assert!(matches!(conn.execute(cx, &sql, &[]).await, Outcome::Err(_)));
            let sql = format!("INSERT INTO {table} VALUES (1, 'FIRST', 0)");
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        assert_eq!(count(cx, conn, &table, d).await, 5);

        // A catalog search by bare index name can accidentally copy main's
        // predicate onto a shadowing TEMP table, or onto an attached table.
        for sql in [
            "ATTACH DATABASE ':memory:' AS archive".to_owned(),
            format!("CREATE TABLE archive.{table} (n INTEGER)"),
            format!("CREATE INDEX archive.{index} ON {table}(n) WHERE n = 7"),
            format!("CREATE TEMP TABLE {table} (n INTEGER)"),
            format!("CREATE INDEX temp.{index} ON {table}(n) WHERE n = 3"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        for (schema, terms) in [("temp", "(n) WHERE n = 3"), ("archive", "(n) WHERE n = 7")] {
            if schema == "archive" {
                for db in ["temp", "main"] {
                    let sql = format!("DROP TABLE {db}.{table}");
                    expect_outcome(conn.execute(cx, &sql, &[]).await, d);
                }
            }
            let info = expect_outcome(
                Introspector::new(dialect)
                    .table_info(cx, conn, &table)
                    .await,
                d,
            );
            assert_eq!(info.indexes[0].sqlite_terms.as_deref(), Some(terms));
        }
    }
}

#[test]
fn sqlite_rebuild_retains_partial_expression_index_semantics() {
    let cx = Cx::for_testing();
    let drivers = [DriverUnderTest::CSqliteMemory];
    assert_eq!(
        run_on_drivers(&cx, &drivers, &PartialExpressionIndex).len(),
        1
    );
}

/// The declaration order (a, b) differs from the key order (b, a). Losing that
/// order during introspection changes implicit SQLite reference targets when
/// an unrelated column migration reconstructs the parent table.
struct OrderedCompositePrimaryKey;

impl Scenario for OrderedCompositePrimaryKey {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let parent = unique_table("e2e_ordered_pk_parent");
        let child = unique_table("e2e_ordered_pk_child");
        let history = unique_table("e2e_ordered_pk_history");
        let parent_q = dialect.quote_identifier(&parent);
        let child_q = dialect.quote_identifier(&child);
        let target_columns = if dialect == Dialect::Sqlite {
            expect_outcome(
                conn.execute(cx, "PRAGMA foreign_keys=ON", &[]).await,
                &format!("{d}: enforce ordered references"),
            );
            ""
        } else {
            "(b, a)"
        };
        for sql in [
            format!(
                "CREATE TABLE {parent_q} (a INTEGER NOT NULL, b INTEGER NOT NULL, \
                 label VARCHAR(40) NOT NULL, PRIMARY KEY (b, a))"
            ),
            format!(
                "CREATE TABLE {child_q} (parent_b INTEGER NOT NULL, parent_a INTEGER NOT NULL, \
                 FOREIGN KEY (parent_b, parent_a) REFERENCES {parent_q}{target_columns} \
                 ON DELETE CASCADE)"
            ),
            format!("INSERT INTO {parent_q} VALUES (1, 2, 'original')"),
            format!("INSERT INTO {child_q} VALUES (2, 1)"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, &format!("{d}: {sql}"));
        }

        let introspector = Introspector::new(dialect);
        let before = expect_outcome(
            introspector.table_info(cx, conn, &parent).await,
            &format!("{d}: inspect declared key order"),
        );
        assert_eq!(before.primary_key, ["b", "a"], "{d}: key order");
        assert_eq!(
            before
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ["a", "b", "label"],
            "{d}: column order stays independent"
        );
        assert!(before.column("a").unwrap().primary_key, "{d}");
        assert!(before.column("b").unwrap().primary_key, "{d}");
        assert!(!before.column("label").unwrap().primary_key, "{d}");

        let operation = SchemaOperation::AlterColumnNullable {
            table: parent.clone(),
            column: before.column("label").unwrap().clone(),
            from_nullable: false,
            to_nullable: true,
            table_info: Some(before),
        };
        let ddl = generator_for_dialect(dialect);
        let mut migration =
            Migration::from_operations(&[operation], &*ddl, "preserve composite key order");
        migration.id = "0001_ordered_key".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        for apply in [true, false] {
            if apply {
                expect_outcome(runner.migrate(cx, conn).await, &format!("{d}: apply"));
            } else {
                expect_outcome(runner.rollback(cx, conn).await, &format!("{d}: rollback"));
            }
            let after = expect_outcome(
                introspector.table_info(cx, conn, &parent).await,
                &format!("{d}: inspect migrated key order"),
            );
            assert_eq!(after.primary_key, ["b", "a"], "{d}: apply={apply}");
            assert_eq!(after.column("label").unwrap().nullable, apply, "{d}");
            assert!(
                matches!(
                    conn.execute(cx, &format!("INSERT INTO {child_q} VALUES (1, 2)"), &[])
                        .await,
                    Outcome::Err(_)
                ),
                "{d}: the reversed tuple must remain an invalid reference"
            );
            expect_outcome(
                conn.execute(cx, &format!("INSERT INTO {child_q} VALUES (2, 1)"), &[])
                    .await,
                &format!("{d}: original reference order still accepted"),
            );
        }
        expect_outcome(
            conn.execute(
                cx,
                &format!("DELETE FROM {parent_q} WHERE a=1 AND b=2"),
                &[],
            )
            .await,
            &format!("{d}: cascade through ordered composite key"),
        );
        assert_eq!(
            count(cx, conn, &child_q, "ordered-key cascade").await,
            0,
            "{d}"
        );
        for name in [&child, &parent, &history] {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE {}", dialect.quote_identifier(name)),
                    &[],
                )
                .await,
                &format!("{d}: cleanup {name}"),
            );
        }
    }
}

#[test]
fn composite_primary_key_order_survives_introspection_and_migration() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &OrderedCompositePrimaryKey);
    assert!(ran.len() >= 3, "{ran:?}");
}

/// Composite constraints must be added and changed as correlated tuples,
/// including when independent relationships share a tenant column.
struct CompositeForeignKeyMigrations;

/// Identically named tables and constraints in two namespaces must stay
/// distinct throughout introspection, forward migration and rollback.
struct NativeNamespaceMigrations;

impl Scenario for NativeNamespaceMigrations {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let dialect = driver.dialect();
        let d = driver.name();
        let left = unique_table("e2e_ns_left");
        let right = unique_table("e2e_ns_right");
        let moved = if dialect == Dialect::Postgres {
            format!("{}.data", unique_table("e2e_ns_moved"))
        } else {
            unique_table("e2e_ns_moved")
        };
        let history = unique_table("e2e_ns_history");
        let namespace_kind = if dialect == Dialect::Postgres {
            "SCHEMA"
        } else {
            "DATABASE"
        };
        let q = |name: &str| dialect.quote_identifier(name);
        let qualified = |namespace: &str, table: &str| format!("{}.{}", q(namespace), q(table));
        let lp = qualified(&left, "parent");
        let rp = qualified(&right, "parent");
        let lc = qualified(&left, "child");
        let rc = qualified(&right, "child");
        for namespace in [&left, &right, &moved] {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("CREATE {namespace_kind} {}", q(namespace)),
                    &[],
                )
                .await,
                d,
            );
        }
        for sql in [
            format!(
                "CREATE TABLE {lp} (tenant INTEGER NOT NULL, id INTEGER NOT NULL, PRIMARY KEY (id, tenant))"
            ),
            format!(
                "CREATE TABLE {rp} (tenant INTEGER NOT NULL, id INTEGER NOT NULL, PRIMARY KEY (id, tenant))"
            ),
            format!(
                "CREATE TABLE {lc} (id INTEGER PRIMARY KEY, tenant INTEGER, parent_id INTEGER, CONSTRAINT same_parent_fk FOREIGN KEY (parent_id, tenant) REFERENCES {rp}(id, tenant) ON DELETE CASCADE, CONSTRAINT same_check CHECK (tenant >= 0))"
            ),
            format!(
                "CREATE TABLE {rc} (id INTEGER PRIMARY KEY, tenant INTEGER, parent_id INTEGER, CONSTRAINT same_parent_fk FOREIGN KEY (parent_id, tenant) REFERENCES {rp}(id, tenant) ON DELETE CASCADE, CONSTRAINT same_check CHECK (tenant >= 0))"
            ),
            format!("CREATE INDEX same_child_idx ON {lc}(tenant)"),
            format!("CREATE INDEX same_child_idx ON {rc}(tenant)"),
            format!("INSERT INTO {lp} VALUES (1,20)"),
            format!("INSERT INTO {rp} VALUES (1,10)"),
            format!("INSERT INTO {lc} VALUES (1,1,10)"),
            format!("INSERT INTO {rc} VALUES (1,1,10)"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, &format!("{d}: {sql}"));
        }
        let namespace_sql = if dialect == Dialect::Postgres {
            "SELECT current_schema() AS namespace"
        } else {
            "SELECT DATABASE() AS namespace"
        };
        let default_namespace = expect_outcome(conn.query_one(cx, namespace_sql, &[]).await, d)
            .unwrap()
            .get_named::<String>("namespace")
            .unwrap();
        let set_namespace = |name: &str| {
            if dialect == Dialect::Postgres {
                format!("SET search_path TO {}", q(name))
            } else {
                format!("USE {}", q(name))
            }
        };
        expect_outcome(conn.execute(cx, &set_namespace(&left), &[]).await, d);
        let introspector = Introspector::new(dialect);
        let captured = expect_outcome(introspector.introspect_all(cx, conn).await, d);
        assert_eq!(captured.default_namespace.as_deref(), Some(left.as_str()));
        let mut qualified_model = captured.clone();
        qualified_model.default_namespace = None;
        let mut renamed_spelling = qualified_model.tables.remove("child").unwrap();
        renamed_spelling.name = lc.clone();
        let mut extra = renamed_spelling
            .columns
            .iter()
            .find(|column| column.name == "tenant")
            .unwrap()
            .clone();
        extra.name = "extra".into();
        renamed_spelling.columns.push(extra);
        qualified_model.tables.insert(lc.clone(), renamed_spelling);
        let qualified_change = schema_diff(&captured, &qualified_model);
        assert!(
            matches!(qualified_change.operations.as_slice(), [SchemaOperation::AddColumn { column, .. }] if column.name == "extra"),
            "{d}: quoted/default namespace aliases must never cause CREATE/DROP"
        );
        let generator = generator_for_dialect(dialect);
        for sql in generator
            .generate_all(&qualified_change.operations)
            .into_iter()
            .chain(generator.generate_rollback(&qualified_change.operations))
        {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let mut unknown_namespace = captured;
        unknown_namespace.default_namespace = None;
        let ambiguous = schema_diff(&unknown_namespace, &qualified_model);
        assert!(matches!(
            ambiguous.operations.as_slice(),
            [SchemaOperation::UnsupportedTableIdentity { .. }]
        ));
        expect_outcome(
            conn.execute(cx, &set_namespace(&default_namespace), &[])
                .await,
            d,
        );
        let refusal = Migration::from_operations(
            &ambiguous.operations,
            &*generator,
            "refuse ambiguous table identity",
        );
        let refused = MigrationRunner::new(vec![refusal]).table_name(&history);
        assert!(matches!(refused.migrate(cx, conn).await, Outcome::Err(_)));
        assert_eq!(
            count(cx, conn, &lc, d).await,
            1,
            "{d}: refused plan retains source data"
        );
        assert_eq!(
            count(cx, conn, &q(&history), d).await,
            0,
            "{d}: refused plan is never recorded"
        );
        let names = [
            format!("{left}.parent"),
            format!("{right}.parent"),
            format!("{left}.child"),
            format!("{right}.child"),
        ];
        let left_scope = q(&left);
        let right_scope = q(&right);
        let moved_scope = q(&moved);
        assert_eq!(
            expect_outcome(introspector.table_names_in(cx, conn, &left_scope).await, d),
            vec![format!("{left}.child"), format!("{left}.parent")]
        );
        assert!(
            expect_outcome(introspector.table_names_in(cx, conn, &moved_scope).await, d).is_empty()
        );
        let original = expect_outcome(
            introspector
                .introspect_namespaces(cx, conn, &[&left_scope, &right_scope, &moved_scope, &left])
                .await,
            d,
        );
        assert_eq!(
            original.tables.len(),
            4,
            "{d}: repeated scope must not duplicate tables"
        );
        assert!(original.default_namespace.is_none());
        assert!(schema_diff(&original, &original).is_empty());
        let missing_scope = unique_table("e2e_ns_missing");
        assert!(matches!(
            introspector.table_names_in(cx, conn, &missing_scope).await,
            Outcome::Err(_)
        ));
        for name in [&names[2], &names[3]] {
            let child = &original.tables[name];
            assert_eq!(child.foreign_keys.len(), 2, "{d}: {name}");
            assert_eq!(child.check_constraints.len(), 1, "{d}: {name}");
            assert_eq!(child.primary_key, vec!["id"]);
            assert!(
                child
                    .foreign_keys
                    .iter()
                    .all(|fk| fk.foreign_table == names[1]),
                "{d}: namespace must survive catalog decoding"
            );
            assert_eq!(
                child
                    .foreign_keys
                    .iter()
                    .map(|fk| fk.column.as_str())
                    .collect::<Vec<_>>(),
                vec!["parent_id", "tenant"]
            );
        }
        assert_eq!(original.tables[&names[0]].primary_key, vec!["id", "tenant"]);
        // Both namespaces have a parent with the same key. Only the left
        // parent is free of incoming dependencies and may change order.
        let mut reordered = original.clone();
        reordered
            .tables
            .get_mut(&names[0])
            .unwrap()
            .primary_key
            .reverse();
        let reordering = schema_diff(&original, &reordered);
        assert!(matches!(
            reordering.operations.as_slice(),
            [SchemaOperation::ReorderPrimaryKey { .. }]
        ));
        let migration = Migration::from_operations(
            &reordering.operations,
            &*generator,
            "reorder just the left parent",
        );
        let reorder_runner = MigrationRunner::new(vec![migration]).table_name(&history);
        if dialect == Dialect::Mysql {
            assert!(matches!(
                reorder_runner.migrate(cx, conn).await,
                Outcome::Err(_)
            ));
            assert_eq!(count(cx, conn, &history, d).await, 0);
            for name in &names[..2] {
                let parent = expect_outcome(introspector.table_info(cx, conn, name).await, d);
                assert_eq!(parent.primary_key, ["id", "tenant"]);
            }
        } else {
            for phase in [true, false] {
                if phase {
                    expect_outcome(reorder_runner.migrate(cx, conn).await, d);
                } else {
                    expect_outcome(reorder_runner.rollback(cx, conn).await, d);
                }
                let left_parent =
                    expect_outcome(introspector.table_info(cx, conn, &names[0]).await, d);
                let right_parent =
                    expect_outcome(introspector.table_info(cx, conn, &names[1]).await, d);
                assert_eq!(
                    left_parent.primary_key,
                    if phase {
                        ["tenant", "id"]
                    } else {
                        ["id", "tenant"]
                    }
                );
                assert_eq!(right_parent.primary_key, ["id", "tenant"]);
                assert_eq!(count(cx, conn, &lp, d).await, 1);
                assert_eq!(count(cx, conn, &rp, d).await, 1);
            }
        }
        let mut expected = original.clone();
        for fk in &mut expected.tables.get_mut(&names[2]).unwrap().foreign_keys {
            fk.on_delete = Some("SET NULL".into());
        }
        let changes = schema_diff(&original, &expected);
        assert_eq!(changes.operations.len(), 1, "{d}: {changes:?}");
        let generator = generator_for_dialect(dialect);
        let mut migration = Migration::from_operations(
            &changes.operations,
            &*generator,
            "change a cross-namespace tuple FK",
        );
        migration.id = "0001_namespace_fk".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        for (phase, desired) in [("up", &expected), ("down", &original)] {
            if phase == "down" {
                expect_outcome(runner.rollback(cx, conn).await, d);
            }
            let actual = expect_outcome(
                introspector
                    .introspect_namespaces(cx, conn, &[&left_scope, &right_scope])
                    .await,
                d,
            );
            assert!(
                schema_diff(&actual, desired).is_empty(),
                "{d}: {phase} fixpoint"
            );
            assert!(
                matches!(
                    conn.execute(cx, &format!("INSERT INTO {lc} VALUES (2,1,20)"), &[])
                        .await,
                    Outcome::Err(_)
                ),
                "{d}: {phase}: same-named parent in wrong namespace cannot satisfy FK"
            );
            if phase == "up" {
                expect_outcome(
                    conn.execute(
                        cx,
                        &format!("DELETE FROM {rp} WHERE id=10 AND tenant=1"),
                        &[],
                    )
                    .await,
                    d,
                );
                let row = expect_outcome(
                    conn.query_one(
                        cx,
                        &format!("SELECT tenant, parent_id FROM {lc} WHERE id=1"),
                        &[],
                    )
                    .await,
                    d,
                )
                .unwrap();
                assert_eq!(row.get_named::<Option<i64>>("tenant").unwrap(), None);
                assert_eq!(row.get_named::<Option<i64>>("parent_id").unwrap(), None);
                expect_outcome(
                    conn.execute(cx, &format!("INSERT INTO {rp} VALUES (1,10)"), &[])
                        .await,
                    d,
                );
                expect_outcome(
                    conn.execute(
                        cx,
                        &format!("UPDATE {lc} SET tenant=1, parent_id=10 WHERE id=1"),
                        &[],
                    )
                    .await,
                    d,
                );
            }
        }
        let rename = SchemaOperation::RenameTable {
            from: names[2].clone(),
            to: qualified(&moved, "moved_child"),
        };
        let mut migration =
            Migration::from_operations(&[rename], &*generator, "move and rename a qualified table");
        migration.id = "0002_namespace_rename".into();
        let rename_runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(rename_runner.migrate(cx, conn).await, d);
        assert_eq!(
            count(cx, conn, &qualified(&moved, "moved_child"), d).await,
            1
        );
        expect_outcome(rename_runner.rollback(cx, conn).await, d);
        assert_eq!(count(cx, conn, &lc, d).await, 1);
        for sql in generator.generate(&SchemaOperation::DropIndex {
            table: names[2].clone(),
            name: "same_child_idx".into(),
            index: None,
        }) {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let left_child = expect_outcome(introspector.table_info(cx, conn, &names[2]).await, d);
        let right_child = expect_outcome(introspector.table_info(cx, conn, &names[3]).await, d);
        assert!(
            left_child
                .indexes
                .iter()
                .all(|index| index.name != "same_child_idx")
        );
        assert!(
            right_child
                .indexes
                .iter()
                .any(|index| index.name == "same_child_idx")
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("DELETE FROM {rp} WHERE id=10 AND tenant=1"),
                &[],
            )
            .await,
            d,
        );
        assert_eq!(
            count(cx, conn, &lc, d).await,
            0,
            "{d}: restored CASCADE still targets remote parent"
        );
        assert_eq!(
            count(cx, conn, &lp, d).await,
            1,
            "{d}: decoy parent retained"
        );

        // History has its own explicit namespace and a reserved local name.
        // Every script changes the connection's default before recording, so
        // an unqualified/re-resolved tracking write would hit the decoy table.
        let scoped_history = qualified(&moved, "select");
        let decoy_history = qualified(&right, "select");
        let writes = qualified(&left, "history_writes");
        expect_outcome(
            conn.execute(
                cx,
                &format!("CREATE TABLE {writes}(id INTEGER PRIMARY KEY)"),
                &[],
            )
            .await,
            d,
        );
        let decoy = MigrationRunner::new(Vec::new()).table_name(&decoy_history);
        expect_outcome(decoy.init(cx, conn).await, d);
        let change_default = set_namespace(&right);
        let migration = Migration::new(
            "0001_scoped_history",
            "record in the configured namespace",
            format!("{change_default}; INSERT INTO {writes} VALUES (1)"),
            format!("{change_default}; DELETE FROM {writes} WHERE id=1"),
        );
        let scoped_runner =
            MigrationRunner::new(vec![migration.clone()]).table_name(&scoped_history);
        expect_outcome(scoped_runner.init(cx, conn).await, d);
        expect_outcome(conn.execute(cx, &set_namespace(&moved), &[]).await, d);
        let unqualified_runner = MigrationRunner::new(vec![migration.clone()]).table_name("select");
        assert_eq!(
            expect_outcome(unqualified_runner.migrate(cx, conn).await, d),
            vec!["0001_scoped_history"]
        );
        assert_eq!(count(cx, conn, &scoped_history, d).await, 1);
        assert_eq!(count(cx, conn, &decoy_history, d).await, 0);
        assert_eq!(count(cx, conn, &writes, d).await, 1);
        assert!(expect_outcome(scoped_runner.migrate(cx, conn).await, d).is_empty());
        assert!(matches!(
            expect_outcome(scoped_runner.status(cx, conn).await, d)[0].1,
            sqlmodel_schema::MigrationStatus::Applied { .. }
        ));
        assert_eq!(
            expect_outcome(scoped_runner.rollback(cx, conn).await, d).as_deref(),
            Some("0001_scoped_history")
        );
        assert_eq!(count(cx, conn, &scoped_history, d).await, 0);
        assert_eq!(count(cx, conn, &decoy_history, d).await, 0);
        assert_eq!(count(cx, conn, &writes, d).await, 0);
        expect_outcome(scoped_runner.migrate(cx, conn).await, d);
        expect_outcome(conn.execute(cx, &set_namespace(&moved), &[]).await, d);
        assert_eq!(
            expect_outcome(unqualified_runner.rollback(cx, conn).await, d).as_deref(),
            Some("0001_scoped_history")
        );

        // Preserve literal dots/quotes in a history table component on
        // PostgreSQL, whose native identifier rules admit these spellings.
        if dialect == Dialect::Postgres {
            let dotted = qualified(&moved, "history.\"quoted");
            let dotted_runner = MigrationRunner::new(Vec::new()).table_name(&dotted);
            expect_outcome(dotted_runner.init(cx, conn).await, d);
            let names =
                expect_outcome(introspector.table_names_in(cx, conn, &moved_scope).await, d);
            assert!(names.contains(&dotted));
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {dotted}"), &[]).await,
                d,
            );
        }
        expect_outcome(
            conn.execute(cx, &set_namespace(&default_namespace), &[])
                .await,
            d,
        );
        for table in [&scoped_history, &decoy_history, &writes] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                d,
            );
        }
        for table in [&lc, &rc, &lp, &rp, &q(&history)] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                d,
            );
        }
        for namespace in [&left, &right, &moved] {
            expect_outcome(
                conn.execute(cx, &format!("DROP {namespace_kind} {}", q(namespace)), &[])
                    .await,
                d,
            );
        }
    }
}

#[test]
fn native_namespaces_preserve_constraints_and_migration_targets() {
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() != Dialect::Sqlite)
        .collect();
    run_on_drivers(&Cx::for_testing(), &drivers, &NativeNamespaceMigrations);
}

impl Scenario for CompositeForeignKeyMigrations {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        use sqlmodel_schema::introspect::ForeignKeyInfo;

        let d = driver.name();
        let dialect = driver.dialect();
        let parent = unique_table("e2e_cfk_parent");
        let backup = unique_table("e2e_cfk_backup");
        let child = unique_table("e2e_cfk_child");
        let history = unique_table("e2e_cfk_history");
        let parent_q = dialect.quote_identifier(&parent);
        let backup_q = dialect.quote_identifier(&backup);
        let child_q = dialect.quote_identifier(&child);
        let names = [parent.as_str(), backup.as_str(), child.as_str()];
        if dialect == Dialect::Sqlite {
            expect_outcome(conn.execute(cx, "PRAGMA foreign_keys=ON", &[]).await, d);
        }
        for sql in [
            format!(
                "CREATE TABLE {parent_q} (tenant INTEGER NOT NULL, id INTEGER NOT NULL, PRIMARY KEY (id, tenant))"
            ),
            format!(
                "CREATE TABLE {backup_q} (tenant INTEGER NOT NULL, id INTEGER NOT NULL UNIQUE, PRIMARY KEY (id, tenant))"
            ),
            format!(
                "CREATE TABLE {child_q} (id INTEGER PRIMARY KEY, tenant INTEGER, parent_id INTEGER, backup_id INTEGER, CONSTRAINT {child}_scalar_fk FOREIGN KEY (backup_id) REFERENCES {backup_q}(id))"
            ),
            format!("CREATE INDEX {child}_backup_idx ON {child_q}(backup_id, tenant)"),
            format!("INSERT INTO {parent_q} VALUES (1,10), (2,20)"),
            format!("INSERT INTO {backup_q} VALUES (1,100), (2,200)"),
            format!("INSERT INTO {child_q} VALUES (1,1,10,100)"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, &format!("{d}: {sql}"));
        }
        let original = introspect_ours(cx, conn, dialect, &names, d).await;
        let mut expected = original.clone();
        let wanted = expected.tables.get_mut(&child).unwrap();
        for (suffix, column, target) in [
            ("p_fk", "parent_id", &parent),
            ("b_fk", "backup_id", &backup),
        ] {
            let constraint = format!("{child}_{suffix}");
            for (source, remote) in [(column, "id"), ("tenant", "tenant")] {
                wanted.foreign_keys.push(ForeignKeyInfo {
                    postgres: None,
                    deferrability: Default::default(),
                    name: Some(constraint.clone()),
                    column: source.into(),
                    foreign_table: target.clone(),
                    foreign_column: remote.into(),
                    on_delete: Some("CASCADE".into()),
                    on_update: Some("CASCADE".into()),
                });
            }
        }
        let diff = schema_diff(&original, &expected);
        assert_eq!(diff.operations.len(), 2, "{d}: {:#?}", diff.operations);
        assert!(diff.operations.iter().all(|op| matches!(op, SchemaOperation::SetCompositeForeignKey { replaces: None, members, .. } if members.len() == 2)), "{d}");
        let ddl = generator_for_dialect(dialect);
        let mut addition = Migration::from_operations(
            &diff.operations,
            &*ddl,
            "add correlated tuple relationships",
        );
        addition.id = "0001_composite_fk".into();
        let add_runner = MigrationRunner::new(vec![addition.clone()]).table_name(&history);
        expect_outcome(
            add_runner.migrate(cx, conn).await,
            &format!("{d}: add tuple constraints"),
        );
        let live = introspect_ours(cx, conn, dialect, &names, d).await;
        assert!(
            schema_diff(&live, &expected).is_empty(),
            "{d}: tuple constraint fixpoint"
        );
        for values in ["(2,2,10,200)", "(2,2,20,100)"] {
            assert!(
                matches!(
                    conn.execute(cx, &format!("INSERT INTO {child_q} VALUES {values}"), &[])
                        .await,
                    Outcome::Err(_)
                ),
                "{d}: crossed tuple {values} must be rejected"
            );
        }
        assert_eq!(
            count(cx, conn, &child_q, d).await,
            1,
            "{d}: no partial rows"
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {parent_q} SET id=11 WHERE id=10 AND tenant=1"),
                &[],
            )
            .await,
            &format!("{d}: cascade composite key update"),
        );
        let row = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT parent_id FROM {child_q} WHERE id=1"),
                &[],
            )
            .await,
            d,
        );
        assert_eq!(row[0].get_as::<i64>(0).unwrap(), 11, "{d}");
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {parent_q} SET id=10 WHERE id=11 AND tenant=1"),
                &[],
            )
            .await,
            d,
        );

        let mut changed = live.clone();
        for fk in &mut changed.tables.get_mut(&child).unwrap().foreign_keys {
            if fk.foreign_table == parent {
                fk.on_delete = Some("SET NULL".into());
            }
        }
        let diff = schema_diff(&live, &changed);
        assert!(
            matches!(
                diff.operations.as_slice(),
                [SchemaOperation::SetCompositeForeignKey {
                    replaces: Some(_),
                    ..
                }]
            ),
            "{d}: {:#?}",
            diff.operations
        );
        let mut change =
            Migration::from_operations(&diff.operations, &*ddl, "change composite delete action");
        change.id = "0002_composite_action".into();
        let change_runner =
            MigrationRunner::new(vec![addition.clone(), change]).table_name(&history);
        expect_outcome(
            change_runner.migrate(cx, conn).await,
            &format!("{d}: replace complete constraint"),
        );
        let changed_live = introspect_ours(cx, conn, dialect, &names, d).await;
        assert!(
            schema_diff(&changed_live, &changed).is_empty(),
            "{d}: changed tuple fixpoint"
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {child_q} VALUES (2,2,20,200)"),
                &[],
            )
            .await,
            d,
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("DELETE FROM {parent_q} WHERE id=20 AND tenant=2"),
                &[],
            )
            .await,
            d,
        );
        let rows = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT tenant,parent_id,backup_id FROM {child_q} WHERE id=2"),
                &[],
            )
            .await,
            d,
        );
        assert_eq!(rows.len(), 1, "{d}: SET NULL retains the child");
        assert_eq!(rows[0].get_as::<Option<i64>>(0).unwrap(), None, "{d}");
        assert_eq!(rows[0].get_as::<Option<i64>>(1).unwrap(), None, "{d}");
        assert_eq!(
            rows[0].get_as::<i64>(2).unwrap(),
            200,
            "{d}: independent relationship remains intact"
        );
        expect_outcome(
            conn.execute(cx, &format!("DELETE FROM {child_q} WHERE id=2"), &[])
                .await,
            d,
        );
        expect_outcome(
            conn.execute(cx, &format!("INSERT INTO {parent_q} VALUES (2,20)"), &[])
                .await,
            d,
        );
        expect_outcome(
            change_runner.rollback(cx, conn).await,
            &format!("{d}: restore original tuple actions"),
        );
        let restored = introspect_ours(cx, conn, dialect, &names, d).await;
        assert!(
            schema_diff(&restored, &live).is_empty(),
            "{d}: action rollback fixpoint"
        );

        let mut without = restored.clone();
        without
            .tables
            .get_mut(&child)
            .unwrap()
            .foreign_keys
            .clone_from(&original.tables[&child].foreign_keys);
        let diff = schema_diff(&restored, &without);
        assert_eq!(diff.operations.len(), 2, "{d}: {:#?}", diff.operations);
        assert!(
            diff.operations
                .iter()
                .all(|op| matches!(op, SchemaOperation::DropForeignKey { .. })),
            "{d}"
        );
        let mut removal = Migration::from_operations(
            &diff.operations,
            &*ddl,
            "drop complete tuple constraints reversibly",
        );
        removal.id = "0003_drop_composite_fk".into();
        let remove_runner =
            MigrationRunner::new(vec![addition.clone(), removal]).table_name(&history);
        expect_outcome(
            remove_runner.migrate(cx, conn).await,
            &format!("{d}: drop tuple constraints"),
        );
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!("INSERT INTO {child_q} VALUES (2,2,20,999)"),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: independent scalar constraint survives tuple removal"
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {child_q} VALUES (2,2,10,200)"),
                &[],
            )
            .await,
            &format!("{d}: dropped constraint no longer rejects tuple"),
        );
        expect_outcome(
            conn.execute(cx, &format!("DELETE FROM {child_q} WHERE id=2"), &[])
                .await,
            d,
        );
        expect_outcome(
            remove_runner.rollback(cx, conn).await,
            &format!("{d}: recreate both full tuples on rollback"),
        );
        let recreated = introspect_ours(cx, conn, dialect, &names, d).await;
        assert!(
            schema_diff(&recreated, &restored).is_empty(),
            "{d}: complete constraint rollback fixpoint"
        );
        for values in ["(2,2,10,200)", "(2,2,20,100)"] {
            assert!(
                matches!(
                    conn.execute(cx, &format!("INSERT INTO {child_q} VALUES {values}"), &[])
                        .await,
                    Outcome::Err(_)
                ),
                "{d}: rollback retains tuple correlation"
            );
        }
        expect_outcome(
            add_runner.rollback(cx, conn).await,
            &format!("{d}: undo original additions"),
        );
        let empty = introspect_ours(cx, conn, dialect, &names, d).await;
        assert_eq!(
            empty.tables[&child].foreign_keys.len(),
            1,
            "{d}: independent scalar remains"
        );
        assert_eq!(
            count(cx, conn, &child_q, d).await,
            1,
            "{d}: retained data through every rebuild"
        );

        if dialect == Dialect::Sqlite {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("INSERT INTO {child_q} VALUES (2,2,10,200)"),
                    &[],
                )
                .await,
                d,
            );
            assert!(
                matches!(add_runner.migrate(cx, conn).await, Outcome::Err(_)),
                "{d}: reject existing orphan tuple"
            );
            let failed = introspect_ours(cx, conn, dialect, &names, d).await;
            assert_eq!(
                failed.tables[&child].foreign_keys.len(),
                1,
                "{d}: failed addition rolls back every group and retains scalar"
            );
            assert_eq!(
                count(cx, conn, &child_q, d).await,
                2,
                "{d}: failed copy preserves original rows"
            );
            assert_eq!(
                count(cx, conn, &dialect.quote_identifier(&history), d).await,
                0,
                "{d}: failed constraint addition does not advance history"
            );
            expect_outcome(
                conn.execute(cx, &format!("DELETE FROM {child_q} WHERE id=2"), &[])
                    .await,
                d,
            );
            expect_outcome(
                add_runner.migrate(cx, conn).await,
                &format!("{d}: retry after correcting orphan"),
            );
            expect_outcome(add_runner.rollback(cx, conn).await, d);
        }
        for name in [&child, &parent, &backup, &history] {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE {}", dialect.quote_identifier(name)),
                    &[],
                )
                .await,
                &format!("{d}: cleanup {name}"),
            );
        }
    }
}

#[test]
fn composite_foreign_key_migrations_preserve_tuple_semantics_and_rollback() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &CompositeForeignKeyMigrations);
    assert!(ran.len() >= 3, "{ran:?}");
}

struct ColumnCollations;

impl Scenario for ColumnCollations {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let parent = unique_table("collated_parent");
        let child = unique_table("collated_child");
        let history = unique_table("collated_history");
        for sql in [
            "PRAGMA foreign_keys=ON".to_owned(),
            format!(
                "CREATE TABLE {parent} (tenant INTEGER NOT NULL, \
                     code TEXT COLLATE NOCASE CHECK(length(code COLLATE RTRIM) > 0), \
                     name TEXT COLLATE /* declaration */ [NOCASE] NOT NULL UNIQUE, \
                     tag TEXT COLLATE RTRIM NOT NULL, note TEXT NOT NULL, \
                     PRIMARY KEY(tenant, code COLLATE BINARY), UNIQUE(tenant, tag COLLATE BINARY))"
            ),
            format!("CREATE TABLE {child} (name TEXT REFERENCES {parent}(name) ON UPDATE CASCADE)"),
            format!(
                "INSERT INTO {parent} VALUES (1,'A','Alpha','tag','n'), (1,'a','Beta','tag ','n')"
            ),
            format!("INSERT INTO {child} VALUES ('aLpHa')"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let inspect = Introspector::new(Dialect::Sqlite);
        let snapshot = expect_outcome(inspect.table_info(cx, conn, &parent).await, d);
        assert_eq!(
            snapshot.column("code").unwrap().sqlite_collation.as_deref(),
            Some("NOCASE")
        );
        assert_eq!(
            snapshot.column("tag").unwrap().sqlite_collation.as_deref(),
            Some("RTRIM")
        );
        assert!(snapshot.column("note").unwrap().sqlite_collation.is_none());
        let change = SchemaOperation::AlterColumnNullable {
            table: parent.clone(),
            column: snapshot.column("note").unwrap().clone(),
            from_nullable: false,
            to_nullable: true,
            table_info: Some(snapshot),
        };
        let ddl = generator_for_dialect(Dialect::Sqlite);
        let migration =
            Migration::from_operations(&[change], &*ddl, "preserve declared collations");
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        for up in [true, false] {
            if up {
                expect_outcome(runner.migrate(cx, conn).await, d);
            } else {
                expect_outcome(runner.rollback(cx, conn).await, d);
            }
            let rows = expect_outcome(
                conn.query(
                    cx,
                    &format!("SELECT count(*) FROM {parent} WHERE code='A' AND tag='tag'"),
                    &[],
                )
                .await,
                d,
            );
            assert_eq!(
                rows[0].get_as::<i64>(0).unwrap(),
                2,
                "{d}: column comparisons"
            );
            let sql = format!("INSERT INTO {parent} VALUES (2,'q','ALPHA','different','n')");
            assert!(
                matches!(conn.execute(cx, &sql, &[]).await, Outcome::Err(_)),
                "{d}: inherited UNIQUE collation"
            );
            expect_outcome(
                conn.execute(cx, &format!("INSERT INTO {child} VALUES ('ALPHA')"), &[])
                    .await,
                d,
            );
            let sql = format!("INSERT INTO {child} VALUES ('absent')");
            assert!(
                matches!(conn.execute(cx, &sql, &[]).await, Outcome::Err(_)),
                "{d}: unknown FK"
            );
        }
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {parent} SET name='Renamed' WHERE name='alpha'"),
                &[],
            )
            .await,
            d,
        );
        let rows = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT count(*) FROM {child} WHERE name='Renamed'"),
                &[],
            )
            .await,
            d,
        );
        assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 3, "{d}: cascade updates");
    }
}

#[test]
fn sqlite_column_and_key_collations_survive_rebuild_and_rollback() {
    let cx = Cx::for_testing();
    let drivers = [DriverUnderTest::CSqliteMemory];
    assert_eq!(run_on_drivers(&cx, &drivers, &ColumnCollations).len(), 1);
}

struct ChangeUniqueCollation;

impl Scenario for ChangeUniqueCollation {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = Dialect::Sqlite;
        for named in [false, true] {
            let table = unique_table("changing_unique_collation");
            let child = unique_table("unique_collation_child");
            let index = unique_table("unique_collation_expression");
            let history = unique_table("unique_collation_history");
            let reset_history = unique_table("unique_collation_reset");
            for sql in [
                "PRAGMA foreign_keys=ON".to_owned(),
                format!(
                    "CREATE TABLE {table} (id INTEGER PRIMARY KEY AUTOINCREMENT, \
                     tenant INTEGER NOT NULL, code TEXT COLLATE RTRIM NOT NULL, payload TEXT, \
                     UNIQUE(tenant, code COLLATE BINARY))"
                ),
                format!(
                    "CREATE INDEX {index} ON {table}(lower(payload)) WHERE payload IS NOT NULL"
                ),
                format!("CREATE TABLE {child} (parent_id INTEGER REFERENCES {table}(id))"),
                format!(
                    "INSERT INTO {table} VALUES (-7,1,'Alpha','one'), \
                     (2,1,'alpha','two'), (90,2,'high','deleted')"
                ),
                format!("DELETE FROM {table} WHERE id=90"),
                format!("INSERT INTO {child} VALUES (-7)"),
            ] {
                expect_outcome(conn.execute(cx, &sql, &[]).await, d);
            }
            let names = [table.as_str()];
            let original = introspect_ours(cx, conn, dialect, &names, d).await;
            let mut unsupported = original.clone();
            unsupported
                .tables
                .get_mut(&table)
                .unwrap()
                .columns
                .iter_mut()
                .find(|column| column.name == "code")
                .unwrap()
                .sqlite_collation = Some("NOCASE".into());
            unsupported
                .tables
                .get_mut(&table)
                .unwrap()
                .unique_constraints[0]
                .sqlite_key_collations = vec![None, None];
            let refusal = schema_diff(&original, &unsupported);
            assert!(refusal.operations.iter().any(|operation| matches!(
                operation,
                SchemaOperation::UnsupportedSqliteColumn { .. }
            )));
            let ddl = generator_for_dialect(dialect);
            let mut refused = Migration::from_operations(
                &refusal.operations,
                &*ddl,
                "refuse changed column inheritance",
            );
            refused.up = format!("DELETE FROM {table};\n{}", refused.up);
            let refusal_runner = MigrationRunner::new(vec![refused]).table_name(&history);
            assert!(matches!(
                refusal_runner.migrate(cx, conn).await,
                Outcome::Err(_)
            ));
            assert_eq!(
                count(cx, conn, &table, d).await,
                2,
                "{d}: refusal precedes custom SQL"
            );
            assert_eq!(count(cx, conn, &history, d).await, 0);
            let mut portable = original.clone();
            portable.tables.get_mut(&table).unwrap().unique_constraints[0]
                .sqlite_key_collations
                .clear();
            assert!(
                schema_diff(&original, &portable).is_empty(),
                "{d}: omitted native policy"
            );
            let mut desired = original.clone();
            let constraint = &mut desired.tables.get_mut(&table).unwrap().unique_constraints[0];
            constraint.name = named.then(|| format!("named_{table}_unique"));
            constraint.sqlite_key_collations = vec![None, Some("NOCASE".into())];
            let diff = schema_diff(&original, &desired);
            assert!(matches!(
                diff.operations.as_slice(),
                [
                    SchemaOperation::DropUnique { .. },
                    SchemaOperation::AddUnique { .. }
                ]
            ));
            let ddl = generator_for_dialect(dialect);
            let migration =
                Migration::from_operations(&diff.operations, &*ddl, "change UNIQUE collation");
            let runner = MigrationRunner::new(vec![migration]).table_name(&history);

            // The stricter policy rejects existing case variants. The first
            // rebuild has already removed the old constraint, so failure in
            // the second must roll back rows, schema, indexes and history.
            assert!(
                matches!(runner.migrate(cx, conn).await, Outcome::Err(_)),
                "{d}: conflicting rows"
            );
            assert_eq!(count(cx, conn, &table, d).await, 2);
            assert_eq!(count(cx, conn, &child, d).await, 1);
            assert_eq!(count(cx, conn, &history, d).await, 0);
            let failed = introspect_ours(cx, conn, dialect, &names, d).await;
            assert!(
                schema_diff(&failed, &original).is_empty(),
                "{d}: atomic failed replacement"
            );
            expect_outcome(
                conn.execute(cx, &format!("DELETE FROM {table} WHERE id=2"), &[])
                    .await,
                d,
            );
            expect_outcome(runner.migrate(cx, conn).await, d);
            let changed = introspect_ours(cx, conn, dialect, &names, d).await;
            assert!(
                schema_diff(&changed, &desired).is_empty(),
                "{d}: native UNIQUE fixpoint"
            );
            assert_eq!(
                changed.tables[&table].indexes.len(),
                1,
                "{d}: expression index retained"
            );
            assert_eq!(
                count(cx, conn, &child, d).await,
                1,
                "{d}: incoming FK retained"
            );
            let sequence = expect_outcome(
                conn.query(
                    cx,
                    "SELECT seq FROM sqlite_sequence WHERE name=?1",
                    &[Value::Text(table.clone())],
                )
                .await,
                d,
            );
            assert_eq!(
                sequence[0].get_as::<i64>(0).unwrap(),
                90,
                "{d}: allocator high-water mark"
            );
            assert!(
                matches!(
                    conn.execute(
                        cx,
                        &format!("INSERT INTO {table}(tenant,code) VALUES (1,'alpha')"),
                        &[]
                    )
                    .await,
                    Outcome::Err(_)
                ),
                "{d}: NOCASE enforcement"
            );

            // Empty metadata preserves native policy; explicit None entries
            // remove overrides and inherit the unchanged RTRIM declaration.
            let mut inherited = changed.clone();
            inherited.tables.get_mut(&table).unwrap().unique_constraints[0].sqlite_key_collations =
                vec![None, None];
            let reset = schema_diff(&changed, &inherited);
            let reset_migration =
                Migration::from_operations(&reset.operations, &*ddl, "inherit column collation");
            let reset_runner =
                MigrationRunner::new(vec![reset_migration]).table_name(&reset_history);
            expect_outcome(reset_runner.migrate(cx, conn).await, d);
            let reset_schema = introspect_ours(cx, conn, dialect, &names, d).await;
            assert!(
                schema_diff(&reset_schema, &inherited).is_empty(),
                "{d}: explicit inherited fixpoint"
            );
            assert!(
                reset_schema.tables[&table].unique_constraints[0]
                    .sqlite_key_collations
                    .is_empty()
            );
            assert!(
                matches!(
                    conn.execute(
                        cx,
                        &format!("INSERT INTO {table}(tenant,code) VALUES (1,'Alpha ')"),
                        &[]
                    )
                    .await,
                    Outcome::Err(_)
                ),
                "{d}: inherited RTRIM enforcement"
            );
            expect_outcome(reset_runner.rollback(cx, conn).await, d);
            let native_again = introspect_ours(cx, conn, dialect, &names, d).await;
            assert!(
                schema_diff(&native_again, &desired).is_empty(),
                "{d}: reset rollback restores NOCASE"
            );

            // The inverse must find native constraints even when the target
            // used an ordinary logical name or no name, not an autoindex name.
            expect_outcome(runner.rollback(cx, conn).await, d);
            let restored = introspect_ours(cx, conn, dialect, &names, d).await;
            assert!(
                schema_diff(&restored, &original).is_empty(),
                "{d}: rollback restores BINARY"
            );
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("INSERT INTO {table}(tenant,code) VALUES (1,'alpha')"),
                    &[],
                )
                .await,
                d,
            );
            let allocated = expect_outcome(
                conn.query(cx, &format!("SELECT MAX(id) FROM {table}"), &[])
                    .await,
                d,
            );
            assert!(
                allocated[0].get_as::<i64>(0).unwrap() > 90,
                "{d}: deleted IDs remain reserved"
            );
            for name in [&child, &table, &history, &reset_history] {
                expect_outcome(
                    conn.execute(cx, &format!("DROP TABLE {name}"), &[]).await,
                    d,
                );
            }
        }
    }
}

#[test]
fn sqlite_unique_collation_changes_converge_preserve_rows_and_rollback() {
    let cx = Cx::for_testing();
    let drivers = [DriverUnderTest::CSqliteMemory];
    assert_eq!(
        run_on_drivers(&cx, &drivers, &ChangeUniqueCollation).len(),
        1
    );
}

struct AddUniqueCollations;

impl Scenario for AddUniqueCollations {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = Dialect::Sqlite;
        let table = unique_table("multiple_unique_collations");
        let history = unique_table("multiple_unique_history");
        expect_outcome(conn.execute(cx, &format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, code TEXT NOT NULL, payload TEXT)"
        ), &[]).await, d);
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {table} VALUES (17,'Alpha','payload')"),
                &[],
            )
            .await,
            d,
        );
        let names = [table.as_str()];
        let original = introspect_ours(cx, conn, dialect, &names, d).await;
        let mut desired = original.clone();
        desired.tables.get_mut(&table).unwrap().unique_constraints = ["NOCASE", "RTRIM"]
            .into_iter()
            .map(|collation| sqlmodel_schema::UniqueConstraintInfo {
                name: None,
                columns: vec!["code".into()],
                postgres: None,
                sqlite_key_collations: vec![Some(collation.into())],
            })
            .collect();
        let mut operations = schema_diff(&original, &desired).operations;
        assert_eq!(operations.len(), 2);
        let snapshot = match operations.last().unwrap().inverse().unwrap() {
            SchemaOperation::DropUnique {
                table_info: Some(snapshot),
                ..
            } => snapshot,
            unexpected => panic!("{d}: missing post-add snapshot: {unexpected:?}"),
        };
        assert_eq!(
            snapshot.unique_constraints.len(),
            2,
            "{d}: distinct anonymous policies in snapshot"
        );
        let mut column = snapshot.column("payload").unwrap().clone();
        column.nullable = false;
        // Another rebuild in the same migration must see both earlier Adds.
        // A shared fallback name used to erase one from snapshot replay.
        operations.push(SchemaOperation::AlterColumnNullable {
            table: table.clone(),
            column,
            from_nullable: true,
            to_nullable: false,
            table_info: Some(snapshot),
        });
        desired
            .tables
            .get_mut(&table)
            .unwrap()
            .columns
            .iter_mut()
            .find(|column| column.name == "payload")
            .unwrap()
            .nullable = false;
        let ddl = generator_for_dialect(dialect);
        let migration =
            Migration::from_operations(&operations, &*ddl, "add independent UNIQUE collations");
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        let applied = introspect_ours(cx, conn, dialect, &names, d).await;
        assert!(
            schema_diff(&applied, &desired).is_empty(),
            "{d}: both native policies converge"
        );
        for code in ["alpha", "Alpha "] {
            assert!(
                matches!(
                    conn.execute(
                        cx,
                        &format!("INSERT INTO {table}(id,code,payload) VALUES (18,?1,'payload')"),
                        &[Value::Text(code.into())]
                    )
                    .await,
                    Outcome::Err(_)
                ),
                "{d}: enforce {code:?}"
            );
        }
        assert_eq!(count(cx, conn, &table, d).await, 1);
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = introspect_ours(cx, conn, dialect, &names, d).await;
        assert!(
            schema_diff(&restored, &original).is_empty(),
            "{d}: independent inverse identities"
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {table}(id,code) VALUES (18,'alpha'), (19,'Alpha ')"),
                &[],
            )
            .await,
            d,
        );
        for name in [&table, &history] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {name}"), &[]).await,
                d,
            );
        }
    }
}

#[test]
fn sqlite_distinct_unnamed_unique_collations_survive_later_rebuilds() {
    let cx = Cx::for_testing();
    let drivers = [DriverUnderTest::CSqliteMemory];
    assert_eq!(run_on_drivers(&cx, &drivers, &AddUniqueCollations).len(), 1);
}

struct ChangeGeneratedColumn;

impl Scenario for ChangeGeneratedColumn {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let table = unique_table("changing_generated");
        let history = unique_table("generated_history");
        let audit = unique_table("generated_audit");
        let trigger = unique_table("log_generated");
        for sql in [
            format!(
                "CREATE TABLE {table} (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL, label TEXT AS ('a' || qty) VIRTUAL UNIQUE)"
            ),
            format!("INSERT INTO {table}(id, qty) VALUES (43, 3), (77, 4)"),
            format!("CREATE TABLE {audit} (label TEXT)"),
            format!(
                "CREATE TRIGGER {trigger} AFTER UPDATE OF qty ON {table} BEGIN INSERT INTO {audit} VALUES (NEW.label); END"
            ),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let inspect = Introspector::new(Dialect::Sqlite);
        let before = expect_outcome(inspect.table_info(cx, conn, &table).await, d);
        let mut original = DatabaseSchema::new(Dialect::Sqlite);
        original.tables.insert(table.clone(), before.clone());
        let mut changed = before;
        changed
            .columns
            .iter_mut()
            .find(|column| column.name == "label")
            .unwrap()
            .sqlite_generated = Some("AS ('A' || (qty * 2)) STORED".to_owned());
        let mut target = DatabaseSchema::new(Dialect::Sqlite);
        target.tables.insert(table.clone(), changed);
        let diff = schema_diff(&original, &target);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterSqliteGeneratedColumn { .. }]
        ));
        assert!(diff.requires_confirmation());

        let ddl = generator_for_dialect(Dialect::Sqlite);
        let migration =
            Migration::from_operations(&diff.operations, &*ddl, "update generated expression");
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        for up in [true, false] {
            if up {
                expect_outcome(runner.migrate(cx, conn).await, d);
            } else {
                expect_outcome(runner.rollback(cx, conn).await, d);
            }
            let mut actual = DatabaseSchema::new(Dialect::Sqlite);
            actual.tables.insert(
                table.clone(),
                expect_outcome(inspect.table_info(cx, conn, &table).await, d),
            );
            assert!(schema_diff(&actual, if up { &target } else { &original }).is_empty());
            let rows = expect_outcome(
                conn.query(cx, &format!("SELECT label FROM {table} ORDER BY id"), &[])
                    .await,
                d,
            );
            let labels: Vec<_> = rows
                .iter()
                .map(|r| r.get_as::<String>(0).unwrap())
                .collect();
            assert_eq!(labels, if up { ["A6", "A8"] } else { ["a3", "a4"] });
            expect_outcome(
                conn.execute(cx, &format!("UPDATE {table} SET qty=qty WHERE id=43"), &[])
                    .await,
                d,
            );
            let duplicate = format!("INSERT INTO {table}(qty) VALUES (3)");
            assert!(matches!(
                conn.execute(cx, &duplicate, &[]).await,
                Outcome::Err(_)
            ));
        }

        let logged = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT label FROM {audit} ORDER BY rowid"),
                &[],
            )
            .await,
            d,
        );
        assert_eq!(
            logged
                .iter()
                .map(|r| r.get_as::<String>(0).unwrap())
                .collect::<Vec<_>>(),
            ["A6", "a3"]
        );
        // Switching writability can invalidate a trigger. The runner checks this separately.
        expect_outcome(
            conn.execute(cx, &format!("DROP TRIGGER {trigger}"), &[])
                .await,
            d,
        );
        let mut ordinary = original.clone();
        let column = ordinary
            .tables
            .get_mut(&table)
            .unwrap()
            .columns
            .iter_mut()
            .find(|column| column.name == "label")
            .unwrap();
        column.sqlite_generated = None;
        column.nullable = false;
        column.default = Some("'manual'".to_owned());
        let materialize = schema_diff(&original, &ordinary);
        assert_eq!(materialize.operations.len(), 1);
        let uncompute =
            Migration::from_operations(&materialize.operations, &*ddl, "materialize labels");
        let runner = MigrationRunner::new(vec![uncompute]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        expect_outcome(
            conn.execute(cx, &format!("UPDATE {table} SET qty=9 WHERE id=43"), &[])
                .await,
            d,
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {table}(id,qty) VALUES(90,6)"),
                &[],
            )
            .await,
            d,
        );
        let select = format!("SELECT label FROM {table} ORDER BY id");
        let rows = expect_outcome(conn.query(cx, &select, &[]).await, d);
        assert_eq!(
            rows.iter()
                .map(|r| r.get_as::<String>(0).unwrap())
                .collect::<Vec<_>>(),
            ["a3", "a4", "manual"]
        );
        expect_outcome(runner.rollback(cx, conn).await, d);
        let rows = expect_outcome(conn.query(cx, &select, &[]).await, d);
        assert_eq!(
            rows.iter()
                .map(|r| r.get_as::<String>(0).unwrap())
                .collect::<Vec<_>>(),
            ["a9", "a4", "a6"]
        );

        let overwrite = schema_diff(&ordinary, &original);
        assert!(overwrite.requires_confirmation());
        assert_eq!(overwrite.operations.len(), 1);
        assert!(overwrite.operations[0].inverse().is_none());
        let down = ddl.generate_rollback(&overwrite.operations);
        assert_eq!(down, ["SELECT __sqlmodel_no_automatic_rollback__()"]);
        expect_outcome(runner.migrate(cx, conn).await, d);
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {table} SET label='independent' WHERE id=43"),
                &[],
            )
            .await,
            d,
        );
        let generate =
            Migration::from_operations(&overwrite.operations, &*ddl, "overwrite raw labels");
        let generate = MigrationRunner::new(vec![generate])
            .table_name(unique_table("generated_overwrite_history"));
        expect_outcome(generate.migrate(cx, conn).await, d);
        assert!(matches!(generate.rollback(cx, conn).await, Outcome::Err(_)));
        let rows = expect_outcome(conn.query(cx, &select, &[]).await, d);
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "a9");
    }
}

#[test]
fn sqlite_generated_expression_and_storage_changes_recompute_and_roll_back() {
    let cx = Cx::for_testing();
    let drivers = [DriverUnderTest::CSqliteMemory];
    assert_eq!(
        run_on_drivers(&cx, &drivers, &ChangeGeneratedColumn).len(),
        1
    );
}
struct SharedScalarForeignKeys;

impl Scenario for SharedScalarForeignKeys {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        use sqlmodel_schema::introspect::ForeignKeyInfo;

        let d = driver.name();
        let dialect = driver.dialect();
        let a = unique_table("sfk_a");
        let b = unique_table("sfk_b");
        let child = unique_table("sfk_c");
        let history = unique_table("sfk_h");
        let tables = [a.as_str(), b.as_str(), child.as_str()];
        if dialect == Dialect::Sqlite {
            expect_outcome(conn.execute(cx, "PRAGMA foreign_keys=ON", &[]).await, d);
        }
        for sql in [
            format!("CREATE TABLE {a} (id INTEGER PRIMARY KEY)"),
            format!("CREATE TABLE {b} (id INTEGER PRIMARY KEY)"),
            format!("CREATE TABLE {child} (id INTEGER PRIMARY KEY, parent_id INTEGER)"),
            // Keep MySQL's required supporting index independent from either FK.
            format!("CREATE INDEX {child}_idx ON {child} (parent_id)"),
            format!("INSERT INTO {a} VALUES (1),(2)"),
            format!("INSERT INTO {b} VALUES (1),(3)"),
            format!("INSERT INTO {child} VALUES (1,1)"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }

        let original = introspect_ours(cx, conn, dialect, &tables, d).await;
        let mut both = original.clone();
        for (suffix, parent) in [("a", &a), ("b", &b)] {
            both.tables
                .get_mut(&child)
                .unwrap()
                .foreign_keys
                .push(ForeignKeyInfo {
                    postgres: None,
                    deferrability: Default::default(),
                    name: Some(format!("{child}_{suffix}_fk")),
                    column: "parent_id".into(),
                    foreign_table: parent.clone(),
                    foreign_column: "id".into(),
                    on_delete: None,
                    on_update: None,
                });
        }
        let ddl = generator_for_dialect(dialect);
        let diff = schema_diff(&original, &both);
        assert_eq!(diff.operations.len(), 2, "{d}: {:#?}", diff.operations);
        let mut add =
            Migration::from_operations(&diff.operations, &*ddl, "install two scalar references");
        add.id = "0001_shared_refs".into();
        let first = MigrationRunner::new(vec![add.clone()]).table_name(&history);
        expect_outcome(first.migrate(cx, conn).await, d);
        let live = introspect_ours(cx, conn, dialect, &tables, d).await;
        assert_eq!(live.tables[&child].foreign_keys.len(), 2, "{d}");
        assert!(schema_diff(&live, &both).is_empty(), "{d}");

        let mut only_a = live.clone();
        only_a
            .tables
            .get_mut(&child)
            .unwrap()
            .foreign_keys
            .retain(|fk| fk.foreign_table == a);
        let diff = schema_diff(&live, &only_a);
        assert!(
            matches!(
                diff.operations.as_slice(),
                [SchemaOperation::DropForeignKey { .. }]
            ),
            "{d}: {:?}",
            diff.operations
        );
        let mut remove =
            Migration::from_operations(&diff.operations, &*ddl, "remove just the second reference");
        remove.id = "0002_remove_one_ref".into();
        let second = MigrationRunner::new(vec![add, remove]).table_name(&history);
        for phase in 0..4 {
            match phase {
                1 => {
                    expect_outcome(second.migrate(cx, conn).await, d);
                }
                2 => {
                    expect_outcome(second.rollback(cx, conn).await, d);
                }
                3 => {
                    expect_outcome(first.rollback(cx, conn).await, d);
                }
                _ => {}
            }
            let expected = match phase {
                1 => &only_a,
                3 => &original,
                _ => &both,
            };
            let actual = introspect_ours(cx, conn, dialect, &tables, d).await;
            assert!(
                schema_diff(&actual, expected).is_empty(),
                "{d}: phase {phase}"
            );
            for (key, allowed) in [(2, phase == 1 || phase == 3), (3, phase == 3)] {
                let sql = format!("INSERT INTO {child} VALUES (9,{key})");
                let result = conn.execute(cx, &sql, &[]).await;
                if allowed {
                    expect_outcome(result, d);
                    expect_outcome(
                        conn.execute(cx, &format!("DELETE FROM {child} WHERE id=9"), &[])
                            .await,
                        d,
                    );
                } else {
                    assert!(
                        matches!(result, Outcome::Err(_)),
                        "{d}: phase {phase}, key {key}"
                    );
                }
            }
            assert_eq!(count(cx, conn, &child, d).await, 1);
        }
        for table in [&history, &child, &a, &b] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                d,
            );
        }
    }
}

#[test]
fn shared_scalar_foreign_keys_migrate_and_rollback_independently() {
    run_on_every_driver(&Cx::for_testing(), &SharedScalarForeignKeys);
}

struct NativePrimaryKeyReorder;

impl Scenario for NativePrimaryKeyReorder {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let parent = unique_table("pko");
        let child = unique_table("pkc");
        let history = unique_table("pkh");
        let tables = [parent.as_str()];
        let create = format!(
            "CREATE TABLE {parent} (a INTEGER NOT NULL, b INTEGER NOT NULL, \
             CONSTRAINT {parent}_custom PRIMARY KEY (a,b))"
        );
        expect_outcome(conn.execute(cx, &create, &[]).await, d);
        let insert = format!("INSERT INTO {parent} VALUES (4,9),(5,5)");
        expect_outcome(conn.execute(cx, &insert, &[]).await, d);

        let original = introspect_ours(cx, conn, dialect, &tables, d).await;
        assert_eq!(original.tables[&parent].primary_key, ["a", "b"]);
        let mut wanted = original.clone();
        wanted
            .tables
            .get_mut(&parent)
            .unwrap()
            .primary_key
            .reverse();
        let diff = schema_diff(&original, &wanted);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::ReorderPrimaryKey { .. }]
        ));
        let ddl = generator_for_dialect(dialect);
        let migration =
            Migration::from_operations(&diff.operations, &*ddl, "reverse primary key order");
        // A MySQL server may accept the ALTER while invalidating existing
        // incoming foreign keys. Preflight the whole script in both directions.
        if dialect == Dialect::Mysql {
            let delete = format!("DELETE FROM {parent};\n");
            let up = Migration::new("0001", "refuse up", delete.clone() + &migration.up, "");
            let down = Migration::new("0002", "refuse down", "SELECT 1", delete + &migration.down);
            let up = MigrationRunner::new(vec![up]).table_name(&history);
            let down = MigrationRunner::new(vec![down]).table_name(&history);
            assert!(matches!(up.migrate(cx, conn).await, Outcome::Err(_)));
            assert_eq!(count(cx, conn, &history, d).await, 0);
            expect_outcome(down.migrate(cx, conn).await, d);
            assert!(matches!(down.rollback(cx, conn).await, Outcome::Err(_)));
            assert_eq!(count(cx, conn, &history, d).await, 1);
            assert_eq!(count(cx, conn, &parent, d).await, 2);
            let live = introspect_ours(cx, conn, dialect, &tables, d).await;
            assert_eq!(live.tables[&parent].primary_key, ["a", "b"]);
        } else {
            let runner = MigrationRunner::new(vec![migration]).table_name(&history);
            for sql in [
                format!(
                    "CREATE TABLE {child} (x INTEGER, y INTEGER, FOREIGN KEY (x,y) REFERENCES {parent}(a,b))"
                ),
                format!("INSERT INTO {child} VALUES (4,9)"),
            ] {
                expect_outcome(conn.execute(cx, &sql, &[]).await, d);
            }
            assert!(matches!(runner.migrate(cx, conn).await, Outcome::Err(_)));
            let live = introspect_ours(cx, conn, dialect, &tables, d).await;
            assert_eq!(live.tables[&parent].primary_key, ["a", "b"]);
            assert_eq!(count(cx, conn, &child, d).await, 1);
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {child}"), &[]).await,
                d,
            );
            for forward in [true, false] {
                if forward {
                    expect_outcome(runner.migrate(cx, conn).await, d);
                    // An exported copy of the original up script is stale now.
                    let stale = ddl.generate_all(&diff.operations);
                    assert!(matches!(
                        conn.execute(cx, &stale[0], &[]).await,
                        Outcome::Err(_)
                    ));
                } else {
                    expect_outcome(runner.rollback(cx, conn).await, d);
                }
                let expected = if forward { &wanted } else { &original };
                let live = introspect_ours(cx, conn, dialect, &tables, d).await;
                assert_eq!(
                    live.tables[&parent].primary_key,
                    expected.tables[&parent].primary_key
                );
                assert!(schema_diff(&live, expected).is_empty(), "{d}");
                assert_eq!(count(cx, conn, &parent, d).await, 2);
                let duplicate = format!("INSERT INTO {parent} VALUES (4,9)");
                assert!(matches!(
                    conn.execute(cx, &duplicate, &[]).await,
                    Outcome::Err(_)
                ));
            }
        }
        for table in [&history, &parent] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                d,
            );
        }
    }
}

#[test]
fn native_primary_key_order_migrates_on_postgres_and_refuses_on_mysql() {
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() != Dialect::Sqlite)
        .collect();
    run_on_drivers(&Cx::for_testing(), &drivers, &NativePrimaryKeyReorder);
}

struct RefusedSqlitePrimaryKeyReorder;

impl Scenario for RefusedSqlitePrimaryKeyReorder {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let lookup = unique_table("pkl");
        let parent = unique_table("pkp");
        let child = unique_table("pkc");
        let history = unique_table("pkh");
        let declaration = format!(
            "CREATE TABLE {parent} (a INTEGER, b INTEGER, label INTEGER, \
             CONSTRAINT named_pk PRIMARY KEY(a,b) ON CONFLICT IGNORE, \
             CONSTRAINT named_fk FOREIGN KEY(label) REFERENCES {lookup}(id) \
             DEFERRABLE INITIALLY DEFERRED) WITHOUT ROWID"
        );
        for sql in [
            "PRAGMA foreign_keys=ON".to_owned(),
            format!("CREATE TABLE {lookup} (id INTEGER PRIMARY KEY)"),
            declaration.clone(),
            format!(
                "CREATE TABLE {child} (x INTEGER,y INTEGER, FOREIGN KEY(x,y) REFERENCES {parent})"
            ),
            format!("INSERT INTO {lookup} VALUES(10),(20)"),
            format!("INSERT INTO {parent} VALUES(1,2,10),(2,1,20)"),
            format!("INSERT INTO {child} VALUES(1,2)"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let original = introspect_ours(cx, conn, Dialect::Sqlite, &[&parent], d).await;
        let mut wanted = original.clone();
        wanted
            .tables
            .get_mut(&parent)
            .unwrap()
            .primary_key
            .reverse();
        let diff = schema_diff(&original, &wanted);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::ReorderPrimaryKey { .. }]
        ));
        let ddl = generator_for_dialect(Dialect::Sqlite);
        let guarded =
            Migration::from_operations(&diff.operations, &*ddl, "unsupported key reorder");
        // Both directions must preflight the entire script before even a
        // manually prepended write can affect a row.
        let delete = format!("DELETE FROM {child};\n");
        let up = Migration::new("0001", "refuse up", delete.clone() + &guarded.up, "");
        let down = Migration::new("0002", "refuse down", "SELECT 1", delete + &guarded.down);
        let up = MigrationRunner::new(vec![up]).table_name(&history);
        let down = MigrationRunner::new(vec![down]).table_name(&history);
        assert!(matches!(up.migrate(cx, conn).await, Outcome::Err(_)));
        assert_eq!(count(cx, conn, &history, d).await, 0);
        expect_outcome(down.migrate(cx, conn).await, d);
        assert!(matches!(down.rollback(cx, conn).await, Outcome::Err(_)));
        assert_eq!(count(cx, conn, &history, d).await, 1);
        assert_eq!(count(cx, conn, &child, d).await, 1);
        assert_eq!(count(cx, conn, &parent, d).await, 2);
        let sql = format!("SELECT sql FROM sqlite_master WHERE name='{parent}'");
        let live = expect_outcome(conn.query_one(cx, &sql, &[]).await, d).unwrap();
        assert_eq!(live.get_as::<String>(0).unwrap(), declaration);
        let target = format!("SELECT label FROM {child} JOIN {parent} ON x=a AND y=b");
        let row = expect_outcome(conn.query_one(cx, &target, &[]).await, d).unwrap();
        assert_eq!(row.get_as::<i64>(0).unwrap(), 10);
        let duplicate = format!("INSERT INTO {parent} VALUES(1,2,20)");
        expect_outcome(conn.execute(cx, &duplicate, &[]).await, d);
        assert_eq!(count(cx, conn, &parent, d).await, 2);
        for table in [&history, &child, &parent, &lookup] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                d,
            );
        }
    }
}

#[test]
fn sqlite_key_reorder_refuses_before_changing_rows_or_constraint_declarations() {
    run_on_drivers(
        &Cx::for_testing(),
        &[DriverUnderTest::CSqliteMemory],
        &RefusedSqlitePrimaryKeyReorder,
    );
}

#[test]
fn sqlite_legacy_primary_keys_require_an_explicit_generator_migration() {
    let cx = Cx::for_testing();
    let rt = asupersync::runtime::RuntimeBuilder::current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        for (create, seed) in [
            ("CREATE TABLE e2e_fix_teams (id BIGINT NOT NULL, name TEXT NOT NULL, motto TEXT, CONSTRAINT original_key PRIMARY KEY(id) ON CONFLICT REPLACE, CONSTRAINT original_fk FOREIGN KEY(motto) REFERENCES owners(code) DEFERRABLE INITIALLY DEFERRED)",
             "INSERT INTO e2e_fix_teams(rowid,id,name) VALUES (7,41,'saved')"),
            ("CREATE TABLE e2e_fix_teams (id INTEGER PRIMARY KEY DESC, name TEXT NOT NULL, motto TEXT)",
             "INSERT INTO e2e_fix_teams(rowid,id,name) VALUES (7,41,'saved')"),
            ("CREATE TABLE e2e_fix_teams (id INTEGER PRIMARY KEY, name TEXT NOT NULL, motto TEXT) WITHOUT ROWID",
             "INSERT INTO e2e_fix_teams(id,name) VALUES (41,'saved')"),
        ] {
            let conn = sqlmodel_sqlite::SqliteConnection::open_memory().unwrap();
            for sql in ["CREATE TABLE owners(code TEXT PRIMARY KEY)", create, seed, "CREATE TABLE keep_me(id INTEGER)"] {
                expect_outcome(conn.execute(&cx, sql, &[]).await, sql);
            }
            let expected = <(Team,) as ModelTuple>::database_schema(Dialect::Sqlite);
            let current = introspect_ours(&cx, &conn, Dialect::Sqlite, &["e2e_fix_teams"], "read legacy table").await;
            use sqlmodel_schema::diff::{DestructivePolicy, schema_diff_with_policy};
            for policy in [DestructivePolicy::Skip, DestructivePolicy::Warn, DestructivePolicy::Allow] {
                let checked = schema_diff_with_policy(&current, &expected, policy);
                assert!(matches!(checked.operations.as_slice(), [SchemaOperation::UnsupportedSqliteGeneratedKey { table, column }] if table == "e2e_fix_teams" && column == "id"), "{create} / {policy:?}: {:?}", checked.operations);
                assert!(checked.warnings.iter().any(|warning| warning.message.contains("e2e_fix_teams.id")));
            }
            let diff = schema_diff(&current, &expected);

            // A refused change must disable other DDL in the same migration
            // both for exported SQL and for the in-process runner.
            let mut ops = vec![SchemaOperation::DropTable("keep_me".into())];
            ops.extend(diff.operations);
            let ddl = generator_for_dialect(Dialect::Sqlite);
            let sql = ddl.generate_all(&ops);
            assert_eq!(sql.len(), 1);
            assert!(!sql[0].contains("DROP TABLE"));
            let mut migration = Migration::from_operations(&ops, &*ddl, "repair old generated IDs");
            // Even an edited/exported script must preflight before its first statement.
            migration.up.insert_str(0, "DROP TABLE keep_me;\n");
            let runner = MigrationRunner::new(vec![migration]).table_name("history");
            match runner.migrate(&cx, &conn).await {
                Outcome::Err(error) => assert!(error.to_string().contains("explicit SQLite migration"), "{error}"),
                other => panic!("expected generated-key drift error: {other:?}"),
            }
            assert_eq!(count(&cx, &conn, "history", "no history").await, 0);
            assert_eq!(count(&cx, &conn, "keep_me", "unrelated table remains").await, 0);
            let rows = expect_outcome(conn.query(&cx, "SELECT id,name FROM e2e_fix_teams", &[]).await, "verify legacy keys");
            assert_eq!(rows[0].get_as::<i64>(0).unwrap(), 41);
            assert_eq!(rows[0].get_as::<String>(1).unwrap(), "saved");
            if !create.ends_with("WITHOUT ROWID") {
                let rowids = expect_outcome(conn.query(&cx, "SELECT rowid FROM e2e_fix_teams", &[]).await, "verify independent rowid");
                assert_eq!(rowids[0].get_as::<i64>(0).unwrap(), 7);
            }
            let ddl_row = expect_outcome(conn.query(&cx, "SELECT sql FROM main.sqlite_master WHERE name='e2e_fix_teams'", &[]).await, "retain original declaration");
            assert_eq!(ddl_row[0].get_as::<String>(0).unwrap(), create);
        }
    });
}

struct CheckConstraintLifecycle;

impl Scenario for CheckConstraintLifecycle {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let table = unique_table("e2e_check_inventory");
        let history = unique_table("e2e_check_history");
        let quoted = dialect.quote_identifier(&table);
        for sql in [
            format!(
                "CREATE TABLE {quoted} (qty INTEGER NOT NULL, label VARCHAR(40) NOT NULL, CHECK (qty <= 100), CHECK (length(label) > 0))"
            ),
            format!(
                "CREATE INDEX {} ON {quoted}(qty)",
                dialect.quote_identifier(&format!("{table}_qty"))
            ),
            format!("INSERT INTO {quoted} VALUES (1, 'preserved')"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let original = introspect_ours(cx, conn, dialect, &[&table], d).await;
        let mut desired = original.clone();
        desired
            .tables
            .get_mut(&table)
            .unwrap()
            .check_constraints
            .push(sqlmodel_schema::introspect::CheckConstraintInfo {
                name: None,
                expression: "qty >= 0 AND qty <= 10".into(),
            });
        let ddl = generator_for_dialect(dialect);
        let add = schema_diff(&original, &desired);
        assert_eq!(
            add.operations.len(),
            1,
            "{d}: CHECK addition must produce a migration"
        );
        let mut addition =
            Migration::from_operations(&add.operations, &*ddl, "require nonnegative quantity");
        addition.id = "0001_nonnegative".into();
        let first = MigrationRunner::new(vec![addition.clone()]).table_name(&history);
        expect_outcome(first.migrate(cx, conn).await, d);
        let applied = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&applied, &desired).is_empty(),
            "{d}: CHECK addition must reach a fixpoint"
        );
        let bad_insert = format!("INSERT INTO {quoted} VALUES (-1, 'invalid')");
        let bad_update = format!("UPDATE {quoted} SET qty=-1");
        for sql in [&bad_insert, &bad_update] {
            assert!(
                matches!(conn.execute(cx, sql, &[]).await, Outcome::Err(_)),
                "{d}: {sql}"
            );
        }
        for assignment in ["qty=11", "label=''"] {
            assert!(
                matches!(
                    conn.execute(cx, &format!("UPDATE {quoted} SET {assignment}"), &[])
                        .await,
                    Outcome::Err(_)
                ),
                "{d}: compound and independent rules remain enforced"
            );
        }
        let mut stricter = applied.clone();
        stricter
            .tables
            .get_mut(&table)
            .unwrap()
            .check_constraints
            .iter_mut()
            .find(|check| check.expression.contains("qty") && check.expression.contains(">="))
            .unwrap()
            .expression = "qty >= 5".into();
        let change = schema_diff(&applied, &stricter);
        assert_eq!(change.operations.len(), 1);
        let mut replacement =
            Migration::from_operations(&change.operations, &*ddl, "raise minimum quantity");
        replacement.id = "0002_at_least_five".into();
        let runner = MigrationRunner::new(vec![addition, replacement]).table_name(&history);
        // Existing qty=1 violates the new rule. The failed replacement must
        // preserve the old rule, the row, and the migration history.
        assert!(
            matches!(runner.migrate(cx, conn).await, Outcome::Err(_)),
            "{d}: invalid existing row must reject CHECK replacement"
        );
        let after_error = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&after_error, &applied).is_empty(),
            "{d}: failed CHECK replacement preserves the original constraint"
        );
        assert_eq!(
            count(cx, conn, &dialect.quote_identifier(&history), d).await,
            1
        );
        assert_eq!(count(cx, conn, &quoted, d).await, 1);
        assert!(matches!(
            conn.execute(cx, &bad_update, &[]).await,
            Outcome::Err(_)
        ));
        expect_outcome(
            conn.execute(cx, &format!("UPDATE {quoted} SET qty=7"), &[])
                .await,
            d,
        );
        expect_outcome(runner.migrate(cx, conn).await, d);
        let changed = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&changed, &stricter).is_empty(),
            "{d}: replacement fixpoint"
        );
        let too_small = format!("UPDATE {quoted} SET qty=3");
        assert!(matches!(
            conn.execute(cx, &too_small, &[]).await,
            Outcome::Err(_)
        ));
        expect_outcome(runner.rollback(cx, conn).await, d);
        expect_outcome(conn.execute(cx, &too_small, &[]).await, d);
        assert!(matches!(
            conn.execute(cx, &bad_update, &[]).await,
            Outcome::Err(_)
        ));
        expect_outcome(runner.rollback(cx, conn).await, d);
        expect_outcome(conn.execute(cx, &bad_update, &[]).await, d);
        let restored = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&restored, &original).is_empty(),
            "{d}: independent original rules and index restored"
        );
        for assignment in ["qty=101", "label=''"] {
            assert!(
                matches!(
                    conn.execute(cx, &format!("UPDATE {quoted} SET {assignment}"), &[])
                        .await,
                    Outcome::Err(_)
                ),
                "{d}: removing one rule preserved the others"
            );
        }
        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT label FROM {quoted}"), &[])
                .await,
            d,
        );
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "preserved");

        // The new column and its replacement rule share one MySQL ALTER;
        // SQLite and PostgreSQL must restore the same layout on rollback.
        expect_outcome(
            conn.execute(cx, &format!("UPDATE {quoted} SET qty=5"), &[])
                .await,
            d,
        );
        let mut with_cap = restored.clone();
        let wanted = with_cap.tables.get_mut(&table).unwrap();
        let mut cap = wanted
            .columns
            .iter()
            .find(|column| column.name == "qty")
            .unwrap()
            .clone();
        cap.name = "cap".into();
        cap.default = Some("100".into());
        wanted.columns.push(cap);
        wanted
            .check_constraints
            .iter_mut()
            .find(|check| check.expression.contains("qty") && check.expression.contains("<="))
            .unwrap()
            .expression = "qty <= cap".into();
        let change = schema_diff(&restored, &with_cap);
        if dialect == Dialect::Mysql {
            assert_eq!(
                ddl.generate_all(&change.operations).len(),
                1,
                "{d}: column/check validation is atomic"
            );
        }
        let mut change =
            Migration::from_operations(&change.operations, &*ddl, "check the added cap column");
        change.id = "0003_cap".into();
        let cap_runner = MigrationRunner::new(vec![change]).table_name(&history);
        expect_outcome(cap_runner.migrate(cx, conn).await, d);
        let live = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&live, &with_cap).is_empty(),
            "{d}: added-column CHECK fixpoint"
        );
        assert!(matches!(
            conn.execute(cx, &format!("UPDATE {quoted} SET cap=4"), &[])
                .await,
            Outcome::Err(_)
        ));
        expect_outcome(
            conn.execute(cx, &format!("UPDATE {quoted} SET cap=10"), &[])
                .await,
            d,
        );
        expect_outcome(cap_runner.rollback(cx, conn).await, d);
        let restored = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&restored, &original).is_empty(),
            "{d}: added-column rollback fixpoint"
        );

        // Invalid constraint identities reject the whole script, including
        // DML manually placed before the generated refusal marker.
        let invalid = SchemaOperation::AlterCheckConstraints {
            table_info: restored.tables[&table].clone(),
            remove: vec![sqlmodel_schema::introspect::CheckConstraintInfo {
                name: Some("absent_rule".into()),
                expression: "qty > 999".into(),
            }],
            add: vec![],
        };
        let mut invalid =
            Migration::from_operations(&[invalid], &*ddl, "refuse an incomplete CHECK snapshot");
        invalid.id = "0004_refused_check".into();
        invalid
            .up
            .insert_str(0, &format!("DELETE FROM {quoted};\n"));
        let refused = MigrationRunner::new(vec![invalid]).table_name(&history);
        match refused.migrate(cx, conn).await {
            Outcome::Err(error) => assert!(
                error
                    .to_string()
                    .contains("cannot safely alter CHECK constraints"),
                "{d}: {error}"
            ),
            other => panic!("{d}: expected CHECK refusal, got {other:?}"),
        }
        assert_eq!(
            count(cx, conn, &quoted, d).await,
            1,
            "{d}: refusal retained data"
        );
        assert_eq!(
            count(cx, conn, &dialect.quote_identifier(&history), d).await,
            0,
            "{d}: refusal did not advance history"
        );
        for name in [table, history] {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE {}", dialect.quote_identifier(&name)),
                    &[],
                )
                .await,
                d,
            );
        }
    }
}

#[test]
fn check_constraint_changes_enforce_validate_and_rollback_existing_rows() {
    let ran = run_on_every_driver(&Cx::for_testing(), &CheckConstraintLifecycle);
    assert!(ran.len() >= 3, "{ran:?}");
}

struct NondefaultNativeCheckAttributes;

impl Scenario for NondefaultNativeCheckAttributes {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let cases: &[(&str, i64, bool)] = match driver {
            DriverUnderTest::Postgres(_) => &[("NOT VALID", -1, true), ("NO INHERIT", 5, true)],
            DriverUnderTest::MySql(_) => &[("NOT ENFORCED", -1, false)],
            _ => return,
        };
        let dialect = driver.dialect();
        let d = driver.name();
        for &(attributes, original_score, enforces_new_rows) in cases {
            let table = unique_table("e2e_check_attributes");
            let q = dialect.quote_identifier(&table);
            for sql in [
                format!(
                    "CREATE TABLE {q} (id INTEGER NOT NULL PRIMARY KEY, score INTEGER NOT NULL)"
                ),
                format!("INSERT INTO {q} VALUES (1, {original_score})"),
                format!(
                    "ALTER TABLE {q} ADD CONSTRAINT {} CHECK (score >= 0) {attributes}",
                    dialect.quote_identifier(&format!("{table}_guard"))
                ),
            ] {
                expect_outcome(conn.execute(cx, &sql, &[]).await, &format!("{d}: {sql}"));
            }
            match Introspector::new(dialect)
                .table_info(cx, conn, &table)
                .await
            {
                Outcome::Err(error) => assert!(
                    error
                        .to_string()
                        .contains("automatic migrations cannot preserve"),
                    "{d}: {attributes}: {error}"
                ),
                other => panic!("{d}: {attributes}: expected catalog refusal, got {other:?}"),
            }
            let row = expect_outcome(
                conn.query_one(cx, &format!("SELECT score FROM {q} WHERE id=1"), &[])
                    .await,
                d,
            )
            .unwrap();
            assert_eq!(
                row.get_named::<i64>("score").unwrap(),
                original_score,
                "{d}: refused introspection retains existing rows"
            );
            let result = conn
                .execute(cx, &format!("INSERT INTO {q} VALUES (2, -2)"), &[])
                .await;
            if enforces_new_rows {
                assert!(
                    matches!(result, Outcome::Err(_)),
                    "{d}: {attributes} still checks new rows"
                );
            } else {
                expect_outcome(result, &format!("{d}: {attributes} remains unenforced"));
            }
            expect_outcome(conn.execute(cx, &format!("DROP TABLE {q}"), &[]).await, d);
        }
    }
}

#[test]
fn nondefault_native_checks_refuse_automatic_schema_planning() {
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| {
            matches!(
                driver,
                DriverUnderTest::Postgres(_) | DriverUnderTest::MySql(_)
            )
        })
        .collect();
    run_on_drivers(
        &Cx::for_testing(),
        &drivers,
        &NondefaultNativeCheckAttributes,
    );
}

struct PostgresCheckCatalogFixpoint;

impl Scenario for PostgresCheckCatalogFixpoint {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        use sqlmodel_schema::introspect::CheckConstraintInfo;

        let d = driver.name();
        let dialect = driver.dialect();
        let table = unique_table("e2e_pg_check_inventory");
        let history = unique_table("e2e_pg_check_history");
        let quoted = dialect.quote_identifier(&table);
        let quoted_history = dialect.quote_identifier(&history);
        for sql in [
            format!("CREATE TABLE {quoted} (qty INTEGER NOT NULL, label VARCHAR(40))"),
            format!("INSERT INTO {quoted} VALUES (7, 'Archived')"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let original = introspect_ours(cx, conn, dialect, &[&table], d).await;
        let mut desired = original.clone();
        desired.tables.get_mut(&table).unwrap().check_constraints = vec![
            CheckConstraintInfo {
                name: Some("valid_inventory".into()),
                expression: "(qty >= 0 AND (label IN ('Active', 'Archived', 'O''Reilly') OR label IS NULL)) AND NOT (label = 'Archived' AND qty > 10)".into(),
            },
            CheckConstraintInfo {
                name: Some("unreserved_label".into()),
                expression: "label != 'Reserved'".into(),
            },
            CheckConstraintInfo {
                name: Some("unblocked_label".into()),
                expression: "label NOT IN ('Blocked', 'Forbidden')".into(),
            },
        ];
        let ddl = generator_for_dialect(dialect);
        let changes = schema_diff(&original, &desired);
        let mut addition =
            Migration::from_operations(&changes.operations, &*ddl, "validate inventory labels");
        addition.id = "0001_inventory_checks".into();
        let first = MigrationRunner::new(vec![addition.clone()]).table_name(&history);
        expect_outcome(first.migrate(cx, conn).await, d);
        let applied = introspect_ours(cx, conn, dialect, &[&table], d).await;
        let repeat = schema_diff(&applied, &desired);
        assert!(
            repeat.is_empty(),
            "{d}: native VARCHAR casts and compound parentheses must reach a fixpoint: {:?}",
            repeat.operations,
        );
        expect_outcome(first.migrate(cx, conn).await, d);
        let again = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&again, &desired).is_empty(),
            "{d}: repeated introspection must not generate another CHECK migration",
        );
        assert_eq!(count(cx, conn, &quoted_history, d).await, 1);
        for values in [
            "(-1, 'Active')",
            "(11, 'Archived')",
            "(2, 'Reserved')",
            "(2, 'Blocked')",
        ] {
            let sql = format!("INSERT INTO {quoted} VALUES {values}");
            assert!(
                matches!(conn.execute(cx, &sql, &[]).await, Outcome::Err(_)),
                "{d}: {sql}",
            );
        }
        expect_outcome(
            conn.execute(cx, &format!("INSERT INTO {quoted} VALUES (8, NULL)"), &[])
                .await,
            d,
        );

        let mut stricter = desired.clone();
        stricter.tables.get_mut(&table).unwrap().check_constraints[0].expression =
            "qty >= 0 AND ((label IN ('Active', 'Archived', 'O''Reilly') OR label IS NULL) AND NOT (label = 'Archived' AND qty > 5))".into();
        let change = schema_diff(&again, &stricter);
        assert!(
            matches!(
                change.operations.as_slice(),
                [SchemaOperation::AlterCheckConstraints { remove, add, .. }]
                    if remove.len() == 1 && add.len() == 1
                        && remove[0].name.as_deref() == Some("valid_inventory")
                        && add[0].name.as_deref() == Some("valid_inventory")
            ),
            "{d}: a real change must still replace precisely its named check: {:?}",
            change.operations,
        );
        let mut replacement =
            Migration::from_operations(&change.operations, &*ddl, "lower archived quantity limit");
        replacement.id = "0002_archived_limit".into();
        let runner = MigrationRunner::new(vec![addition, replacement]).table_name(&history);
        assert!(
            matches!(runner.migrate(cx, conn).await, Outcome::Err(_)),
            "{d}: the new compound rule must validate the existing Archived row",
        );
        assert_eq!(count(cx, conn, &quoted_history, d).await, 1);
        let after_error = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&after_error, &desired).is_empty(),
            "{d}: failed replacement must preserve the original rule",
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {quoted} SET qty=4 WHERE label='Archived'"),
                &[],
            )
            .await,
            d,
        );
        expect_outcome(runner.migrate(cx, conn).await, d);
        let changed = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&changed, &stricter).is_empty(),
            "{d}: stricter compound rule must also reach its source fixpoint",
        );
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!("UPDATE {quoted} SET qty=6 WHERE label='Archived'"),
                    &[],
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: the stricter rule must reject Archived quantities above five",
        );

        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored_checks = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(schema_diff(&restored_checks, &desired).is_empty(), "{d}");
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {quoted} SET qty=7 WHERE label='Archived'"),
                &[],
            )
            .await,
            d,
        );
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(schema_diff(&restored, &original).is_empty(), "{d}");
        assert_eq!(count(cx, conn, &quoted, d).await, 2);
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {quoted} SET qty=-1 WHERE label='Archived'"),
                &[],
            )
            .await,
            d,
        );
        for name in [quoted, quoted_history] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {name}"), &[]).await,
                d,
            );
        }
    }
}

#[test]
fn postgres_varchar_and_compound_check_migrations_reach_catalog_fixpoints() {
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Postgres)
        .collect();
    if drivers.is_empty() {
        eprintln!(
            "sqlmodel-e2e: PostgreSQL CHECK catalog scenario requires SQLMODEL_TEST_POSTGRES_URL"
        );
        return;
    }
    run_on_drivers(&Cx::for_testing(), &drivers, &PostgresCheckCatalogFixpoint);
}

async fn postgres_index_schema<C: Connection>(
    cx: &Cx,
    conn: &C,
    table: &str,
    label: &str,
) -> DatabaseSchema {
    let mut schema = DatabaseSchema::new(Dialect::Postgres);
    let info = expect_outcome(
        Introspector::new(Dialect::Postgres)
            .table_info(cx, conn, table)
            .await,
        label,
    );
    schema.tables.insert(table.to_owned(), info);
    schema
}

async fn assert_postgres_index_semantics<C: Connection>(
    cx: &Cx,
    conn: &C,
    table: &str,
    phase: &str,
) {
    for values in [
        "(10, 1, 'FIRST', true, 'different payload', NULL)",
        "(11, 1, NULL, true, 'different null payload', NULL)",
        "(12, NULL, 'UNKNOWN', true, 'different tenant payload', NULL)",
    ] {
        assert!(
            matches!(
                conn.execute(cx, &format!("INSERT INTO {table} VALUES {values}"), &[])
                    .await,
                Outcome::Err(_)
            ),
            "{phase}: expression uniqueness must ignore INCLUDE payloads and treat NULL keys as equal: {values}",
        );
    }
    expect_outcome(
        conn.execute(
            cx,
            &format!(
                "INSERT INTO {table} VALUES (13, 1, 'FIRST', false, 'outside predicate', NULL)"
            ),
            &[],
        )
        .await,
        &format!("{phase}: partial uniqueness must allow inactive duplicates"),
    );
    expect_outcome(
        conn.execute(cx, &format!("DELETE FROM {table} WHERE id = 13"), &[])
            .await,
        phase,
    );
}

/// PostgreSQL 15+ native index metadata must survive removal, replacement and
/// rollback, including semantics that cannot be reconstructed from columns.
struct PostgresNativeIndexLifecycle;

struct PostgresNativeUniqueLifecycle;

struct PostgresForeignKeyPolicies;

impl Scenario for PostgresForeignKeyPolicies {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = Dialect::Postgres;
        let people = unique_table("e2e_people");
        let docs = unique_table("e2e_documents");
        let history = unique_table("e2e_fk_history");
        for sql in [
            format!("CREATE TABLE {people} (tenant INT, id INT, PRIMARY KEY (tenant, id))"),
            format!("CREATE TABLE {docs} (
                id INT PRIMARY KEY, tenant INT NOT NULL, author INT DEFAULT 0,
                pair_tenant INT, pair_id INT,
                CONSTRAINT assigned FOREIGN KEY (tenant, author) REFERENCES {people}(tenant, id)
                    ON DELETE SET NULL (author) ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED,
                CONSTRAINT pair_fk FOREIGN KEY (pair_tenant, pair_id) REFERENCES {people}(tenant, id)
                    MATCH FULL ON DELETE SET NULL
            )"),
            format!("INSERT INTO {people} VALUES (7,0),(7,8),(7,66)"),
            format!("INSERT INTO {docs} VALUES (1,7,8,7,8),(2,7,66,7,66)"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let tables = [people.as_str(), docs.as_str()];
        let original = introspect_ours(cx, conn, dialect, &tables, d).await;
        let keys = &original.tables[&docs].foreign_keys;
        assert_eq!(keys.len(), 4);
        for key in keys {
            let native = key.postgres.as_ref().unwrap();
            match key.name.as_deref() {
                Some("assigned") => {
                    assert!(!native.match_full);
                    assert_eq!(native.delete_columns, ["author"]);
                }
                Some("pair_fk") => assert!(native.match_full && native.delete_columns.is_empty()),
                unexpected => panic!("unexpected FK {unexpected:?}"),
            }
        }
        let mut target = original.clone();
        for (owner, columns) in [(&people, &["id"][..]), (&docs, &["author", "pair_id"][..])] {
            for column in &mut target.tables.get_mut(owner).unwrap().columns {
                if columns.contains(&column.name.as_str()) {
                    column.sql_type = "BIGINT".into();
                    column.parsed_type = sqlmodel_schema::ParsedSqlType::parse("BIGINT");
                }
            }
        }
        for key in &mut target.tables.get_mut(&docs).unwrap().foreign_keys {
            // Portable models omit the native policy. The staged replacement
            // must keep the original delete subset and MATCH FULL behavior.
            key.postgres = None;
            if key.name.as_deref() == Some("assigned") {
                key.on_delete = Some("SET DEFAULT".into());
            }
        }
        let changes = schema_diff(&original, &target);
        let ddl = generator_for_dialect(dialect);
        let mut migration =
            Migration::from_operations(&changes.operations, &*ddl, "widen tenant keys");
        migration.id = "0001_tenant_fk".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        for (restored, person, row) in [(false, 8, 1), (true, 66, 2)] {
            if restored {
                expect_outcome(runner.rollback(cx, conn).await, d);
            }
            let actual = introspect_ours(cx, conn, dialect, &tables, d).await;
            let remaining = schema_diff(&actual, if restored { &original } else { &target });
            assert!(remaining.is_empty(), "{d}: {:?}", remaining.operations);
            assert!(
                matches!(
                    conn.execute(
                        cx,
                        &format!("INSERT INTO {docs} VALUES (99,7,0,7,NULL)"),
                        &[]
                    )
                    .await,
                    Outcome::Err(_)
                ),
                "{d}: MATCH FULL must reject a partial NULL"
            );
            expect_outcome(
                conn.execute(cx, &format!("DELETE FROM {people} WHERE id={person}"), &[])
                    .await,
                d,
            );
            let rows = expect_outcome(conn.query(cx, &format!(
                "SELECT tenant::bigint, author::bigint, pair_tenant IS NULL AND pair_id IS NULL AS cleared FROM {docs} WHERE id={row}"
            ), &[]).await, d);
            assert_eq!(rows[0].get_named::<i64>("tenant").unwrap(), 7);
            assert_eq!(
                rows[0].get_named::<Option<i64>>("author").unwrap(),
                (!restored).then_some(0)
            );
            assert!(rows[0].get_named::<bool>("cleared").unwrap());
        }
        expect_outcome(conn.execute(cx, &format!(
            "ALTER TABLE {docs} ADD CONSTRAINT unvalidated FOREIGN KEY (tenant, author) REFERENCES {people}(tenant, id) NOT VALID"
        ), &[]).await, d);
        assert!(
            matches!(
                Introspector::new(dialect).table_info(cx, conn, &docs).await,
                Outcome::Err(_)
            ),
            "{d}: a NOT VALID key cannot silently become validated"
        );
        for name in [docs, people, history] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {name}"), &[]).await,
                d,
            );
        }
    }
}

#[test]
fn postgres_selective_delete_and_match_full_survive_linked_migration_and_rollback() {
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Postgres)
        .collect();
    if drivers.is_empty() {
        eprintln!(
            "sqlmodel-e2e: native foreign-key policies require SQLMODEL_TEST_POSTGRES_URL (PostgreSQL 15+)"
        );
        return;
    }
    run_on_drivers(&Cx::for_testing(), &drivers, &PostgresForeignKeyPolicies);
}

impl Scenario for PostgresNativeUniqueLifecycle {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = Dialect::Postgres;
        let q = |name: &str| dialect.quote_identifier(name);
        let namespace = unique_table("e2e_native_unique");
        let table = format!("{}.{}", q(&namespace), q("accounts(rows)"));
        let history = unique_table("e2e_unique_history");
        for sql in [
            format!("CREATE SCHEMA {}", q(&namespace)),
            format!(
                "CREATE TABLE {table} (
                id INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, email TEXT,
                payload TEXT NOT NULL, note TEXT,
                CONSTRAINT tenant_email UNIQUE NULLS NOT DISTINCT (tenant, email)
                    INCLUDE (payload) WITH (fillfactor=70)
                    DEFERRABLE INITIALLY DEFERRED
            )"
            ),
            format!(
                "INSERT INTO {table} VALUES
                (1,7,NULL,'first',NULL), (2,7,'Alpha','second',NULL)"
            ),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let original = postgres_index_schema(cx, conn, &table, d).await;
        let unique = &original.tables[&table].unique_constraints[0];
        assert_eq!(unique.columns, ["tenant", "email"]);
        let options = unique.postgres.as_ref().unwrap();
        assert!(options.nulls_not_distinct && options.deferrable && options.initially_deferred);
        assert_eq!(options.included_columns, ["payload"]);
        assert_eq!(
            options
                .storage_parameters
                .get("fillfactor")
                .map(String::as_str),
            Some("70")
        );
        assert!(original.tables[&table].indexes.is_empty());

        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!(
                        "INSERT INTO {table} VALUES (3,7,NULL,'different included value',NULL)"
                    ),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: NULLS NOT DISTINCT must retain uniqueness"
        );
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!(
                        "INSERT INTO {table} VALUES (3,7,'Alpha','different included value',NULL)"
                    ),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: INCLUDE is not part of the unique key"
        );
        for sql in [
            "BEGIN".to_owned(),
            format!(
                "INSERT INTO {table} VALUES
                (10,7,'deferred','one',NULL), (11,7,'deferred','two',NULL)"
            ),
            format!("DELETE FROM {table} WHERE id=11"),
            "COMMIT".to_owned(),
            format!("DELETE FROM {table} WHERE id=10"),
        ] {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                &format!("{d}: deferred constraint: {sql}"),
            );
        }

        // CREATE TABLE must retain native attributes as well as ADD CONSTRAINT.
        let copy_name = format!("{}.{}", q(&namespace), q("copy"));
        let mut copy = original.tables[&table].clone();
        copy.name = copy_name.clone();
        copy.unique_constraints[0].name = Some("copy_tenant_email".into());
        let ddl = generator_for_dialect(dialect);
        for sql in ddl.generate(&SchemaOperation::CreateTable(copy.clone())) {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let copied = postgres_index_schema(cx, conn, &copy_name, d).await;
        assert_eq!(
            copied.tables[&copy_name].unique_constraints[0].postgres,
            unique.postgres
        );
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {copy_name}"), &[])
                .await,
            d,
        );

        let mut removed = original.clone();
        removed
            .tables
            .get_mut(&table)
            .unwrap()
            .unique_constraints
            .clear();
        let removal = schema_diff(&original, &removed);
        assert!(matches!(
            removal.operations.as_slice(),
            [SchemaOperation::DropUnique { .. }]
        ));
        let mut migration =
            Migration::from_operations(&removal.operations, &*ddl, "remove native UNIQUE");
        migration.id = "0001_native_unique_removal".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {table} VALUES (3,7,NULL,'temporarily allowed',NULL)"),
                &[],
            )
            .await,
            d,
        );
        expect_outcome(
            conn.execute(cx, &format!("DELETE FROM {table} WHERE id=3"), &[])
                .await,
            d,
        );
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = postgres_index_schema(cx, conn, &table, d).await;
        assert!(
            schema_diff(&restored, &original).is_empty(),
            "{d}: complete UNIQUE rollback"
        );

        let mut desired = original.clone();
        let options = desired.tables.get_mut(&table).unwrap().unique_constraints[0]
            .postgres
            .as_mut()
            .unwrap();
        options.nulls_not_distinct = false;
        options.included_columns.push("note".into());
        options.deferrable = false;
        options.initially_deferred = false;
        options
            .storage_parameters
            .insert("fillfactor".into(), "80".into());
        let difference = schema_diff(&restored, &desired);
        assert!(matches!(
            difference.operations.as_slice(),
            [
                SchemaOperation::DropUnique { .. },
                SchemaOperation::AddUnique { .. }
            ]
        ));
        let mut migration =
            Migration::from_operations(&difference.operations, &*ddl, "replace native UNIQUE");
        migration.id = "0002_native_unique_replacement".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        let changed = postgres_index_schema(cx, conn, &table, d).await;
        assert!(
            schema_diff(&changed, &desired).is_empty(),
            "{d}: UNIQUE replacement fixpoint"
        );
        expect_outcome(conn.execute(cx, &format!(
            "INSERT INTO {table} VALUES (3,7,NULL,'null one',NULL),(4,7,NULL,'null two',NULL)"
        ), &[]).await, d);
        expect_outcome(conn.execute(cx, "BEGIN", &[]).await, d);
        let immediate = conn.execute(cx, &format!(
            "INSERT INTO {table} VALUES (10,7,'immediate','one',NULL),(11,7,'immediate','two',NULL)"
        ), &[]).await;
        assert!(
            matches!(immediate, Outcome::Err(_)),
            "{d}: replacement must check immediately"
        );
        expect_outcome(conn.execute(cx, "ROLLBACK", &[]).await, d);
        expect_outcome(
            conn.execute(cx, &format!("DELETE FROM {table} WHERE id IN (3,4)"), &[])
                .await,
            d,
        );
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = postgres_index_schema(cx, conn, &table, d).await;
        assert!(
            schema_diff(&restored, &original).is_empty(),
            "{d}: replacement undo"
        );
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!(
                        "INSERT INTO {table} VALUES (3,7,NULL,'duplicate after rollback',NULL)"
                    ),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: rollback restores null uniqueness"
        );
        assert_eq!(count(cx, conn, &table, d).await, 2);
        for sql in [
            format!("DROP TABLE {table}"),
            format!("DROP TABLE {}", q(&history)),
            format!("DROP SCHEMA {}", q(&namespace)),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
    }
}

#[test]
fn postgres_native_unique_constraints_preserve_checking_coverage_and_rollback() {
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Postgres)
        .collect();
    if drivers.is_empty() {
        eprintln!("sqlmodel-e2e: native UNIQUE scenario requires SQLMODEL_TEST_POSTGRES_URL");
        return;
    }
    run_on_drivers(&Cx::for_testing(), &drivers, &PostgresNativeUniqueLifecycle);
}

impl Scenario for PostgresNativeIndexLifecycle {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = Dialect::Postgres;
        let q = |name: &str| dialect.quote_identifier(name);
        let namespace = unique_table("e2e_native_indexes");
        let table = format!("{}.{}", q(&namespace), q("accounts(rows)"));
        let history = unique_table("e2e_native_index_history");
        let advanced = "active_email(expr)";
        let expression_only = "payload_expression";
        let plain = "plain_payload";
        let hashed = "hashed_tenant";
        for sql in [
            format!("CREATE SCHEMA {}", q(&namespace)),
            format!(
                "CREATE TABLE {table} (id INTEGER PRIMARY KEY, tenant INTEGER, email TEXT, active BOOLEAN NOT NULL, payload TEXT NOT NULL, note TEXT)"
            ),
            format!(
                "CREATE UNIQUE INDEX {} ON {table} USING btree (tenant, lower(email) COLLATE \"C\" text_pattern_ops DESC NULLS LAST) INCLUDE (payload) NULLS NOT DISTINCT WITH (fillfactor=70) WHERE active",
                q(advanced),
            ),
            format!(
                "CREATE INDEX {} ON {table} ((length(payload))) WHERE active",
                q(expression_only)
            ),
            format!("CREATE INDEX {} ON {table} (payload, tenant)", q(plain)),
            format!("CREATE INDEX {} ON {table} USING hash (tenant)", q(hashed)),
            format!(
                "INSERT INTO {table} VALUES (1, 1, 'First', true, 'active', NULL), (2, 1, NULL, true, 'null email', NULL), (3, NULL, 'Unknown', true, 'null tenant', NULL), (4, 1, 'First', false, 'archived', NULL), (5, 1, 'First', false, 'another archive', NULL), (6, 1, NULL, false, 'archived null', NULL)"
            ),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, &format!("{d}: {sql}"));
        }
        let original = postgres_index_schema(cx, conn, &table, d).await;
        let captured = &original.tables[&table];
        assert_eq!(
            captured.indexes.len(),
            4,
            "{d}: expression-only indexes must not disappear"
        );
        assert!(captured.unique_constraints.is_empty());
        let index = |name: &str| {
            captured
                .indexes
                .iter()
                .find(|index| index.name == name)
                .unwrap()
        };
        assert_eq!(index(advanced).columns, ["tenant"]);
        assert!(index(advanced).unique);
        let terms = &index(advanced).native_terms.as_ref().unwrap().sql;
        for clause in [
            "lower(email)",
            "COLLATE \"C\"",
            "text_pattern_ops",
            "DESC NULLS LAST",
            "INCLUDE (payload)",
            "NULLS NOT DISTINCT",
            "fillfactor",
            "WHERE active",
        ] {
            assert!(terms.contains(clause), "{d}: missing {clause}: {terms}");
        }
        assert!(index(expression_only).columns.is_empty());
        assert!(index(expression_only).native_terms.is_some());
        assert_eq!(index(plain).columns, ["payload", "tenant"]);
        assert!(index(plain).native_terms.is_none());
        assert_eq!(index(plain).index_type.as_deref(), Some("btree"));
        assert!(index(hashed).native_terms.is_none());
        assert_eq!(index(hashed).index_type.as_deref(), Some("hash"));
        assert_postgres_index_semantics(cx, conn, &table, "original indexes").await;

        // Default method spelling is immaterial, while predicate, INCLUDE and
        // access-method changes must each replace precisely the affected index.
        for method in [None, Some("BTREE".to_owned())] {
            let mut same = original.clone();
            same.tables
                .get_mut(&table)
                .unwrap()
                .indexes
                .iter_mut()
                .find(|index| index.name == plain)
                .unwrap()
                .index_type = method;
            assert!(
                schema_diff(&original, &same).is_empty(),
                "{d}: default btree normalization"
            );
        }
        let mut changed = original.clone();
        for (change, name) in [
            ("predicate", advanced),
            ("include", advanced),
            ("method", hashed),
        ] {
            let mut alternative = original.clone();
            let target = alternative
                .tables
                .get_mut(&table)
                .unwrap()
                .indexes
                .iter_mut()
                .find(|index| index.name == name)
                .unwrap();
            match change {
                "predicate" => {
                    let sql = &mut target.native_terms.as_mut().unwrap().sql;
                    let (prefix, _) = sql.rsplit_once(" WHERE ").unwrap();
                    *sql = format!("{prefix} WHERE (NOT active)");
                }
                "include" => {
                    let sql = &mut target.native_terms.as_mut().unwrap().sql;
                    *sql = sql.replacen("INCLUDE (payload)", "INCLUDE (payload, note)", 1);
                }
                "method" => target.index_type = None,
                _ => unreachable!(),
            }
            let updated = target.clone();
            let difference = schema_diff(&original, &alternative);
            assert!(
                matches!(
                    difference.operations.as_slice(),
                    [SchemaOperation::DropIndex { name: dropped, .. }, SchemaOperation::CreateIndex { index, .. }]
                        if dropped == name && index.name == name
                ),
                "{d}: {change} drift must replace one index: {:?}",
                difference.operations,
            );
            if change != "predicate" {
                *changed
                    .tables
                    .get_mut(&table)
                    .unwrap()
                    .indexes
                    .iter_mut()
                    .find(|index| index.name == name)
                    .unwrap() = updated;
            }
        }

        let ddl = generator_for_dialect(dialect);
        let mut without_indexes = original.clone();
        without_indexes
            .tables
            .get_mut(&table)
            .unwrap()
            .indexes
            .clear();
        let removal = schema_diff(&original, &without_indexes);
        assert_eq!(removal.operations.len(), 4);
        assert!(removal.operations.iter().all(|operation| matches!(
            operation,
            SchemaOperation::DropIndex { index: Some(_), .. }
        )));
        let mut migration = Migration::from_operations(
            &removal.operations,
            &*ddl,
            "remove captured native indexes",
        );
        migration.id = "0001_native_index_removal".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        let removed = postgres_index_schema(cx, conn, &table, d).await;
        assert!(schema_diff(&removed, &without_indexes).is_empty());
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {table} VALUES (20, 1, 'FIRST', true, 'no index', NULL)"),
                &[],
            )
            .await,
            "removed index must no longer enforce uniqueness",
        );
        expect_outcome(
            conn.execute(cx, &format!("DELETE FROM {table} WHERE id = 20"), &[])
                .await,
            d,
        );
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = postgres_index_schema(cx, conn, &table, d).await;
        let restored_difference = schema_diff(&restored, &original);
        assert!(
            restored_difference.is_empty(),
            "{d}: native index rollback fixpoint: {:?}",
            restored_difference.operations
        );
        assert_postgres_index_semantics(cx, conn, &table, "restored indexes").await;

        let replacement = schema_diff(&restored, &changed);
        assert_eq!(replacement.operations.len(), 4);
        let mut migration = Migration::from_operations(
            &replacement.operations,
            &*ddl,
            "change covering columns and index method",
        );
        migration.id = "0002_native_index_replacement".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        let replaced = postgres_index_schema(cx, conn, &table, d).await;
        let replacement_difference = schema_diff(&replaced, &changed);
        assert!(
            replacement_difference.is_empty(),
            "{d}: changed native index fixpoint: {:?}",
            replacement_difference.operations
        );
        assert_postgres_index_semantics(cx, conn, &table, "replaced indexes").await;
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = postgres_index_schema(cx, conn, &table, d).await;
        assert!(
            schema_diff(&restored, &original).is_empty(),
            "{d}: replacement rollback must restore INCLUDE and hash method"
        );
        assert_postgres_index_semantics(cx, conn, &table, "rolled-back replacements").await;
        assert_eq!(count(cx, conn, &table, d).await, 6);
        for sql in [
            format!("DROP TABLE {table}"),
            format!("DROP TABLE {}", q(&history)),
            format!("DROP SCHEMA {}", q(&namespace)),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
    }
}

async fn postgres_policy_schema<C: Connection>(
    cx: &Cx,
    conn: &C,
    tables: &[&str],
    label: &str,
) -> DatabaseSchema {
    let mut schema = DatabaseSchema::new(Dialect::Postgres);
    for table in tables {
        let info = expect_outcome(
            Introspector::new(Dialect::Postgres)
                .table_info(cx, conn, table)
                .await,
            label,
        );
        schema.tables.insert((*table).to_owned(), info);
    }
    schema
}

async fn postgres_identity_state<C: Connection>(
    cx: &Cx,
    conn: &C,
    table: &str,
    label: &str,
) -> (i64, Option<i64>) {
    let rows = expect_outcome(conn.query(cx,
        "SELECT pg_get_serial_sequence($1, 'id')::regclass::oid::bigint AS sequence_id, pg_sequence_last_value(pg_get_serial_sequence($1, 'id')::regclass) AS last_value",
        &[table.into()],
    ).await, label);
    assert_eq!(rows.len(), 1);
    (
        rows[0].get_named("sequence_id").unwrap(),
        rows[0].get_named("last_value").unwrap(),
    )
}

struct PostgresNativeColumnPolicies;

impl Scenario for PostgresNativeColumnPolicies {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let q = |name: &str| Dialect::Postgres.quote_identifier(name);
        let namespace = format!("{}.data", unique_table("e2e_pg_policy"));
        let parent = format!("{}.{}", q(&namespace), q("select"));
        let moved = format!("{}.{}", q(&namespace), q("moved.items"));
        let child = format!("{}.{}", q(&namespace), q("children"));
        let allocator = format!("{}.{}", q(&namespace), q("allocator"));
        let history = format!("{}.{}", q(&namespace), q("history"));
        let collation = format!("{}.{}", q(&namespace), q("Fold.Case"));
        expect_outcome(
            conn.execute(cx, &format!("CREATE SCHEMA {}", q(&namespace)), &[])
                .await,
            d,
        );
        let capabilities = expect_outcome(
            conn.query(
                cx,
                "SELECT EXISTS (SELECT 1 FROM pg_collation WHERE collprovider = 'i') AS has_icu",
                &[],
            )
            .await,
            d,
        );
        let has_icu = capabilities[0].get_named::<bool>("has_icu").unwrap();
        let create_collation = if has_icu {
            format!(
                "CREATE COLLATION {collation} (provider = icu, locale = 'und-u-ks-level2', deterministic = false)"
            )
        } else {
            eprintln!(
                "{d}: ICU unavailable; testing qualified native collation lifecycle with a C-derived collation, without case-insensitive comparison assertions"
            );
            format!("CREATE COLLATION {collation} FROM pg_catalog.\"C\"")
        };
        for sql in [
            create_collation,
            format!(
                "CREATE TABLE {parent} (\"key.part\" VARCHAR(20) COLLATE pg_catalog.\"C\" NOT NULL PRIMARY KEY DEFAULT 'alpha', CONSTRAINT nonempty CHECK (length(\"key.part\") > 0))"
            ),
            format!(
                "CREATE TABLE {child} (id INTEGER PRIMARY KEY, parent_code VARCHAR(20) COLLATE pg_catalog.\"C\" NOT NULL, CONSTRAINT linked_code FOREIGN KEY (parent_code) REFERENCES {parent}(\"key.part\") ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED)"
            ),
            format!("COMMENT ON COLUMN {parent}.\"key.part\" IS 'original parent'"),
            format!("COMMENT ON COLUMN {child}.parent_code IS 'original child'"),
            format!("INSERT INTO {parent} VALUES ('alpha')"),
            format!("INSERT INTO {child} VALUES (1, 'alpha')"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let original = postgres_policy_schema(cx, conn, &[&parent, &child], d).await;
        let ddl = generator_for_dialect(Dialect::Postgres);
        for rename in [false, true] {
            let mut desired = original.clone();
            for (table_name, column_name) in [(&parent, "key.part"), (&child, "parent_code")] {
                let column = desired
                    .tables
                    .get_mut(table_name)
                    .unwrap()
                    .columns
                    .iter_mut()
                    .find(|column| column.name == column_name)
                    .unwrap();
                column.postgres.as_mut().unwrap().collation = Some(collation.clone());
                column.comment = if table_name == &parent {
                    Some("owner's revised\\path".into())
                } else {
                    None
                };
                if !rename {
                    column.sql_type = "VARCHAR(40)".into();
                    if table_name == &parent {
                        column.default = Some("'ready'".into());
                    } else {
                        column.nullable = true;
                    }
                }
            }
            let live_parent = if rename { &moved } else { &parent };
            if rename {
                let mut table = desired.tables.remove(&parent).unwrap();
                table.name.clone_from(&moved);
                desired.tables.insert(moved.clone(), table);
                for fk in &mut desired.tables.get_mut(&child).unwrap().foreign_keys {
                    fk.foreign_table.clone_from(&moved);
                }
            }
            let diff = schema_diff(&original, &desired);
            assert_eq!(
                diff.operations
                    .iter()
                    .filter(|op| matches!(op, SchemaOperation::AlterPostgresColumn { .. }))
                    .count(),
                2,
                "{d}: {:?}",
                diff.operations
            );
            assert_eq!(
                diff.operations
                    .iter()
                    .any(|op| matches!(op, SchemaOperation::RenameTable { .. })),
                rename
            );
            let mut migration = Migration::from_operations(
                &diff.operations,
                &*ddl,
                "change native PostgreSQL collation and comments",
            );
            migration.id = if rename {
                "0002_renamed_policy".into()
            } else {
                "0001_column_policy".into()
            };
            let runner = MigrationRunner::new(vec![migration]).table_name(&history);
            expect_outcome(runner.migrate(cx, conn).await, d);
            let applied = postgres_policy_schema(cx, conn, &[live_parent, &child], d).await;
            let remaining = schema_diff(&applied, &desired);
            assert!(
                remaining.is_empty(),
                "{d}: collation/comment fixpoint: {:?}",
                remaining.operations
            );
            if has_icu {
                expect_outcome(
                    conn.execute(
                        cx,
                        &format!("UPDATE {child} SET parent_code='ALPHA' WHERE id=1"),
                        &[],
                    )
                    .await,
                    "new FK collation must match uppercase alias",
                );
                assert!(
                    matches!(
                        conn.execute(
                            cx,
                            &format!("INSERT INTO {live_parent} VALUES ('ALPHA')"),
                            &[]
                        )
                        .await,
                        Outcome::Err(_)
                    ),
                    "{d}: case-insensitive primary key must reject an alias"
                );
                expect_outcome(
                    conn.execute(
                        cx,
                        &format!("UPDATE {child} SET parent_code='alpha' WHERE id=1"),
                        &[],
                    )
                    .await,
                    d,
                );
            }
            assert!(
                matches!(
                    conn.execute(
                        cx,
                        &format!("INSERT INTO {child} VALUES (2, 'orphan')"),
                        &[]
                    )
                    .await,
                    Outcome::Err(_)
                ),
                "{d}: FK checking must survive native ALTER"
            );
            assert!(
                matches!(
                    conn.execute(cx, &format!("INSERT INTO {live_parent} VALUES ('')"), &[])
                        .await,
                    Outcome::Err(_)
                ),
                "{d}: CHECK must survive column/table changes"
            );
            if !rename {
                let rows = expect_outcome(
                    conn.query(
                        cx,
                        &format!("INSERT INTO {parent} DEFAULT VALUES RETURNING \"key.part\""),
                        &[],
                    )
                    .await,
                    d,
                );
                assert_eq!(rows[0].get_as::<String>(0).unwrap(), "ready");
                expect_outcome(
                    conn.execute(
                        cx,
                        &format!("DELETE FROM {parent} WHERE \"key.part\"='ready'"),
                        &[],
                    )
                    .await,
                    d,
                );
            }
            expect_outcome(runner.rollback(cx, conn).await, d);
            let restored = postgres_policy_schema(cx, conn, &[&parent, &child], d).await;
            let remaining = schema_diff(&restored, &original);
            assert!(
                remaining.is_empty(),
                "{d}: policy rollback: {:?}",
                remaining.operations
            );
            assert_eq!(count(cx, conn, &history, d).await, 0);
            assert!(
                matches!(
                    conn.execute(
                        cx,
                        &format!("UPDATE {child} SET parent_code='ALPHA' WHERE id=1"),
                        &[]
                    )
                    .await,
                    Outcome::Err(_)
                ),
                "{d}: rollback restores binary FK comparisons"
            );
            if has_icu {
                // A unique-index validation error must roll back preceding
                // FK/CHECK removals and leave the original table identity.
                expect_outcome(
                    conn.execute(cx, &format!("INSERT INTO {parent} VALUES ('ALPHA')"), &[])
                        .await,
                    d,
                );
                assert!(
                    matches!(runner.migrate(cx, conn).await, Outcome::Err(_)),
                    "{d}: colliding existing values must reject ALTER"
                );
                let failed = postgres_policy_schema(cx, conn, &[&parent, &child], d).await;
                assert!(schema_diff(&failed, &original).is_empty());
                assert_eq!(count(cx, conn, &history, d).await, 0);
                assert!(
                    matches!(
                        conn.execute(
                            cx,
                            &format!("INSERT INTO {child} VALUES (2, 'orphan')"),
                            &[]
                        )
                        .await,
                        Outcome::Err(_)
                    ),
                    "{d}: failed migration must restore its earlier FK removal"
                );
                expect_outcome(
                    conn.execute(
                        cx,
                        &format!("DELETE FROM {parent} WHERE \"key.part\"='ALPHA'"),
                        &[],
                    )
                    .await,
                    d,
                );
            }
            expect_outcome(runner.migrate(cx, conn).await, d);
            expect_outcome(runner.rollback(cx, conn).await, d);
        }

        expect_outcome(conn.execute(cx, &format!("CREATE TABLE {allocator} (id BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 41 INCREMENT BY 7 MINVALUE 3 MAXVALUE 100000 CACHE 1 NO CYCLE) PRIMARY KEY, note TEXT NOT NULL)"), &[]).await, d);
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {allocator}(note) VALUES ('first'), ('second')"),
                &[],
            )
            .await,
            d,
        );
        let original = postgres_policy_schema(cx, conn, &[&allocator], d).await;
        let mut desired = original.clone();
        let id = &mut desired.tables.get_mut(&allocator).unwrap().columns[0];
        id.sql_type = "SMALLINT".into();
        *id.postgres.as_mut().unwrap().identity.as_mut().unwrap() =
            sqlmodel_schema::PostgresIdentityInfo {
                always: false,
                start: 60,
                increment: 5,
                minimum: 1,
                maximum: 1000,
                cache: 4,
                cycle: true,
            };
        let diff = schema_diff(&original, &desired);
        assert!(matches!(
            diff.operations.as_slice(),
            [SchemaOperation::AlterPostgresColumn { .. }]
        ));
        let mut migration = Migration::from_operations(
            &diff.operations,
            &*ddl,
            "change identity definition without restarting allocation",
        );
        migration.id = "0003_identity_policy".into();
        assert!(!migration.up.contains("RESTART") && !migration.down.contains("RESTART"));
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        let before = postgres_identity_state(cx, conn, &allocator, d).await;
        assert_eq!(before.1, Some(48));
        expect_outcome(runner.migrate(cx, conn).await, d);
        assert_eq!(
            postgres_identity_state(cx, conn, &allocator, d).await,
            before,
            "{d}: ALTER must retain sequence identity and current allocation state"
        );
        let applied = postgres_policy_schema(cx, conn, &[&allocator], d).await;
        let remaining = schema_diff(&applied, &desired);
        assert!(
            remaining.is_empty(),
            "{d}: identity policy fixpoint: {:?}",
            remaining.operations
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {allocator}(id,note) VALUES (900, 'explicit')"),
                &[],
            )
            .await,
            "BY DEFAULT permits explicit identity values",
        );
        let rows = expect_outcome(
            conn.query(
                cx,
                &format!("INSERT INTO {allocator}(note) VALUES ('allocated') RETURNING id"),
                &[],
            )
            .await,
            d,
        );
        assert_eq!(
            rows[0].get_named::<i64>("id").unwrap(),
            53,
            "{d}: SET START must not restart the live sequence"
        );
        let before_down = postgres_identity_state(cx, conn, &allocator, d).await;
        expect_outcome(runner.rollback(cx, conn).await, d);
        assert_eq!(
            postgres_identity_state(cx, conn, &allocator, d).await,
            before_down,
            "{d}: rollback restores options without rewinding reserved IDs"
        );
        let restored = postgres_policy_schema(cx, conn, &[&allocator], d).await;
        assert!(schema_diff(&restored, &original).is_empty());
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!("INSERT INTO {allocator}(id,note) VALUES (950, 'forbidden')"),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: ALWAYS must return on rollback"
        );
        let rows = expect_outcome(
            conn.query(
                cx,
                &format!("INSERT INTO {allocator}(note) VALUES ('after rollback') RETURNING id"),
                &[],
            )
            .await,
            d,
        );
        assert_eq!(
            rows[0].get_named::<i64>("id").unwrap(),
            before_down.1.unwrap() + 7
        );

        let mut invalid_bounds = original.clone();
        invalid_bounds.tables.get_mut(&allocator).unwrap().columns[0]
            .postgres
            .as_mut()
            .unwrap()
            .identity
            .as_mut()
            .unwrap()
            .maximum = 50;
        let guarded = Migration::from_operations(
            &schema_diff(&original, &invalid_bounds).operations,
            &*ddl,
            "reject bounds outside current sequence value",
        );
        let migration = Migration::new(
            "0004_bad_bounds",
            "retain live allocation state",
            format!(
                "UPDATE {allocator} SET note='must rollback';\n{}",
                guarded.up
            ),
            guarded.down,
        );
        let failed_runner = MigrationRunner::new(vec![migration]).table_name(&history);
        let before_failure = postgres_identity_state(cx, conn, &allocator, d).await;
        assert!(matches!(
            failed_runner.migrate(cx, conn).await,
            Outcome::Err(_)
        ));
        assert_eq!(
            postgres_identity_state(cx, conn, &allocator, d).await,
            before_failure
        );
        assert!(
            schema_diff(
                &postgres_policy_schema(cx, conn, &[&allocator], d).await,
                &original
            )
            .is_empty()
        );
        let changed = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT COUNT(*) AS n FROM {allocator} WHERE note='must rollback'"),
                &[],
            )
            .await,
            d,
        );
        assert_eq!(changed[0].get_named::<i64>("n").unwrap(), 0);
        assert_eq!(count(cx, conn, &history, d).await, 0);

        // The preliminary identity-bound update must also roll back if the
        // following type conversion rejects an existing large stored ID.
        expect_outcome(conn.execute(cx, &format!("INSERT INTO {allocator}(id,note) OVERRIDING SYSTEM VALUE VALUES (80000, 'too large')"), &[]).await, d);
        assert!(matches!(runner.migrate(cx, conn).await, Outcome::Err(_)));
        assert_eq!(
            postgres_identity_state(cx, conn, &allocator, d).await,
            before_failure
        );
        assert!(
            schema_diff(
                &postgres_policy_schema(cx, conn, &[&allocator], d).await,
                &original
            )
            .is_empty()
        );
        assert_eq!(count(cx, conn, &history, d).await, 0);
        expect_outcome(
            conn.execute(cx, &format!("DELETE FROM {allocator} WHERE id=80000"), &[])
                .await,
            d,
        );
        expect_outcome(runner.migrate(cx, conn).await, d);
        expect_outcome(runner.rollback(cx, conn).await, d);
        for table in [&child, &parent, &allocator, &history] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                d,
            );
        }
        expect_outcome(
            conn.execute(cx, &format!("DROP COLLATION {collation}"), &[])
                .await,
            d,
        );
        expect_outcome(
            conn.execute(cx, &format!("DROP SCHEMA {}", q(&namespace)), &[])
                .await,
            d,
        );
    }
}

struct MysqlCompleteColumnMigrations;

impl Scenario for MysqlCompleteColumnMigrations {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let table = unique_table("e2e_mysql_columns");
        let history = unique_table("e2e_mysql_column_history");
        let quoted = dialect.quote_identifier(&table);
        let quoted_history = dialect.quote_identifier(&history);
        let create = format!(
            "CREATE TABLE {quoted} (
                id INT NOT NULL AUTO_INCREMENT PRIMARY KEY COMMENT 'allocated id',
                code VARCHAR(24) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin
                    NOT NULL DEFAULT 'draft' COMMENT 'owner''s code',
                path VARCHAR(24) NOT NULL DEFAULT _utf8mb4 X'615C62',
                qty INT NOT NULL DEFAULT 7 COMMENT 'retained quantity',
                stamp TIMESTAMP(6) NULL DEFAULT CURRENT_TIMESTAMP(6)
                    ON UPDATE CURRENT_TIMESTAMP(6),
                doubled BIGINT GENERATED ALWAYS AS (qty * 2) STORED,
                hidden INT NULL DEFAULT 9 INVISIBLE
            )"
        );
        expect_outcome(conn.execute(cx, &create, &[]).await, d);
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {quoted}(qty,stamp) VALUES (8,'2001-01-01 00:00:00')"),
                &[],
            )
            .await,
            d,
        );
        let original = introspect_ours(cx, conn, dialect, &[&table], d).await;
        let source = &original.tables[&table];
        assert_eq!(
            source.column("code").unwrap().default.as_deref(),
            Some("'draft'")
        );
        assert_eq!(
            source.column("path").unwrap().default.as_deref(),
            Some("_utf8mb4 X'615C62'")
        );
        assert!(source.column("id").unwrap().auto_increment);
        assert!(
            source
                .column("hidden")
                .unwrap()
                .mysql
                .as_ref()
                .unwrap()
                .invisible
        );
        assert!(
            source
                .column("doubled")
                .unwrap()
                .mysql
                .as_ref()
                .unwrap()
                .generated
                .is_some()
        );

        let mut desired = original.clone();
        let target = desired.tables.get_mut(&table).unwrap();
        for (name, sql_type) in [
            ("id", "BIGINT"),
            ("code", "VARCHAR(48)"),
            ("path", "VARCHAR(48)"),
            ("qty", "BIGINT"),
            ("doubled", "DECIMAL(20,0)"),
            ("hidden", "BIGINT"),
        ] {
            let column = target
                .columns
                .iter_mut()
                .find(|column| column.name == name)
                .unwrap();
            column.sql_type = sql_type.into();
            column.parsed_type = sqlmodel_schema::ParsedSqlType::parse(sql_type);
        }
        let code = target
            .columns
            .iter_mut()
            .find(|column| column.name == "code")
            .unwrap();
        code.nullable = true;
        code.default = Some("'approved'".into());
        target
            .columns
            .iter_mut()
            .find(|column| column.name == "stamp")
            .unwrap()
            .nullable = false;

        let ddl = generator_for_dialect(dialect);
        let changes = schema_diff(&original, &desired);
        let mut migration = Migration::from_operations(
            &changes.operations,
            &*ddl,
            "preserve complete native column definitions",
        );
        migration.id = "0001_complete_columns".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        let applied = introspect_ours(cx, conn, dialect, &[&table], d).await;
        let remaining = schema_diff(&applied, &desired);
        assert!(remaining.is_empty(), "{d}: {:?}", remaining.operations);
        for name in ["code", "path", "stamp", "hidden", "doubled"] {
            assert_eq!(
                applied.tables[&table].column(name).unwrap().mysql,
                source.column(name).unwrap().mysql,
                "{d}: native attributes changed on {name}"
            );
            assert_eq!(
                applied.tables[&table].column(name).unwrap().comment,
                source.column(name).unwrap().comment,
                "{d}: comment changed on {name}"
            );
        }
        assert!(applied.tables[&table].column("id").unwrap().auto_increment);
        assert!(
            matches!(
                conn.execute(cx, &format!("INSERT INTO {quoted}(qty) VALUES (NULL)"), &[])
                    .await,
                Outcome::Err(_)
            ),
            "{d}: widening qty must retain NOT NULL"
        );
        expect_outcome(
            conn.execute(cx, &format!("INSERT INTO {quoted}(qty) VALUES (5)"), &[])
                .await,
            d,
        );
        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT id,code,path,qty,CAST(doubled AS SIGNED) AS doubled,hidden FROM {quoted} ORDER BY id"), &[]).await,
            d,
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get_named::<String>("code").unwrap(), "draft");
        assert_eq!(rows[1].get_named::<String>("code").unwrap(), "approved");
        for (row, quantity) in rows.iter().zip([8, 5]) {
            assert_eq!(row.get_named::<String>("path").unwrap(), r"a\b");
            assert_eq!(row.get_named::<i64>("qty").unwrap(), quantity);
            assert_eq!(row.get_named::<i64>("doubled").unwrap(), quantity * 2);
            assert_eq!(row.get_named::<i64>("hidden").unwrap(), 9);
        }
        let projected = expect_outcome(
            conn.query(cx, &format!("SELECT * FROM {quoted}"), &[])
                .await,
            d,
        );
        assert!(
            !projected[0].column_names().any(|name| name == "hidden"),
            "{d}: INVISIBLE must survive MODIFY"
        );
        let insensitive = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT id FROM {quoted} WHERE code='DRAFT'"),
                &[],
            )
            .await,
            d,
        );
        assert!(
            insensitive.is_empty(),
            "{d}: binary collation must survive MODIFY"
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {quoted} SET stamp='2001-01-01 00:00:00' WHERE id=1"),
                &[],
            )
            .await,
            d,
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {quoted} SET code=NULL WHERE id=1"),
                &[],
            )
            .await,
            d,
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {quoted} SET code='draft',qty=9 WHERE id=1"),
                &[],
            )
            .await,
            d,
        );
        let updated = expect_outcome(
            conn.query(cx, &format!("SELECT CAST(doubled AS SIGNED) AS doubled,CAST(stamp <> '2001-01-01 00:00:00' AS SIGNED) AS touched FROM {quoted} WHERE id=1"), &[]).await,
            d,
        );
        assert_eq!(updated[0].get_named::<i64>("doubled").unwrap(), 18);
        assert_eq!(
            updated[0].get_named::<i64>("touched").unwrap(),
            1,
            "{d}: ON UPDATE must survive nullability changes"
        );

        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = introspect_ours(cx, conn, dialect, &[&table], d).await;
        let remaining = schema_diff(&restored, &original);
        assert!(
            remaining.is_empty(),
            "{d}: rollback drift: {:?}",
            remaining.operations
        );
        assert_eq!(count(cx, conn, &quoted, d).await, 2);
        expect_outcome(
            conn.execute(cx, &format!("INSERT INTO {quoted}(qty) VALUES (6)"), &[])
                .await,
            d,
        );
        let defaults = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT code,path FROM {quoted} ORDER BY id DESC LIMIT 1"),
                &[],
            )
            .await,
            d,
        );
        assert_eq!(defaults[0].get_named::<String>("code").unwrap(), "draft");
        assert_eq!(defaults[0].get_named::<String>("path").unwrap(), r"a\b");

        let incomplete = SchemaOperation::AlterColumnType {
            table: table.clone(),
            column: "code".into(),
            from_type: "VARCHAR(24)".into(),
            to_type: "VARCHAR(96)".into(),
            table_info: None,
        };
        let mut refused =
            Migration::from_operations(&[incomplete], &*ddl, "refuse incomplete native metadata");
        refused.id = "0002_refused_columns".into();
        refused
            .up
            .insert_str(0, &format!("DELETE FROM {quoted};\n"));
        let refused_runner = MigrationRunner::new(vec![refused]).table_name(&history);
        assert!(matches!(
            refused_runner.migrate(cx, conn).await,
            Outcome::Err(_)
        ));
        assert_eq!(
            count(cx, conn, &quoted, d).await,
            3,
            "{d}: preflight must precede every mutation"
        );
        assert_eq!(count(cx, conn, &quoted_history, d).await, 0);

        let retained_values = expect_outcome(
            conn.query(
                cx,
                &format!("SELECT id,code,path FROM {quoted} ORDER BY id"),
                &[],
            )
            .await,
            d,
        )
        .into_iter()
        .map(|row| {
            (
                row.get_named::<i64>("id").unwrap(),
                row.get_named::<String>("code").unwrap(),
                row.get_named::<String>("path").unwrap(),
            )
        })
        .collect::<Vec<_>>();
        // Explicit ordinary policies change native behavior and can restore
        // the complete source definition, including simultaneous portable edits.
        for (case, column_name) in [
            ("collation", "code"),
            ("charset", "code"),
            ("automatic_update", "stamp"),
            ("visibility", "hidden"),
            ("comment", "code"),
            ("combined", "code"),
        ] {
            let mut requested = restored.clone();
            let column = requested
                .tables
                .get_mut(&table)
                .unwrap()
                .columns
                .iter_mut()
                .find(|column| column.name == column_name)
                .unwrap();
            match case {
                "collation" => {
                    column.mysql.as_mut().unwrap().collation = Some("utf8mb4_general_ci".into())
                }
                "charset" => {
                    let native = column.mysql.as_mut().unwrap();
                    native.character_set = Some("latin1".into());
                    native.collation = Some("latin1_bin".into());
                }
                "automatic_update" => column.mysql.as_mut().unwrap().on_update = None,
                "visibility" => column.mysql.as_mut().unwrap().invisible = false,
                "comment" => column.comment = None,
                "combined" => {
                    column.sql_type = "VARCHAR(64)".into();
                    column.nullable = true;
                    column.default = Some("'next'".into());
                    column.comment = Some("owner's revised code".into());
                    let native = column.mysql.as_mut().unwrap();
                    native.collation = Some("utf8mb4_general_ci".into());
                    native.invisible = true;
                }
                _ => unreachable!(),
            }
            let diff = schema_diff(&restored, &requested);
            assert!(
                matches!(diff.operations.as_slice(), [SchemaOperation::AlterMysqlColumn { from, .. }] if from.name == column_name),
                "{d}: {case}: {:?}",
                diff.operations
            );
            let mut migration = Migration::from_operations(&diff.operations, &*ddl, case);
            migration.id = format!("0003_change_{case}");
            assert_eq!(migration.up.matches("MODIFY COLUMN").count(), 1);
            assert_eq!(migration.down.matches("MODIFY COLUMN").count(), 1);
            let runner = MigrationRunner::new(vec![migration]).table_name(&history);
            expect_outcome(runner.migrate(cx, conn).await, d);
            let applied = introspect_ours(cx, conn, dialect, &[&table], d).await;
            let remaining = schema_diff(&applied, &requested);
            assert!(
                remaining.is_empty(),
                "{d}: {case}: apply fixpoint: {:?}",
                remaining.operations
            );
            assert_eq!(count(cx, conn, &quoted_history, d).await, 1);
            match case {
                "collation" | "combined" => {
                    let rows = expect_outcome(
                        conn.query(
                            cx,
                            &format!("SELECT code FROM {quoted} WHERE code='DRAFT'"),
                            &[],
                        )
                        .await,
                        d,
                    );
                    assert_eq!(
                        rows.len(),
                        retained_values
                            .iter()
                            .filter(|(_, code, _)| code == "draft")
                            .count(),
                        "{d}: changed collation must change comparisons"
                    );
                }
                "automatic_update" => {
                    for sql in [
                        format!("UPDATE {quoted} SET stamp='2001-01-01 00:00:00' WHERE id=1"),
                        format!("UPDATE {quoted} SET qty=qty+1 WHERE id=1"),
                    ] {
                        expect_outcome(conn.execute(cx, &sql, &[]).await, d);
                    }
                    let rows = expect_outcome(conn.query(cx, &format!("SELECT CAST(stamp = '2001-01-01 00:00:00' AS SIGNED) AS retained FROM {quoted} WHERE id=1"), &[]).await, d);
                    assert_eq!(
                        rows[0].get_named::<i64>("retained").unwrap(),
                        1,
                        "{d}: explicit ON UPDATE removal"
                    );
                }
                "visibility" => {
                    let rows = expect_outcome(
                        conn.query(cx, &format!("SELECT * FROM {quoted}"), &[])
                            .await,
                        d,
                    );
                    assert!(
                        rows[0].column_names().any(|name| name == "hidden"),
                        "{d}: restored visibility changes implicit projection"
                    );
                }
                _ => {}
            }
            let values = expect_outcome(
                conn.query(
                    cx,
                    &format!("SELECT id,code,path FROM {quoted} ORDER BY id"),
                    &[],
                )
                .await,
                d,
            );
            assert_eq!(values.len(), 3);
            for (row, expected) in values.iter().zip(&retained_values) {
                assert_eq!(
                    &(
                        row.get_named::<i64>("id").unwrap(),
                        row.get_named::<String>("code").unwrap(),
                        row.get_named::<String>("path").unwrap(),
                    ),
                    expected,
                    "{d}: {case}: stored IDs and text must survive MODIFY"
                );
            }
            expect_outcome(runner.rollback(cx, conn).await, d);
            let after_down = introspect_ours(cx, conn, dialect, &[&table], d).await;
            let remaining = schema_diff(&after_down, &restored);
            assert!(
                remaining.is_empty(),
                "{d}: {case}: rollback fixpoint: {:?}",
                remaining.operations
            );
            assert_eq!(count(cx, conn, &quoted_history, d).await, 0);
            expect_outcome(runner.migrate(cx, conn).await, d);
            expect_outcome(runner.rollback(cx, conn).await, d);
        }

        // Generation and allocation transitions remain explicit; their data
        // or allocator state cannot be recovered from a column snapshot.
        for (case, column_name) in [("generated_expression", "doubled"), ("allocator", "id")] {
            let mut requested = restored.clone();
            let column = requested
                .tables
                .get_mut(&table)
                .unwrap()
                .columns
                .iter_mut()
                .find(|column| column.name == column_name)
                .unwrap();
            if case == "generated_expression" {
                column.mysql.as_mut().unwrap().generated =
                    Some("GENERATED ALWAYS AS (qty * 3) STORED".into());
            } else {
                column.auto_increment = false;
            }
            let diff = schema_diff(&restored, &requested);
            assert!(
                matches!(diff.operations.as_slice(), [SchemaOperation::UnsupportedMysqlColumn { column, .. }] if column == column_name)
            );
            let guarded = Migration::from_operations(&diff.operations, &*ddl, case);
            let migration = Migration::new(
                format!("0003_refuse_{case}"),
                case,
                format!("DELETE FROM {quoted};\n{}", guarded.up),
                guarded.down,
            );
            let runner = MigrationRunner::new(vec![migration]).table_name(&history);
            match runner.migrate(cx, conn).await {
                Outcome::Err(error) => assert!(
                    error.to_string().contains("native column-policy change"),
                    "{d}: {case}: {error}"
                ),
                outcome => panic!("{d}: {case}: expected policy refusal, got {outcome:?}"),
            }
            assert_eq!(
                count(cx, conn, &quoted, d).await,
                3,
                "{d}: {case}: rows must survive preflight"
            );
            assert_eq!(
                count(cx, conn, &quoted_history, d).await,
                0,
                "{d}: {case}: refused changes must not enter migration history"
            );
        }
        let unchanged = introspect_ours(cx, conn, dialect, &[&table], d).await;
        assert!(
            schema_diff(&unchanged, &restored).is_empty(),
            "{d}: native definitions must survive every refusal"
        );

        for name in [quoted, quoted_history] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {name}"), &[]).await,
                d,
            );
        }
    }
}

/// Character policies affect referenced keys; checked native changes must
/// install their final definition and validation in the same atomic ALTER.
struct MysqlNativeColumnPolicyConstraints;

impl Scenario for MysqlNativeColumnPolicyConstraints {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let parent = unique_table("e2e_policy_parent");
        let moved_parent = unique_table("e2e_policy_moved");
        let child = unique_table("e2e_policy_child");
        let checked = unique_table("e2e_policy_checked");
        let history = unique_table("e2e_policy_history");
        let q = |name: &str| dialect.quote_identifier(name);
        let foreign_key = unique_table("e2e_policy_fk");
        let check_name = unique_table("e2e_policy_check");
        for sql in [
            format!(
                "CREATE TABLE {} (code VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY)",
                q(&parent)
            ),
            format!(
                "CREATE TABLE {} (id INT NOT NULL PRIMARY KEY, code VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, CONSTRAINT {} FOREIGN KEY (code) REFERENCES {}(code) ON UPDATE CASCADE ON DELETE RESTRICT)",
                q(&child),
                q(&foreign_key),
                q(&parent)
            ),
            format!("INSERT INTO {} VALUES ('alpha')", q(&parent)),
            format!("INSERT INTO {} VALUES (1, 'alpha')", q(&child)),
            format!(
                "CREATE TABLE {} (qty INT NOT NULL, code VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'alpha' COMMENT 'owner''s code', CONSTRAINT {} CHECK (length(code) > 0))",
                q(&checked),
                q(&check_name)
            ),
            format!("INSERT INTO {} VALUES (1, 'alpha')", q(&checked)),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        let ddl = generator_for_dialect(dialect);
        let original = introspect_ours(cx, conn, dialect, &[&parent, &child], d).await;
        let mut desired = original.clone();
        for table in desired.tables.values_mut() {
            let column = table
                .columns
                .iter_mut()
                .find(|column| column.name == "code")
                .unwrap();
            column.mysql.as_mut().unwrap().collation = Some("utf8mb4_general_ci".into());
            column.comment = Some("linked owner's code".into());
        }
        let mut renamed = desired.tables.remove(&parent).unwrap();
        renamed.name.clone_from(&moved_parent);
        desired.tables.insert(moved_parent.clone(), renamed);
        for fk in &mut desired.tables.get_mut(&child).unwrap().foreign_keys {
            fk.foreign_table.clone_from(&moved_parent);
        }
        let diff = schema_diff(&original, &desired);
        assert_eq!(
            diff.operations
                .iter()
                .filter(|op| matches!(op, SchemaOperation::AlterMysqlColumn { .. }))
                .count(),
            2
        );
        assert!(diff.operations.iter().any(|op| matches!(op, SchemaOperation::RenameTable { from, to } if from == &parent && to == &moved_parent)));
        let mut migration = Migration::from_operations(
            &diff.operations,
            &*ddl,
            "change linked character policies and rename parent",
        );
        migration.id = "0001_linked_policy".into();
        assert_eq!(migration.up.matches("MODIFY COLUMN").count(), 2);
        assert!(migration.up.contains("DROP FOREIGN KEY"));
        assert!(!migration.up.contains("FOREIGN_KEY_CHECKS"));
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        let applied = introspect_ours(cx, conn, dialect, &[&moved_parent, &child], d).await;
        let remaining = schema_diff(&applied, &desired);
        assert!(
            remaining.is_empty(),
            "{d}: linked policy fixpoint: {:?}",
            remaining.operations
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {} SET code='ALPHA' WHERE id=1", q(&child)),
                &[],
            )
            .await,
            "new parent and child collation must agree",
        );
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!("INSERT INTO {} VALUES (2, 'orphan')", q(&child)),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: FK must be restored after native policy changes"
        );
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!("INSERT INTO {} VALUES ('ALPHA')", q(&moved_parent)),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: changed primary-key comparison semantics"
        );
        expect_outcome(
            conn.execute(
                cx,
                &format!("UPDATE {} SET code='alpha' WHERE id=1", q(&child)),
                &[],
            )
            .await,
            d,
        );
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = introspect_ours(cx, conn, dialect, &[&parent, &child], d).await;
        let remaining = schema_diff(&restored, &original);
        assert!(
            remaining.is_empty(),
            "{d}: linked policy rollback: {:?}",
            remaining.operations
        );
        assert!(
            matches!(
                conn.execute(
                    cx,
                    &format!("UPDATE {} SET code='ALPHA' WHERE id=1", q(&child)),
                    &[]
                )
                .await,
                Outcome::Err(_)
            ),
            "{d}: binary FK comparison must return on rollback"
        );
        assert_eq!(count(cx, conn, &q(&history), d).await, 0);

        // Quoted comments/defaults are stable with NO_BACKSLASH_ESCAPES too.
        expect_outcome(
            conn.execute(cx, "SET @mysql_policy_sql_mode = @@SESSION.sql_mode", &[])
                .await,
            d,
        );
        expect_outcome(conn.execute(cx, "SET SESSION sql_mode = CONCAT_WS(',', NULLIF(@mysql_policy_sql_mode, ''), 'NO_BACKSLASH_ESCAPES')", &[]).await, d);
        let original = introspect_ours(cx, conn, dialect, &[&checked], d).await;
        let mut desired = original.clone();
        let table = desired.tables.get_mut(&checked).unwrap();
        let column = table
            .columns
            .iter_mut()
            .find(|column| column.name == "code")
            .unwrap();
        column.sql_type = "VARCHAR(40)".into();
        column.nullable = true;
        column.default = Some("'ready'".into());
        column.comment = Some("owner's revised code".into());
        let policy = column.mysql.as_mut().unwrap();
        policy.collation = Some("utf8mb4_general_ci".into());
        policy.invisible = true;
        table.check_constraints[0].expression = "length(code) > 0 AND qty >= 5".into();
        let diff = schema_diff(&original, &desired);
        let up = ddl.generate_all(&diff.operations);
        assert_eq!(
            up.len(),
            1,
            "{d}: checked native policy requires one atomic ALTER: {up:?}"
        );
        assert_eq!(up[0].matches("MODIFY COLUMN").count(), 1);
        let mut migration = Migration::from_operations(
            &diff.operations,
            &*ddl,
            "change checked native policy atomically",
        );
        migration.id = "0002_checked_policy".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        assert!(
            matches!(runner.migrate(cx, conn).await, Outcome::Err(_)),
            "{d}: existing qty=1 must reject the entire ALTER"
        );
        let failed = introspect_ours(cx, conn, dialect, &[&checked], d).await;
        assert!(
            schema_diff(&failed, &original).is_empty(),
            "{d}: rejected validation must preserve the original complete definition"
        );
        assert_eq!(count(cx, conn, &q(&checked), d).await, 1);
        assert_eq!(count(cx, conn, &q(&history), d).await, 0);
        assert!(
            matches!(
                conn.execute(cx, &format!("UPDATE {} SET code=''", q(&checked)), &[])
                    .await,
                Outcome::Err(_)
            ),
            "{d}: failed ALTER must retain the old check"
        );
        expect_outcome(
            conn.execute(cx, &format!("UPDATE {} SET qty=7", q(&checked)), &[])
                .await,
            d,
        );
        expect_outcome(runner.migrate(cx, conn).await, d);
        let applied = introspect_ours(cx, conn, dialect, &[&checked], d).await;
        let remaining = schema_diff(&applied, &desired);
        assert!(
            remaining.is_empty(),
            "{d}: checked policy fixpoint: {:?}",
            remaining.operations
        );
        assert!(
            matches!(
                conn.execute(cx, &format!("UPDATE {} SET qty=1", q(&checked)), &[])
                    .await,
                Outcome::Err(_)
            ),
            "{d}: new check must enforce its final definition"
        );
        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT * FROM {}", q(&checked)), &[])
                .await,
            d,
        );
        assert!(!rows[0].column_names().any(|name| name == "code"));
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = introspect_ours(cx, conn, dialect, &[&checked], d).await;
        let remaining = schema_diff(&restored, &original);
        assert!(
            remaining.is_empty(),
            "{d}: checked policy rollback: {:?}",
            remaining.operations
        );
        expect_outcome(
            conn.execute(cx, &format!("UPDATE {} SET qty=1", q(&checked)), &[])
                .await,
            d,
        );
        assert!(matches!(
            conn.execute(cx, &format!("UPDATE {} SET code=''", q(&checked)), &[])
                .await,
            Outcome::Err(_)
        ));
        let rows = expect_outcome(
            conn.query(cx, &format!("SELECT * FROM {}", q(&checked)), &[])
                .await,
            d,
        );
        assert_eq!(rows[0].get_named::<String>("code").unwrap(), "alpha");
        expect_outcome(
            conn.execute(cx, "SET SESSION sql_mode = @mysql_policy_sql_mode", &[])
                .await,
            d,
        );
        for name in [&child, &parent, &checked, &history] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {}", q(name)), &[])
                    .await,
                d,
            );
        }
    }
}

/// Exercise native secondary indexes through the actual introspector, diff,
/// migration runner and inverse operations on both MySQL and MariaDB.
struct MysqlNativeIndexLifecycle;

async fn mysql_native_index_schema<C: Connection>(
    cx: &Cx,
    conn: &C,
    tables: &[String],
    label: &str,
) -> DatabaseSchema {
    let mut schema = DatabaseSchema::new(Dialect::Mysql);
    for table in tables {
        let info = expect_outcome(
            Introspector::new(Dialect::Mysql)
                .table_info(cx, conn, table)
                .await,
            label,
        );
        schema.tables.insert(table.clone(), info);
    }
    schema
}

async fn assert_mysql_native_index_membership<C: Connection>(
    cx: &Cx,
    conn: &C,
    table: &str,
    memory: &str,
    label: &str,
) {
    assert!(
        matches!(
            conn.execute(cx, &format!(
                "INSERT INTO {table} VALUES (20, 1, 'keep-two', 'duplicate prefix', ST_GeomFromText('POINT(3 4)'))"
            ), &[]).await,
            Outcome::Err(_)
        ),
        "{label}: a unique prefix still enforces uniqueness while invisible/ignored"
    );
    assert!(
        matches!(
            conn.execute(
                cx,
                &format!("INSERT INTO {memory} VALUES (20, 3, 'same')"),
                &[]
            )
            .await,
            Outcome::Err(_)
        ),
        "{label}: the unique HASH index must retain uniqueness"
    );
    let fulltext = expect_outcome(
        conn.query(cx, &format!(
            "SELECT COUNT(*) AS n FROM {table} WHERE MATCH(body) AGAINST ('orbital' IN BOOLEAN MODE)"
        ), &[]).await,
        label,
    );
    assert_eq!(
        fulltext[0].get_named::<i64>("n").unwrap(),
        1,
        "{label}: full-text membership"
    );
    let spatial = expect_outcome(
        conn.query(cx, &format!(
            "SELECT COUNT(*) AS n FROM {table} WHERE MBRContains(ST_GeomFromText('POLYGON((0 0,0 10,10 10,10 0,0 0))'), location)"
        ), &[]).await,
        label,
    );
    assert_eq!(
        spatial[0].get_named::<i64>("n").unwrap(),
        2,
        "{label}: spatial membership"
    );
}

impl Scenario for MysqlNativeIndexLifecycle {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = Dialect::Mysql;
        let q = |name: &str| dialect.quote_identifier(name);
        let environment = expect_outcome(
            conn.query(
                cx,
                "SELECT DATABASE() AS database_name, VERSION() AS server_version",
                &[],
            )
            .await,
            d,
        );
        let database = environment[0].get_named::<String>("database_name").unwrap();
        let maria = environment[0]
            .get_named::<String>("server_version")
            .unwrap()
            .contains("MariaDB");
        let visibility = if maria { "IGNORED" } else { "INVISIBLE" };
        let table = format!("{}.{}", q(&database), q(&unique_table("e2e_native_keys")));
        let memory = format!("{}.{}", q(&database), q(&unique_table("e2e_hash_keys")));
        let tables = [table.clone(), memory.clone()];
        let history = unique_table("e2e_native_key_history");
        let prefix_name = "prefix`(code),tenant";
        for sql in [
            format!(
                "CREATE TABLE {table} (
                    id INT NOT NULL PRIMARY KEY,
                    tenant INT NOT NULL,
                    code VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
                    body TEXT NOT NULL,
                    location POINT NOT NULL,
                    UNIQUE KEY plain_pair (id, tenant)
                ) ENGINE=InnoDB"
            ),
            format!(
                "CREATE UNIQUE INDEX {} ON {table} (code(4) DESC, tenant)
                 COMMENT 'owner''s, prefix' {visibility}",
                q(prefix_name)
            ),
            format!("CREATE INDEX plain_columns ON {table} (tenant, code)"),
            format!(
                "CREATE FULLTEXT INDEX document_words ON {table} (body) COMMENT 'document words'"
            ),
            format!(
                "CREATE SPATIAL INDEX location_bounds ON {table} (location) COMMENT 'bounding boxes'"
            ),
            format!(
                "CREATE TABLE {memory} (
                    id INT NOT NULL,
                    tenant INT NOT NULL,
                    code VARCHAR(64) NOT NULL,
                    PRIMARY KEY (id) USING BTREE,
                    KEY by_tenant_hash (tenant) USING HASH,
                    UNIQUE KEY unique_code_hash (code) USING HASH,
                    KEY by_tenant_tree (tenant) USING BTREE
                ) ENGINE=MEMORY"
            ),
            format!(
                "INSERT INTO {table} VALUES
                 (1, 1, 'keep-one', 'orbital comet', ST_GeomFromText('POINT(1 2)')),
                 (2, 2, 'keep-other', 'asteroid field', ST_GeomFromText('POINT(8 9)'))"
            ),
            format!("INSERT INTO {memory} VALUES (1, 1, 'same'), (2, 2, 'different')"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, &format!("{d}: {sql}"));
        }
        if !maria {
            expect_outcome(
                conn.execute(cx, &format!(
                    "CREATE INDEX folded_code ON {table} ((lower(code)) DESC) COMMENT 'functional key'"
                ), &[]).await,
                d,
            );
        }
        let original = mysql_native_index_schema(cx, conn, &tables, d).await;
        let captured = &original.tables[&table];
        let prefix = captured
            .indexes
            .iter()
            .find(|index| index.name == prefix_name)
            .unwrap();
        assert!(prefix.unique);
        assert_eq!(prefix.columns, ["code", "tenant"]);
        let terms = &prefix.native_terms.as_ref().unwrap().sql;
        for clause in ["(4) DESC", "COMMENT 'owner''s, prefix'", visibility] {
            assert!(terms.contains(clause), "{d}: missing {clause}: {terms}");
        }
        assert_eq!(
            captured.unique_constraints.len(),
            1,
            "{d}: only the plain UNIQUE becomes a constraint"
        );
        assert_eq!(
            captured.unique_constraints[0].name.as_deref(),
            Some("plain_pair")
        );
        assert!(
            captured
                .indexes
                .iter()
                .find(|index| index.name == "plain_columns")
                .unwrap()
                .native_terms
                .is_none()
        );
        if !maria {
            let functional = captured
                .indexes
                .iter()
                .find(|index| index.name == "folded_code")
                .unwrap();
            assert!(
                functional.columns.is_empty(),
                "{d}: an expression-only index must survive"
            );
            assert!(
                functional
                    .native_terms
                    .as_ref()
                    .unwrap()
                    .sql
                    .contains("lower(")
            );
        }
        let hash_unique = original.tables[&memory]
            .indexes
            .iter()
            .find(|index| index.name == "unique_code_hash")
            .unwrap();
        assert!(hash_unique.unique);
        assert_eq!(hash_unique.index_type.as_deref(), Some("HASH"));
        assert!(
            original.tables[&memory].unique_constraints.is_empty(),
            "{d}: HASH uniqueness cannot become a plain constraint"
        );
        assert_mysql_native_index_membership(cx, conn, &table, &memory, d).await;

        // Each native attribute independently causes an actual replacement.
        for change in ["prefix", "order", "visibility", "comment", "method"] {
            let mut alternative = original.clone();
            let (target_table, name) = if change == "method" {
                (&memory, "by_tenant_hash")
            } else {
                (&table, prefix_name)
            };
            let target = alternative
                .tables
                .get_mut(target_table)
                .unwrap()
                .indexes
                .iter_mut()
                .find(|index| index.name == name)
                .unwrap();
            if change == "method" {
                target.index_type = Some("BTREE".into());
            } else {
                let sql = &mut target.native_terms.as_mut().unwrap().sql;
                *sql = match change {
                    "prefix" => sql.replacen("(4)", "(6)", 1),
                    "order" => sql.replacen(" DESC", "", 1),
                    "visibility" => sql.replacen(&format!(" {visibility}"), "", 1),
                    "comment" => sql.replacen("owner''s, prefix", "changed comment", 1),
                    _ => unreachable!(),
                };
            }
            let difference = schema_diff(&original, &alternative);
            assert!(
                matches!(difference.operations.as_slice(), [
                    SchemaOperation::DropIndex { name: removed, index: Some(_), .. },
                    SchemaOperation::CreateIndex { index, .. },
                ] if removed == name && index.name == name),
                "{d}: {change} must replace exactly one index: {:?}",
                difference.operations,
            );
        }
        let mut without_indexes = original.clone();
        for table in without_indexes.tables.values_mut() {
            table.indexes.retain(|index| index.primary);
        }
        let removal = schema_diff(&original, &without_indexes);
        assert_eq!(removal.operations.len(), if maria { 7 } else { 8 });
        assert!(
            removal
                .operations
                .iter()
                .all(|op| matches!(op, SchemaOperation::DropIndex { index: Some(_), .. }))
        );
        let ddl = generator_for_dialect(dialect);
        let mut migration =
            Migration::from_operations(&removal.operations, &*ddl, "remove native MySQL indexes");
        migration.id = "0001_mysql_native_index_removal".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        let removed = mysql_native_index_schema(cx, conn, &tables, d).await;
        assert!(
            schema_diff(&removed, &without_indexes).is_empty(),
            "{d}: removal fixpoint"
        );
        for sql in [
            format!(
                "INSERT INTO {table} VALUES (20, 1, 'keep-two', 'without index', ST_GeomFromText('POINT(3 4)'))"
            ),
            format!("INSERT INTO {memory} VALUES (20, 3, 'same')"),
            format!("DELETE FROM {table} WHERE id=20"),
            format!("DELETE FROM {memory} WHERE id=20"),
        ] {
            expect_outcome(conn.execute(cx, &sql, &[]).await, d);
        }
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = mysql_native_index_schema(cx, conn, &tables, d).await;
        let difference = schema_diff(&restored, &original);
        assert!(
            difference.is_empty(),
            "{d}: native index rollback fixpoint: {:?}",
            difference.operations
        );
        assert_mysql_native_index_membership(cx, conn, &table, &memory, "restored native indexes")
            .await;

        // Removing tenant from the unique key conflicts with the two existing
        // "keep" prefixes. Failure must preserve the old index in one native
        // ALTER, because separate MySQL DDL statements cannot be rolled back.
        let mut conflicting = original.clone();
        let target = conflicting
            .tables
            .get_mut(&table)
            .unwrap()
            .indexes
            .iter_mut()
            .find(|index| index.name == prefix_name)
            .unwrap();
        target.columns = vec!["code".into()];
        target.native_terms.as_mut().unwrap().sql = format!("({}(4))", q("code"));
        let rejected = schema_diff(&restored, &conflicting);
        let mut migration = Migration::from_operations(
            &rejected.operations,
            &*ddl,
            "reject conflicting native unique index",
        );
        migration.id = "0002_mysql_invalid_index_replacement".into();
        let rejected_runner = MigrationRunner::new(vec![migration]).table_name(&history);
        assert!(
            matches!(rejected_runner.migrate(cx, conn).await, Outcome::Err(_)),
            "{d}: stricter uniqueness must reject existing duplicate prefixes"
        );
        let after_failure = mysql_native_index_schema(cx, conn, &tables, d).await;
        let difference = schema_diff(&after_failure, &original);
        assert!(
            difference.is_empty(),
            "{d}: failed replacement must retain original index: {:?}",
            difference.operations
        );
        assert_eq!(
            count(cx, conn, &q(&history), d).await,
            0,
            "{d}: a failed index replacement must not advance migration history"
        );
        assert_mysql_native_index_membership(
            cx,
            conn,
            &table,
            &memory,
            "failed native index replacement",
        )
        .await;

        let mut changed = original.clone();
        let target = changed
            .tables
            .get_mut(&table)
            .unwrap()
            .indexes
            .iter_mut()
            .find(|index| index.name == prefix_name)
            .unwrap();
        let sql = &mut target.native_terms.as_mut().unwrap().sql;
        *sql = sql
            .replacen("(4)", "(6)", 1)
            .replacen(&format!(" {visibility}"), "", 1);
        changed
            .tables
            .get_mut(&memory)
            .unwrap()
            .indexes
            .iter_mut()
            .find(|index| index.name == "by_tenant_hash")
            .unwrap()
            .index_type = Some("BTREE".into());
        let replacement = schema_diff(&restored, &changed);
        assert_eq!(replacement.operations.len(), 4);
        let mut migration = Migration::from_operations(
            &replacement.operations,
            &*ddl,
            "change native MySQL index behavior",
        );
        migration.id = "0003_mysql_native_index_replacement".into();
        let runner = MigrationRunner::new(vec![migration]).table_name(&history);
        expect_outcome(runner.migrate(cx, conn).await, d);
        let replaced = mysql_native_index_schema(cx, conn, &tables, d).await;
        let difference = schema_diff(&replaced, &changed);
        assert!(
            difference.is_empty(),
            "{d}: replacement fixpoint: {:?}",
            difference.operations
        );
        expect_outcome(
            conn.execute(cx, &format!(
                "INSERT INTO {table} VALUES (20, 1, 'keep-two', 'longer unique prefix', ST_GeomFromText('POINT(3 4)'))"
            ), &[]).await,
            "six-character prefixes must distinguish keep-one from keep-two",
        );
        expect_outcome(
            conn.execute(cx, &format!("DELETE FROM {table} WHERE id=20"), &[])
                .await,
            d,
        );
        expect_outcome(runner.rollback(cx, conn).await, d);
        let restored = mysql_native_index_schema(cx, conn, &tables, d).await;
        assert!(
            schema_diff(&restored, &original).is_empty(),
            "{d}: replacement rollback fixpoint"
        );
        assert_mysql_native_index_membership(
            cx,
            conn,
            &table,
            &memory,
            "rolled-back index replacements",
        )
        .await;
        assert_eq!(count(cx, conn, &table, d).await, 2);
        assert_eq!(count(cx, conn, &memory, d).await, 2);
        for name in [table, memory, q(&history)] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {name}"), &[]).await,
                d,
            );
        }
    }
}

#[test]
fn mysql_native_indexes_preserve_semantics_and_rollback() {
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Mysql)
        .collect();
    if drivers.is_empty() {
        eprintln!(
            "sqlmodel-e2e: native MySQL index scenario requires SQLMODEL_TEST_MYSQL_URL or SQLMODEL_TEST_MARIADB_URL"
        );
        return;
    }
    run_on_drivers(&Cx::for_testing(), &drivers, &MysqlNativeIndexLifecycle);
}

#[test]
fn postgres_native_indexes_preserve_semantics_and_rollback() {
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Postgres)
        .collect();
    if drivers.is_empty() {
        eprintln!(
            "sqlmodel-e2e: PostgreSQL native index scenario requires SQLMODEL_TEST_POSTGRES_URL"
        );
        return;
    }
    run_on_drivers(&Cx::for_testing(), &drivers, &PostgresNativeIndexLifecycle);
    run_on_drivers(&Cx::for_testing(), &drivers, &PostgresNativeColumnPolicies);
}

#[test]
fn mysql_column_modifications_preserve_native_attributes_and_rollback() {
    let drivers: Vec<_> = DriverUnderTest::available()
        .into_iter()
        .filter(|driver| driver.dialect() == Dialect::Mysql)
        .collect();
    if drivers.is_empty() {
        eprintln!(
            "sqlmodel-e2e: complete MySQL column migration scenario requires SQLMODEL_TEST_MYSQL_URL or SQLMODEL_TEST_MARIADB_URL"
        );
        return;
    }
    run_on_drivers(&Cx::for_testing(), &drivers, &MysqlCompleteColumnMigrations);
    run_on_drivers(
        &Cx::for_testing(),
        &drivers,
        &MysqlNativeColumnPolicyConstraints,
    );
}
