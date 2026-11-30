//! Every query-builder *operation* executed on every driver: upserts, bulk
//! inserts, RETURNING, eager loading, the explicit `Join` builder, typed
//! subqueries, UPDATE/DELETE with subquery predicates, and raw projections.
//! `expressions.rs` proves the WHERE vocabulary; this file proves the
//! statements around it. Anything a driver cannot do is reported as skipped
//! with the reason, never passed silently.
//!
//! The unit tests pin the SQL text these builders render; this file proves the
//! databases accept that SQL and that the ORM maps the results back correctly.

use asupersync::Cx;
use sqlmodel::prelude::*;
use sqlmodel::{DeleteBuilder, SchemaBuilder, Select, UpdateBuilder};
use sqlmodel_core::{Lazy, RelatedMany};
use sqlmodel_e2e::{DriverUnderTest, Scenario, expect_outcome, run_on_every_driver};

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_teams")]
struct Team {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(unique)]
    name: String,
    /// One-to-many, hydrated by `all_eager`.
    #[sqlmodel(relationship(model = "Player", foreign_key = "team_id"))]
    players: RelatedMany<Player>,
    #[sqlmodel(relationship(model = "TeamBadge", foreign_key = "team_id"))]
    badges: RelatedMany<TeamBadge>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_players")]
struct Player {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    score: i32,
    /// Nullable so a LEFT JOIN with no parent is part of the corpus.
    #[sqlmodel(nullable, foreign_key = "e2e_ops_teams.id")]
    team_id: Option<i64>,
    /// Many-to-one, hydrated by `all_eager`.
    #[sqlmodel(relationship(model = "Team", foreign_key = "team_id"))]
    team: Lazy<Team>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_team_badges")]
struct TeamBadge {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(foreign_key = "e2e_ops_teams.id")]
    team_id: i64,
}

const TEAMS: &str = <Team as Model>::TABLE_NAME;
const PLAYERS: &str = <Player as Model>::TABLE_NAME;
const BADGES: &str = <TeamBadge as Model>::TABLE_NAME;

fn team(id: i64, name: &str) -> Team {
    Team {
        id,
        name: name.into(),
        players: RelatedMany::new("team_id"),
        badges: RelatedMany::new("team_id"),
    }
}

/// Players 1..=99 rotate through teams 1, 2, 3; player 100 has no team.
fn player(id: i64) -> Player {
    let team_id = (id <= 99).then_some((id - 1) % 3 + 1);
    Player {
        id,
        name: format!("player-{id}"),
        score: i32::try_from(id).expect("small id"),
        team_id,
        team: Lazy::empty(),
    }
}

async fn team_name<C: Connection>(cx: &Cx, conn: &C, id: i64, label: &str) -> String {
    expect_outcome(
        select!(Team)
            .filter(Expr::col("id").eq(id))
            .one(cx, conn)
            .await,
        label,
    )
    .name
}

async fn count<C: Connection>(cx: &Cx, conn: &C, query: Select<Player>, label: &str) -> u64 {
    expect_outcome(query.count(cx, conn).await, label)
}

/// The ids `query` produces, ordered by the players' own id column.
async fn player_ids<C: Connection>(
    cx: &Cx,
    conn: &C,
    query: Select<Player>,
    label: &str,
) -> Vec<i64> {
    expect_outcome(
        query
            .order_by(Expr::qualified(PLAYERS, "id").asc())
            .all(cx, conn)
            .await,
        label,
    )
    .into_iter()
    .map(|p| p.id)
    .collect()
}

/// `SELECT id FROM teams WHERE name = ?` as a typed subquery.
fn team_ids_named(name: &str) -> sqlmodel::SelectQuery {
    select!(Team)
        .columns(&["id"])
        .filter(Expr::col("name").eq(name))
        .into_query()
}

fn assert_complete_eager_teams(teams: &[Team], expected: &[i64], label: &str) {
    assert_eq!(
        teams.iter().map(|team| team.id).collect::<Vec<_>>(),
        expected,
        "{label}"
    );
    for team in teams {
        assert!(
            team.players.is_loaded(),
            "{label}: team {} players not loaded",
            team.id
        );
        let mut actual: Vec<_> = team.players.iter().map(|player| player.id).collect();
        actual.sort_unstable();
        let expected_players: Vec<_> = (1..=99).filter(|id| (id - 1) % 3 + 1 == team.id).collect();
        assert_eq!(
            actual, expected_players,
            "{label}: team {} incomplete players",
            team.id
        );
        assert!(
            team.players
                .iter()
                .all(|player| player.team_id == Some(team.id)),
            "{label}: team {} received another team's player",
            team.id
        );
    }
}

struct Operations;

impl Scenario for Operations {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        for table in [BADGES, PLAYERS, TEAMS] {
            let quoted = dialect.quote_identifier(table);
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {quoted}"), &[])
                    .await,
                &format!("{d}: drop stale {table}"),
            );
        }
        for stmt in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<Team>()
            .create_table::<Player>()
            .create_table::<TeamBadge>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &stmt, &[]).await,
                &format!("{d}: ddl `{stmt}`"),
            );
        }
        for t in [team(1, "red"), team(2, "blue"), team(3, "green")] {
            expect_outcome(
                insert!(&t).execute(cx, conn).await,
                &format!("{d}: seed team {}", t.id),
            );
        }

        // ---- Upserts -------------------------------------------------------
        // Conflict on the primary key, update the named column.
        expect_outcome(
            insert!(&team(1, "crimson"))
                .on_conflict_do_update(&["name"])
                .execute(cx, conn)
                .await,
            &format!("{d}: upsert do update"),
        );
        assert_eq!(
            team_name(cx, conn, 1, "after upsert").await,
            "crimson",
            "{d}"
        );
        // Conflict on the primary key, keep the existing row.
        expect_outcome(
            insert!(&team(1, "ignored"))
                .on_conflict_do_nothing()
                .execute(cx, conn)
                .await,
            &format!("{d}: upsert do nothing"),
        );
        assert_eq!(
            team_name(cx, conn, 1, "after do nothing").await,
            "crimson",
            "{d}"
        );
        // Conflict on a UNIQUE column named as the target: no new row.
        expect_outcome(
            insert!(&team(9, "crimson"))
                .on_conflict_target_do_update(&["name"], &["name"])
                .execute(cx, conn)
                .await,
            &format!("{d}: upsert on unique target"),
        );
        let teams = expect_outcome(
            select!(Team)
                .order_by(Expr::col("id").asc())
                .all(cx, conn)
                .await,
            &format!("{d}: teams after unique-target upsert"),
        );
        assert_eq!(
            teams.iter().map(|t| t.id).collect::<Vec<_>>(),
            [1, 2, 3],
            "{d}: unique-target upsert must not add a row"
        );
        // Bulk upsert: one existing key updated, one new key inserted.
        expect_outcome(
            insert_many!(&[team(2, "navy"), team(4, "gold")])
                .on_conflict_do_update(&["name"])
                .execute(cx, conn)
                .await,
            &format!("{d}: bulk upsert"),
        );
        assert_eq!(
            team_name(cx, conn, 2, "bulk upsert existing").await,
            "navy",
            "{d}"
        );
        assert_eq!(
            team_name(cx, conn, 4, "bulk upsert new").await,
            "gold",
            "{d}"
        );
        expect_outcome(
            insert_many!(&[team(3, "ignored"), team(4, "ignored")])
                .on_conflict_do_nothing()
                .execute(cx, conn)
                .await,
            &format!("{d}: bulk do nothing"),
        );
        assert_eq!(
            team_name(cx, conn, 3, "bulk do nothing").await,
            "green",
            "{d}"
        );

        // ---- Bulk insert ---------------------------------------------------
        let players: Vec<Player> = (1..=100).map(player).collect();
        let inserted = expect_outcome(
            insert_many!(&players).execute(cx, conn).await,
            &format!("{d}: bulk insert"),
        );
        assert_eq!(inserted, 100, "{d}: bulk insert affected rows");
        assert_eq!(
            count(cx, conn, select!(Player), "count players").await,
            100,
            "{d}"
        );
        for id in 1..=6 {
            let badge = TeamBadge {
                id,
                team_id: (id - 1) / 2 + 1,
            };
            expect_outcome(
                insert!(&badge).execute(cx, conn).await,
                &format!("{d}: seed badge {id}"),
            );
        }

        // ---- RETURNING -----------------------------------------------------
        if driver.supports_returning() {
            let row = expect_outcome(
                insert!(&player(101))
                    .returning()
                    .execute_returning(cx, conn)
                    .await,
                &format!("{d}: insert returning"),
            )
            .unwrap_or_else(|| panic!("{d}: insert RETURNING produced no row"));
            assert_eq!(
                row.get_named::<String>("name").unwrap(),
                "player-101",
                "{d}"
            );
            assert_eq!(row.get_named::<i64>("score").unwrap(), 101, "{d}");

            let rows = expect_outcome(
                UpdateBuilder::<Player>::empty()
                    .set("score", 1000)
                    .filter(Expr::col("id").eq(101))
                    .returning()
                    .execute_returning(cx, conn)
                    .await,
                &format!("{d}: update returning"),
            );
            assert_eq!(rows.len(), 1, "{d}");
            assert_eq!(rows[0].get_named::<i64>("score").unwrap(), 1000, "{d}");

            let rows = expect_outcome(
                DeleteBuilder::<Player>::new()
                    .filter(Expr::col("id").eq(101))
                    .returning()
                    .execute_returning(cx, conn)
                    .await,
                &format!("{d}: delete returning"),
            );
            assert_eq!(rows.len(), 1, "{d}");
            assert_eq!(
                rows[0].get_named::<String>("name").unwrap(),
                "player-101",
                "{d}"
            );
        } else {
            // MySQL has no RETURNING; `execute_returning` re-reads the rows by
            // primary key instead (see the CHANGELOG entry that added it).
            let row = expect_outcome(
                insert!(&player(101))
                    .returning()
                    .execute_returning(cx, conn)
                    .await,
                &format!("{d}: insert returning (re-select fallback)"),
            )
            .unwrap_or_else(|| panic!("{d}: insert RETURNING fallback produced no row"));
            assert_eq!(
                row.get_named::<String>("name").unwrap(),
                "player-101",
                "{d}"
            );
            let rows = expect_outcome(
                UpdateBuilder::<Player>::empty()
                    .set("score", 1000)
                    .filter(Expr::col("id").eq(101))
                    .returning()
                    .execute_returning(cx, conn)
                    .await,
                &format!("{d}: update returning (re-select fallback)"),
            );
            assert_eq!(rows.len(), 1, "{d}");
            assert_eq!(rows[0].get_named::<i64>("score").unwrap(), 1000, "{d}");
            let rows = expect_outcome(
                DeleteBuilder::<Player>::new()
                    .filter(Expr::col("id").eq(101))
                    .returning()
                    .execute_returning(cx, conn)
                    .await,
                &format!("{d}: delete returning (re-select fallback)"),
            );
            assert_eq!(rows.len(), 1, "{d}");
            assert_eq!(
                rows[0].get_named::<String>("name").unwrap(),
                "player-101",
                "{d}"
            );
        }
        assert_eq!(
            count(cx, conn, select!(Player), "after returning").await,
            100,
            "{d}"
        );

        // ---- Eager loading -------------------------------------------------
        // Many-to-one: players come back with their team loaded; the player
        // without a team is loaded-as-None, not left unloaded.
        let players = expect_outcome(
            select!(Player)
                .eager(EagerLoader::new().include("team"))
                .filter(Expr::qualified(PLAYERS, "id").in_list(vec![1, 2, 3, 100]))
                .order_by(Expr::qualified(PLAYERS, "id").asc())
                .all_eager(cx, conn)
                .await,
            &format!("{d}: eager many-to-one"),
        );
        assert_eq!(
            players.iter().map(|p| p.id).collect::<Vec<_>>(),
            [1, 2, 3, 100],
            "{d}"
        );
        for (p, expected) in players.iter().zip(["crimson", "navy", "green"]) {
            assert!(p.team.is_loaded(), "{d}: player {} team not loaded", p.id);
            assert_eq!(
                p.team.get().map(|t| t.name.as_str()),
                Some(expected),
                "{d}: player {} team",
                p.id
            );
        }
        let orphan = &players[3];
        assert!(
            orphan.team.is_loaded(),
            "{d}: orphan must be loaded-as-None"
        );
        assert!(orphan.team.get().is_none(), "{d}: orphan has no team");

        // One-to-many: one Team per row despite the fan-out, with its players.
        let teams = expect_outcome(
            select!(Team)
                .eager(EagerLoader::new().include("players"))
                .order_by(Expr::qualified(TEAMS, "id").asc())
                .all_eager(cx, conn)
                .await,
            &format!("{d}: eager one-to-many"),
        );
        assert_eq!(
            teams.iter().map(|t| t.id).collect::<Vec<_>>(),
            [1, 2, 3, 4],
            "{d}: eager result is deduplicated"
        );
        for t in &teams {
            assert!(
                t.players.is_loaded(),
                "{d}: team {} players not loaded",
                t.id
            );
            let expected_len = if t.id == 4 { 0 } else { 33 };
            assert_eq!(t.players.len(), expected_len, "{d}: team {} players", t.id);
            assert!(
                t.players.iter().all(|p| p.team_id == Some(t.id)),
                "{d}: team {} got another team's players",
                t.id
            );
        }

        // Pagination counts parents, even when a single parent fans out to
        // more joined rows than the requested page size. The empty team is
        // retained, and every returned relationship is completely loaded.
        for (limit, offset, expected) in [
            (Some(2), 0, vec![1, 2]),
            (Some(2), 1, vec![2, 3]),
            (Some(1), 2, vec![3]),
            (Some(2), 3, vec![4]),
            (Some(0), 0, vec![]),
            (Some(2), 99, vec![]),
            (None, 1, vec![2, 3, 4]),
            (None, 0, vec![1, 2, 3, 4]),
        ] {
            let mut query = select!(Team)
                .eager(EagerLoader::new().include("players"))
                .order_by(Expr::qualified(TEAMS, "id").asc())
                .offset(offset);
            if let Some(limit) = limit {
                query = query.limit(limit);
            }
            let label = format!("{d}: eager page limit={limit:?} offset={offset}");
            let page = expect_outcome(query.all_eager(cx, conn).await, &label);
            assert_complete_eager_teams(&page, &expected, &label);
        }

        // A bound sort expression is projected before WHERE bindings and is
        // reused by the page and final hydration order without rebinding.
        let page = expect_outcome(
            select!(Team)
                .eager(EagerLoader::new().include("players"))
                .filter(Expr::qualified(TEAMS, "id").le(3))
                .order_by(Expr::qualified(TEAMS, "name").eq("navy").desc())
                .order_by(Expr::qualified(TEAMS, "id").desc())
                .limit(2)
                .offset(1)
                .all_eager(cx, conn)
                .await,
            &format!("{d}: eager bound order"),
        );
        assert_complete_eager_teams(&page, &[3, 1], &format!("{d}: eager bound order"));

        let page = expect_outcome(
            select!(Team)
                .eager(EagerLoader::new().include("players").include("badges"))
                .order_by(Expr::qualified(TEAMS, "id").asc())
                .limit(2)
                .offset(1)
                .all_eager(cx, conn)
                .await,
            &format!("{d}: eager multiple collections"),
        );
        assert_complete_eager_teams(&page, &[2, 3], &format!("{d}: eager multiple collections"));
        for team in page {
            assert!(team.badges.is_loaded(), "{d}: badges not loaded");
            let mut badges: Vec<_> = team.badges.iter().map(|badge| badge.id).collect();
            badges.sort_unstable();
            assert_eq!(
                badges,
                [team.id * 2 - 1, team.id * 2],
                "{d}: incomplete badges"
            );
            assert!(
                team.badges.iter().all(|badge| badge.team_id == team.id),
                "{d}"
            );
        }

        // Both the eager join and an explicit to-many join qualify parents.
        // Neither may truncate hydration or multiply the number of parents
        // consumed by OFFSET. Order by the explicit joined row stays in scope.
        for distinct in [false, true] {
            let mut query = select!(Team)
                .eager(EagerLoader::new().include("players"))
                .join(
                    Join::inner(
                        PLAYERS,
                        Expr::qualified(TEAMS, "id")
                            .eq(Expr::qualified("qualifying_players", "team_id"))
                            .and(Expr::qualified("qualifying_players", "score").ge(90)),
                    )
                    .alias("qualifying_players"),
                )
                .filter(Expr::qualified(PLAYERS, "id").lt(20))
                .order_by(Expr::qualified("qualifying_players", "id").desc())
                .limit(2)
                .offset(1);
            if distinct {
                query = query.distinct();
            }
            let label = format!("{d}: eager qualifying joins distinct={distinct}");
            let page = expect_outcome(query.all_eager(cx, conn).await, &label);
            assert_complete_eager_teams(&page, &[2, 1], &label);
        }

        // GROUP BY/HAVING and aggregate ordering belong to parent selection.
        // Re-applying grouping while hydrating would discard child rows.
        let grouped_key = format!(
            "{}.{}",
            dialect.quote_table(TEAMS),
            dialect.quote_identifier("id")
        );
        let page = expect_outcome(
            select!(Team)
                .eager(EagerLoader::new().include("players"))
                .group_by(&[&grouped_key])
                .having(Expr::qualified(PLAYERS, "id").count().ge(33))
                .order_by(Expr::qualified(PLAYERS, "score").sum().desc())
                .limit(2)
                .offset(1)
                .all_eager(cx, conn)
                .await,
            &format!("{d}: eager grouped page"),
        );
        assert_complete_eager_teams(&page, &[2, 1], &format!("{d}: eager grouped page"));

        // ---- Explicit Join builder -----------------------------------------
        let navy = player_ids(
            cx,
            conn,
            select!(Player)
                .join(Join::inner(
                    TEAMS,
                    Expr::qualified(PLAYERS, "team_id").eq(Expr::qualified(TEAMS, "id")),
                ))
                .filter(Expr::qualified(TEAMS, "name").eq("navy")),
            &format!("{d}: inner join"),
        )
        .await;
        assert_eq!(navy.len(), 33, "{d}: inner join rows");
        assert!(navy.iter().all(|id| (id - 1) % 3 + 1 == 2), "{d}: {navy:?}");
        let with_left_join = player_ids(
            cx,
            conn,
            select!(Player)
                .join(Join::left(
                    TEAMS,
                    Expr::qualified(PLAYERS, "team_id").eq(Expr::qualified(TEAMS, "id")),
                ))
                .filter(Expr::qualified(TEAMS, "id").is_null()),
            &format!("{d}: left join no match"),
        )
        .await;
        assert_eq!(with_left_join, [100], "{d}: LEFT JOIN keeps the orphan");

        // ---- Subqueries ----------------------------------------------------
        let green = player_ids(
            cx,
            conn,
            select!(Player).filter(Expr::col("team_id").in_query(team_ids_named("green"))),
            &format!("{d}: IN (typed subquery)"),
        )
        .await;
        assert_eq!(green.len(), 33, "{d}");
        assert!(
            green.iter().all(|id| (id - 1) % 3 + 1 == 3),
            "{d}: {green:?}"
        );
        // NOT IN excludes the NULL team_id as SQL requires (NULL NOT IN (...) is NULL).
        let not_green = player_ids(
            cx,
            conn,
            select!(Player).filter(Expr::col("team_id").not_in_query(team_ids_named("green"))),
            &format!("{d}: NOT IN (typed subquery)"),
        )
        .await;
        assert_eq!(not_green.len(), 66, "{d}: NOT IN drops NULLs");
        assert!(!not_green.contains(&100), "{d}");
        // The same through the string form of a subquery.
        let quoted_teams = dialect.quote_identifier(TEAMS);
        let green_raw = player_ids(
            cx,
            conn,
            select!(Player).filter(Expr::col("team_id").in_list(vec![Expr::subquery(format!(
                "SELECT id FROM {quoted_teams} WHERE name = 'green'"
            ))])),
            &format!("{d}: IN (string subquery)"),
        )
        .await;
        assert_eq!(green_raw, green, "{d}");
        // A scalar subquery in a comparison.
        let quoted_players = dialect.quote_identifier(PLAYERS);
        let above_min = count(
            cx,
            conn,
            select!(Player).filter(Expr::col("score").gt(Expr::subquery(format!(
                "SELECT MIN(score) FROM {quoted_players}"
            )))),
            &format!("{d}: scalar subquery"),
        )
        .await;
        assert_eq!(above_min, 99, "{d}");

        // ---- UPDATE / DELETE with subquery predicates ----------------------
        let updated = expect_outcome(
            UpdateBuilder::<Player>::empty()
                .set("score", 0)
                .filter(Expr::col("team_id").in_query(team_ids_named("green")))
                .execute(cx, conn)
                .await,
            &format!("{d}: update with subquery"),
        );
        assert_eq!(updated, 33, "{d}: update affected rows");
        let zeroed = count(
            cx,
            conn,
            select!(Player)
                .filter(Expr::col("score").eq(0))
                .filter(Expr::col("team_id").eq(3)),
            &format!("{d}: zeroed"),
        )
        .await;
        assert_eq!(zeroed, 33, "{d}");
        let deleted_none = expect_outcome(
            DeleteBuilder::<Player>::new()
                .filter(Expr::col("team_id").in_query(team_ids_named("gold")))
                .execute(cx, conn)
                .await,
            &format!("{d}: delete with empty subquery"),
        );
        assert_eq!(deleted_none, 0, "{d}");
        let deleted = expect_outcome(
            DeleteBuilder::<Player>::new()
                .filter(Expr::col("team_id").in_query(team_ids_named("navy")))
                .execute(cx, conn)
                .await,
            &format!("{d}: delete with subquery"),
        );
        assert_eq!(deleted, 33, "{d}: delete affected rows");
        assert_eq!(
            count(cx, conn, select!(Player), "after delete").await,
            67,
            "{d}"
        );

        // ---- Projections into raw rows -------------------------------------
        let (sql, params) = select!(Player)
            .columns(&["name", "score"])
            .filter(Expr::col("id").eq(1))
            .build_with_dialect(dialect);
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            &format!("{d}: projection `{sql}`"),
        );
        assert_eq!(rows.len(), 1, "{d}");
        assert_eq!(rows[0].len(), 2, "{d}: projected column count");
        assert_eq!(
            rows[0].get_named::<String>("name").unwrap(),
            "player-1",
            "{d}"
        );
        assert_eq!(rows[0].get_named::<i64>("score").unwrap(), 1, "{d}");

        for table in [BADGES, PLAYERS, TEAMS] {
            let quoted = dialect.quote_identifier(table);
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {quoted}"), &[])
                    .await,
                &format!("{d}: cleanup {table}"),
            );
        }
        eprintln!("{d}: operations corpus ok");
    }
}

#[test]
fn every_query_builder_operation_executes_on_every_available_driver() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &Operations);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
#[sqlmodel(table = "e2e_ops_bulk_values")]
struct BulkValue {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(unique, sql_type = "VARCHAR(80)")]
    name: String,
    #[sqlmodel(nullable, sql_type = "VARCHAR(80)", default = "'server-default'")]
    note: Option<String>,
}

fn bulk_value(id: Option<i64>, name: &str, note: Option<&str>) -> BulkValue {
    BulkValue {
        id,
        name: name.into(),
        note: note.map(str::to_owned),
    }
}

async fn bulk_values<C: Connection>(cx: &Cx, conn: &C) -> Vec<BulkValue> {
    expect_outcome(
        select!(BulkValue)
            .order_by(Expr::col("id").asc())
            .all(cx, conn)
            .await,
        "read bulk values",
    )
}

struct BulkValueSemantics;

impl Scenario for BulkValueSemantics {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let table = driver.dialect().quote_table(BulkValue::TABLE_NAME);
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            &format!("{d}: drop stale bulk table"),
        );
        for sql in SchemaBuilder::new()
            .dialect(driver.dialect())
            .create_table::<BulkValue>()
            .build()
        {
            expect_outcome(conn.execute(cx, &sql, &[]).await, &format!("{d}: bulk ddl"));
        }

        // Prove the server really has a non-NULL default. Explicit NULL must
        // override it, just as a single-row insert does.
        expect_outcome(
            conn.execute(
                cx,
                &format!("INSERT INTO {table} (name) VALUES ('default-probe')"),
                &[],
            )
            .await,
            &format!("{d}: seed default probe"),
        );
        assert_eq!(
            bulk_values(cx, conn).await[0].note.as_deref(),
            Some("server-default"),
            "{d}"
        );

        let nulls = [
            bulk_value(Some(10), "null-a", None),
            bulk_value(Some(11), "null-b", None),
        ];
        assert_eq!(
            expect_outcome(
                insert_many!(&nulls).execute(cx, conn).await,
                &format!("{d}: all-NULL bulk")
            ),
            2,
            "{d}",
        );
        let mixed = [
            bulk_value(Some(12), "mixed-null", None),
            bulk_value(Some(13), "mixed-text", Some("custom")),
        ];
        expect_outcome(
            insert_many!(&mixed).execute(cx, conn).await,
            &format!("{d}: mixed NULL bulk"),
        );
        expect_outcome(
            insert!(&bulk_value(Some(14), "single-null", None))
                .execute(cx, conn)
                .await,
            &format!("{d}: single NULL control"),
        );
        let stored = bulk_values(cx, conn).await;
        for row in stored
            .iter()
            .filter(|row| matches!(row.id, Some(10..=12 | 14)))
        {
            assert_eq!(row.note, None, "{d}: {} must retain NULL", row.name);
        }
        assert_eq!(stored.len(), 6, "{d}: every intended row inserted");

        // The same all-NULL column must remain part of an all-columns upsert:
        // dropping it from the INSERT would also omit it from DO UPDATE SET.
        expect_outcome(
            insert_many!(&[bulk_value(Some(13), "mixed-text", None)])
                .on_conflict_do_update(&[])
                .execute(cx, conn)
                .await,
            &format!("{d}: clear existing value in bulk upsert"),
        );
        let before = bulk_values(cx, conn).await;
        assert_eq!(
            before
                .iter()
                .find(|row| row.id == Some(13))
                .expect("upsert row")
                .note,
            None,
            "{d}"
        );

        // The generated second key changes the SQLite column shape. Its
        // duplicate name must fail after the first statement, and neither
        // execute API may leave that first statement committed.
        let conflicting = [
            bulk_value(Some(1000), "duplicate-in-batch", None),
            bulk_value(None, "duplicate-in-batch", None),
        ];
        let outcome = insert_many!(&conflicting).execute(cx, conn).await;
        assert!(
            matches!(outcome, Outcome::Err(_)),
            "{d}: duplicate batch should fail: {outcome:?}"
        );
        assert_eq!(
            bulk_values(cx, conn).await,
            before,
            "{d}: execute must roll back the full bulk insert"
        );
        if driver.supports_returning() {
            let outcome = insert_many!(&conflicting).execute_returning(cx, conn).await;
            assert!(
                matches!(outcome, Outcome::Err(_)),
                "{d}: duplicate RETURNING batch should fail: {outcome:?}"
            );
            assert_eq!(
                bulk_values(cx, conn).await,
                before,
                "{d}: RETURNING must roll back the full bulk insert"
            );
        } else {
            eprintln!(
                "{d}: bulk RETURNING failure case not exercised (server has no INSERT RETURNING)"
            );
        }

        // Exercise both successful commit paths after rollback, including
        // the row collection path for a multi-statement RETURNING operation.
        let successful = [
            bulk_value(Some(2000), "explicit-success", None),
            bulk_value(None, "generated-success", None),
        ];
        assert_eq!(
            expect_outcome(
                insert_many!(&successful).execute(cx, conn).await,
                &format!("{d}: multi-shape commit")
            ),
            2,
            "{d}",
        );
        assert_eq!(bulk_values(cx, conn).await.len(), before.len() + 2, "{d}");
        if driver.supports_returning() {
            let returning = [
                bulk_value(Some(3000), "explicit-returning", None),
                bulk_value(None, "generated-returning", None),
            ];
            let rows = expect_outcome(
                insert_many!(&returning).execute_returning(cx, conn).await,
                &format!("{d}: multi-shape RETURNING commit"),
            );
            let mut names: Vec<String> = rows
                .iter()
                .map(|row| row.get_named("name").expect("returned name"))
                .collect();
            names.sort();
            assert_eq!(names, ["explicit-returning", "generated-returning"], "{d}");
            assert_eq!(bulk_values(cx, conn).await.len(), before.len() + 4, "{d}");
        }
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
            &format!("{d}: cleanup bulk table"),
        );
    }
}

#[test]
fn bulk_inserts_preserve_nulls_and_rollback_failed_batches() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &BulkValueSemantics);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_composite_teams")]
struct CompositeTeamRecord {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    team_no: i64,
    name: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_composite_players")]
struct CompositePlayerRecord {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    player_no: i64,
    team_tenant: Option<i64>,
    team_no: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_composite_tags")]
struct CompositeTag {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    tag_no: i64,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_composite_links")]
struct CompositeTeamTag {
    #[sqlmodel(primary_key)]
    team_tenant: i64,
    #[sqlmodel(primary_key)]
    team_no: i64,
    #[sqlmodel(primary_key)]
    tag_tenant: i64,
    #[sqlmodel(primary_key)]
    tag_no: i64,
}

const COMPOSITE_TEAM_TAGS: sqlmodel_core::LinkTableInfo = sqlmodel_core::LinkTableInfo::composite(
    "e2e_ops_composite_links",
    &["team_tenant", "team_no"],
    &["tag_tenant", "tag_no"],
);

// The derive relationship syntax currently accepts singular key names.
// Hand-written metadata exercises the existing composite-key Model contract.
#[derive(Debug, Clone)]
struct CompositeTeam {
    record: CompositeTeamRecord,
    players: RelatedMany<CompositePlayer>,
    tags: RelatedMany<CompositeTag>,
}

impl Model for CompositeTeam {
    const TABLE_NAME: &'static str = CompositeTeamRecord::TABLE_NAME;
    const PRIMARY_KEY: &'static [&'static str] = CompositeTeamRecord::PRIMARY_KEY;
    const RELATIONSHIPS: &'static [sqlmodel_core::RelationshipInfo] = &[
        sqlmodel_core::RelationshipInfo::new(
            "players",
            CompositePlayer::TABLE_NAME,
            sqlmodel_core::RelationshipKind::OneToMany,
        )
        .remote_keys(&["team_tenant", "team_no"])
        .related_fields(CompositePlayer::fields),
        sqlmodel_core::RelationshipInfo::new(
            "tags",
            CompositeTag::TABLE_NAME,
            sqlmodel_core::RelationshipKind::ManyToMany,
        )
        .link_table(COMPOSITE_TEAM_TAGS)
        .related_fields(CompositeTag::fields),
        sqlmodel_core::RelationshipInfo::new(
            "broken_players",
            CompositePlayer::TABLE_NAME,
            sqlmodel_core::RelationshipKind::OneToMany,
        )
        .remote_key("team_no")
        .related_fields(CompositePlayer::fields),
        sqlmodel_core::RelationshipInfo::new(
            "empty_keys",
            CompositePlayer::TABLE_NAME,
            sqlmodel_core::RelationshipKind::OneToMany,
        )
        .remote_keys(&[])
        .related_fields(CompositePlayer::fields),
        sqlmodel_core::RelationshipInfo::new(
            "missing_link",
            CompositeTag::TABLE_NAME,
            sqlmodel_core::RelationshipKind::ManyToMany,
        )
        .related_fields(CompositeTag::fields),
        sqlmodel_core::RelationshipInfo::new(
            "short_link",
            CompositeTag::TABLE_NAME,
            sqlmodel_core::RelationshipKind::ManyToMany,
        )
        .link_table(sqlmodel_core::LinkTableInfo::new(
            "e2e_ops_composite_links",
            "team_no",
            "tag_no",
        ))
        .related_fields(CompositeTag::fields),
    ];

    fn fields() -> &'static [sqlmodel_core::FieldInfo] {
        CompositeTeamRecord::fields()
    }

    fn to_row(&self) -> Vec<(&'static str, Value)> {
        self.record.to_row()
    }

    fn from_row(row: &sqlmodel_core::Row) -> sqlmodel_core::Result<Self> {
        Ok(Self {
            record: CompositeTeamRecord::from_row(row)?,
            players: RelatedMany::new("team_no"),
            tags: RelatedMany::with_link_table(COMPOSITE_TEAM_TAGS),
        })
    }

    fn primary_key_value(&self) -> Vec<Value> {
        self.record.primary_key_value()
    }

    fn is_new(&self) -> bool {
        self.record.is_new()
    }

    fn hydrate_relationship(
        &mut self,
        relationship: &str,
        rows: &[sqlmodel_core::Row],
    ) -> sqlmodel_core::Result<()> {
        match relationship {
            "players" => {
                let players = rows
                    .iter()
                    .map(CompositePlayer::from_row)
                    .collect::<sqlmodel_core::Result<Vec<_>>>()?;
                let _ = self.players.set_loaded(players);
            }
            "tags" => {
                let tags = rows
                    .iter()
                    .map(CompositeTag::from_row)
                    .collect::<sqlmodel_core::Result<Vec<_>>>()?;
                let _ = self.tags.set_loaded(tags);
            }
            other => return Err(Error::Custom(format!("unexpected relationship {other}"))),
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct CompositePlayer {
    record: CompositePlayerRecord,
    team: Lazy<CompositeTeam>,
}

impl Model for CompositePlayer {
    const TABLE_NAME: &'static str = CompositePlayerRecord::TABLE_NAME;
    const PRIMARY_KEY: &'static [&'static str] = CompositePlayerRecord::PRIMARY_KEY;
    const RELATIONSHIPS: &'static [sqlmodel_core::RelationshipInfo] =
        &[sqlmodel_core::RelationshipInfo::new(
            "team",
            CompositeTeam::TABLE_NAME,
            sqlmodel_core::RelationshipKind::ManyToOne,
        )
        .local_keys(&["team_tenant", "team_no"])
        .related_fields(CompositeTeam::fields)];

    fn fields() -> &'static [sqlmodel_core::FieldInfo] {
        CompositePlayerRecord::fields()
    }

    fn to_row(&self) -> Vec<(&'static str, Value)> {
        self.record.to_row()
    }

    fn from_row(row: &sqlmodel_core::Row) -> sqlmodel_core::Result<Self> {
        Ok(Self {
            record: CompositePlayerRecord::from_row(row)?,
            team: Lazy::empty(),
        })
    }

    fn primary_key_value(&self) -> Vec<Value> {
        self.record.primary_key_value()
    }

    fn is_new(&self) -> bool {
        self.record.is_new()
    }

    fn hydrate_relationship(
        &mut self,
        relationship: &str,
        rows: &[sqlmodel_core::Row],
    ) -> sqlmodel_core::Result<()> {
        if relationship != "team" {
            return Err(Error::Custom(format!(
                "unexpected relationship {relationship}"
            )));
        }
        let team = rows.first().map(CompositeTeam::from_row).transpose()?;
        let _ = self.team.set_loaded(team);
        Ok(())
    }
}

fn assert_composite_team_memberships(
    teams: &[CompositeTeam],
    expected: &[(i64, i64)],
    label: &str,
) {
    let actual: Vec<_> = teams
        .iter()
        .map(|team| (team.record.tenant, team.record.team_no))
        .collect();
    assert_eq!(actual, expected, "{label}");
    for team in teams {
        let tenant = team.record.tenant;
        let team_no = team.record.team_no;
        assert_eq!(
            team.record.name,
            format!("team-{tenant}-{team_no}"),
            "{label}"
        );
        assert!(team.players.is_loaded() && team.tags.is_loaded(), "{label}");
        let mut players: Vec<_> = team
            .players
            .iter()
            .map(|player| (player.record.tenant, player.record.player_no))
            .collect();
        players.sort_unstable();
        let expected_players = if team_no == 7 {
            vec![(tenant, 1), (tenant, 2)]
        } else {
            vec![(tenant, 3)]
        };
        assert_eq!(
            players, expected_players,
            "{label}: cross-tenant or incomplete players"
        );
        assert!(
            team.players.iter().all(|player| {
                player.record.team_tenant == Some(tenant) && player.record.team_no == Some(team_no)
            }),
            "{label}"
        );
        let mut tags: Vec<_> = team
            .tags
            .iter()
            .map(|tag| (tag.tenant, tag.tag_no))
            .collect();
        tags.sort_unstable();
        let expected_tags = if team_no == 7 {
            vec![(tenant, 1), (tenant, 2)]
        } else {
            vec![(tenant, 2)]
        };
        assert_eq!(
            tags, expected_tags,
            "{label}: cross-tenant or incomplete tags"
        );
    }
}

struct CompositeEagerRelationships;

impl sqlmodel_e2e::OwnedScenario for CompositeEagerRelationships {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let conn = sqlmodel_e2e::CapturingConnection::new(conn);
        let tables = [
            CompositeTeamTag::TABLE_NAME,
            CompositePlayerRecord::TABLE_NAME,
            CompositeTag::TABLE_NAME,
            CompositeTeamRecord::TABLE_NAME,
        ];
        for table in tables {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE IF EXISTS {}", dialect.quote_table(table)),
                    &[],
                )
                .await,
                &format!("{d}: drop stale composite {table}"),
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<CompositeTeamRecord>()
            .create_table::<CompositePlayerRecord>()
            .create_table::<CompositeTag>()
            .create_table::<CompositeTeamTag>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                &format!("{d}: composite ddl"),
            );
        }
        for tenant in [1_i64, 2_i64] {
            for team_no in [7, 8] {
                let team = CompositeTeamRecord {
                    tenant,
                    team_no,
                    name: format!("team-{tenant}-{team_no}"),
                };
                expect_outcome(
                    insert!(&team).execute(cx, &conn).await,
                    &format!("{d}: composite team"),
                );
            }
            for player_no in 1..=4 {
                let team_no = match player_no {
                    1 | 2 => Some(7),
                    3 => Some(8),
                    _ => None,
                };
                let player = CompositePlayerRecord {
                    tenant,
                    player_no,
                    team_tenant: team_no.map(|_| tenant),
                    team_no,
                };
                expect_outcome(
                    insert!(&player).execute(cx, &conn).await,
                    &format!("{d}: composite player"),
                );
            }
            for tag_no in [1, 2] {
                let tag = CompositeTag { tenant, tag_no };
                expect_outcome(
                    insert!(&tag).execute(cx, &conn).await,
                    &format!("{d}: composite tag"),
                );
            }
            for (team_no, tag_no) in [(7, 1), (7, 2), (8, 2)] {
                let link = CompositeTeamTag {
                    team_tenant: tenant,
                    team_no,
                    tag_tenant: tenant,
                    tag_no,
                };
                expect_outcome(
                    insert!(&link).execute(cx, &conn).await,
                    &format!("{d}: composite link"),
                );
            }
        }

        for paginated in [false, true] {
            conn.clear();
            let mut query = select!(CompositeTeam)
                .eager(EagerLoader::new().include("players").include("tags"))
                .order_by(Expr::qualified(CompositeTeam::TABLE_NAME, "tenant").asc())
                .order_by(Expr::qualified(CompositeTeam::TABLE_NAME, "team_no").asc());
            if paginated {
                query = query.limit(2).offset(1);
            }
            let label = format!("{d}: composite collections paginated={paginated}");
            let teams = expect_outcome(query.all_eager(cx, &conn).await, &label);
            let expected = if paginated {
                vec![(1, 8), (2, 7)]
            } else {
                vec![(1, 7), (1, 8), (2, 7), (2, 8)]
            };
            assert_composite_team_memberships(&teams, &expected, &label);
            assert_eq!(
                conn.statements().len(),
                1,
                "{label}: eager load is one query"
            );

            conn.clear();
            let mut query = select!(CompositePlayer)
                .eager(EagerLoader::new().include("team"))
                .order_by(Expr::qualified(CompositePlayer::TABLE_NAME, "tenant").asc())
                .order_by(Expr::qualified(CompositePlayer::TABLE_NAME, "player_no").asc());
            if paginated {
                query = query.limit(3).offset(2);
            }
            let players = expect_outcome(query.all_eager(cx, &conn).await, &label);
            let actual: Vec<_> = players
                .iter()
                .map(|player| (player.record.tenant, player.record.player_no))
                .collect();
            let expected = if paginated {
                vec![(1, 3), (1, 4), (2, 1)]
            } else {
                vec![
                    (1, 1),
                    (1, 2),
                    (1, 3),
                    (1, 4),
                    (2, 1),
                    (2, 2),
                    (2, 3),
                    (2, 4),
                ]
            };
            assert_eq!(actual, expected, "{label}");
            for player in players {
                assert!(player.team.is_loaded(), "{label}");
                if let Some(team_no) = player.record.team_no {
                    let team = player.team.get().expect("composite to-one must be loaded");
                    assert_eq!(
                        (team.record.tenant, team.record.team_no),
                        (player.record.tenant, team_no),
                        "{label}: wrong tenant"
                    );
                    assert_eq!(
                        team.record.name,
                        format!("team-{}-{team_no}", player.record.tenant),
                        "{label}"
                    );
                } else {
                    assert!(
                        player.team.get().is_none(),
                        "{label}: orphan must remain unmatched"
                    );
                }
            }
            assert_eq!(
                conn.statements().len(),
                1,
                "{label}: to-one load is one query"
            );
        }

        // Invalid metadata in ANY include prevents the entire batch from
        // dispatching, including when an earlier include was valid.
        for relationship in ["broken_players", "empty_keys", "missing_link", "short_link"] {
            for paginated in [false, true] {
                conn.clear();
                let mut query = select!(CompositeTeam)
                    .eager(EagerLoader::new().include("players").include(relationship));
                if paginated {
                    query = query.limit(1);
                }
                match query.all_eager(cx, &conn).await {
                    Outcome::Err(error) => {
                        assert!(
                            error.to_string().contains("invalid eager relationship"),
                            "{d}: {error}"
                        );
                        assert!(error.to_string().contains(relationship), "{d}: {error}");
                    }
                    other => panic!("{d}: malformed {relationship} should fail, got {other:?}"),
                }
                assert!(
                    conn.statements().is_empty(),
                    "{d}: malformed {relationship} dispatched SQL"
                );
            }
        }
        for table in tables {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE {}", dialect.quote_table(table)),
                    &[],
                )
                .await,
                &format!("{d}: cleanup composite {table}"),
            );
        }
    }
}

#[test]
fn composite_eager_relationships_preserve_tenant_keys_on_every_available_driver() {
    let cx = Cx::for_testing();
    let ran = sqlmodel_e2e::run_owned_on_every_driver(&cx, &CompositeEagerRelationships);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
}
