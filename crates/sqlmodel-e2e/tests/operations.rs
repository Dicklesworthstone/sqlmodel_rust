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

        // Returned changes must compose with preceding application writes
        // without committing or replacing the transaction supplied by it.
        let tx = if dialect == Dialect::Mysql {
            expect_outcome(
                conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
                "begin borrowed UPDATE RETURNING",
            )
        } else {
            expect_outcome(conn.begin(cx).await, "begin borrowed UPDATE RETURNING")
        };
        expect_outcome(
            UpdateBuilder::<Team>::empty()
                .set("name", "application prefix")
                .filter(Expr::col("id").eq(3_i64))
                .execute_in_transaction(cx, &tx, dialect)
                .await,
            "write before returned update",
        );
        let returned = expect_outcome(
            UpdateBuilder::<Team>::empty()
                .set_expr("name", Expr::lit("returned ").concat(Expr::col("name")))
                .filter(Expr::col("name").eq("red"))
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "borrowed UPDATE RETURNING",
        );
        assert_eq!(returned.len(), 1, "{d}");
        let changed = Team::from_row(&returned[0]).expect("returned Team");
        assert_eq!(
            (changed.id, changed.name.as_str()),
            (1, "returned red"),
            "{d}"
        );
        assert!(
            expect_outcome(
                UpdateBuilder::<Team>::empty()
                    .set("name", "absent")
                    .filter(Expr::col("id").eq(99_i64))
                    .execute_returning_in_transaction(cx, &tx, dialect)
                    .await,
                "empty returned update"
            )
            .is_empty()
        );
        let (sql, params) = select!(Team)
            .filter(Expr::col("id").eq(3_i64))
            .build_with_dialect(dialect);
        let prefix = expect_outcome(
            tx.query_one(cx, &sql, &params).await,
            "read caller's prefix",
        )
        .expect("prefix row");
        assert_eq!(
            Team::from_row(&prefix).unwrap().name,
            "application prefix",
            "{d}"
        );
        expect_outcome(tx.rollback(cx).await, "owner rolls back UPDATE RETURNING");
        assert_eq!(
            team_name(cx, conn, 1, "returned update rolled back").await,
            "red",
            "{d}"
        );
        assert_eq!(
            team_name(cx, conn, 3, "prefix rolled back").await,
            "green",
            "{d}"
        );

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

        if dialect == Dialect::Postgres {
            // Value::Null carries no parameter OID. PostgreSQL must infer
            // BIGINT from the destination's nullable team_id column.
            let transfer = select!(Player)
                .filter(Expr::col("id").eq(1_i64))
                .project("id", Expr::col("id"))
                .project("name", Expr::col("name"))
                .project("score", Expr::col("score"))
                .project("team_id", Expr::null())
                .insert_into::<Player>(&["id", "name", "score", "team_id"])
                .on_conflict_do_update(&["team_id"]);
            let tx = expect_outcome(conn.begin(cx).await, "begin nullable integer import");
            let rows = expect_outcome(
                transfer.execute_returning_in_transaction(cx, &tx, dialect).await,
                "infer nullable integer type during INSERT SELECT upsert",
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_by_name("team_id"), Some(&Value::Null));
            expect_outcome(tx.rollback(cx).await, "roll back nullable integer import");
        }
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

        // Compose DELETE with the caller's writes and verify a rollback
        // restores both the count-only delete and the returned preimages.
        let tx = if dialect == Dialect::Mysql {
            expect_outcome(
                conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
                "begin locking deletes",
            )
        } else {
            expect_outcome(conn.begin(cx).await, "begin deletes")
        };
        let rows = expect_outcome(
            DeleteBuilder::<Player>::new()
                .filter(Expr::col("id").in_list(vec![3, 5]))
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "delete and return preimages",
        );
        let mut names = rows
            .iter()
            .map(|row| row.get_named::<String>("name").unwrap())
            .collect::<Vec<_>>();
        names.sort();
        assert_eq!(names, ["player-3", "player-5"], "{d}");
        let deleted = expect_outcome(
            DeleteBuilder::<Player>::new()
                .filter(Expr::col("id").in_list(vec![3, 4]))
                .execute_in_transaction(cx, &tx, dialect)
                .await,
            "delete the single remaining match",
        );
        assert_eq!(deleted, 1, "{d}");
        expect_outcome(tx.rollback(cx).await, "undo both deletes");
        assert_eq!(
            count(cx, conn, select!(Player), "after rollback").await,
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

        let eager_teams = || {
            select!(Team)
                .eager(EagerLoader::new().include("players"))
                .order_by(Expr::qualified(TEAMS, "id").asc())
        };
        let all = expect_outcome(eager_teams().all(cx, conn).await, "all eager teams");
        assert_complete_eager_teams(&all, &[1, 2, 3, 4], d);
        let first = expect_outcome(eager_teams().offset(1).first(cx, conn).await, d).unwrap();
        assert_complete_eager_teams(&[first], &[2], d);
        assert!(expect_outcome(eager_teams().limit(0).first(cx, conn).await, d).is_none());

        let query = eager_teams();
        let players = query.eager_alias("players").unwrap();
        let one = expect_outcome(
            query
                .filter(Expr::qualified(players, "id").eq(2))
                .one(cx, conn)
                .await,
            d,
        );
        assert_complete_eager_teams(&[one], &[2], d);
        let one = expect_outcome(eager_teams().limit(1).one_or_none(cx, conn).await, d).unwrap();
        assert_complete_eager_teams(&[one], &[1], d);
        assert!(matches!(
            eager_teams().one_or_none(cx, conn).await,
            Outcome::Err(_)
        ));
        assert!(expect_outcome(eager_teams().offset(4).one_or_none(cx, conn).await, d).is_none());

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

        let qualifying_teams = || {
            let query = eager_teams();
            let players = query.eager_alias("players").unwrap();
            query.filter(Expr::qualified(players, "id").le(9))
        };
        assert_eq!(
            expect_outcome(
                qualifying_teams().limit(0).offset(8).count(cx, conn).await,
                d
            ),
            3
        );
        assert_eq!(
            expect_outcome(
                qualifying_teams()
                    .offset(2)
                    .limit(5)
                    .count_page(cx, conn)
                    .await,
                d
            ),
            1
        );
        assert!(expect_outcome(
            qualifying_teams().offset(2).exists(cx, conn).await,
            d
        ));
        assert!(!expect_outcome(
            qualifying_teams().offset(3).exists(cx, conn).await,
            d
        ));
        assert!(!expect_outcome(
            qualifying_teams().limit(0).exists(cx, conn).await,
            d
        ));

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

        let query = eager_teams();
        let players = query.eager_alias("players").unwrap();
        let teams = expect_outcome(
            query
                .filter(Expr::qualified(players, "id").le(2))
                .all(cx, conn)
                .await,
            d,
        );
        assert_complete_eager_teams(&teams, &[1, 2], d);

        // With no ordering or page, a qualifying group can still represent
        // many children. Hydrate every row of those groups, including an
        // empty collection for a qualifying parent with no children.
        let mut teams = expect_outcome(
            select!(Team)
                .eager(EagerLoader::new().include("players"))
                .group_by(&[&grouped_key])
                .having(Expr::qualified(PLAYERS, "id").count().le(33))
                .all(cx, conn)
                .await,
            d,
        );
        teams.sort_by_key(|team| team.id);
        assert_complete_eager_teams(&teams, &[1, 2, 3, 4], d);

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

        // Complete projected queries can be used as expressions without
        // prematurely choosing a dialect or flattening their result scope.
        let ids = |name: &str| {
            select!(Team)
                .filter(Expr::col("name").eq(name))
                .project("chosen", Expr::col("id"))
        };
        let selected = || {
            ids("navy")
                .union_all(ids("green"))
                .order_by(Expr::col("chosen").desc())
                .limit(1)
        };
        assert_eq!(
            player_ids(
                cx,
                conn,
                select!(Player)
                    .filter(Expr::col("id").ge(1_i64))
                    .filter(Expr::col("team_id").in_set(selected())),
                d,
            )
            .await,
            green,
            "{d}: membership sees the completed union page"
        );
        let pairs = select!(Player)
            .filter(Expr::col("id").le(6_i64))
            .project("team", Expr::col("team_id"))
            .project("player", Expr::col("id"))
            .cte("first_players");
        let pair = Expr::tuple([Expr::col("team_id"), Expr::col("id")]);
        assert_eq!(
            player_ids(
                cx,
                conn,
                select!(Player)
                    .filter(pair.in_set(pairs))
                    .filter(Expr::col("team_id").not_in_set(ids("navy"))),
                d,
            )
            .await,
            [1, 3, 4, 6],
            "{d}: tuple membership and negation"
        );

        // Correlation must distinguish the empty team from the other three.
        let members = select!(Player)
            .filter(Expr::col("team_id").eq(Expr::qualified(TEAMS, "id")))
            .project("member_team", Expr::col("team_id"));
        assert_eq!(
            expect_outcome(
                select!(Team)
                    .filter(members.into_exists())
                    .count(cx, conn)
                    .await,
                d,
            ),
            3,
            "{d}: correlated projected EXISTS"
        );
        // Team 3 has 33 players but only one DISTINCT team_id. Applying
        // OFFSET before DISTINCT would incorrectly discard every outer row.
        let beyond_first = select!(Player)
            .filter(Expr::col("team_id").eq(3_i64))
            .distinct()
            .limit(1)
            .offset(1)
            .project("member_team", Expr::col("team_id"));
        assert_eq!(
            expect_outcome(
                select!(Team)
                    .filter(beyond_first.into_not_exists())
                    .count(cx, conn)
                    .await,
                d,
            ),
            4,
            "{d}: DISTINCT before OFFSET in NOT EXISTS"
        );

        // ---- UPDATE / DELETE with subquery predicates ----------------------
        let selected_id = selected()
            .derived("winner")
            .project("value", Expr::qualified("winner", "chosen"))
            .into_scalar();
        let changed = expect_outcome(
            UpdateBuilder::<Player>::empty()
                .set_expr("score", selected_id)
                .filter(Expr::col("id").eq(99_i64))
                .filter(Expr::col("team_id").in_set(ids("green")))
                .execute(cx, conn)
                .await,
            d,
        );
        assert_eq!(
            changed, 1,
            "{d}: scalar assignment affected just the selected row"
        );
        let last = expect_outcome(
            select!(Player)
                .filter(Expr::col("id").eq(99_i64))
                .one(cx, conn)
                .await,
            d,
        );
        assert_eq!(last.score, 3, "{d}: derived union page in scalar UPDATE");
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
    // Keep a non-key first: scalar insert acknowledgements cannot read column zero of RETURNING *.
    #[sqlmodel(unique, sql_type = "VARCHAR(80)")]
    name: String,
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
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
        // The last inserted row is 14. An alternate-key upsert of row 10
        // must report 10, even though the candidate supplies a different ID.
        assert_eq!(
            expect_outcome(
                insert!(&bulk_value(Some(97), "null-a", None))
                    .returning()
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute(cx, conn)
                    .await,
                "scalar key of the surviving upsert row",
            ),
            10,
            "{d}"
        );
        for supplied in [Some(98), None] {
            assert_eq!(
                expect_outcome(
                    insert!(&bulk_value(supplied, "null-a", None))
                        .on_conflict_do_nothing()
                        .execute(cx, conn)
                        .await,
                    "skipped insert key",
                ),
                supplied.unwrap_or(0),
                "{d}"
            );
        }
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

        // Three bound columns per row. With 10,923 rows, the final row
        // crosses SQLite's 32,766-parameter limit without changing shape.
        if matches!(driver, DriverUnderTest::CSqliteMemory) {
            let mut many: Vec<_> = (0..10_923_i64)
                .map(|i| bulk_value(Some(10_000 + i), &format!("paged-{i}"), None))
                .collect();
            let last = many.last_mut().unwrap();
            last.name = "paged-0".into();
            assert!(matches!(
                insert_many!(&many).execute_returning(cx, conn).await,
                Outcome::Err(_)
            ));
            assert_eq!(
                bulk_values(cx, conn).await,
                before,
                "later batch must roll back earlier rows"
            );
            many.last_mut().unwrap().name = "paged-last".into();
            let returned = expect_outcome(
                insert_many!(&many).execute_returning(cx, conn).await,
                "parameter-limited RETURNING",
            );
            assert_eq!(returned.len(), many.len());
            // The final statement contains exactly one row.
            assert_eq!(
                returned
                    .last()
                    .unwrap()
                    .get_named::<String>("name")
                    .unwrap(),
                "paged-last"
            );
            expect_outcome(
                DeleteBuilder::<BulkValue>::new()
                    .filter(Expr::col("id").ge(10_000_i64))
                    .execute(cx, conn)
                    .await,
                "clean up parameter-limited batch",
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

        // Generated identities and multi-shape RETURNING must remain part of
        // the caller's transaction, including work preceding the insert.
        let before_borrowed = bulk_values(cx, conn).await;
        let dialect = driver.dialect();
        let tx = if dialect == Dialect::Mysql {
            expect_outcome(
                conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
                "begin caller-owned insert RETURNING",
            )
        } else {
            expect_outcome(conn.begin(cx).await, "begin caller-owned insert RETURNING")
        };
        expect_outcome(
            UpdateBuilder::<BulkValue>::empty()
                .set("note", "caller-prefix")
                .filter(Expr::col("id").eq(3000_i64))
                .execute_in_transaction(cx, &tx, dialect)
                .await,
            "write before returning inserts",
        );
        let generated = bulk_value(None, "borrowed-single", None);
        let row = expect_outcome(
            insert!(&generated)
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "return caller-owned generated identity",
        )
        .expect("inserted row");
        let saved = BulkValue::from_row(&row).expect("complete generated row");
        assert!(saved.id.is_some_and(|id| id > 0), "{d}");
        assert_eq!(saved.name, "borrowed-single", "{d}");
        assert_eq!(saved.note, None, "{d}: explicit NULL overrides the default");
        let mixed = [
            bulk_value(Some(7000), "borrowed-explicit", None),
            bulk_value(None, "borrowed-generated", Some("present")),
        ];
        let rows = expect_outcome(
            insert_many!(&mixed)
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "return every caller-owned insert batch",
        );
        let mut saved = rows
            .iter()
            .map(|row| BulkValue::from_row(row).expect("complete bulk row"))
            .collect::<Vec<_>>();
        saved.sort_by(|left, right| left.name.cmp(&right.name));
        assert_eq!(saved.len(), 2, "{d}");
        assert_eq!(saved[0], mixed[0], "{d}");
        assert!(saved[1].id.is_some_and(|id| id > 0), "{d}");
        assert_eq!(saved[1].name, "borrowed-generated", "{d}");
        assert_eq!(saved[1].note.as_deref(), Some("present"), "{d}");
        let skipped = bulk_value(Some(3000), "ignored-candidate", None);
        assert!(
            expect_outcome(
                insert!(&skipped)
                    .on_conflict_do_nothing()
                    .execute_returning_in_transaction(cx, &tx, dialect)
                    .await,
                "single skipped insert returns no row",
            )
            .is_none(),
            "{d}"
        );
        let ignored = [skipped, bulk_value(None, "borrowed-after-skip", None)];
        let rows = expect_outcome(
            insert_many!(&ignored)
                .on_conflict_do_nothing()
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "bulk skipped insert omits only the conflicting input",
        );
        assert_eq!(rows.len(), 1, "{d}");
        assert_eq!(
            rows[0].get_named::<String>("name").unwrap(),
            "borrowed-after-skip",
            "{d}"
        );
        let prefix = expect_outcome(
            tx.query_one(
                cx,
                &format!("SELECT note FROM {table} WHERE id = 3000"),
                &[],
            )
            .await,
            "insert RETURNING leaves the caller transaction active",
        )
        .expect("preceding write is visible");
        assert_eq!(
            prefix.get_named::<String>("note").unwrap(),
            "caller-prefix",
            "{d}"
        );
        if dialect == Dialect::Mysql {
            let repeated = [
                bulk_value(None, "explicit-returning", Some("borrowed-first")),
                bulk_value(None, "explicit-returning", Some("borrowed-last")),
            ];
            let rows = expect_outcome(
                insert_many!(&repeated)
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute_returning_in_transaction(cx, &tx, dialect)
                    .await,
                "caller-owned MySQL upserts preserve each immediate post-image",
            );
            assert_eq!(
                rows.iter()
                    .map(|row| row.get_named::<String>("note").unwrap())
                    .collect::<Vec<_>>(),
                ["borrowed-first", "borrowed-last"],
                "{d}"
            );
            assert!(
                rows.iter()
                    .all(|row| row.get_named::<i64>("id").unwrap() == 3000)
            );
        }
        expect_outcome(
            tx.rollback(cx).await,
            "roll back all caller-owned insert work",
        );
        assert_eq!(bulk_values(cx, conn).await, before_borrowed, "{d}");

        if driver.dialect() == sqlmodel_core::Dialect::Mysql {
            let upserts = [
                bulk_value(Some(3000), "unused-name", Some("updated")),
                bulk_value(None, "upsert-generated", Some("inserted")),
            ];
            let returned = expect_outcome(
                insert_many!(&upserts)
                    .on_conflict_do_update(&["note"])
                    .execute_returning(cx, conn)
                    .await,
                "MySQL upsert RETURNING updates and inserts atomically",
            );
            assert_eq!(returned.len(), 2);
            assert_eq!(returned[0].get_named::<i64>("id").unwrap(), 3000);
            assert_eq!(
                returned[0].get_named::<String>("name").unwrap(),
                "explicit-returning"
            );
            assert_eq!(returned[0].get_named::<String>("note").unwrap(), "updated");
            assert!(returned[1].get_named::<i64>("id").unwrap() > 0);
            assert_eq!(
                returned[1].get_named::<String>("name").unwrap(),
                "upsert-generated"
            );
            // The candidate's supplied PK does not identify the row surviving
            // a conflict on a different unique column.
            let candidate = bulk_value(Some(90_000), "explicit-returning", Some("by-name"));
            let row = expect_outcome(
                insert!(&candidate)
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute_returning(cx, conn)
                    .await,
                "return the unique-target survivor rather than the candidate key",
            )
            .expect("surviving row");
            assert_eq!(row.get_named::<i64>("id").unwrap(), 3000);
            assert_eq!(row.get_named::<String>("note").unwrap(), "by-name");

            // Each input receives its own post-image, even if a later input
            // writes the same stored identity again.
            let repeated = [
                bulk_value(None, "explicit-returning", Some("first-image")),
                bulk_value(None, "explicit-returning", Some("last-image")),
                bulk_value(None, "explicit-returning", Some("last-image")),
            ];
            let rows = expect_outcome(
                insert_many!(&repeated)
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute_returning(cx, conn)
                    .await,
                "preserve sequential upsert images including a no-op update",
            );
            assert_eq!(
                rows.iter()
                    .map(|row| row.get_named::<String>("note").unwrap())
                    .collect::<Vec<_>>(),
                ["first-image", "last-image", "last-image"]
            );
            assert!(
                rows.iter()
                    .all(|row| row.get_named::<i64>("id").unwrap() == 3000)
            );

            let before_conflict = bulk_values(cx, conn).await;
            let unrelated = [
                bulk_value(Some(3000), "unused-name", Some("must-roll-back")),
                bulk_value(Some(90_000), "explicit-returning", Some("wrong-target")),
            ];
            assert!(matches!(
                insert_many!(&unrelated)
                    .on_conflict_do_update(&["note"])
                    .execute_returning(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            assert_eq!(bulk_values(cx, conn).await, before_conflict);
            let other_key = bulk_value(Some(3000), "unmatched-name", Some("wrong-target"));
            assert!(matches!(
                insert!(&other_key)
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute_returning(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            assert_eq!(bulk_values(cx, conn).await, before_conflict);

            expect_outcome(
                conn.execute(
                    cx,
                    &format!("CREATE TRIGGER e2e_ops_upsert_redirect BEFORE UPDATE ON {table} FOR EACH ROW SET NEW.id = NEW.id + 100000"),
                    &[],
                )
                .await,
                "install upsert key redirect trigger",
            );
            let redirected = bulk_value(Some(3000), "unused-name", Some("redirected"));
            assert!(matches!(
                insert!(&redirected)
                    .on_conflict_do_update(&["note"])
                    .execute_returning(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            assert_eq!(bulk_values(cx, conn).await, before_conflict);
            expect_outcome(
                conn.execute(cx, "DROP TRIGGER e2e_ops_upsert_redirect", &[])
                    .await,
                "remove upsert key redirect trigger",
            );

            // The non-RETURNING builders honor the same target and preserve
            // MySQL's affected-row convention (insert 1, change 2, no-op 0).
            let id = expect_outcome(
                insert!(&candidate)
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute(cx, conn)
                    .await,
                "return the stored ID for an alternate-key upsert",
            );
            assert_eq!(id, 3000);
            let before_counted = bulk_values(cx, conn).await;
            assert!(matches!(
                insert!(&other_key)
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                insert_many!(&unrelated)
                    .on_conflict_do_update(&["note"])
                    .execute(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            assert_eq!(bulk_values(cx, conn).await, before_counted);
            let counted = [
                bulk_value(None, "explicit-returning", Some("borrowed")),
                bulk_value(None, "explicit-returning", Some("borrowed")),
                bulk_value(None, "borrowed-counted", None),
            ];
            let tx = expect_outcome(
                conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
                "borrowed upsert transaction",
            );
            assert_eq!(
                expect_outcome(
                    insert_many!(&counted)
                        .on_conflict_target_do_update(&["name"], &["note"])
                        .execute_in_transaction(cx, &tx, driver.dialect())
                        .await,
                    "count a change, a no-op and an insert",
                ),
                3
            );
            assert!(matches!(
                insert_many!(std::slice::from_ref(&other_key))
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute_in_transaction(cx, &tx, driver.dialect())
                    .await,
                Outcome::Err(_)
            ));
            expect_outcome(tx.rollback(cx).await, "roll back caller-owned upserts");
            assert_eq!(bulk_values(cx, conn).await, before_counted);

            let ignored = [
                bulk_value(None, "explicit-returning", None),
                bulk_value(None, "after-ignored", None),
                bulk_value(Some(3_000), "ignore-again", None),
            ];
            let rows = expect_outcome(
                insert_many!(&ignored)
                    .on_conflict_do_nothing()
                    .execute_returning(cx, conn)
                    .await,
                "MySQL skipped rows must not be returned",
            );
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].get_named::<String>("name").unwrap(),
                "after-ignored"
            );

            // Strict errors must survive DO NOTHING through every public execution path.
            expect_outcome(
                conn.execute(cx, "SET @plain_conflict_mode = @@SESSION.sql_mode", &[])
                    .await,
                "save SQL mode",
            );
            expect_outcome(conn.execute(cx, "SET SESSION sql_mode = CONCAT_WS(',', NULLIF(@plain_conflict_mode, ''), 'STRICT_ALL_TABLES')", &[]).await,
                "require strict truncation handling");
            let before_invalid = bulk_values(cx, conn).await;
            let invalid = bulk_value(None, "ordinary-width", Some(&"x".repeat(100)));
            assert!(matches!(
                insert!(&invalid)
                    .on_conflict_do_nothing()
                    .execute(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                insert!(&invalid)
                    .on_conflict_do_nothing()
                    .execute_returning(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            let partial = [bulk_value(None, "ordinary-prefix", None), invalid];
            assert!(matches!(
                insert_many!(&partial)
                    .on_conflict_do_nothing()
                    .execute(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                insert_many!(&partial)
                    .on_conflict_do_nothing()
                    .execute_returning(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            let tx = expect_outcome(
                conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
                "caller transaction",
            );
            let mixed = [
                bulk_value(None, "after-ignored", None),
                bulk_value(None, "ordinary-borrowed", None),
            ];
            assert_eq!(
                expect_outcome(
                    insert_many!(&mixed)
                        .on_conflict_do_nothing()
                        .execute_in_transaction(cx, &tx, driver.dialect())
                        .await,
                    "mixed duplicate and insert"
                ),
                1
            );
            expect_outcome(
                tx.rollback(cx).await,
                "caller rolls back successful inserts",
            );
            expect_outcome(
                conn.execute(cx, "SET SESSION sql_mode = @plain_conflict_mode", &[])
                    .await,
                "restore SQL mode",
            );
            assert_eq!(bulk_values(cx, conn).await, before_invalid);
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

#[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
#[sqlmodel(table = "e2e_ops_grouped_unique_values")]
struct GroupedUniqueValue {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(unique_group = "uq_ops_tenant_email")]
    tenant: i64,
    #[sqlmodel(column = "email_address", unique_group = "uq_ops_tenant_email")]
    email: Option<String>,
    #[sqlmodel(unique)]
    external_key: String,
    revision: i64,
}

fn grouped_unique_value(
    id: Option<i64>,
    tenant: i64,
    email: Option<&str>,
    external_key: &str,
    revision: i64,
) -> GroupedUniqueValue {
    GroupedUniqueValue {
        id,
        tenant,
        email: email.map(str::to_owned),
        external_key: external_key.into(),
        revision,
    }
}

async fn grouped_unique_values<C: Connection>(cx: &Cx, conn: &C) -> Vec<GroupedUniqueValue> {
    expect_outcome(
        select!(GroupedUniqueValue)
            .order_by(Expr::col("id").asc())
            .all(cx, conn)
            .await,
        "read complete grouped unique state",
    )
}

struct GroupedUniqueUpserts;

impl sqlmodel_e2e::OwnedScenario for GroupedUniqueUpserts {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let conn = sqlmodel_e2e::CapturingConnection::new(conn);
        let table = dialect.quote_table(GroupedUniqueValue::TABLE_NAME);
        let email = Some("shared@example.test");
        let target = ["tenant", "email_address"];
        let reversed = ["email_address", "tenant"];
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            &format!("{d}: reset grouped unique fixture"),
        );
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<GroupedUniqueValue>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                &format!("{d}: create grouped unique fixture"),
            );
        }
        for tenant in [1, 2] {
            expect_outcome(
                insert!(&grouped_unique_value(
                    None,
                    tenant,
                    email,
                    &format!("external-{tenant}"),
                    1,
                ))
                .execute(cx, &conn)
                .await,
                &format!("{d}: separate tenants may share an email"),
            );
        }
        let mut expected = grouped_unique_values(cx, &conn).await;
        assert_eq!(expected.len(), 2, "{d}");
        let first_id = expected[0].id.expect("generated first key");
        let second_id = expected[1].id.expect("generated second key");
        assert!(first_id > 0 && second_id > first_id, "{d}: {expected:?}");
        assert_eq!(expected[0].tenant, 1, "{d}");
        assert_eq!(expected[1].tenant, 2, "{d}");

        // Candidate keys intentionally differ from every stored key. Negative
        // values cannot collide with later positive generated identities.
        let candidate = grouped_unique_value(Some(-101), 1, email, "unused-single", 2);
        let saved_id = expect_outcome(
            insert!(&candidate)
                .on_conflict_target_do_update(&reversed, &["revision"])
                .execute(cx, &conn)
                .await,
            &format!("{d}: ordinary composite-target upsert"),
        );
        if dialect == sqlmodel_core::Dialect::Mysql {
            assert_eq!(saved_id, first_id, "{d}: return the surviving identity");
        }
        expected[0].revision = 2;
        assert_eq!(grouped_unique_values(cx, &conn).await, expected, "{d}");

        let mixed = [
            grouped_unique_value(Some(-102), 2, email, "unused-bulk", 3),
            grouped_unique_value(None, 3, email, "external-3", 4),
        ];
        expect_outcome(
            insert_many!(&mixed)
                .on_conflict_target_do_update(&target, &["revision"])
                .execute(cx, &conn)
                .await,
            &format!("{d}: ordinary bulk composite update and insert"),
        );
        let stored = grouped_unique_values(cx, &conn).await;
        assert_eq!(stored.len(), 3, "{d}");
        expected[1].revision = 3;
        assert_eq!(&stored[..2], expected.as_slice(), "{d}");
        let third_id = stored[2].id.expect("generated third key");
        assert!(third_id > second_id, "{d}");
        expected.push(grouped_unique_value(
            Some(third_id),
            3,
            email,
            "external-3",
            4,
        ));
        assert_eq!(stored, expected, "{d}");

        let candidate = grouped_unique_value(Some(-103), 1, email, "unused-returning", 5);
        let returned = expect_outcome(
            insert!(&candidate)
                .on_conflict_target_do_update(&target, &["revision"])
                .execute_returning(cx, &conn)
                .await,
            &format!("{d}: single composite upsert RETURNING"),
        )
        .expect("one surviving row");
        expected[0].revision = 5;
        assert_eq!(
            GroupedUniqueValue::from_row(&returned).expect("complete returned model"),
            expected[0],
            "{d}: preserve generated key and unselected scalar UNIQUE"
        );
        assert_eq!(grouped_unique_values(cx, &conn).await, expected, "{d}");

        let mixed = [
            grouped_unique_value(Some(-104), 2, email, "unused-returning-bulk", 6),
            grouped_unique_value(None, 4, email, "external-4", 7),
            grouped_unique_value(None, 3, email, "unused-generated-candidate", 8),
        ];
        let rows = expect_outcome(
            insert_many!(&mixed)
                .on_conflict_target_do_update(&reversed, &["revision"])
                .execute_returning(cx, &conn)
                .await,
            &format!("{d}: bulk composite upsert RETURNING"),
        );
        assert_eq!(rows.len(), 3, "{d}");
        let mut returned: Vec<_> = rows
            .iter()
            .map(|row| GroupedUniqueValue::from_row(row).expect("complete returned model"))
            .collect();
        returned.sort_by_key(|row| row.tenant);
        expected[1].revision = 6;
        expected[2].revision = 8;
        assert_eq!(&returned[..2], &expected[1..], "{d}");
        let fourth_id = returned[2].id.expect("generated fourth key");
        assert!(fourth_id > third_id, "{d}");
        expected.push(grouped_unique_value(
            Some(fourth_id),
            4,
            email,
            "external-4",
            7,
        ));
        assert_eq!(returned[2], expected[3], "{d}");
        assert_eq!(grouped_unique_values(cx, &conn).await, expected, "{d}");

        // A NULL in either UNIQUE tuple prevents a match, even when another
        // stored row has the same tenant. Both inputs must insert independently.
        let nulls = [
            grouped_unique_value(None, 1, None, "null-a", 1),
            grouped_unique_value(None, 1, None, "null-b", 1),
        ];
        let rows = expect_outcome(
            insert_many!(&nulls)
                .on_conflict_target_do_update(&target, &["revision"])
                .execute_returning(cx, &conn)
                .await,
            &format!("{d}: NULL composite members insert independently"),
        );
        assert_eq!(rows.len(), 2, "{d}");
        let mut returned: Vec<_> = rows
            .iter()
            .map(|row| GroupedUniqueValue::from_row(row).expect("complete NULL-key model"))
            .collect();
        returned.sort_by(|left, right| left.external_key.cmp(&right.external_key));
        assert_ne!(returned[0].id, returned[1].id, "{d}");
        for (row, input) in returned.iter().zip(&nulls) {
            assert!(row.id.is_some_and(|id| id > fourth_id), "{d}");
            let mut input = input.clone();
            input.id = row.id;
            assert_eq!(*row, input, "{d}: NULL key must not update a partial match");
        }
        expected.extend(returned);
        expected.sort_by_key(|row| row.id);
        assert_eq!(grouped_unique_values(cx, &conn).await, expected, "{d}");

        // First update an existing row, then insert a new explicit key. The
        // final generated-key row has another column shape on SQLite and hits
        // only the independent scalar UNIQUE. Every prior write must roll back.
        let failing = [
            grouped_unique_value(Some(-201), 1, email, "unused-rollback", 99),
            grouped_unique_value(Some(-202), 50, email, "rollback-insert", 88),
            grouped_unique_value(None, 51, email, "external-2", 77),
        ];
        assert!(
            matches!(
                insert_many!(&failing)
                    .on_conflict_target_do_update(&target, &["revision"])
                    .execute(cx, &conn)
                    .await,
                Outcome::Err(_)
            ),
            "{d}: unrelated scalar uniqueness must fail ordinary bulk upsert"
        );
        assert_eq!(grouped_unique_values(cx, &conn).await, expected, "{d}");
        assert!(
            matches!(
                insert_many!(&failing)
                    .on_conflict_target_do_update(&reversed, &["revision"])
                    .execute_returning(cx, &conn)
                    .await,
                Outcome::Err(_)
            ),
            "{d}: unrelated scalar uniqueness must fail RETURNING bulk upsert"
        );
        assert_eq!(grouped_unique_values(cx, &conn).await, expected, "{d}");

        if dialect == sqlmodel_core::Dialect::Mysql {
            // MySQL executes each input against the prior input's post-image;
            // include a no-op so affected-row counts cannot identify survivors.
            let repeated = [
                grouped_unique_value(None, 1, email, "unused-repeat-a", 10),
                grouped_unique_value(None, 1, email, "unused-repeat-b", 11),
                grouped_unique_value(None, 1, email, "unused-repeat-c", 11),
            ];
            let rows = expect_outcome(
                insert_many!(&repeated)
                    .on_conflict_target_do_update(&reversed, &["revision"])
                    .execute_returning(cx, &conn)
                    .await,
                &format!("{d}: complete-key sequential post-images"),
            );
            assert_eq!(rows.len(), 3, "{d}");
            for (row, revision) in rows.iter().zip([10, 11, 11]) {
                let mut saved = expected[0].clone();
                saved.revision = revision;
                assert_eq!(
                    GroupedUniqueValue::from_row(row).expect("complete repeated post-image"),
                    saved,
                    "{d}"
                );
            }
            expected[0].revision = 11;
            assert_eq!(grouped_unique_values(cx, &conn).await, expected, "{d}");

            let candidate = grouped_unique_value(None, 1, email, "unused-invalid", 100);
            for invalid in [
                &["tenant"][..],
                &["email_address"][..],
                &["tenant", "email_address", "tenant"][..],
                &["tenant", "email"][..],
            ] {
                conn.clear();
                assert!(matches!(
                    insert!(&candidate)
                        .on_conflict_target_do_update(invalid, &["revision"])
                        .execute(cx, &conn)
                        .await,
                    Outcome::Err(_)
                ));
                assert!(
                    conn.statements().is_empty(),
                    "{d}: invalid single target {invalid:?}"
                );
                conn.clear();
                assert!(matches!(
                    insert!(&candidate)
                        .on_conflict_target_do_update(invalid, &["revision"])
                        .execute_returning(cx, &conn)
                        .await,
                    Outcome::Err(_)
                ));
                assert!(
                    conn.statements().is_empty(),
                    "{d}: invalid RETURNING target {invalid:?}"
                );
                conn.clear();
                assert!(matches!(
                    insert_many!(std::slice::from_ref(&candidate))
                        .on_conflict_target_do_update(invalid, &["revision"])
                        .execute_returning(cx, &conn)
                        .await,
                    Outcome::Err(_)
                ));
                assert!(
                    conn.statements().is_empty(),
                    "{d}: invalid bulk RETURNING target {invalid:?}"
                );
                assert!(matches!(
                    insert_many!(std::slice::from_ref(&candidate))
                        .on_conflict_target_do_update(invalid, &["revision"])
                        .execute(cx, &conn)
                        .await,
                    Outcome::Err(_)
                ));
                assert_eq!(grouped_unique_values(cx, &conn).await, expected, "{d}");
            }
        }
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
            &format!("{d}: cleanup grouped unique fixture"),
        );
    }
}

#[test]
fn grouped_unique_upserts_preserve_tenant_identity_and_atomicity_on_every_driver() {
    let ran = sqlmodel_e2e::run_owned_on_every_driver(&Cx::for_testing(), &GroupedUniqueUpserts);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_composite_teams")]
struct CompositeTeam {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    team_no: i64,
    name: String,
    #[sqlmodel(relationship(
        model = "CompositePlayer",
        remote_keys = ["team_tenant", "team_no"]
    ))]
    players: RelatedMany<CompositePlayer>,
    #[sqlmodel(relationship(
        model = "CompositeTag",
        link_table(
            table = "e2e_ops_composite_links",
            local_columns = ["team_tenant", "team_no"],
            remote_columns = ["tag_tenant", "tag_no"]
        )
    ))]
    tags: RelatedMany<CompositeTag>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_composite_players")]
struct CompositePlayer {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    player_no: i64,
    team_tenant: Option<i64>,
    team_no: Option<i64>,
    #[sqlmodel(relationship(
        model = "CompositeTeam",
        local_keys = ["team_tenant", "team_no"]
    ))]
    team: Lazy<CompositeTeam>,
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

#[test]
fn plain_and_prefixed_rows_preserve_unloaded_collection_mappings() {
    for prefix in [false, true] {
        let columns = |table: &str, names: &[&str]| {
            names
                .iter()
                .map(|name| {
                    if prefix {
                        format!("{table}__{name}")
                    } else {
                        (*name).to_owned()
                    }
                })
                .collect::<Vec<_>>()
        };
        let team = Team::from_row(&sqlmodel_core::Row::new(
            columns(Team::TABLE_NAME, &["name", "id"]),
            vec![Value::from("West"), Value::Int(7)],
        ))
        .unwrap();
        assert!(!team.players.is_loaded());
        assert_eq!(team.players.fk_column(), "team_id");
        assert_eq!(team.badges.fk_column(), "team_id");
        assert_eq!(team.players.parent_pk(), Some(&Value::BigInt(7)));
        let composite = CompositeTeam::from_row(&sqlmodel_core::Row::new(
            columns(CompositeTeam::TABLE_NAME, &["team_no", "name", "tenant"]),
            vec![Value::Int(7), Value::from("West"), Value::Int(42)],
        ))
        .unwrap();
        assert!(!composite.tags.is_loaded());
        assert_eq!(composite.tags.link_table(), Some(&COMPOSITE_TEAM_TAGS));
        let key = Value::Array(vec![Value::BigInt(42), Value::BigInt(7)]);
        assert_eq!(composite.players.parent_pk(), Some(&key));
        assert_eq!(composite.tags.parent_pk(), Some(&key));
    }
}

// Invalid handwritten metadata must fail before SQL dispatch even when a
// preceding include uses a valid relationship generated by the derive.
#[derive(Debug, Clone)]
struct InvalidCompositeTeam(CompositeTeam);

impl Model for InvalidCompositeTeam {
    const TABLE_NAME: &'static str = CompositeTeam::TABLE_NAME;
    const PRIMARY_KEY: &'static [&'static str] = CompositeTeam::PRIMARY_KEY;
    const RELATIONSHIPS: &'static [sqlmodel_core::RelationshipInfo] = &[
        CompositeTeam::RELATIONSHIPS[0],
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
        CompositeTeam::fields()
    }

    fn to_row(&self) -> Vec<(&'static str, Value)> {
        self.0.to_row()
    }

    fn from_row(row: &sqlmodel_core::Row) -> sqlmodel_core::Result<Self> {
        CompositeTeam::from_row(row).map(Self)
    }

    fn primary_key_value(&self) -> Vec<Value> {
        self.0.primary_key_value()
    }

    fn is_new(&self) -> bool {
        self.0.is_new()
    }

    fn hydrate_relationship(
        &mut self,
        relationship: &str,
        rows: &[sqlmodel_core::Row],
    ) -> sqlmodel_core::Result<()> {
        self.0.hydrate_relationship(relationship, rows)
    }
}

fn assert_composite_team_memberships(
    teams: &[CompositeTeam],
    expected: &[(i64, i64)],
    label: &str,
) {
    let actual: Vec<_> = teams
        .iter()
        .map(|team| (team.tenant, team.team_no))
        .collect();
    assert_eq!(actual, expected, "{label}");
    for team in teams {
        let tenant = team.tenant;
        let team_no = team.team_no;
        assert_eq!(team.name, format!("team-{tenant}-{team_no}"), "{label}");
        assert!(team.players.is_loaded() && team.tags.is_loaded(), "{label}");
        let parent_pk = Value::Array(vec![Value::BigInt(tenant), Value::BigInt(team_no)]);
        assert_eq!(
            team.players.parent_pk(),
            Some(&parent_pk),
            "{label}: one-to-many hydration must preserve the full parent key"
        );
        assert_eq!(
            team.tags.parent_pk(),
            Some(&parent_pk),
            "{label}: many-to-many hydration must preserve the full parent key"
        );
        assert_eq!(
            team.tags.link_table(),
            Some(&COMPOSITE_TEAM_TAGS),
            "{label}: hydration must preserve both link-key tuples"
        );
        let mut players: Vec<_> = team
            .players
            .iter()
            .map(|player| (player.tenant, player.player_no))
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
                player.team_tenant == Some(tenant) && player.team_no == Some(team_no)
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
            CompositePlayer::TABLE_NAME,
            CompositeTag::TABLE_NAME,
            CompositeTeam::TABLE_NAME,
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
            .create_table::<CompositeTeam>()
            .create_table::<CompositePlayer>()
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
                let team = CompositeTeam {
                    tenant,
                    team_no,
                    name: format!("team-{tenant}-{team_no}"),
                    players: RelatedMany::new("team_no"),
                    tags: RelatedMany::with_link_table(COMPOSITE_TEAM_TAGS),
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
                let player = CompositePlayer {
                    tenant,
                    player_no,
                    team_tenant: team_no.map(|_| tenant),
                    team_no,
                    team: Lazy::empty(),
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
                .eager(
                    EagerLoader::new()
                        .include_nested("players.team.players")
                        .include_nested("players.team.tags")
                        .include("tags"),
                )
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
            for team in &teams {
                for player in team.players.iter() {
                    let nested = player.team.get().expect("nested composite team");
                    assert_composite_team_memberships(
                        std::slice::from_ref(nested),
                        &[(team.tenant, team.team_no)],
                        &format!("{label}: players.team"),
                    );
                    assert!(
                        nested.players.iter().all(|leaf| !leaf.team.is_loaded()),
                        "{label}: unrequested fourth hop must stay unloaded"
                    );
                }
            }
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
                .map(|player| (player.tenant, player.player_no))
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
                if let Some(team_no) = player.team_no {
                    let team = player.team.get().expect("composite to-one must be loaded");
                    assert_eq!(
                        (team.tenant, team.team_no),
                        (player.tenant, team_no),
                        "{label}: wrong tenant"
                    );
                    assert_eq!(
                        team.name,
                        format!("team-{}-{team_no}", player.tenant),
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
                let mut query = select!(InvalidCompositeTeam)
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

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_eager_departments")]
struct EagerDepartment {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_eager_employees")]
struct EagerEmployee {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    manager_id: Option<i64>,
    mentor_id: Option<i64>,
    department_id: Option<i64>,
    #[sqlmodel(relationship(model = "EagerEmployee", foreign_key = "manager_id"))]
    manager: Lazy<EagerEmployee>,
    #[sqlmodel(relationship(model = "EagerEmployee", foreign_key = "mentor_id"))]
    mentor: Lazy<EagerEmployee>,
    #[sqlmodel(relationship(model = "EagerEmployee", remote_key = "manager_id"))]
    reports: RelatedMany<EagerEmployee>,
    #[sqlmodel(relationship(model = "EagerDepartment", foreign_key = "department_id"))]
    department: Lazy<EagerDepartment>,
    #[sqlmodel(relationship(
        model = "EagerSkill",
        link_table(
            table = "e2e_ops_eager_employee_skills",
            local_column = "employee_id",
            remote_column = "skill_id"
        )
    ))]
    skills: RelatedMany<EagerSkill>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_eager_skills")]
struct EagerSkill {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    #[sqlmodel(relationship(
        model = "EagerEmployee",
        link_table(
            table = "e2e_ops_eager_employee_skills",
            local_column = "skill_id",
            remote_column = "employee_id"
        )
    ))]
    employees: RelatedMany<EagerEmployee>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_eager_employee_skills")]
struct EagerEmployeeSkill {
    #[sqlmodel(primary_key)]
    employee_id: i64,
    #[sqlmodel(primary_key)]
    skill_id: i64,
}

const EAGER_EMPLOYEE_ROWS: [(i64, &str, Option<i64>, Option<i64>, Option<i64>); 6] = [
    (1, "Ada", None, None, Some(10)),
    (2, "Bea", Some(1), Some(3), Some(10)),
    (3, "Cy", Some(1), Some(2), Some(20)),
    (4, "Dee", Some(2), Some(3), Some(20)),
    (5, "Eli", Some(2), None, None),
    (6, "Fay", None, None, None),
];
const EAGER_SKILL_LINKS: [(i64, i64); 8] = [
    (1, 1),
    (1, 2),
    (2, 1),
    (2, 3),
    (3, 2),
    (4, 1),
    (4, 2),
    (6, 3),
];

fn expected_eager_employee(id: i64) -> (i64, &'static str, Option<i64>, Option<i64>, Option<i64>) {
    EAGER_EMPLOYEE_ROWS
        .iter()
        .copied()
        .find(|row| row.0 == id)
        .expect("seeded employee")
}

fn expected_eager_skills(employee_id: i64) -> Vec<i64> {
    EAGER_SKILL_LINKS
        .iter()
        .filter_map(|&(employee, skill)| (employee == employee_id).then_some(skill))
        .collect()
}

fn assert_eager_department(employee: &EagerEmployee, label: &str) {
    assert!(
        employee.department.is_loaded(),
        "{label}: department not loaded"
    );
    assert_eq!(
        employee.department.get().map(|department| department.id),
        expected_eager_employee(employee.id).4,
        "{label}: department attached to wrong path"
    );
    if let Some(department) = employee.department.get() {
        assert_eq!(
            department.name,
            if department.id == 10 {
                "Engineering"
            } else {
                "Operations"
            },
            "{label}"
        );
    }
}

fn assert_nested_eager_employees(employees: &[EagerEmployee], expected: &[i64], label: &str) {
    assert_eq!(
        employees
            .iter()
            .map(|employee| employee.id)
            .collect::<Vec<_>>(),
        expected,
        "{label}: parent identities"
    );
    for employee in employees {
        let (_, name, manager_id, mentor_id, _) = expected_eager_employee(employee.id);
        assert_eq!(employee.name, name, "{label}");
        assert!(employee.manager.is_loaded(), "{label}: manager not loaded");
        assert!(employee.mentor.is_loaded(), "{label}: mentor not loaded");
        assert_eq!(
            employee.manager.get().map(|manager| manager.id),
            manager_id,
            "{label}"
        );
        assert_eq!(
            employee.mentor.get().map(|mentor| mentor.id),
            mentor_id,
            "{label}"
        );
        assert!(
            !employee.department.is_loaded(),
            "{label}: unrequested root path was populated"
        );

        if let Some(manager) = employee.manager.get() {
            assert_eq!(
                manager.name,
                expected_eager_employee(manager.id).1,
                "{label}"
            );
            assert!(
                manager.manager.is_loaded(),
                "{label}: nested manager not loaded"
            );
            assert_eq!(
                manager.manager.get().map(|ancestor| ancestor.id),
                expected_eager_employee(manager.id).2,
                "{label}: wrong second-level manager"
            );
            assert!(
                !manager.mentor.is_loaded(),
                "{label}: sibling path leaked into manager"
            );
        }
        if let Some(mentor) = employee.mentor.get() {
            assert_eq!(mentor.name, expected_eager_employee(mentor.id).1, "{label}");
            assert_eager_department(mentor, label);
            assert!(
                !mentor.manager.is_loaded(),
                "{label}: manager path leaked into mentor"
            );
        }

        assert!(employee.reports.is_loaded(), "{label}: reports not loaded");
        let mut reports: Vec<_> = employee.reports.iter().map(|report| report.id).collect();
        reports.sort_unstable();
        let expected_reports: Vec<_> = EAGER_EMPLOYEE_ROWS
            .iter()
            .filter_map(|row| (row.2 == Some(employee.id)).then_some(row.0))
            .collect();
        assert_eq!(
            reports, expected_reports,
            "{label}: incomplete or misassigned reports"
        );
        for report in employee.reports.iter() {
            assert_eq!(report.name, expected_eager_employee(report.id).1, "{label}");
            assert_eager_department(report, label);
            assert!(
                !report.manager.is_loaded(),
                "{label}: unrelated branch populated report.manager"
            );
            assert!(
                report.skills.is_loaded(),
                "{label}: nested many-to-many collection not loaded"
            );
            let mut skills: Vec<_> = report.skills.iter().map(|skill| skill.id).collect();
            skills.sort_unstable();
            assert_eq!(
                skills,
                expected_eager_skills(report.id),
                "{label}: report skills"
            );
            assert!(
                report
                    .skills
                    .iter()
                    .all(|skill| !skill.employees.is_loaded()),
                "{label}: root skills.employees leaked into reports.skills"
            );
        }

        assert!(employee.skills.is_loaded(), "{label}: skills not loaded");
        let mut skills: Vec<_> = employee.skills.iter().map(|skill| skill.id).collect();
        skills.sort_unstable();
        assert_eq!(
            skills,
            expected_eager_skills(employee.id),
            "{label}: root skills"
        );
        for skill in employee.skills.iter() {
            assert_eq!(skill.name, format!("skill-{}", skill.id), "{label}");
            assert!(
                skill.employees.is_loaded(),
                "{label}: nested reverse link not loaded"
            );
            let mut coworkers: Vec<_> =
                skill.employees.iter().map(|coworker| coworker.id).collect();
            coworkers.sort_unstable();
            let expected_coworkers: Vec<_> = EAGER_SKILL_LINKS
                .iter()
                .filter_map(|&(coworker, skill_id)| (skill_id == skill.id).then_some(coworker))
                .collect();
            assert_eq!(
                coworkers, expected_coworkers,
                "{label}: nested link fanout was truncated"
            );
            for coworker in skill.employees.iter() {
                assert_eq!(
                    coworker.name,
                    expected_eager_employee(coworker.id).1,
                    "{label}"
                );
                assert!(
                    !coworker.manager.is_loaded(),
                    "{label}: nested leaf over-hydrated"
                );
            }
        }
    }
}

struct NestedEagerRelationships;

impl sqlmodel_e2e::OwnedScenario for NestedEagerRelationships {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, conn: C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let conn = sqlmodel_e2e::CapturingConnection::new(conn);
        let tables = [
            EagerEmployeeSkill::TABLE_NAME,
            EagerEmployee::TABLE_NAME,
            EagerSkill::TABLE_NAME,
            EagerDepartment::TABLE_NAME,
        ];
        for table in tables {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE IF EXISTS {}", dialect.quote_table(table)),
                    &[],
                )
                .await,
                &format!("{d}: drop stale nested eager {table}"),
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<EagerDepartment>()
            .create_table::<EagerEmployee>()
            .create_table::<EagerSkill>()
            .create_table::<EagerEmployeeSkill>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                &format!("{d}: nested eager ddl"),
            );
        }
        for (id, name) in [(10, "Engineering"), (20, "Operations")] {
            let department = EagerDepartment {
                id,
                name: name.to_string(),
            };
            expect_outcome(
                insert!(&department).execute(cx, &conn).await,
                &format!("{d}: department seed"),
            );
        }
        for (id, name, manager_id, mentor_id, department_id) in EAGER_EMPLOYEE_ROWS {
            let employee = EagerEmployee {
                id,
                name: name.to_string(),
                manager_id,
                mentor_id,
                department_id,
                manager: Lazy::empty(),
                mentor: Lazy::empty(),
                reports: RelatedMany::new("manager_id"),
                department: Lazy::empty(),
                skills: RelatedMany::with_link_table(sqlmodel_core::LinkTableInfo::new(
                    EagerEmployeeSkill::TABLE_NAME,
                    "employee_id",
                    "skill_id",
                )),
            };
            expect_outcome(
                insert!(&employee).execute(cx, &conn).await,
                &format!("{d}: employee seed"),
            );
        }
        for id in 1..=3 {
            let skill = EagerSkill {
                id,
                name: format!("skill-{id}"),
                employees: RelatedMany::with_link_table(sqlmodel_core::LinkTableInfo::new(
                    EagerEmployeeSkill::TABLE_NAME,
                    "skill_id",
                    "employee_id",
                )),
            };
            expect_outcome(
                insert!(&skill).execute(cx, &conn).await,
                &format!("{d}: skill seed"),
            );
        }
        for (employee_id, skill_id) in EAGER_SKILL_LINKS {
            let link = EagerEmployeeSkill {
                employee_id,
                skill_id,
            };
            expect_outcome(
                insert!(&link).execute(cx, &conn).await,
                &format!("{d}: skill link seed"),
            );
        }

        for paginated in [false, true] {
            conn.clear();
            let loader = EagerLoader::new()
                .include("manager")
                .include_nested("manager.manager")
                .include("manager")
                .include_nested("mentor.department")
                .include_nested("reports.department")
                .include_nested("reports.skills")
                .include_nested("reports.skills")
                .include_nested("skills.employees");
            let mut query = select!(EagerEmployee)
                .eager(loader)
                .order_by(Expr::qualified(EagerEmployee::TABLE_NAME, "id").asc());
            if paginated {
                query = query.limit(2).offset(1);
            }
            let label = format!("{d}: nested eager paginated={paginated}");
            let employees = expect_outcome(query.all_eager(cx, &conn).await, &label);
            assert_nested_eager_employees(
                &employees,
                if paginated {
                    &[2, 3]
                } else {
                    &[1, 2, 3, 4, 5, 6]
                },
                &label,
            );
            assert_eq!(
                conn.statements().len(),
                1,
                "{label}: nested paths caused extra queries"
            );
        }

        // The same physical employee table is loaded in two roles. Let callers
        // address the chosen role without depending on generated alias spelling.
        conn.clear();
        let query =
            select!(EagerEmployee).eager(EagerLoader::new().include("manager").include("mentor"));
        let manager_alias = query.eager_alias("manager").expect("manager SQL qualifier");
        let mentor_alias = query.eager_alias("mentor").expect("mentor SQL qualifier");
        assert_ne!(
            manager_alias, mentor_alias,
            "{d}: repeated table paths share an alias"
        );
        assert_ne!(
            manager_alias,
            EagerEmployee::TABLE_NAME,
            "{d}: self join shadows the root"
        );
        let employees = expect_outcome(
            query
                .filter(Expr::qualified(mentor_alias, "id").eq(3_i64))
                .order_by(Expr::qualified(EagerEmployee::TABLE_NAME, "id").asc())
                .all_eager(cx, &conn)
                .await,
            &format!("{d}: filter repeated relationship path"),
        );
        assert_eq!(
            employees
                .iter()
                .map(|employee| employee.id)
                .collect::<Vec<_>>(),
            vec![2, 4],
            "{d}"
        );
        assert_eq!(
            employees
                .iter()
                .map(|employee| employee.manager.get().unwrap().id)
                .collect::<Vec<_>>(),
            vec![1, 2],
            "{d}"
        );
        assert!(
            employees
                .iter()
                .all(|employee| employee.mentor.get().unwrap().id == 3),
            "{d}"
        );
        assert_eq!(conn.statements().len(), 1, "{d}");

        for path in ["unknown", "manager.unknown", "reports.skills.unknown"] {
            for paginated in [false, true] {
                conn.clear();
                let mut query =
                    select!(EagerEmployee).eager(EagerLoader::new().include_nested(path));
                if paginated {
                    query = query.limit(1);
                }
                match query.all_eager(cx, &conn).await {
                    Outcome::Err(error) => {
                        assert!(error.to_string().contains("unknown"), "{d}: {error}")
                    }
                    other => panic!("{d}: invalid nested path {path} should fail, got {other:?}"),
                }
                assert!(
                    conn.statements().is_empty(),
                    "{d}: invalid nested path dispatched SQL"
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
                &format!("{d}: cleanup nested eager {table}"),
            );
        }
    }
}

#[test]
fn nested_eager_paths_keep_self_roles_and_complete_collections_on_every_available_driver() {
    let cx = Cx::for_testing();
    let ran = sqlmodel_e2e::run_owned_on_every_driver(&cx, &NestedEagerRelationships);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_returning_identities")]
struct ReturningIdentity {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    label: String,
}

fn returning_identities(rows: &[sqlmodel_core::Row]) -> Vec<(i64, i64, String)> {
    let mut values = rows
        .iter()
        .map(|row| {
            (
                row.get_named("tenant").unwrap(),
                row.get_named("id").unwrap(),
                row.get_named("label").unwrap(),
            )
        })
        .collect::<Vec<_>>();
    values.sort();
    values
}

async fn returning_identity_snapshot<C: Connection>(cx: &Cx, conn: &C) -> Vec<(i64, i64, String)> {
    let sql = format!(
        "SELECT * FROM {}",
        conn.dialect().quote_table(ReturningIdentity::TABLE_NAME)
    );
    returning_identities(&expect_outcome(
        conn.query(cx, &sql, &[]).await,
        "returning identity snapshot",
    ))
}

struct ReturningIdentities;

impl Scenario for ReturningIdentities {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let dialect = driver.dialect();
        let table = dialect.quote_table(ReturningIdentity::TABLE_NAME);
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            "drop returning fixture",
        );
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<ReturningIdentity>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                "create returning fixture",
            );
        }
        let seed = [
            ReturningIdentity {
                tenant: 1,
                id: 1,
                label: "first".into(),
            },
            ReturningIdentity {
                tenant: 1,
                id: 2,
                label: "second".into(),
            },
            ReturningIdentity {
                tenant: 2,
                id: 1,
                label: "other".into(),
            },
        ];
        expect_outcome(
            insert_many!(&seed).execute(cx, conn).await,
            "seed returning identities",
        );

        assert_eq!(
            expect_outcome(
                insert!(&seed[0])
                    .on_conflict_do_nothing()
                    .execute(cx, conn)
                    .await,
                "skipped composite identity has no scalar insert ID",
            ),
            0,
            "{}",
            driver.name()
        );

        let moved = expect_outcome(
            UpdateBuilder::<ReturningIdentity>::empty()
                .set("tenant", 3_i64)
                .set("label", "moved")
                .filter(Expr::col("tenant").eq(1_i64))
                .execute_returning(cx, conn)
                .await,
            "move composite keys with returning",
        );
        assert_eq!(
            returning_identities(&moved),
            vec![(3, 1, "moved".into()), (3, 2, "moved".into())],
            "{}",
            driver.name()
        );
        let unchanged = expect_outcome(
            UpdateBuilder::<ReturningIdentity>::empty()
                .set("label", "moved")
                .filter(Expr::col("tenant").eq(3_i64))
                .execute_returning(cx, conn)
                .await,
            "no-op update still returns matched rows",
        );
        assert_eq!(
            returning_identities(&unchanged),
            returning_identities(&moved)
        );
        let before = returning_identity_snapshot(cx, conn).await;
        let collision = UpdateBuilder::<ReturningIdentity>::empty()
            .set("tenant", 2_i64)
            .filter(Expr::col("tenant").eq(3_i64))
            .execute_returning(cx, conn)
            .await;
        assert!(
            matches!(collision, Outcome::Err(_)),
            "{}: key collision: {collision:?}",
            driver.name()
        );
        assert_eq!(
            returning_identity_snapshot(cx, conn).await,
            before,
            "key collision must roll back every write"
        );
        let removed = expect_outcome(
            DeleteBuilder::<ReturningIdentity>::new()
                .filter(Expr::col("tenant").eq(3_i64))
                .execute_returning(cx, conn)
                .await,
            "delete complete composite identities",
        );
        assert_eq!(returning_identities(&removed), returning_identities(&moved));
        assert_eq!(
            returning_identity_snapshot(cx, conn).await,
            vec![(2, 1, "other".into())]
        );
        let absent = expect_outcome(
            UpdateBuilder::<ReturningIdentity>::empty()
                .set("label", "absent")
                .filter(Expr::col("tenant").eq(999_i64))
                .execute_returning(cx, conn)
                .await,
            "empty returning selection",
        );
        assert!(absent.is_empty());

        if dialect == Dialect::Mysql {
            expect_outcome(
                conn.execute(cx, &format!("DELETE FROM {table}"), &[]).await,
                "reset returning fixture",
            );
            expect_outcome(
                insert_many!(&seed).execute(cx, conn).await,
                "reseed returning fixture",
            );
            // The first predicate evaluation acquires a connection-specific
            // advisory lock; subsequent evaluations are false. CASE makes the
            // dependency explicit, without relying on user-variable evaluation
            // order or concurrent scheduler timing.
            let release = "SELECT RELEASE_LOCK(CONCAT('sqlmodel_returning_', CONNECTION_ID()))";
            expect_outcome(
                conn.query(cx, release, &[]).await,
                "reset volatile selector",
            );
            let volatile = Expr::raw(
                "CASE WHEN IS_USED_LOCK(CONCAT('sqlmodel_returning_', CONNECTION_ID())) IS NULL THEN GET_LOCK(CONCAT('sqlmodel_returning_', CONNECTION_ID()), 0) ELSE 0 END = 1",
            );
            let rows = expect_outcome(
                UpdateBuilder::<ReturningIdentity>::empty()
                    .set("label", "selected")
                    .filter(volatile.clone())
                    .execute_returning(cx, conn)
                    .await,
                "update evaluates target predicate once",
            );
            assert!(!rows.is_empty(), "volatile selector must choose a witness");
            let returned = returning_identities(&rows);
            assert!(
                returned.iter().all(|row| row.2 == "selected"),
                "returned rows must actually be updated"
            );
            let changed = returning_identity_snapshot(cx, conn)
                .await
                .into_iter()
                .filter(|row| row.2 == "selected")
                .collect::<Vec<_>>();
            assert_eq!(
                changed, returned,
                "every changed row is returned exactly once"
            );

            expect_outcome(
                conn.query(cx, release, &[]).await,
                "reset volatile delete selector",
            );
            let before = returning_identity_snapshot(cx, conn).await;
            let rows = expect_outcome(
                DeleteBuilder::<ReturningIdentity>::new()
                    .filter(volatile)
                    .execute_returning(cx, conn)
                    .await,
                "delete evaluates target predicate once",
            );
            let returned = returning_identities(&rows);
            assert!(!returned.is_empty());
            let expected = before
                .into_iter()
                .filter(|row| !returned.contains(row))
                .collect::<Vec<_>>();
            assert_eq!(
                returning_identity_snapshot(cx, conn).await,
                expected,
                "exactly the returned rows were deleted"
            );
            expect_outcome(
                conn.query(cx, release, &[]).await,
                "release volatile selector lock",
            );

            let trigger_rows = [
                ReturningIdentity {
                    tenant: 4,
                    id: 4,
                    label: "trigger".into(),
                },
                ReturningIdentity {
                    tenant: 4,
                    id: 7,
                    label: "decoy".into(),
                },
            ];
            expect_outcome(
                insert_many!(&trigger_rows).execute(cx, conn).await,
                "seed trigger and unrelated destination witness",
            );
            expect_outcome(conn.execute(cx, &format!("CREATE TRIGGER e2e_ops_returning_redirect BEFORE UPDATE ON {table} FOR EACH ROW SET NEW.id = NEW.id + 100"), &[]).await, "install key redirect trigger");
            let before = returning_identity_snapshot(cx, conn).await;
            for destination in [None, Some(7_i64), Some(8_i64)] {
                let mut update = UpdateBuilder::<ReturningIdentity>::empty()
                    .set("label", "wrong")
                    .filter(Expr::col("tenant").eq(4_i64).and(Expr::col("id").eq(4_i64)));
                if let Some(id) = destination {
                    update = update.set("id", id);
                }
                assert!(
                    matches!(update.execute_returning(cx, conn).await, Outcome::Err(_)),
                    "an unknown trigger-assigned key must not return an unrelated row"
                );
                assert_eq!(
                    returning_identity_snapshot(cx, conn).await,
                    before,
                    "unidentifiable readback rolls back the update"
                );
            }
            expect_outcome(
                conn.execute(cx, "DROP TRIGGER e2e_ops_returning_redirect", &[])
                    .await,
                "remove key redirect trigger",
            );
        }
        let composite = [
            ReturningIdentity {
                tenant: 700,
                id: 1,
                label: "same-id-first-tenant".into(),
            },
            ReturningIdentity {
                tenant: 701,
                id: 1,
                label: "same-id-other-tenant".into(),
            },
        ];
        expect_outcome(
            insert_many!(&composite).execute(cx, conn).await,
            "seed composite upsert identities",
        );
        let changed = [
            ReturningIdentity {
                tenant: 700,
                id: 1,
                label: "updated-tuple".into(),
            },
            ReturningIdentity {
                tenant: 702,
                id: 1,
                label: "new-tuple".into(),
            },
        ];
        let rows = expect_outcome(
            insert_many!(&changed)
                .on_conflict_target_do_update(&["id", "tenant"], &["label"])
                .execute_returning(cx, conn)
                .await,
            "upsert RETURNING keeps full composite keys and reordered targets",
        );
        assert_eq!(
            returning_identities(&rows),
            [
                (700, 1, "updated-tuple".into()),
                (702, 1, "new-tuple".into())
            ]
        );
        assert!(returning_identity_snapshot(cx, conn).await.contains(&(
            701,
            1,
            "same-id-other-tenant".into()
        )));
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
            "cleanup returning fixture",
        );
    }
}

#[test]
fn mutations_return_the_exact_written_or_deleted_composite_identities() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &ReturningIdentities);
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
}

#[derive(sqlmodel::Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
#[sqlmodel(table = "e2e_joined_members", inheritance = "joined")]
struct JoinedMember {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(unique)]
    name: String,
    #[sqlmodel(unique)]
    email: String,
    #[sqlmodel(sql_type = "VARCHAR(12)", column_constraints = ["category <> 'invalid'"])]
    category: String,
}

#[derive(sqlmodel::Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
#[sqlmodel(table = "e2e_joined_ratings", inherits = "JoinedMember")]
struct JoinedRating {
    #[sqlmodel(parent)]
    member: JoinedMember,
    #[sqlmodel(primary_key)]
    id: Option<i64>,
    #[sqlmodel(unique)]
    rating: String,
}

fn joined_rating(id: Option<i64>, name: &str, rating: &str) -> JoinedRating {
    JoinedRating {
        member: JoinedMember {
            id,
            name: name.into(),
            email: format!("{name}@example.test"),
            category: "member".into(),
        },
        id,
        rating: rating.into(),
    }
}

struct JoinedUpserts;

impl Scenario for JoinedUpserts {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let dialect = driver.dialect();
        let parent = dialect.quote_table(JoinedMember::TABLE_NAME);
        let child = dialect.quote_table(JoinedRating::TABLE_NAME);
        for table in [&child, &parent] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                    .await,
                "reset joined upsert fixture",
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<JoinedMember>()
            .create_table::<JoinedRating>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                "create joined upsert fixture",
            );
        }
        let seed = [
            joined_rating(Some(42), "Alex", "A"),
            joined_rating(Some(2), "Sam", "C"),
        ];
        expect_outcome(
            insert_many!(&seed).execute(cx, conn).await,
            "seed distinct joined identities",
        );
        let rows = [
            joined_rating(None, "Alex", "B"),
            joined_rating(Some(999), "Alex", "D"),
        ];
        let returned = expect_outcome(
            insert_many!(&rows)
                .on_conflict_target_do_update(&["name"], &["rating"])
                .execute_returning(cx, conn)
                .await,
            "resolve generated and explicit candidates through the actual parent identity",
        );
        let ids = returned
            .iter()
            .map(|r| r.get_named::<i64>("e2e_joined_members__id").unwrap())
            .collect::<Vec<_>>();
        let grades = returned
            .iter()
            .map(|r| r.get_named::<String>("e2e_joined_ratings__rating").unwrap())
            .collect::<Vec<_>>();
        assert_eq!(ids, [42, 42], "{}", driver.name());
        assert_eq!(grades, ["B", "D"], "{}", driver.name());

        let redirect = joined_rating(Some(2), "Alex", "C");
        assert!(
            matches!(
                insert!(&redirect)
                    .on_conflict_target_do_update(&["name"], &["rating"])
                    .execute(cx, conn)
                    .await,
                Outcome::Err(_)
            ),
            "a collision on a different child's unique index must roll back"
        );

        let mut other_unique = joined_rating(None, "New", "unrelated");
        other_unique.member.email = "Sam@example.test".into();
        let mixed = [joined_rating(None, "Alex", "provisional"), other_unique];
        assert!(
            matches!(
                insert_many!(&mixed)
                    .on_conflict_target_do_update(&["name"], &["rating"])
                    .execute_returning(cx, conn)
                    .await,
                Outcome::Err(_)
            ),
            "a generated ID must not allow an unrelated parent unique index to redirect the write"
        );
        let invalid_target = joined_rating(None, "Unexpected", "unexpected");
        assert!(
            matches!(
                insert!(&invalid_target)
                    .on_conflict_target_do_update(&["category"], &["rating"])
                    .execute(cx, conn)
                    .await,
                Outcome::Err(_)
            ),
            "a generated ID must not bypass conflict-target validation"
        );
        let state = expect_outcome(conn.query(cx, &format!(
            "SELECT p.id, p.name, c.rating FROM {parent} p JOIN {child} c ON p.id = c.id ORDER BY p.id"
        ), &[]).await, "read committed joined identities");
        let actual = state
            .iter()
            .map(|r| {
                (
                    r.get_as::<i64>(0).unwrap(),
                    r.get_as::<String>(1).unwrap(),
                    r.get_as::<String>(2).unwrap(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            [
                (2, "Sam".into(), "C".into()),
                (42, "Alex".into(), "D".into())
            ]
        );
        let fresh = joined_rating(None, "Fresh", "F");
        let row = expect_outcome(
            insert!(&fresh)
                .on_conflict_target_do_update(&["name"], &["rating"])
                .execute_returning(cx, conn)
                .await,
            "read newly generated parent and child",
        )
        .unwrap();
        let fresh_id: i64 = row.get_named("e2e_joined_members__id").unwrap();
        assert!(fresh_id > 0 && fresh_id != 42 && fresh_id != 2);
        assert_eq!(
            row.get_named::<i64>("e2e_joined_ratings__id").unwrap(),
            fresh_id
        );
        let ignored = joined_rating(None, "Alex", "unwritten");
        assert!(
            expect_outcome(
                insert!(&ignored)
                    .on_conflict_do_nothing()
                    .execute_returning(cx, conn)
                    .await,
                "skip existing generated-key parent",
            )
            .is_none()
        );
        let new_and_duplicate = [
            joined_rating(Some(42), "unused", "unchanged"),
            joined_rating(None, "Newly added", "new rating"),
            joined_rating(None, "Newly added", "same batch conflict"),
        ];
        let returned = expect_outcome(
            insert_many!(&new_and_duplicate)
                .on_conflict_do_nothing()
                .execute_returning(cx, conn)
                .await,
            "return only the newly inserted joined row",
        );
        assert_eq!(returned.len(), 1);
        assert_eq!(
            returned[0]
                .get_named::<String>("e2e_joined_ratings__rating")
                .unwrap(),
            "new rating"
        );
        assert_eq!(
            expect_outcome(
                insert_many!(&new_and_duplicate)
                    .on_conflict_do_nothing()
                    .execute(cx, conn)
                    .await,
                "count skipped parent conflicts"
            ),
            0
        );
        let mut invalid = joined_rating(None, "Bad check", "bad check");
        invalid.member.category = "invalid".into();
        let child_conflict = joined_rating(None, "Bad child", "D");
        for bad in [invalid, child_conflict] {
            let batch = [joined_rating(None, "Pending", "pending"), bad];
            assert!(
                matches!(
                    insert_many!(&batch)
                        .on_conflict_do_nothing()
                        .execute(cx, conn)
                        .await,
                    Outcome::Err(_)
                ),
                "a parent CHECK or a duplicate in the child must fail the batch"
            );
        }
        if dialect == Dialect::Mysql {
            let mut truncated = joined_rating(None, "Bad width", "bad width");
            truncated.member.category = "more than twelve characters".into();
            expect_outcome(
                conn.execute(cx, "SET @joined_upsert_sql_mode = @@SESSION.sql_mode", &[])
                    .await,
                "save session SQL mode",
            );
            expect_outcome(conn.execute(cx, "SET SESSION sql_mode = CONCAT_WS(',', NULLIF(@joined_upsert_sql_mode, ''), 'STRICT_ALL_TABLES')", &[]).await, "exercise strict-mode truncation");
            assert!(
                matches!(
                    insert!(&truncated)
                        .on_conflict_do_nothing()
                        .execute(cx, conn)
                        .await,
                    Outcome::Err(_)
                ),
                "strict-mode data truncation must reach the caller"
            );
            expect_outcome(
                conn.execute(cx, "SET SESSION sql_mode = @joined_upsert_sql_mode", &[])
                    .await,
                "restore session SQL mode",
            );
        }
        let borrowed = expect_outcome(
            conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
            "start caller transaction",
        );
        let borrowed_batch = [
            joined_rating(None, "Newly added", "skip"),
            joined_rating(None, "Borrowed", "borrowing"),
        ];
        assert_eq!(
            expect_outcome(
                insert_many!(&borrowed_batch)
                    .on_conflict_do_nothing()
                    .execute_in_transaction(cx, &borrowed, dialect)
                    .await,
                "run inside caller transaction"
            ),
            1
        );
        expect_outcome(
            borrowed.rollback(cx).await,
            "caller rolls back its own transaction",
        );
        let count = expect_outcome(
            conn.query_one(cx, &format!("SELECT COUNT(*) FROM {parent}"), &[])
                .await,
            "count committed parents",
        )
        .unwrap();
        assert_eq!(
            count.get_as::<i64>(0).unwrap(),
            4,
            "no orphan or uncommitted parent may survive"
        );
        for table in [&child, &parent] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                "cleanup joined upsert fixture",
            );
        }
    }
}

#[test]
fn joined_upserts_write_only_the_surviving_parent_and_child() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &JoinedUpserts);
    assert!(ran.contains(&"c-sqlite(memory)"), "{ran:?}");
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
#[sqlmodel(
    table = "e2e_ops_upsert_subtypes",
    inheritance = "single",
    discriminator = "kind"
)]
struct UpsertRecord {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(unique)]
    name: String,
    kind: String,
    note: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(inherits = "UpsertRecord", discriminator_value = "owned")]
struct OwnedUpsertRecord {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(unique)]
    name: String,
    note: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(inherits = "UpsertRecord", discriminator_value = "owned")]
struct ReadOnlyUpsertRecord {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    #[sqlmodel(skip_update)]
    name: String,
    #[sqlmodel(skip_update)]
    kind: String,
    #[sqlmodel(skip_update)]
    note: String,
}

struct SubtypeUpserts;

impl Scenario for SubtypeUpserts {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let table = driver.dialect().quote_table(UpsertRecord::TABLE_NAME);
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            "reset subtype upsert fixture",
        );
        for sql in SchemaBuilder::new()
            .dialect(driver.dialect())
            .create_table::<UpsertRecord>()
            .create_table::<OwnedUpsertRecord>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                "create subtype upsert fixture",
            );
        }
        let seed = [
            UpsertRecord {
                id: None,
                name: "sibling".into(),
                kind: "other".into(),
                note: "sibling-original".into(),
            },
            UpsertRecord {
                id: None,
                name: "owned".into(),
                kind: "owned".into(),
                note: "owned-original".into(),
            },
        ];
        expect_outcome(
            insert_many!(&seed).execute(cx, conn).await,
            "seed subtype owners",
        );
        let snapshot = async || {
            expect_outcome(
                select!(UpsertRecord)
                    .order_by(Expr::col("id").asc())
                    .all(cx, conn)
                    .await,
                "snapshot all subtype rows",
            )
        };
        let before = snapshot().await;
        for (id, target) in [(1, "id"), (99, "name")] {
            let wrong = OwnedUpsertRecord {
                id: Some(id),
                name: "sibling".into(),
                note: "must-not-change-sibling".into(),
            };
            for columns in [&["note"][..], &[][..]] {
                assert!(matches!(
                    insert!(&wrong)
                        .on_conflict_target_do_update(&[target], columns)
                        .execute_returning(cx, conn)
                        .await,
                    Outcome::Err(_)
                ));
                assert_eq!(snapshot().await, before);
                assert!(matches!(
                    insert!(&wrong)
                        .on_conflict_target_do_update(&[target], columns)
                        .execute(cx, conn)
                        .await,
                    Outcome::Err(_)
                ));
                assert_eq!(snapshot().await, before);
            }
            assert!(
                expect_outcome(
                    insert!(&wrong)
                        .on_conflict_do_nothing()
                        .execute_returning(cx, conn)
                        .await,
                    "DO NOTHING still skips a sibling collision",
                )
                .is_none()
            );
        }
        let mixed = [
            OwnedUpsertRecord {
                id: Some(99),
                name: "owned".into(),
                note: "must-roll-back".into(),
            },
            OwnedUpsertRecord {
                id: None,
                name: "batch-prefix".into(),
                note: "must-roll-back-insert".into(),
            },
            OwnedUpsertRecord {
                id: Some(100),
                name: "sibling".into(),
                note: "must-not-change-sibling".into(),
            },
        ];
        assert!(matches!(
            insert_many!(&mixed)
                .on_conflict_target_do_update(&["name"], &["note"])
                .execute_returning(cx, conn)
                .await,
            Outcome::Err(_)
        ));
        assert_eq!(snapshot().await, before);
        assert!(matches!(
            insert_many!(&mixed)
                .on_conflict_target_do_update(&["name"], &["note"])
                .execute(cx, conn)
                .await,
            Outcome::Err(_)
        ));
        assert_eq!(snapshot().await, before);

        let tx = expect_outcome(
            conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
            "borrowed subtype upsert transaction",
        );
        assert!(matches!(
            insert_many!(&mixed)
                .on_conflict_target_do_update(&["name"], &["note"])
                .execute_in_transaction(cx, &tx, driver.dialect())
                .await,
            Outcome::Err(_)
        ));
        expect_outcome(
            tx.rollback(cx).await,
            "owner rolls back failed subtype batch",
        );
        assert_eq!(snapshot().await, before);

        let valid = OwnedUpsertRecord {
            id: Some(99),
            name: "owned".into(),
            note: "valid-update".into(),
        };
        let row = expect_outcome(
            insert!(&valid)
                .on_conflict_target_do_update(&["name"], &["note"])
                .execute_returning(cx, conn)
                .await,
            "update matching subtype only",
        )
        .unwrap();
        assert_eq!(row.get_named::<i64>("id").unwrap(), 2);
        assert_eq!(row.get_named::<String>("kind").unwrap(), "owned");
        assert_eq!(row.get_named::<String>("note").unwrap(), "valid-update");
        assert_eq!(
            expect_outcome(
                insert!(&valid)
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute(cx, conn)
                    .await,
                "scalar ID identifies the surviving subtype row",
            ),
            2
        );

        let repeated = [
            OwnedUpsertRecord {
                id: None,
                name: "owned".into(),
                note: "first-image".into(),
            },
            OwnedUpsertRecord {
                id: Some(100),
                name: "owned".into(),
                note: "second-image".into(),
            },
        ];
        let images = expect_outcome(
            insert_many!(&repeated)
                .on_conflict_target_do_update(&["name"], &["note"])
                .execute_returning(cx, conn)
                .await,
            "preserve sequential subtype post-images",
        );
        assert_eq!(images.len(), 2);
        for (row, note) in images.iter().zip(["first-image", "second-image"]) {
            assert_eq!(row.get_named::<i64>("id").unwrap(), 2);
            assert_eq!(row.get_named::<String>("note").unwrap(), note);
            assert_eq!(row.get_named::<String>("kind").unwrap(), "owned");
        }

        let readonly = ReadOnlyUpsertRecord {
            id: Some(2),
            name: "must-not-replace-name".into(),
            kind: "owned".into(),
            note: "must-not-replace-note".into(),
        };
        let unchanged = expect_outcome(
            insert!(&readonly)
                .on_conflict_do_update(&[])
                .execute_returning(cx, conn)
                .await,
            "empty writable update set returns the owned survivor",
        )
        .unwrap();
        assert_eq!(unchanged.get_named::<String>("name").unwrap(), "owned");
        assert_eq!(
            unchanged.get_named::<String>("note").unwrap(),
            "second-image"
        );

        let generated = OwnedUpsertRecord {
            id: None,
            name: "generated".into(),
            note: "generated-insert".into(),
        };
        let generated = expect_outcome(
            insert!(&generated)
                .on_conflict_target_do_update(&["name"], &[])
                .execute_returning(cx, conn)
                .await,
            "insert a generated subtype identity",
        )
        .unwrap();
        assert!(generated.get_named::<i64>("id").unwrap() > 2);
        assert_eq!(generated.get_named::<String>("kind").unwrap(), "owned");

        let plain = [
            OwnedUpsertRecord {
                id: None,
                name: "plain-bulk-first".into(),
                note: "plain-first".into(),
            },
            OwnedUpsertRecord {
                id: None,
                name: "plain-bulk-second".into(),
                note: "plain-second".into(),
            },
        ];
        assert_eq!(
            expect_outcome(
                insert_many!(&plain).execute(cx, conn).await,
                "plain bulk insertion retains the hidden discriminator",
            ),
            2
        );
        let typed = expect_outcome(
            select!(OwnedUpsertRecord).all(cx, conn).await,
            "read typed bulk inserts",
        );
        assert!(
            plain
                .iter()
                .all(|model| typed.iter().any(|stored| stored.name == model.name))
        );

        let before_trigger = snapshot().await;
        if matches!(driver, DriverUnderTest::Franken(_)) {
            eprintln!(
                "{}: subtype trigger redirect case not exercised; triggers are unsupported",
                driver.name()
            );
        } else {
            let trigger = match driver.dialect() {
                Dialect::Mysql => format!(
                    "CREATE TRIGGER e2e_ops_upsert_retype BEFORE UPDATE ON {table} FOR EACH ROW SET NEW.kind = IF(NEW.note = 'trigger-now', 'other', NEW.kind)"
                ),
                Dialect::Sqlite => format!(
                    "CREATE TRIGGER e2e_ops_upsert_retype AFTER UPDATE ON {table} WHEN NEW.note = 'trigger-now' BEGIN UPDATE {table} SET kind = 'other' WHERE id = NEW.id; END"
                ),
                Dialect::Postgres => {
                    expect_outcome(conn.execute(cx, "CREATE OR REPLACE FUNCTION e2e_ops_upsert_retype_fn() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.note = 'trigger-now' THEN NEW.kind := 'other'; END IF; RETURN NEW; END $$", &[]).await, "install subtype trigger function");
                    format!(
                        "CREATE TRIGGER e2e_ops_upsert_retype BEFORE UPDATE ON {table} FOR EACH ROW EXECUTE FUNCTION e2e_ops_upsert_retype_fn()"
                    )
                }
            };
            expect_outcome(
                conn.execute(cx, &trigger, &[]).await,
                "install subtype redirect trigger",
            );
            let redirected = [
                OwnedUpsertRecord {
                    id: None,
                    name: "trigger-prefix".into(),
                    note: "must-roll-back".into(),
                },
                OwnedUpsertRecord {
                    id: None,
                    name: "owned".into(),
                    note: "trigger-now".into(),
                },
            ];
            assert!(matches!(
                insert_many!(&redirected)
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute_returning(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            assert_eq!(snapshot().await, before_trigger);
            assert!(matches!(
                insert_many!(&redirected)
                    .on_conflict_target_do_update(&["name"], &["note"])
                    .execute(cx, conn)
                    .await,
                Outcome::Err(_)
            ));
            assert_eq!(snapshot().await, before_trigger);
        }
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
            "cleanup subtype upsert fixture",
        );
        if driver.dialect() == Dialect::Postgres {
            expect_outcome(
                conn.execute(cx, "DROP FUNCTION e2e_ops_upsert_retype_fn()", &[])
                    .await,
                "cleanup subtype trigger function",
            );
        }
    }
}

#[test]
fn upserts_preserve_subtype_ownership_on_every_driver() {
    run_on_every_driver(&Cx::for_testing(), &SubtypeUpserts);
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_returning_bases", inheritance = "joined")]
struct JoinedReturningBase {
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    #[sqlmodel(computed)]
    display: String,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_returning_leaves", inherits = "JoinedReturningBase")]
struct JoinedReturningLeaf {
    #[sqlmodel(parent)]
    base: JoinedReturningBase,
    #[sqlmodel(primary_key)]
    tenant: i64,
    #[sqlmodel(primary_key)]
    id: i64,
    score: i64,
    #[sqlmodel(computed)]
    summary: String,
}

fn joined_returned_model(rows: &[Row], name: &str, score: i64) {
    assert_eq!(rows.len(), 1);
    let saved = JoinedReturningLeaf::from_row(&rows[0]).expect("complete joined RETURNING row");
    assert_eq!((saved.tenant, saved.id), (7, 1));
    assert_eq!((saved.base.tenant, saved.base.id), (7, 1));
    assert_eq!(saved.base.name, name);
    assert_eq!(saved.score, score);
    assert!(saved.base.display.is_empty());
    assert!(saved.summary.is_empty());
}

struct JoinedModelReturning;

impl Scenario for JoinedModelReturning {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let dialect = driver.dialect();
        let parent = dialect.quote_table(JoinedReturningBase::TABLE_NAME);
        let child = dialect.quote_table(JoinedReturningLeaf::TABLE_NAME);
        for table in [&child, &parent] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                    .await,
                "reset joined model RETURNING fixture",
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<JoinedReturningBase>()
            .create_table::<JoinedReturningLeaf>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                "create joined model RETURNING fixture",
            );
        }
        let leaf = |tenant, id, name: &str, score| JoinedReturningLeaf {
            base: JoinedReturningBase {
                tenant,
                id,
                name: name.into(),
                display: "not stored".into(),
            },
            tenant,
            id,
            score,
            summary: "not stored".into(),
        };
        let seed = [
            leaf(7, 1, "target", 10),
            leaf(7, 2, "neighbor", 11),
            leaf(8, 1, "other tenant", 12),
        ];
        expect_outcome(
            insert_many!(&seed).execute(cx, conn).await,
            "seed joined composite rows",
        );

        let tx = if dialect == Dialect::Mysql {
            expect_outcome(
                conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
                "begin joined caller-owned insert RETURNING",
            )
        } else {
            expect_outcome(
                conn.begin(cx).await,
                "begin joined caller-owned insert RETURNING",
            )
        };
        expect_outcome(
            UpdateBuilder::<JoinedReturningLeaf>::empty()
                .set("name", "caller-prefix")
                .filter(Expr::qualified(JoinedReturningLeaf::TABLE_NAME, "tenant").eq(7_i64))
                .filter(Expr::qualified(JoinedReturningLeaf::TABLE_NAME, "id").eq(2_i64))
                .execute_in_transaction(cx, &tx, dialect)
                .await,
            "write joined caller prefix",
        );
        let new_leaf = leaf(7, 3, "caller-insert", 30);
        let row = expect_outcome(
            insert!(&new_leaf)
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "return complete caller-owned joined insert",
        )
        .expect("inserted joined row");
        let saved = JoinedReturningLeaf::from_row(&row).expect("complete joined insert");
        assert_eq!((saved.tenant, saved.id), (7, 3));
        assert_eq!((saved.base.tenant, saved.base.id), (7, 3));
        assert_eq!(
            (saved.base.name.as_str(), saved.score),
            ("caller-insert", 30)
        );
        let repeated = [leaf(7, 1, "first image", 21), leaf(7, 1, "last image", 22)];
        let rows = expect_outcome(
            insert_many!(&repeated)
                .on_conflict_do_update(&["name", "score"])
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "preserve each complete joined upsert post-image",
        );
        assert_eq!(rows.len(), 2);
        joined_returned_model(&rows[..1], "first image", 21);
        joined_returned_model(&rows[1..], "last image", 22);
        let skipped = [leaf(7, 1, "ignored", 99), leaf(7, 4, "after skip", 40)];
        let rows = expect_outcome(
            insert_many!(&skipped)
                .on_conflict_do_nothing()
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "omit skipped joined inserts without losing later rows",
        );
        assert_eq!(rows.len(), 1);
        let saved = JoinedReturningLeaf::from_row(&rows[0]).expect("complete unskipped row");
        assert_eq!((saved.tenant, saved.id), (7, 4));
        assert_eq!((saved.base.name.as_str(), saved.score), ("after skip", 40));
        expect_outcome(
            tx.rollback(cx).await,
            "roll back joined insert RETURNING and prefix",
        );
        let restored = expect_outcome(
            select!(JoinedReturningLeaf)
                .order_by(Expr::qualified(JoinedReturningLeaf::TABLE_NAME, "tenant").asc())
                .order_by(Expr::qualified(JoinedReturningLeaf::TABLE_NAME, "id").asc())
                .all(cx, conn)
                .await,
            "joined caller rollback restores both tables",
        );
        assert_eq!(restored.len(), 3);
        assert_eq!(
            restored
                .iter()
                .map(|model| model.base.name.as_str())
                .collect::<Vec<_>>(),
            ["target", "neighbor", "other tenant"]
        );

        let mut input = leaf(7, 1, "full update", 20);
        let rows = expect_outcome(
            update!(&input).execute_returning(cx, conn).await,
            "full instance update returns both tables",
        );
        joined_returned_model(&rows, "full update", 20);

        input.base.name = "parent only".into();
        input.score = 30;
        let rows = expect_outcome(
            update!(&input)
                .set_only(&["name"])
                .execute_returning(cx, conn)
                .await,
            "parent-only update returns the unchanged child",
        );
        joined_returned_model(&rows, "parent only", 20);

        input.base.name = "must remain unwritten".into();
        input.score = 40;
        let rows = expect_outcome(
            update!(&input)
                .set_only(&["score"])
                .execute_returning(cx, conn)
                .await,
            "child-only update returns the unchanged parent",
        );
        joined_returned_model(&rows, "parent only", 40);

        let rows = expect_outcome(
            update!(&input)
                .filter(Expr::table_column(JoinedReturningLeaf::TABLE_NAME, "score").lt(0_i64))
                .execute_returning(cx, conn)
                .await,
            "unmatched instance predicate returns no rows",
        );
        assert!(rows.is_empty());
        let rows = expect_outcome(
            DeleteBuilder::from_model(&input)
                .execute_returning(cx, conn)
                .await,
            "instance delete returns both stored tables",
        );
        joined_returned_model(&rows, "parent only", 40);
        let mut remaining = expect_outcome(
            select!(JoinedReturningLeaf).all(cx, conn).await,
            "read untouched composite identities",
        )
        .into_iter()
        .map(|model| (model.tenant, model.id, model.base.name, model.score))
        .collect::<Vec<_>>();
        remaining.sort();
        assert_eq!(
            remaining,
            vec![
                (7, 2, "neighbor".into(), 11),
                (8, 1, "other tenant".into(), 12)
            ],
            "{}",
            driver.name()
        );

        // Both instance and explicit returned updates must keep complete
        // composite identities and the untouched table's stored fields.
        for instance in [false, true] {
            let tx = if dialect == Dialect::Mysql {
                expect_outcome(
                    conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
                    "begin joined returned update",
                )
            } else {
                expect_outcome(conn.begin(cx).await, "begin joined returned update")
            };
            let input = leaf(7, 2, "returned neighbor", -999);
            let update = if instance {
                update!(&input).set_only(&["name"])
            } else {
                UpdateBuilder::<JoinedReturningLeaf>::empty()
                    .set("name", "returned neighbor")
                    .set_expr("score", Expr::col("score").add(5_i64))
                    .filter(Expr::table_column(JoinedReturningLeaf::TABLE_NAME, "tenant").eq(7_i64))
                    .filter(
                        Expr::table_column(JoinedReturningBase::TABLE_NAME, "name").eq("neighbor"),
                    )
            };
            let returned = expect_outcome(
                update
                    .execute_returning_in_transaction(cx, &tx, dialect)
                    .await,
                "return complete joined update",
            );
            assert_eq!(returned.len(), 1, "{}", driver.name());
            let model =
                JoinedReturningLeaf::from_row(&returned[0]).expect("complete returned joined row");
            assert_eq!(
                (model.tenant, model.id, model.base.tenant, model.base.id),
                (7, 2, 7, 2)
            );
            assert_eq!(model.base.name, "returned neighbor");
            assert_eq!(model.score, if instance { 11 } else { 16 });
            let (sql, params) = select!(JoinedReturningLeaf)
                .filter(Expr::table_column(JoinedReturningLeaf::TABLE_NAME, "tenant").eq(8_i64))
                .build_with_dialect(dialect);
            let other = expect_outcome(
                tx.query_one(cx, &sql, &params).await,
                "read untouched tenant",
            )
            .expect("other tenant");
            assert_eq!(JoinedReturningLeaf::from_row(&other).unwrap().score, 12);
            expect_outcome(
                tx.rollback(cx).await,
                "caller rolls back returned joined rows",
            );
        }

        // Compose a bulk joined UPDATE with application-owned work. Both the
        // parent and child writes must remain in the caller's transaction,
        // and the composite filter must not touch another tenant's row.
        for commit in [false, true] {
            let tx = expect_outcome(conn.begin(cx).await, "begin caller transaction");
            let marker = format!(
                "UPDATE {parent} SET {} = {} WHERE {} = 8 AND {} = 1",
                dialect.quote_identifier("name"),
                dialect.placeholder(1),
                dialect.quote_identifier("tenant"),
                dialect.quote_identifier("id"),
            );
            expect_outcome(
                tx.execute(cx, &marker, &[Value::Text("application prefix".into())])
                    .await,
                "write before joined bulk update",
            );
            let changed = expect_outcome(
                UpdateBuilder::<JoinedReturningLeaf>::empty()
                    .set_expr("name", Expr::col("name").upper())
                    .set_expr("score", Expr::col("score").add(5_i64))
                    .filter(Expr::table_column(JoinedReturningLeaf::TABLE_NAME, "tenant").eq(7_i64))
                    .execute_in_transaction(cx, &tx, dialect)
                    .await,
                "bulk joined expression update in caller transaction",
            );
            assert_eq!(changed, 2, "{}: one parent and one child", driver.name());
            let read_score = format!(
                "SELECT {} FROM {child} WHERE {} = 7 AND {} = 2",
                dialect.quote_identifier("score"),
                dialect.quote_identifier("tenant"),
                dialect.quote_identifier("id"),
            );
            let row = expect_outcome(
                tx.query_one(cx, &read_score, &[]).await,
                "caller still owns transaction after joined update",
            )
            .expect("updated child visible to its transaction");
            assert_eq!(row.get::<i64>(0).expect("score"), 16);
            if commit {
                expect_outcome(
                    tx.commit(cx).await,
                    "commit complete application transaction",
                );
            } else {
                expect_outcome(
                    tx.rollback(cx).await,
                    "rollback complete application transaction",
                );
            }
            let mut rows = expect_outcome(
                select!(JoinedReturningLeaf).all(cx, conn).await,
                "read application transaction outcome",
            )
            .into_iter()
            .map(|model| (model.tenant, model.id, model.base.name, model.score))
            .collect::<Vec<_>>();
            rows.sort();
            let expected = if commit {
                vec![
                    (7, 2, "NEIGHBOR".into(), 16),
                    (8, 1, "application prefix".into(), 12),
                ]
            } else {
                vec![
                    (7, 2, "neighbor".into(), 11),
                    (8, 1, "other tenant".into(), 12),
                ]
            };
            assert_eq!(rows, expected, "{}: commit={commit}", driver.name());
        }
        // Deleting a joined model must also compose with caller-owned work.
        // Rolling back restores both halves of each composite identity.
        let tx = if dialect == Dialect::Mysql {
            expect_outcome(
                conn.begin_with(cx, IsolationLevel::RepeatableRead).await,
                "begin locking joined deletes",
            )
        } else {
            expect_outcome(conn.begin(cx).await, "begin joined deletes")
        };
        let delete = |tenant: i64| {
            DeleteBuilder::<JoinedReturningLeaf>::new()
                .filter(Expr::table_column(JoinedReturningLeaf::TABLE_NAME, "tenant").eq(tenant))
        };
        let rows = expect_outcome(
            delete(7)
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "borrowed delete returns joined preimage",
        );
        assert_eq!(rows.len(), 1);
        let removed = JoinedReturningLeaf::from_row(&rows[0]).expect("complete joined preimage");
        assert_eq!((removed.tenant, removed.id, removed.score), (7, 2, 16));
        assert_eq!(removed.base.name, "NEIGHBOR");
        assert_eq!(
            expect_outcome(
                delete(8).execute_in_transaction(cx, &tx, dialect).await,
                "delete both physical rows in remaining tenant",
            ),
            2
        );
        expect_outcome(tx.rollback(cx).await, "restore both joined models");
        assert_eq!(
            expect_outcome(
                select!(JoinedReturningLeaf).all(cx, conn).await,
                "read restored joins"
            )
            .len(),
            2
        );
        for table in [&child, &parent] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                "cleanup joined model RETURNING fixture",
            );
        }
    }
}

#[test]
fn joined_model_returning_reconstructs_complete_models_on_every_driver() {
    run_on_every_driver(&Cx::for_testing(), &JoinedModelReturning);
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_revision_source")]
struct RevisionSource {
    #[sqlmodel(primary_key)]
    id: i64,
    revision: i64,
    amount: i64,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_ops_revision_totals")]
struct RevisionTotal {
    #[sqlmodel(primary_key)]
    id: i64,
    revision: i64,
    balance: i64,
    applied: i64,
}

struct ConditionalImport;

impl Scenario for ConditionalImport {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let dialect = conn.dialect();
        let transfer = || {
            select!(RevisionSource)
                .filter(Expr::col("id").gt(0_i64))
                .project("id", Expr::col("id"))
                .project("revision", Expr::col("revision"))
                .project("balance", Expr::col("amount"))
                .cte("incoming revisions")
                .select()
                .into_compound()
                .order_by(Expr::col("id").asc())
                .insert_into::<RevisionTotal>(&["id", "revision", "balance"])
        };
        let bonus = select!(RevisionSource)
            .filter(Expr::col("id").eq(2_i64))
            .project("bonus", Expr::lit(3_i64))
            .into_scalar();
        let import = transfer()
            .on_conflict_do_update_exprs([
                (
                    "balance",
                    Expr::qualified("insert_target", "balance")
                        .add(Expr::qualified("excluded", "balance"))
                        .add(bonus),
                ),
                (
                    "applied",
                    Expr::qualified("insert_target", "applied").add(1_i64),
                ),
                ("revision", Expr::qualified("excluded", "revision")),
            ])
            .on_conflict_update_where(
                Expr::qualified("excluded", "revision")
                    .gt(Expr::qualified("insert_target", "revision")),
            )
            .on_conflict_update_where(Expr::qualified("excluded", "revision").ge(1_i64));
        if dialect == Dialect::Mysql {
            match import.execute(cx, conn).await {
                Outcome::Err(error) => assert!(
                    error.to_string().contains("require SQLite or PostgreSQL"),
                    "{}: {error}",
                    driver.name(),
                ),
                other => panic!(
                    "{}: MySQL conflict policy must fail preflight: {other:?}",
                    driver.name()
                ),
            }
            eprintln!(
                "{}: INSERT SELECT conditional upserts require PostgreSQL or SQLite",
                driver.name()
            );
            let input = RevisionTotal { id: 7, revision: 1, balance: 1, applied: 0 };
            for outcome in [
                insert!(&input).on_conflict_do_update_exprs([("balance", Expr::lit(2_i64))])
                    .execute(cx, conn).await.map(|_| ()),
                insert_many!(std::slice::from_ref(&input))
                    .on_conflict_do_update(&["revision"])
                    .on_conflict_update_where(Expr::lit(true))
                    .execute_returning(cx, conn).await.map(|_| ()),
            ] {
                assert!(matches!(outcome, Outcome::Err(error)
                    if error.to_string().contains("require SQLite or PostgreSQL")),
                    "ordinary MySQL expression modes must fail before opening their write plans");
            }
            return;
        }
        let (sql, params) = import.build_with_dialect(dialect).unwrap();
        assert!(sql.contains(" DO UPDATE SET "));
        assert_eq!(
            params,
            [
                Value::BigInt(0),
                Value::BigInt(3),
                Value::BigInt(2),
                Value::BigInt(1),
                Value::BigInt(1)
            ],
            "{}: source, nested assignment, counter, predicate bind order",
            driver.name(),
        );
        let source = dialect.quote_table(RevisionSource::TABLE_NAME);
        let totals = dialect.quote_table(RevisionTotal::TABLE_NAME);
        for statement in [
            format!("DROP TABLE IF EXISTS {totals}"),
            format!("DROP TABLE IF EXISTS {source}"),
            format!(
                "CREATE TABLE {source}(id BIGINT PRIMARY KEY, revision BIGINT NOT NULL, amount BIGINT NOT NULL)"
            ),
            format!(
                "CREATE TABLE {totals}(id BIGINT PRIMARY KEY, revision BIGINT NOT NULL, balance BIGINT NOT NULL UNIQUE, applied BIGINT NOT NULL DEFAULT 0)"
            ),
            format!("INSERT INTO {source} VALUES (1,4,5),(2,3,7),(3,1,11)"),
            format!("INSERT INTO {totals} VALUES (1,5,100,8),(2,2,200,9)"),
        ] {
            expect_outcome(
                conn.execute(cx, &statement, &[]).await,
                "seed revision import",
            );
        }
        let tx = expect_outcome(conn.begin(cx).await, "begin conditional import");
        let mut rows = expect_outcome(
            import
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "import newer revisions with atomic accumulators",
        );
        rows.sort_by_key(|row| row.get_named::<i64>("id").unwrap());
        assert_eq!(
            rows.len(),
            2,
            "{}: skipped conflict omitted from RETURNING",
            driver.name()
        );
        assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 2);
        assert_eq!(rows[0].get_named::<i64>("balance").unwrap(), 210);
        assert_eq!(rows[0].get_named::<i64>("applied").unwrap(), 10);
        assert_eq!(rows[1].get_named::<i64>("id").unwrap(), 3);
        assert_eq!(rows[1].get_named::<i64>("balance").unwrap(), 11);
        assert_eq!(rows[1].get_named::<i64>("applied").unwrap(), 0);
        expect_outcome(tx.rollback(cx).await, "caller restores complete import");
        let original = expect_outcome(
            select!(RevisionTotal)
                .order_by(Expr::col("id").asc())
                .all(cx, conn)
                .await,
            "read rolled-back revision import",
        );
        assert_eq!(original.len(), 2);
        assert_eq!(
            (
                original[1].revision,
                original[1].balance,
                original[1].applied
            ),
            (2, 200, 9)
        );
        assert_eq!(
            expect_outcome(import.execute(cx, conn).await, "commit revision import"),
            2
        );
        assert_eq!(
            expect_outcome(import.execute(cx, conn).await, "replay imported revisions"),
            0
        );
        assert!(
            expect_outcome(
                import.execute_returning(cx, conn).await,
                "no returned stale rows"
            )
            .is_empty()
        );

        let snapshot = || async {
            expect_outcome(
                select!(RevisionTotal)
                    .order_by(Expr::col("id").asc())
                    .all(cx, conn)
                    .await,
                "read revision totals",
            )
            .into_iter()
            .map(|row| (row.id, row.revision, row.balance, row.applied))
            .collect::<Vec<_>>()
        };
        let before = snapshot().await;
        assert_eq!(before, [(1, 5, 100, 8), (2, 3, 210, 10), (3, 1, 11, 0)]);
        let guarded_raw = transfer()
            .on_conflict_do_update_exprs([(
                "applied",
                Expr::qualified("insert_target", "applied").add(1_i64),
            )])
            .on_conflict_update_where(Expr::raw("1 = 1 OR 1 = 0"))
            .on_conflict_update_where(
                Expr::qualified("excluded", "revision")
                    .gt(Expr::qualified("insert_target", "revision")),
            );
        assert_eq!(
            expect_outcome(
                guarded_raw.execute(cx, conn).await,
                "raw predicate cannot bypass version guard"
            ),
            0
        );
        assert_eq!(snapshot().await, before);
        // The first row can change, but the second hits the balance UNIQUE
        // constraint. A native statement failure must restore the first too.
        let failed = transfer().on_conflict_do_update_exprs([("balance", Expr::lit(999_i64))]);
        assert!(matches!(failed.execute(cx, conn).await, Outcome::Err(_)));
        assert_eq!(
            snapshot().await,
            before,
            "{}: atomic failing import",
            driver.name()
        );

        // The same policy now works directly on model instances. Existing
        // balances are accumulated, stale revisions are omitted, and the
        // caller can roll the entire application transaction back.
        let model_inputs = [
            RevisionTotal {
                id: 1,
                revision: 4,
                balance: 5,
                applied: 0,
            },
            RevisionTotal {
                id: 2,
                revision: 4,
                balance: 7,
                applied: 0,
            },
            RevisionTotal {
                id: 4,
                revision: 1,
                balance: 17,
                applied: 0,
            },
        ];
        let model_upsert = || {
            insert_many!(&model_inputs)
                .on_conflict_do_update_exprs([
                    (
                        "balance",
                        Expr::qualified("insert_target", "balance")
                            .add(Expr::qualified("excluded", "balance"))
                            .add(2_i64),
                    ),
                    (
                        "applied",
                        Expr::qualified("insert_target", "applied").add(1_i64),
                    ),
                    ("revision", Expr::qualified("excluded", "revision")),
                ])
                .on_conflict_update_where(Expr::raw("1 = 1 OR 1 = 0"))
                .on_conflict_update_where(
                    Expr::qualified("excluded", "revision")
                        .gt(Expr::qualified("insert_target", "revision")),
                )
        };
        let tx = expect_outcome(conn.begin(cx).await, "begin ordinary model upserts");
        let mut changed = expect_outcome(
            model_upsert()
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "ordinary model versioned RETURNING",
        );
        changed.sort_by_key(|row| row.get_named::<i64>("id").unwrap());
        assert_eq!(changed.len(), 2);
        assert_eq!(changed[0].get_named::<i64>("id").unwrap(), 2);
        assert_eq!(changed[0].get_named::<i64>("balance").unwrap(), 219);
        assert_eq!(changed[0].get_named::<i64>("applied").unwrap(), 11);
        assert_eq!(changed[1].get_named::<i64>("id").unwrap(), 4);
        assert_eq!(changed[1].get_named::<i64>("balance").unwrap(), 17);
        assert_eq!(
            expect_outcome(
                model_upsert()
                    .execute_in_transaction(cx, &tx, dialect)
                    .await,
                "ordinary stale replay has zero writes"
            ),
            0
        );
        let copied = RevisionTotal {
            id: 2,
            revision: 5,
            balance: 222,
            applied: 99,
        };
        let row = expect_outcome(
            insert!(&copied)
                .on_conflict_do_update(&["revision"])
                .on_conflict_update_where(
                    Expr::qualified("excluded", "revision")
                        .gt(Expr::qualified("insert_target", "revision")),
                )
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "ordinary copied-column conditional update",
        )
        .expect("newer revision");
        assert_eq!(row.get_named::<i64>("revision").unwrap(), 5);
        assert_eq!(row.get_named::<i64>("balance").unwrap(), 219);
        assert_eq!(row.get_named::<i64>("applied").unwrap(), 11);
        assert!(
            expect_outcome(
                insert!(&model_inputs[0])
                    .on_conflict_do_update_exprs([("balance", Expr::lit(999_i64))])
                    .on_conflict_update_where(Expr::lit(false))
                    .execute_returning_in_transaction(cx, &tx, dialect)
                    .await,
                "ordinary false update returns no row"
            )
            .is_none()
        );
        let fresh = RevisionTotal {
            id: 5,
            revision: 1,
            balance: 19,
            applied: 0,
        };
        let row = expect_outcome(
            insert!(&fresh)
                .on_conflict_do_update_exprs([("balance", Expr::lit(999_i64))])
                .on_conflict_update_where(Expr::lit(false))
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await,
            "ordinary update predicate does not filter inserts",
        )
        .expect("fresh row");
        assert_eq!(row.get_named::<i64>("balance").unwrap(), 19);
        expect_outcome(tx.rollback(cx).await, "rollback ordinary model upserts");
        assert_eq!(snapshot().await, before);

        let reset = transfer()
            .on_conflict_do_update_exprs([("applied", Expr::lit(Value::Default).paren())]);
        if dialect == Dialect::Postgres {
            let reset_rows = expect_outcome(
                reset.execute_returning(cx, conn).await,
                "PostgreSQL conflict expression uses column default",
            );
            assert_eq!(reset_rows.len(), 3);
            assert!(
                reset_rows
                    .iter()
                    .all(|row| row.get_named::<i64>("applied").unwrap() == 0)
            );
            let reset_model = RevisionTotal { id: 2, revision: 99, balance: 99, applied: 99 };
            let row = expect_outcome(insert!(&reset_model)
                .on_conflict_do_update_exprs([("applied", Expr::lit(Value::Default))])
                .execute_returning(cx, conn).await,
                "ordinary PostgreSQL SET DEFAULT").expect("updated row");
            assert_eq!(row.get_named::<i64>("applied").unwrap(), 0);
            assert_eq!(row.get_named::<i64>("revision").unwrap(), 3);
            assert_eq!(row.get_named::<i64>("balance").unwrap(), 210);
        } else {
            assert!(reset.build_with_dialect(dialect).is_err());
        }
        for table in [&totals, &source] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                "clean revision import fixture",
            );
        }
    }
}

#[test]
fn insert_select_filters_conflict_updates_and_accumulates_atomically_on_supported_drivers() {
    run_on_every_driver(&Cx::for_testing(), &ConditionalImport);
}
