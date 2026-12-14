#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "teams")]
struct Team {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(relationship(model = "Score", foreign_key = "team_id"))]
    scores: RelatedMany<Score>,
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq, Serialize, Deserialize)]
#[sqlmodel(table = "scores")]
struct Score {
    #[sqlmodel(primary_key)]
    id: i64,
    team_id: i64,
    points: i64,
}

fn ok<T>(outcome: Outcome<T, Error>) -> T {
    match outcome {
        Outcome::Ok(value) => value,
        Outcome::Err(error) => panic!("{error}"),
        Outcome::Cancelled(reason) => panic!("cancelled: {reason:?}"),
        Outcome::Panicked(panic) => panic!("{panic:?}"),
    }
}

#[test]
fn sqlite_refuses_row_locks_through_composed_reads_before_dispatch() {
    fn refused<T>(outcome: Outcome<T, Error>) {
        match outcome {
            Outcome::Err(Error::Custom(message)) => assert!(
                message.contains("SQLite does not support SELECT row locks"),
                "{message}"
            ),
            _ => panic!("expected the row-lock preflight error, not an SQL execution result"),
        }
    }

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteConnection::open_memory().unwrap();
            db.execute_raw(
                "CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER);
             CREATE TABLE teams(id INTEGER PRIMARY KEY);
             INSERT INTO scores VALUES (1, 1, 7);
             INSERT INTO teams VALUES (1);",
            )
            .unwrap();
            let tx = ok(db.begin(&cx).await);
            ok(tx
                .execute(&cx, "UPDATE scores SET points = 9 WHERE id = 1", &[])
                .await);
            let reader = TransactionReader::new(&tx, Dialect::Sqlite);
            let locked = || select!(Score).lock_rows(RowLock::update().skip_locked());
            refused(locked().all(&cx, &reader).await);
            refused(locked().first(&cx, &reader).await);
            refused(locked().one(&cx, &reader).await);
            refused(locked().one_or_none(&cx, &reader).await);
            refused(locked().count(&cx, &reader).await);
            refused(locked().count_page(&cx, &reader).await);
            refused(locked().exists(&cx, &reader).await);
            refused(
                select!(Team)
                    .for_share()
                    .eager(EagerLoader::new().include("scores"))
                    .all(&cx, &reader)
                    .await,
            );
            refused(
                locked()
                    .project("points", Expr::col("points"))
                    .all(&cx, &reader)
                    .await,
            );
            refused(
                locked()
                    .project("points", Expr::col("points"))
                    .derived("claimed")
                    .all(&cx, &reader)
                    .await,
            );
            refused(
                locked()
                    .project("points", Expr::col("points"))
                    .cte("claimed")
                    .all(&cx, &reader)
                    .await,
            );

            for predicate in [
                locked().into_exists(),
                locked().into_scalar(Expr::col("points")).gt(0_i64),
                Expr::col("id").in_query(locked().columns(&["id"]).into_query()),
                Expr::col("id").in_select(locked(), Expr::col("id")),
                Expr::col("id").in_set(locked().project("id", Expr::col("id")).cte("claimed")),
            ] {
                refused(select!(Score).filter(predicate).all(&cx, &reader).await);
            }
            let nested_join = sqlmodel::Join::lateral_query(
                sqlmodel::JoinType::Inner,
                locked().into_query(),
                "claimed",
                Expr::lit(true),
            );
            refused(select!(Score).join(nested_join).all(&cx, &reader).await);
            refused(
                sqlmodel::UpdateBuilder::<Score>::empty()
                    .set_expr(
                        "points",
                        locked()
                            .project("points", Expr::col("points"))
                            .into_scalar(),
                    )
                    .execute_in_transaction(&cx, &tx, Dialect::Sqlite)
                    .await,
            );
            refused(
                sqlmodel::DeleteBuilder::<Score>::new()
                    .filter(locked().into_exists())
                    .execute_in_transaction(&cx, &tx, Dialect::Sqlite)
                    .await,
            );

            assert_eq!(ok(select!(Score).one(&cx, &reader).await).points, 9);
            ok(tx.rollback(&cx).await);
            assert_eq!(ok(select!(Score).one(&cx, &db).await).points, 7);
        });
}

#[test]
fn completed_queries_drive_correlated_reads_and_atomic_mutations() {
    use sqlmodel::{DeleteBuilder, UpdateBuilder};

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteConnection::open_memory().unwrap();
            db.execute_raw(
                "CREATE TABLE teams(id INTEGER PRIMARY KEY);
                 CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER);
                 INSERT INTO teams VALUES (1), (2), (3), (4);
                 INSERT INTO scores VALUES
                    (1,1,10), (2,1,10), (3,1,5), (4,2,7), (5,2,3), (6,3,6);",
            )
            .unwrap();

            let winners = || {
                select!(Score)
                    .project("team", Expr::col("team_id"))
                    .project("id", Expr::col("id"))
                    .project(
                        "position",
                        Expr::row_number()
                            .over()
                            .partition_by(Expr::col("team_id"))
                            .order_by(Expr::col("points").desc())
                            .order_by(Expr::col("id").asc())
                            .build(),
                    )
                    .derived("ranked")
                    .filter(Expr::qualified("ranked", "position").eq(1_i64))
                    .project("team", Expr::qualified("ranked", "team"))
                    .project("id", Expr::qualified("ranked", "id"))
                    .cte("winning scores")
            };
            let pair = || Expr::tuple([Expr::col("team_id"), Expr::col("id")]);
            let teams = |id: i64| select!(Team).filter(Expr::col("id").eq(id))
                .project("team", Expr::col("id"));
            let selected = || teams(1).union_all(teams(2)).order_by(Expr::col("team").asc()).limit(2);
            let bonus = selected().derived("chosen")
                .project("extra", Expr::qualified("chosen", "team").max().add(4_i64))
                .into_scalar();
            let collapsed = || select!(Score)
                .filter(Expr::col("team_id").eq(Expr::qualified("teams", "id")))
                .distinct()
                .offset(1)
                .project("team", Expr::col("team_id"));
            // Every team has at most one DISTINCT team_id, even when it has
            // several matching rows. EXISTS must apply OFFSET after DISTINCT.
            assert_eq!(ok(select!(Team).filter(collapsed().into_exists()).count(&cx, &db).await), 0);
            assert_eq!(ok(select!(Team).filter(collapsed().into_not_exists()).count(&cx, &db).await), 4);
            let correlated = select!(Score)
                .filter(Expr::col("team_id").eq(Expr::qualified("teams", "id")))
                .filter(Expr::col("points").gt(6_i64))
                .project("score", Expr::col("points"))
                .into_exists();
            let qualifying = select!(Team)
                .filter(correlated)
                .order_by(Expr::col("id").asc())
                .project("team", Expr::col("id"));
            assert_eq!(ok(qualifying.values::<i64>(&cx, &db).await), [1, 2]);

            let tx = ok(db.begin(&cx).await);
            let update = UpdateBuilder::<Score>::empty()
                .set_expr("points", Expr::col("points").add(bonus))
                .filter(pair().in_set(winners()))
                .filter(Expr::col("team_id").in_set(selected()));
            let rows = ok(update.execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await);
            let mut changed: Vec<_> = rows.iter().map(|row| (
                row.get_named::<i64>("id").unwrap(), row.get_named::<i64>("points").unwrap()
            )).collect();
            changed.sort_unstable();
            assert_eq!(changed, [(1, 16), (4, 13)]);

            let delete = DeleteBuilder::<Score>::new()
                .filter(Expr::col("team_id").not_in_set(teams(3).union(teams(4))))
                .filter(pair().not_in_set(winners()));
            let rows = ok(delete.execute_returning_in_transaction(&cx, &tx, Dialect::Sqlite).await);
            let mut deleted: Vec<_> = rows.iter().map(|row| row.get_named::<i64>("id").unwrap()).collect();
            deleted.sort_unstable();
            assert_eq!(deleted, [2, 3, 5]);

            let invalid = DeleteBuilder::<Score>::new()
                .filter(Expr::col("id").in_set(winners()));
            let error = invalid.execute_in_transaction(&cx, &tx, Dialect::Sqlite).await;
            assert!(matches!(error, Outcome::Err(ref error) if error.to_string().contains("requires 1 projected column")), "{error:?}");
            let invalid = UpdateBuilder::<Score>::empty()
                .set_expr("points", teams(1).except_all(teams(2)).into_scalar());
            let error = invalid.execute_in_transaction(&cx, &tx, Dialect::Sqlite).await;
            assert!(matches!(error, Outcome::Err(ref error) if error.to_string().contains("SQLite does not support EXCEPT ALL")), "{error:?}");
            let reader = sqlmodel::TransactionReader::new(&tx, Dialect::Sqlite);
            assert_eq!(ok(select!(Score).count(&cx, &reader).await), 3);
            ok(tx.rollback(&cx).await);

            let restored = select!(Score).order_by(Expr::col("id").asc()).project("points", Expr::col("points"));
            assert_eq!(ok(restored.values::<i64>(&cx, &db).await), [10, 10, 5, 7, 3, 6]);
            let nullable = || select!(Score).filter(Expr::col("id").eq(1_i64)).project("key", Expr::null());
            assert_eq!(ok(select!(Team).filter(Expr::col("id").not_in_set(nullable())).count(&cx, &db).await), 0);
            let empty = teams(99).into_scalar();
            assert_eq!(ok(select!(Team).filter(empty.is_null()).count(&cx, &db).await), 4);
        });
}

#[test]
fn derived_queries_filter_windows_join_aggregates_and_preserve_transaction_scope() {
    #[derive(sqlmodel::Model, Debug, Clone)]
    #[sqlmodel(table = "derived_steps")]
    struct DerivedStep {
        value: i64,
    }

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let conn = SqliteConnection::open_memory().unwrap();
            conn.execute_raw(
                "CREATE TABLE teams(id INTEGER PRIMARY KEY);
             CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER);
             INSERT INTO teams VALUES (1), (2), (3);
             INSERT INTO scores VALUES (1,1,10), (2,1,10), (3,1,5), (4,2,7), (5,2,3);",
            )
            .unwrap();

            let ranked = || {
                select!(Score).project("id", Expr::col("id")).project(
                    "rank",
                    Expr::row_number()
                        .over()
                        .partition_by(Expr::col("team_id"))
                        .order_by(Expr::col("points").desc())
                        .order_by(Expr::col("id").asc())
                        .build(),
                )
            };
            let winners = ranked()
                .derived("rank.ed")
                .filter(Expr::qualified("rank.ed", "rank").eq(1_i64))
                .order_by(Expr::qualified("rank.ed", "id").asc())
                .project("winner", Expr::qualified("rank.ed", "id"));
            assert_eq!(ok(winners.values::<i64>(&cx, &conn).await), [1, 4]);

            let branch = |team, limit| {
                select!(Score)
                    .filter(Expr::col("team_id").eq(team))
                    .order_by(Expr::col("points").desc())
                    .order_by(Expr::col("id").asc())
                    .limit(limit)
                    .project("team", Expr::col("team_id"))
                    .project("points", Expr::col("points"))
            };
            let totals = branch(1_i64, 2)
                .union_all(branch(2_i64, 1))
                .derived("page")
                .group_by(Expr::qualified("page", "team"))
                .having(Expr::qualified("page", "points").sum().gt(0_i64))
                .order_by(Expr::qualified("page", "team").asc())
                .offset(1)
                .limit(1)
                .project("team", Expr::qualified("page", "team"))
                .project(
                    "adjusted",
                    Expr::qualified("page", "points").sum().add(5_i64),
                );
            let rows = ok(totals.all(&cx, &conn).await);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_named::<i64>("team").unwrap(), 2);
            assert_eq!(rows[0].get_named::<i64>("adjusted").unwrap(), 12);

            let grouped = || {
                select!(Score)
                    .group_by(&["team_id"])
                    .project("team", Expr::col("team_id"))
                    .project("total", Expr::col("points").sum())
            };
            let joined = || {
                select!(Team)
                    .derived("team source")
                    .join_query(
                        JoinType::Left,
                        grouped(),
                        "group.stats",
                        Expr::qualified("team source", "id")
                            .eq(Expr::qualified("group.stats", "team")),
                    )
                    .order_by(Expr::qualified("team source", "id").asc())
            };
            // alias.* keeps joined columns out of the original model decoder.
            let models = ok(joined().all(&cx, &conn).await);
            assert_eq!(
                models.iter().map(|team| team.id).collect::<Vec<_>>(),
                [1, 2, 3]
            );
            let joined_rows = joined()
                .project("team", Expr::qualified("team source", "id"))
                .project("total", Expr::qualified("group.stats", "total"));
            let rows = ok(joined_rows.all(&cx, &conn).await);
            assert_eq!(
                rows.iter()
                    .map(|row| row.get_named::<Option<i64>>("total").unwrap())
                    .collect::<Vec<_>>(),
                [Some(25), Some(10), None]
            );

            // An explicit CTE column list can disambiguate a source's labels.
            let renamed = select!(Score)
                .filter(Expr::col("id").eq(1_i64))
                .project("same", Expr::col("id"))
                .project("same", Expr::col("points"))
                .cte("renamed")
                .columns(&["key", "value"])
                .derived("outer")
                .filter(Expr::qualified("outer", "value").gt(9_i64))
                .project("key", Expr::qualified("outer", "key"));
            assert_eq!(ok(renamed.values::<i64>(&cx, &conn).await), [1]);

            let steps = select!(Team)
                .filter(Expr::col("id").eq(1_i64))
                .project("value", Expr::lit(1_i64))
                .cte("derived_steps")
                .recursive_union_all(
                    select!(DerivedStep)
                        .filter(Expr::col("value").lt(4_i64))
                        .project("value", Expr::col("value").add(1_i64)),
                )
                .derived("completed steps")
                .filter(Expr::qualified("completed steps", "value").gt(2_i64))
                .order_by(Expr::qualified("completed steps", "value").asc());
            assert_eq!(ok(steps.values::<i64>(&cx, &conn).await), [3, 4]);

            // This reader borrows the caller's transaction; derived SELECTs must
            // neither open another transaction nor finalize this one.
            let tx = ok(conn.begin(&cx).await);
            ok(tx
                .execute(&cx, "INSERT INTO scores VALUES (6,3,99)", &[])
                .await);
            let reader = sqlmodel::TransactionReader::new(&tx, Dialect::Sqlite);
            assert_eq!(ok(winners.values::<i64>(&cx, &reader).await), [1, 4, 6]);
            let inserted = select!(Score)
                .derived("scores")
                .filter(Expr::qualified("scores", "id").eq(6_i64));
            assert_eq!(
                ok(inserted.all(&cx, &reader).await),
                [Score {
                    id: 6,
                    team_id: 3,
                    points: 99
                }]
            );
            ok(tx.rollback(&cx).await);
            assert_eq!(ok(winners.values::<i64>(&cx, &conn).await), [1, 4]);
            assert!(ok(inserted.all(&cx, &conn).await).is_empty());

            let ids = select!(Score)
                .filter(Expr::col("id").lt(3_i64))
                .project("id", Expr::col("id"))
                .derived("ids")
                .order_by(Expr::col("id").asc());
            assert_eq!(ok(ids.values::<i64>(&cx, &conn).await), [1, 2]);
            assert!(matches!(
                ranked().derived("ranked").values::<i64>(&cx, &conn).await,
                Outcome::Err(_)
            ));
        });
}

#[test]
fn eager_pages_keep_distinct_stored_keys_under_a_case_insensitive_column() {
    #[derive(sqlmodel::Model, Debug, Clone, Serialize, Deserialize)]
    #[sqlmodel(table = "entries")]
    struct Entry {
        #[sqlmodel(primary_key)]
        code: String,
        bucket: i64,
        #[sqlmodel(relationship(model = "Score", local_keys = ["bucket"], remote_keys = ["team_id"]))]
        scores: RelatedMany<Score>,
    }

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let conn = SqliteConnection::open_memory().unwrap();
            conn.execute_raw(
                "CREATE TABLE entries(code TEXT NOT NULL COLLATE NOCASE, bucket INTEGER NOT NULL,
                 PRIMARY KEY(code COLLATE BINARY));
             CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER);
             INSERT INTO entries VALUES ('a', 1), ('A', 2), ('B', 3);
             INSERT INTO scores VALUES (1, 1, 10), (2, 1, 11), (3, 2, 12);",
            )
            .unwrap();
            let entries = || select!(Entry).eager(EagerLoader::new().include("scores"));
            let codes = |entries: Vec<Entry>| {
                entries
                    .into_iter()
                    .map(|entry| entry.code)
                    .collect::<Vec<_>>()
            };
            assert_eq!(ok(entries().count(&cx, &conn).await), 3);
            // Ordinary ordering uses the declared NOCASE collation; stored keys
            // break ties between roots, even when collection rows duplicate them.
            let ordered = || entries().order_by(Expr::table_column("entries", "code").asc());
            assert_eq!(codes(ok(ordered().limit(1).all(&cx, &conn).await)), ["A"]);
            assert_eq!(
                codes(ok(ordered().offset(1).limit(2).all(&cx, &conn).await)),
                ["a", "B"]
            );
            // With no page or ordering the eager filter uses SELECT DISTINCT
            // instead of window ranking. Only the qualifying root may rejoin.
            let matched = entries();
            let scores = matched.eager_alias("scores").unwrap();
            let matched = matched.filter(Expr::qualified(scores, "points").eq(10_i64));
            let result = ok(matched.all(&cx, &conn).await);
            assert_eq!(result.len(), 1);
            assert_eq!(result[0].code, "a");
            assert_eq!(result[0].scores.get().unwrap().len(), 2);
        });
}

#[test]
fn expression_projections_retain_joins_groups_and_parameter_order() {
    let query = || {
        let q = select!(Team).eager(EagerLoader::new().include("scores"));
        let scores = q.eager_alias("scores").unwrap();
        q.filter(Expr::qualified("teams", "id").gt(0_i64))
            .group_by(&["teams.id"])
            .having(Expr::qualified(&scores, "id").count().gt(1_i64))
            .order_by(Expr::qualified("teams", "id").asc())
            .project("team id", Expr::qualified("teams", "id"))
            .project(
                "adjusted total",
                Expr::qualified(scores, "points").sum().add(5_i64),
            )
    };
    for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
        let (sql, params) = query().build_with_dialect(dialect).unwrap();
        assert_eq!(
            params,
            vec![Value::BigInt(5), Value::BigInt(0), Value::BigInt(1)]
        );
        assert!(
            sql.contains(&dialect.quote_identifier("adjusted total")),
            "{sql}"
        );
        if dialect == Dialect::Postgres {
            assert!(
                sql.contains(" + $1") && sql.contains(" > $2") && sql.contains(" > $3"),
                "{sql}"
            );
        }
    }
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let conn = SqliteConnection::open_memory().unwrap();
            for stmt in [
                "CREATE TABLE teams(id INTEGER PRIMARY KEY)",
                "CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER)",
                "INSERT INTO teams VALUES (1), (2)",
                "INSERT INTO scores VALUES (1, 1, 3), (2, 1, 7)",
            ] {
                ok(conn.execute(&cx, stmt, &[]).await);
            }
            let rows = ok(query().all(&cx, &conn).await);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_named::<i64>("team id").unwrap(), 1);
            assert_eq!(rows[0].get_named::<i64>("adjusted total").unwrap(), 15);
            let none = || select!(Score).filter(Expr::col("team_id").eq(2_i64));
            let nullable = ok(none()
                .project("total", Expr::col("points").sum())
                .values::<Option<i64>>(&cx, &conn)
                .await);
            assert_eq!(nullable, [None]);
            assert!(matches!(
                none()
                    .project("total", Expr::col("points").sum())
                    .values::<i64>(&cx, &conn)
                    .await,
                Outcome::Err(_)
            ));
            assert!(
                ok(none()
                    .project("points", Expr::col("points"))
                    .values::<i64>(&cx, &conn)
                    .await)
                .is_empty()
            );
            assert!(matches!(
                query().values::<i64>(&cx, &conn).await,
                Outcome::Err(_)
            ));
        });
}

#[test]
fn sqlite_json_mutations_preserve_values_mixed_paths_and_native_missing_rules() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let conn = SqliteConnection::open_memory().unwrap();
            conn.execute_raw(
                "CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER);
            INSERT INTO scores VALUES (1, 1, NULL);",
            )
            .unwrap();
            let member = [JsonPath::Key("value".into())];
            let nested = [
                JsonPath::Key("items".into()),
                JsonPath::Index(0),
                JsonPath::Key("value".into()),
            ];
            for (expression, expected) in [
                (
                    Expr::lit("{}").json_set(&member, "[true,null]"),
                    serde_json::json!({"value":"[true,null]"}),
                ),
                (
                    Expr::lit("{}").json_set_json(&member, "[true,null]"),
                    serde_json::json!({"value":[true,null]}),
                ),
                (
                    Expr::lit("{}").json_set(&member, true),
                    serde_json::json!({"value":true}),
                ),
                (
                    Expr::lit("{}").json_set(
                        &member,
                        Value::Json(serde_json::json!({"nested":[false,null]})),
                    ),
                    serde_json::json!({"value":{"nested":[false,null]}}),
                ),
                (
                    Expr::lit("{}").json_set_json(
                        &member,
                        Value::Array(vec![Value::Bool(false), Value::Null]),
                    ),
                    serde_json::json!({"value":[false,null]}),
                ),
                (
                    Expr::lit("{}").json_set_json(&member, 7_i64),
                    serde_json::json!({"value":7}),
                ),
                (
                    Expr::lit("{}").json_set(&member, Expr::col("points")),
                    serde_json::json!({"value":null}),
                ),
                (
                    Expr::lit("{}").json_set_json(&member, Expr::col("points")),
                    serde_json::json!({"value":null}),
                ),
                (
                    Expr::lit(r#"{"value":0}"#).json_replace_json(&member, "null"),
                    serde_json::json!({"value":null}),
                ),
                (
                    Expr::lit(r#"{"items":[{"value":0}],"keep":9}"#)
                        .json_replace(&nested, "changed"),
                    serde_json::json!({"items":[{"value":"changed"}],"keep":9}),
                ),
                (
                    Expr::lit(r#"{"items":[{"value":0}],"keep":9}"#)
                        .json_replace_json(&nested, "[1,2]"),
                    serde_json::json!({"items":[{"value":[1,2]}],"keep":9}),
                ),
                (
                    Expr::lit("{}").json_replace(&member, 1_i64),
                    serde_json::json!({}),
                ),
                (
                    Expr::lit("{}").json_set(
                        &[
                            JsonPath::Key("parent".into()),
                            JsonPath::Key("child".into()),
                        ],
                        1_i64,
                    ),
                    serde_json::json!({"parent":{"child":1}}),
                ),
                (
                    Expr::lit("[0,1]").json_set(&[JsonPath::Index(2)], 2_i64),
                    serde_json::json!([0, 1, 2]),
                ),
                (
                    Expr::lit("[0,1]").json_set(&[JsonPath::Index(3)], 3_i64),
                    serde_json::json!([0, 1]),
                ),
                (
                    Expr::lit("[0,1,2]").json_remove(&[JsonPath::Index(1)]),
                    serde_json::json!([0, 2]),
                ),
                (
                    Expr::lit(r#"{"value":0,"keep":9}"#).json_remove(&member),
                    serde_json::json!({"keep":9}),
                ),
                (
                    Expr::lit(r#"{"keep":9}"#).json_remove(&member),
                    serde_json::json!({"keep":9}),
                ),
            ] {
                let values = ok(select!(Score)
                    .filter(Expr::col("id").eq(1_i64))
                    .project("changed", expression)
                    .values::<String>(&cx, &conn)
                    .await);
                assert_eq!(values.len(), 1);
                assert_eq!(
                    serde_json::from_str::<serde_json::Value>(&values[0]).unwrap(),
                    expected
                );
            }
            for key in [
                "",
                "a.b",
                "quote\"\\key",
                "雪",
                "line\nbreak",
                "x'); DROP TABLE scores; --",
            ] {
                let expression =
                    Expr::lit("{}").json_set(&[JsonPath::Key(key.into())], "literal key");
                let values = ok(select!(Score)
                    .project("changed", expression)
                    .values::<String>(&cx, &conn)
                    .await);
                let actual = serde_json::from_str::<serde_json::Value>(&values[0]).unwrap();
                assert_eq!(actual.as_object().unwrap().len(), 1);
                assert_eq!(actual[key], "literal key");
            }
            for expression in [
                Expr::null().json_set(&member, true),
                Expr::null().json_replace_json(&member, "null"),
                Expr::null().json_remove(&member),
            ] {
                let values = ok(select!(Score)
                    .project("changed", expression)
                    .values::<Option<String>>(&cx, &conn)
                    .await);
                assert_eq!(
                    values,
                    [None],
                    "a SQL NULL document must not become a JSON null document"
                );
            }
            for expression in [
                Expr::lit("not JSON").json_set(&member, 1_i64),
                Expr::lit("{}").json_set_json(&member, "not JSON"),
            ] {
                assert!(matches!(
                    select!(Score)
                        .project("changed", expression)
                        .all(&cx, &conn)
                        .await,
                    Outcome::Err(_)
                ));
            }
        });
}

#[test]
fn sqlite_json_containment_preserves_complete_structure_and_scalar_types() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let conn = SqliteConnection::open_memory().unwrap();
            for (target, candidate, expected) in [
                (r#"{"a":1,"b":2}"#, r#"{ "b" : 2 }"#, true),
                (r#"{"a":1,"b":2}"#, r#"{"b":3}"#, false),
                (r#"{"a":1}"#, "{}", true),
                (r#"{"a":1}"#, "[]", false),
                ("[]", "{}", false),
                ("[]", "[]", true),
                ("[1,2,3]", "[3,1,1]", true),
                ("[1,2,[1,3]]", "[1,3]", false),
                ("[1,2,[1,3]]", "[[1,3]]", true),
                ("[1,2,3]", "2", true),
                ("[[1,2]]", "2", false),
                (r#"{"x":[1]}"#, r#"{"x":1}"#, false),
                (r#"[{"a":1},{"b":2}]"#, r#"[{"a":1,"b":2}]"#, false),
                (r#"[{"a":1,"b":2}]"#, r#"[{"a":1},{"b":2}]"#, true),
                (r#"[{"a":1,"b":2}]"#, r#"{"a":1}"#, false),
                (r#"{"x":null}"#, r#"{"x":null}"#, true),
                ("{}", r#"{"x":null}"#, false),
                (r#"{"x":true}"#, r#"{"x":1}"#, false),
                (r#"{"x":false}"#, r#"{"x":0}"#, false),
                (r#"{"x":1.0}"#, r#"{"x":1}"#, true),
                ("null", "null", true),
                ("true", "1", false),
                (r#""x""#, r#""x""#, true),
                (r#""X""#, r#""x""#, false),
                ("1", "1.0", true),
                ("[null]", "null", true),
                (r#"{"a":{"a":{"x":1}}}"#, r#"{"a":{"a":{}}}"#, true),
                (r#"{"a":{"a":{"x":1}}}"#, r#"{"a":{"x":1}}"#, false),
                (r#"{"x":[]}"#, r#"{"x":[]}"#, true),
                (r#"{"x":[]}"#, r#"{"x":{}}"#, false),
                (
                    r#"{"a.b":{"q\"\\key":null,"extra":true}}"#,
                    r#"{"a.b":{"q\"\\key":null}}"#,
                    true,
                ),
            ] {
                for reverse in [false, true] {
                    let predicate = if reverse {
                        Expr::lit(candidate).json_contained_by(Expr::lit(target))
                    } else {
                        Expr::lit(target).json_contains(Expr::lit(candidate))
                    };
                    let predicate = Expr::lit(7).eq(7).and(predicate).and(Expr::lit(9).eq(9));
                    let mut params = Vec::new();
                    let sql = format!(
                        "SELECT {}",
                        predicate.build_with_dialect(Dialect::Sqlite, &mut params, 0)
                    );
                    let rows = ok(conn.query(&cx, &sql, &params).await);
                    assert_eq!(
                        rows[0].get_as::<bool>(0).unwrap(),
                        expected,
                        "target={target}, candidate={candidate}, reverse={reverse}"
                    );
                }
            }

            for (key, candidate, expected) in [
                ("flag", "true", Some(true)),
                ("flag", "1", Some(false)),
                ("nil", "null", Some(true)),
                ("text", r#""null""#, Some(true)),
                ("missing", "null", None),
            ] {
                let value = Expr::lit(r#"{"nested":{"flag":true,"nil":null,"text":"null"}}"#)
                    .json_path(&["nested", key]);
                let predicate = value.json_contains(Expr::lit(candidate));
                let mut params = Vec::new();
                let sql = format!(
                    "SELECT {}",
                    predicate.build_with_dialect(Dialect::Sqlite, &mut params, 0)
                );
                let rows = ok(conn.query(&cx, &sql, &params).await);
                assert_eq!(rows[0].get_as::<Option<bool>>(0).unwrap(), expected);
            }
        });
}

#[test]
fn sqlite_json_containment_is_correlated_and_preserves_null_and_error_semantics() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let conn = SqliteConnection::open_memory().unwrap();
            ok(conn
                .execute(
                    &cx,
                    "CREATE TABLE json_cases(id INTEGER PRIMARY KEY, target TEXT COLLATE NOCASE, candidate TEXT)",
                    &[],
                )
                .await);
            for (id, target, candidate) in [
                (1_i64, r#"[{"name":"Ada","extra":true}]"#, r#"[{"name":"Ada"}]"#),
                (2_i64, r#"[{"name":"Ada","extra":true}]"#, r#"[{"name":"ada"}]"#),
                (3_i64, r#"[{"name":"ada"}]"#, r#"[{"name":"ada"}]"#),
            ] {
                ok(conn
                    .execute(
                        &cx,
                        "INSERT INTO json_cases VALUES (?1, ?2, ?3)",
                        &[Value::BigInt(id), Value::from(target), Value::from(candidate)],
                    )
                    .await);
            }
            // Deliberately reuse an internal CTE name as the outer alias. The
            // operand must resolve in the enclosing query, not capture itself.
            let target = Expr::qualified("__sqlmodel_json_args", "target");
            let candidate = Expr::qualified("__sqlmodel_json_args", "candidate");
            let predicate = target.json_contains(candidate);
            let mut params = Vec::new();
            let sql = format!(
                "SELECT id FROM json_cases AS __sqlmodel_json_args WHERE {} ORDER BY id",
                predicate.build_with_dialect(Dialect::Sqlite, &mut params, 0)
            );
            let rows = ok(conn.query(&cx, &sql, &params).await);
            assert_eq!(
                rows.iter().map(|row| row.get_as::<i64>(0).unwrap()).collect::<Vec<_>>(),
                [1, 3]
            );

            for (target, candidate) in [
                (Value::Null, Value::from("{}")),
                (Value::from("{}"), Value::Null),
                (Value::Null, Value::Null),
                (Value::Null, Value::from("invalid JSON")),
                (Value::from("invalid JSON"), Value::Null),
            ] {
                for reverse in [false, true] {
                    let predicate = if reverse {
                        Expr::lit(candidate.clone()).json_contained_by(Expr::lit(target.clone()))
                    } else {
                        Expr::lit(target.clone()).json_contains(Expr::lit(candidate.clone()))
                    };
                    let mut params = Vec::new();
                    let sql = format!(
                        "SELECT {}",
                        predicate.build_with_dialect(Dialect::Sqlite, &mut params, 0)
                    );
                    let rows = ok(conn.query(&cx, &sql, &params).await);
                    assert_eq!(rows[0].get_as::<Option<bool>>(0).unwrap(), None);
                }
            }
            for (target, candidate) in [
                ("invalid JSON", "{}"),
                ("{}", "invalid JSON"),
                (r#"{"x":1,"x":2}"#, r#"{"x":1}"#),
                ("{}", r#"{"x":1,"x":2}"#),
                (r#"{"nested":{"x":1,"x":2}}"#, "{}"),
            ] {
                let predicate = Expr::lit(target).json_contains(Expr::lit(candidate));
                let mut params = Vec::new();
                let sql = format!(
                    "SELECT {}",
                    predicate.build_with_dialect(Dialect::Sqlite, &mut params, 0)
                );
                assert!(
                    matches!(conn.query(&cx, &sql, &params).await, Outcome::Err(_)),
                    "ambiguous or invalid JSON must be rejected: {target}, {candidate}"
                );
            }
        });
}

#[test]
fn correlated_eager_exists_uses_the_relationship_and_skips_whole_parents() {
    let matching = || {
        let q = select!(Team).eager(EagerLoader::new().include("scores"));
        let score = q.eager_alias("scores").unwrap();
        q.filter(Expr::qualified(score, "points").gt(4_i64))
            .filter(Expr::qualified("teams", "id").eq(Expr::qualified("outer_team", "id")))
    };
    let outer = |expr| {
        select!(Team)
            .join(
                Join::inner(
                    "teams",
                    Expr::qualified("teams", "id").eq(Expr::qualified("outer_team", "id")),
                )
                .alias("outer_team"),
            )
            .filter(Expr::qualified("teams", "id").gt(0_i64))
            .filter(expr)
            .order_by(Expr::qualified("teams", "id").asc())
            .project("id", Expr::qualified("teams", "id"))
    };
    for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
        let deferred = outer(matching().into_exists())
            .build_with_dialect(dialect)
            .unwrap();
        let explicit = outer(matching().into_exists_with_dialect(dialect))
            .build_with_dialect(dialect)
            .unwrap();
        assert_eq!(deferred, explicit);
        assert_eq!(deferred.1, [Value::BigInt(0), Value::BigInt(4)]);
    }
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE teams(id INTEGER PRIMARY KEY)",
                "CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER)",
                "INSERT INTO teams VALUES (1),(2),(3)",
                "INSERT INTO scores VALUES (1,1,6),(2,1,7),(3,2,2)",
            ] {
                ok(conn.execute(&cx, sql, &[]).await);
            }
            assert_eq!(
                ok(outer(matching().into_exists())
                    .values::<i64>(&cx, &conn)
                    .await),
                [1]
            );
            assert_eq!(
                ok(outer(matching().into_not_exists())
                    .values::<i64>(&cx, &conn)
                    .await),
                [2, 3]
            );
            assert_eq!(
                ok(outer(
                    matching()
                        .offset(1)
                        .into_not_exists_with_dialect(Dialect::Sqlite)
                )
                .values::<i64>(&cx, &conn)
                .await),
                [1, 2, 3]
            );
        });
}

#[test]
fn bound_scalar_subqueries_keep_correlation_and_parameters_in_projection_order() {
    let total = || {
        select!(Score)
            .filter(Expr::col("team_id").eq(Expr::qualified("teams", "id")))
            .filter(Expr::col("points").gt(1_i64))
            .into_scalar(Expr::col("points").sum().add(2_i64))
    };
    let query = || {
        select!(Team)
            .filter(Expr::col("id").gt(0_i64))
            .order_by(Expr::col("id").asc())
            .project("label", Expr::lit("team"))
            .project("total", total())
    };
    for dialect in [Dialect::Sqlite, Dialect::Mysql, Dialect::Postgres] {
        let (sql, params) = query().build_with_dialect(dialect).unwrap();
        assert_eq!(
            params,
            [
                Value::Text("team".into()),
                Value::BigInt(2),
                Value::BigInt(1),
                Value::BigInt(0)
            ]
        );
        if dialect == Dialect::Postgres {
            assert!(
                sql.contains("$1 AS")
                    && sql.contains(" + $2")
                    && sql.contains(" > $3")
                    && sql.contains(" > $4"),
                "{sql}"
            );
        }
    }
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE teams(id INTEGER PRIMARY KEY)",
                "CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER)",
                "INSERT INTO teams VALUES(1),(2)",
                "INSERT INTO scores VALUES(1,1,9),(2,1,1)",
            ] {
                ok(conn.execute(&cx, sql, &[]).await);
            }
            let rows = ok(query().all(&cx, &conn).await);
            assert_eq!(
                rows.iter()
                    .map(|row| row.get_named::<Option<i64>>("total").unwrap())
                    .collect::<Vec<_>>(),
                [Some(11), None]
            );
            let filtered = select!(Team)
                .filter(total().gt(10_i64))
                .project("id", Expr::col("id"));
            assert_eq!(ok(filtered.values::<i64>(&cx, &conn).await), [1]);
        });
}

#[test]
fn membership_subqueries_use_all_projected_values_and_keep_null_semantics() {
    let members = || {
        let query = select!(Team).eager(EagerLoader::new().include("scores"));
        let alias = query.eager_alias("scores").unwrap();
        (
            query.filter(Expr::qualified(&alias, "points").gt(4_i64)),
            Expr::qualified(alias, "team_id"),
        )
    };
    let matches = |negated| {
        let (inner, column) = members();
        let key = Expr::col("id").add(0_i64);
        let filter = if negated {
            key.not_in_select(inner, column)
        } else {
            key.in_select(inner, column)
        };
        select!(Team)
            .filter(filter)
            .order_by(Expr::col("id").asc())
            .project("id", Expr::col("id"))
    };
    for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
        let (sql, params) = matches(false).build_with_dialect(dialect).unwrap();
        assert!(
            sql.contains(" IN (SELECT ") && sql.contains("LEFT JOIN"),
            "{sql}"
        );
        assert_eq!(params, [Value::BigInt(0), Value::BigInt(4)]);
    }
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let conn = SqliteConnection::open_memory().unwrap();
            for sql in [
                "CREATE TABLE teams(id INTEGER PRIMARY KEY)",
                "CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER)",
                "INSERT INTO teams VALUES (1),(2),(3)",
                "INSERT INTO scores VALUES (1,1,6),(2,1,7),(3,2,8),(4,NULL,10)",
            ] {
                ok(conn.execute(&cx, sql, &[]).await);
            }
            assert_eq!(ok(matches(false).values::<i64>(&cx, &conn).await), [1, 2]);
            assert_eq!(ok(matches(true).values::<i64>(&cx, &conn).await), [3]);
            let nullable = select!(Team)
                .filter(Expr::col("id").not_in_select(select!(Score), Expr::col("team_id")))
                .project("id", Expr::col("id"));
            assert!(ok(nullable.values::<i64>(&cx, &conn).await).is_empty());
        });
}

#[test]
fn derived_select_filters_and_groups_a_paged_union_and_preserves_nested_bindings() {
    let half = |predicate| {
        select!(Score)
            .filter(predicate)
            .project("team id", Expr::col("team_id"))
            .project("score", Expr::col("points"))
    };
    let source = half(Expr::col("id").le(2_i64))
        .union_all(half(Expr::col("id").ge(3_i64)))
        .order_by(Expr::col("score").desc())
        .limit(3)
        .cte("top scores")
        .select()
        .derived("top.scores");
    let team = source.col("team id");
    let score = source.col("score");
    let totals = source
        .project("adjusted total", score.clone().sum().add(5_i64))
        .join(Join::inner(
            "teams",
            Expr::table_column("teams", "id")
                .eq(team.clone())
                .and(Expr::table_column("teams", "id").gt(0_i64)),
        ))
        .filter(score.clone().ge(10_i64))
        .group_by(team)
        .having(score.sum().ge(25_i64))
        .derived("totals");
    let total = totals.col("adjusted total");
    let query = totals
        .filter(total.clone().ge(35_i64))
        .order_by(total.asc());
    for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
        let (sql, params) = query.build_with_dialect(dialect).unwrap();
        assert_eq!(params, [5_i64, 2, 3, 0, 10, 25, 35].map(Value::BigInt));
        assert!(
            sql.contains(&dialect.quote_identifier("top.scores")),
            "{sql}"
        );
        assert!(sql.contains("LIMIT 3") && sql.contains(" HAVING "), "{sql}");
        assert!(
            sql.ends_with(&format!(
                "{}.{} ASC",
                dialect.quote_identifier("totals"),
                dialect.quote_identifier("adjusted total")
            )),
            "{sql}"
        );
        if dialect != Dialect::Mysql {
            assert!(
                sql.contains(&format!(" + {}", dialect.placeholder(1))),
                "{sql}"
            );
            assert!(
                sql.contains(&format!(" >= {}", dialect.placeholder(7))),
                "{sql}"
            );
        }
    }

    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteConnection::open_memory().unwrap();
            db.execute_raw(
                "CREATE TABLE teams(id INTEGER PRIMARY KEY);
            CREATE TABLE scores(id INTEGER PRIMARY KEY,team_id INTEGER,points INTEGER);
            INSERT INTO teams VALUES(1),(2),(3);
            INSERT INTO scores VALUES(1,1,10),(2,1,30),(3,2,20),(4,3,40);",
            )
            .unwrap();
            let tx = ok(db.begin(&cx).await);
            ok(tx
                .execute(&cx, "INSERT INTO scores VALUES(5,3,50)", &[])
                .await);
            let reader = TransactionReader::new(&tx, Dialect::Sqlite);
            // The inner page is [50,40,30]; aggregate only those three rows.
            assert_eq!(ok(query.values::<i64>(&cx, &reader).await), [35, 95]);
            ok(tx.rollback(&cx).await);
            assert_eq!(ok(query.values::<i64>(&cx, &db).await), [35, 45]);
            // The outer wildcard preserves the inner projection width for UNION.
            let wrong_width = query.union_all(half(Expr::col("id").eq(1_i64)));
            assert!(wrong_width.build_with_dialect(Dialect::Sqlite).is_err());
        });
}

#[test]
fn derived_select_filters_window_results_and_keeps_source_columns_on_join() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteConnection::open_memory().unwrap();
            db.execute_raw(
                "CREATE TABLE teams(id INTEGER PRIMARY KEY);
            CREATE TABLE scores(id INTEGER PRIMARY KEY,team_id INTEGER,points INTEGER);
            INSERT INTO teams VALUES(1),(2),(3);
            INSERT INTO scores VALUES(1,1,10),(2,1,30),(3,2,20),(4,3,40);",
            )
            .unwrap();
            let ranked = select!(Score)
                .project("original id", Expr::col("id"))
                .project("team", Expr::col("team_id"))
                .project(
                    "rank",
                    Expr::row_number()
                        .over()
                        .partition_by(Expr::col("team_id"))
                        .order_by(Expr::col("points").desc())
                        .build(),
                )
                .derived("ranked");
            let rank = ranked.col("rank");
            let team = ranked.col("team");
            let id = ranked.col("original id");
            let query = ranked
                .join(Join::inner(
                    "teams",
                    Expr::table_column("teams", "id").eq(team),
                ))
                .filter(rank.eq(1_i64))
                .order_by(id.asc())
                .offset(1);
            let rows = ok(query.all(&cx, &db).await);
            assert_eq!(
                rows.iter()
                    .map(|r| r.get_named::<i64>("original id").unwrap())
                    .collect::<Vec<_>>(),
                [3, 4]
            );
            assert!(rows.iter().all(|r| r.len() == 3));
            assert!(matches!(
                query.values::<i64>(&cx, &db).await,
                Outcome::Err(_)
            ));
        });
}

#[test]
fn typed_cardinality_terminals_preserve_completed_results_and_decoders() {
    let cx = Cx::for_testing();
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteConnection::open_memory().unwrap();
            db.execute_raw(
                "CREATE TABLE scores(id INTEGER PRIMARY KEY, team_id INTEGER, points INTEGER);
                 INSERT INTO scores VALUES(1,1,10),(2,1,10),(3,2,30),(4,3,40);",
            )
            .unwrap();
            let points = |id| {
                select!(Score)
                    .filter(Expr::col("id").eq(id))
                    .project("points", Expr::col("points"))
            };
            let page = || {
                points(1_i64)
                    .union_all(points(3_i64))
                    .union_all(points(4_i64))
                    .order_by(Expr::col("points").desc())
                    .offset(1)
            };

            // The global page is [30, 10]; scope and order both matter.
            assert_eq!(ok(page().count_page(&cx, &db).await), 2);
            assert!(ok(page().exists(&cx, &db).await));
            let first = ok(page().first(&cx, &db).await).unwrap();
            assert_eq!(first.get_named::<i64>("points").unwrap(), 30);
            assert!(matches!(
                page().one_or_none(&cx, &db).await,
                Outcome::Err(_)
            ));
            let only = ok(page().limit(1).one(&cx, &db).await);
            assert_eq!(only.get_as::<i64>(0).unwrap(), 30);
            assert!(ok(page().limit(0).first(&cx, &db).await).is_none());
            assert!(ok(page().limit(0).one_or_none(&cx, &db).await).is_none());
            assert!(matches!(
                page().limit(0).one(&cx, &db).await,
                Outcome::Err(_)
            ));

            // Four underlying rows, three distinct values. Keep DISTINCT
            // below EXISTS so OFFSET applies to the completed projection.
            let exhausted = || {
                select!(Score)
                    .distinct()
                    .offset(3)
                    .project("points", Expr::col("points"))
            };
            assert!(!ok(exhausted().exists(&cx, &db).await));
            assert_eq!(ok(exhausted().count_page(&cx, &db).await), 0);

            let tx = ok(db.begin(&cx).await);
            ok(tx
                .execute(&cx, "INSERT INTO scores VALUES(5,4,50)", &[])
                .await);
            let reader = TransactionReader::new(&tx, Dialect::Sqlite);
            let by_id = || {
                select!(Score)
                    .filter(Expr::col("id").eq(5_i64))
                    .cte("new score")
                    .derived("stored")
            };
            let stored = ok(by_id().one(&cx, &reader).await);
            assert_eq!((stored.id, stored.points), (5, 50));
            ok(tx.rollback(&cx).await);
            assert!(ok(by_id().one_or_none(&cx, &db).await).is_none());

            let empty_aggregate = select!(Score)
                .filter(Expr::col("id").lt(0_i64))
                .project("n", Expr::count_star());
            assert_eq!(ok(empty_aggregate.count_page(&cx, &db).await), 1);
            let row = ok(empty_aggregate.one(&cx, &db).await);
            assert_eq!(row.get_as::<i64>(0).unwrap(), 0);
            let invalid = points(1_i64).intersect_all(points(1_i64));
            assert!(matches!(invalid.exists(&cx, &db).await, Outcome::Err(_)));
        });
}
