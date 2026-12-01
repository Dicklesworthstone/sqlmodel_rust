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
