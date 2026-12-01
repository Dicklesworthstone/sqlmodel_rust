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
