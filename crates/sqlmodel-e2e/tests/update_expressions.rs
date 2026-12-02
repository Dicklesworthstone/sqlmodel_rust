//! Atomic expression assignments, native RETURNING, and joined-table routing.

use asupersync::{Cx, Outcome};
use sqlmodel::prelude::*;
use sqlmodel::{SchemaBuilder, UpdateBuilder};
use sqlmodel_e2e::{CapturingConnection, DriverUnderTest, OwnedScenario, expect_outcome};

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_expression_accounts")]
struct Account {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(default = "100")]
    balance: i64,
    previous_balance: i64,
    label: String,
    #[sqlmodel(nullable)]
    attempts: Option<i64>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_expression_people", inheritance = "joined")]
struct Person {
    #[sqlmodel(primary_key)]
    id: i64,
    points: i64,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_expression_members", inherits = "Person")]
struct Member {
    #[sqlmodel(parent)]
    person: Person,
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(unique)]
    rank: i64,
}

struct AtomicUpdates;

impl OwnedScenario for AtomicUpdates {
    async fn run<C: Connection + 'static>(&self, cx: &Cx, connection: C, driver: &DriverUnderTest) {
        let conn = CapturingConnection::new(connection);
        let dialect = driver.dialect();
        let tables = [Member::TABLE_NAME, Person::TABLE_NAME, Account::TABLE_NAME];
        for table in tables {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE IF EXISTS {}", dialect.quote_table(table)),
                    &[],
                )
                .await,
                "drop stale expression fixture",
            );
        }
        for sql in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<Account>()
            .create_table::<Person>()
            .create_table::<Member>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &sql, &[]).await,
                "create expression fixture",
            );
        }
        let account = |id, balance| Account {
            id,
            balance,
            previous_balance: 0,
            label: "initial".into(),
            attempts: None,
        };
        let seeds = [account(1, 10), account(2, 30)];
        expect_outcome(
            insert_many!(&seeds).execute(cx, &conn).await,
            "seed expression accounts",
        );

        let rows = expect_outcome(
            UpdateBuilder::<Account>::empty()
                // Copy first so MySQL's documented left-to-right assignment order
                // and the native old-row semantics of other engines agree.
                .set_expr("previous_balance", Expr::col("balance"))
                .set_expr("balance", Expr::col("balance").add(5_i64))
                .set_expr(
                    "label",
                    Expr::case()
                        .when(Expr::col("id").eq(1_i64), Expr::lit("winner"))
                        .otherwise(Expr::col("label").upper()),
                )
                .set_expr(
                    "attempts",
                    Expr::coalesce(vec![Expr::col("attempts"), Expr::lit(0_i64)]).add(1_i64),
                )
                .filter(Expr::col("id").in_list(vec![1_i64, 2_i64]))
                .execute_returning(cx, &conn)
                .await,
            "atomic expressions with returning",
        );
        assert_eq!(rows.len(), 2, "{}", driver.name());
        for row in rows {
            let id = row.get_named::<i64>("id").unwrap();
            let old = if id == 1 { 10 } else { 30 };
            assert_eq!(row.get_named::<i64>("previous_balance").unwrap(), old);
            assert_eq!(row.get_named::<i64>("balance").unwrap(), old + 5);
            assert_eq!(row.get_named::<Option<i64>>("attempts").unwrap(), Some(1));
            assert_eq!(
                row.get_named::<String>("label").unwrap(),
                if id == 1 { "winner" } else { "INITIAL" }
            );
        }

        let stale = Account {
            id: 1,
            balance: 999,
            previous_balance: 999,
            label: "model".into(),
            attempts: None,
        };
        expect_outcome(
            UpdateBuilder::new(&stale)
                .set_only(&["label", "balance"])
                .set_expr("balance", Expr::col("balance").add(2_i64))
                .filter(Expr::col("previous_balance").eq(10_i64))
                .execute(cx, &conn)
                .await,
            "expression overrides stale model value",
        );
        let tx = expect_outcome(conn.begin(cx).await, "borrow expression transaction");
        expect_outcome(
            UpdateBuilder::<Account>::empty()
                .set_expr("balance", Expr::col("balance").mul(2_i64))
                .filter(Expr::col("id").eq(1_i64))
                .execute_in_transaction(cx, &tx, dialect)
                .await,
            "expression in caller transaction",
        );
        expect_outcome(tx.rollback(cx).await, "rollback expression transaction");
        let persisted = expect_outcome(
            select!(Account)
                .filter(Expr::col("id").eq(1_i64))
                .one(cx, &conn)
                .await,
            "read atomic update",
        );
        assert_eq!(
            (
                persisted.balance,
                persisted.previous_balance,
                persisted.label.as_str()
            ),
            (17, 10, "model")
        );

        if dialect == Dialect::Mysql {
            conn.clear();
            assert!(matches!(
                UpdateBuilder::<Account>::empty()
                    .set_expr("id", Expr::col("id").add(8_i64))
                    .filter(Expr::col("id").eq(1_i64))
                    .execute_returning(cx, &conn)
                    .await,
                Outcome::Err(_)
            ));
            assert!(
                conn.statements().is_empty(),
                "unresolvable MySQL key must fail before BEGIN"
            );
        }
        let key = if dialect == Dialect::Mysql {
            Expr::lit(9_i64).paren()
        } else {
            Expr::col("id").add(8_i64)
        };
        let rows = expect_outcome(
            UpdateBuilder::<Account>::empty()
                .set_expr("id", key)
                .filter(Expr::col("id").eq(1_i64))
                .execute_returning(cx, &conn)
                .await,
            "return actual updated primary key",
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_named::<i64>("id").unwrap(), 9);
        assert_eq!(rows[0].get_named::<i64>("balance").unwrap(), 17);

        for returning in [false, true] {
            conn.clear();
            let invalid = UpdateBuilder::<Account>::empty()
                .set_expr(
                    "balance",
                    select!(Account).into_scalar(Expr::lit(Value::Default)),
                )
                .filter(Expr::col("id").eq(9_i64));
            let rejected = if returning {
                matches!(invalid.execute_returning(cx, &conn).await, Outcome::Err(_))
            } else {
                matches!(invalid.execute(cx, &conn).await, Outcome::Err(_))
            };
            assert!(rejected);
            assert!(
                conn.statements().is_empty(),
                "nested DEFAULT must fail before SQL"
            );
        }

        conn.clear();
        let reset = UpdateBuilder::<Account>::empty()
            .set("balance", Value::Default)
            .filter(Expr::col("id").eq(9_i64))
            .execute_returning(cx, &conn)
            .await;
        if dialect == Dialect::Sqlite {
            assert!(matches!(reset, Outcome::Err(_)));
            assert!(
                conn.statements().is_empty(),
                "SQLite DEFAULT refusal dispatches no SQL"
            );
        } else {
            let rows = expect_outcome(reset, "native UPDATE DEFAULT");
            assert_eq!(rows[0].get_named::<i64>("balance").unwrap(), 100);
        }

        let member = Member {
            person: Person { id: 7, points: 10 },
            id: 7,
            rank: 2,
        };
        expect_outcome(
            insert!(&member).execute(cx, &conn).await,
            "seed joined expression member",
        );
        let collision = Member {
            person: Person { id: 8, points: 20 },
            id: 8,
            rank: 4,
        };
        expect_outcome(
            insert!(&collision).execute(cx, &conn).await,
            "seed joined uniqueness boundary",
        );
        let rows = expect_outcome(
            UpdateBuilder::<Member>::empty()
                .set_expr("points", Expr::col("points").add(3_i64).mul(2_i64))
                .set_expr("rank", Expr::col("rank").add(1_i64))
                .filter(Expr::table_column(Member::TABLE_NAME, "id").eq(7_i64))
                .execute_returning(cx, &conn)
                .await,
            "joined expressions route both tables",
        );
        assert_eq!(rows.len(), 1);
        let joined = expect_outcome(
            select!(Member)
                .filter(Expr::col("rank").eq(3_i64))
                .one(cx, &conn)
                .await,
            "read joined expression result",
        );
        assert_eq!((joined.person.points, joined.rank), (26, 3));

        for returning in [false, true] {
            conn.clear();
            let invalid = UpdateBuilder::<Member>::empty()
                .set_expr("points", Expr::col("points").add(1_i64))
                .set_expr("rank", Expr::table_column(Person::TABLE_NAME, "points"))
                .filter(Expr::table_column(Member::TABLE_NAME, "id").eq(7_i64));
            let rejected = if returning {
                matches!(invalid.execute_returning(cx, &conn).await, Outcome::Err(_))
            } else {
                matches!(invalid.execute(cx, &conn).await, Outcome::Err(_))
            };
            assert!(rejected);
            assert!(
                conn.statements().is_empty(),
                "joined cross-table expression must fail before BEGIN"
            );
        }
        // A child constraint failure must undo an already executed parent update.
        assert!(matches!(
            UpdateBuilder::<Member>::empty()
                .set_expr("points", Expr::col("points").add(100_i64))
                .set_expr("rank", Expr::col("rank").add(1_i64))
                .filter(Expr::table_column(Member::TABLE_NAME, "id").eq(7_i64))
                .execute(cx, &conn)
                .await,
            Outcome::Err(_)
        ));
        let joined = expect_outcome(
            select!(Member)
                .filter(Expr::col("rank").eq(3_i64))
                .one(cx, &conn)
                .await,
            "joined failure rolls back both tables",
        );
        assert_eq!((joined.person.points, joined.rank), (26, 3));
        for table in tables {
            expect_outcome(
                conn.execute(
                    cx,
                    &format!("DROP TABLE {}", dialect.quote_table(table)),
                    &[],
                )
                .await,
                "cleanup expression fixture",
            );
        }
    }
}

#[test]
fn expression_updates_are_atomic_on_every_driver() {
    sqlmodel_e2e::run_owned_on_every_driver(&Cx::for_testing(), &AtomicUpdates);
}
