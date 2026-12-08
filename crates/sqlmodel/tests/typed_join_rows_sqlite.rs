#![cfg(feature = "c-sqlite-tests")]

use asupersync::runtime::RuntimeBuilder;
use sqlmodel::prelude::*;
use sqlmodel_sqlite::SqliteConnection;

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "employees")]
struct Employee {
    #[sqlmodel(primary_key)]
    id: i64,
    #[sqlmodel(column = "display name")]
    name: String,
    manager_id: Option<i64>,
}

fn employees() -> SqliteConnection {
    let db = SqliteConnection::open_memory().unwrap();
    db.execute_raw(
        r#"CREATE TABLE employees (id INTEGER PRIMARY KEY, "display name" TEXT NOT NULL, manager_id INTEGER);
           INSERT INTO employees VALUES (1,'Ada',NULL),(2,'Bea',1),(3,'Cy',1),(4,'Dee',9),(5,'Fay',2);"#,
    ).unwrap();
    db
}

#[test]
fn joined_model_pairs_keep_both_identities_and_input_scopes() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let db = employees();
            let staff = || {
                select!(Employee)
                    .filter(Expr::col("id").ge(2_i64))
                    .derived("staff.role")
            };
            let bosses = || {
                select!(Employee)
                    .filter(Expr::col("id").le(2_i64))
                    .cte("managers")
                    .select()
            };
            let on = || {
                Expr::qualified("staff.role", "manager_id")
                    .eq(Expr::qualified("boss", "id"))
                    .and(Expr::qualified("boss", "id").gt(0_i64))
            };
            let inner = staff()
                .inner_join_rows(bosses(), "boss", on())
                .unwrap()
                .filter(Expr::qualified("staff.role", "id").le(5_i64))
                .order_by(Expr::qualified("staff.role", "id").asc());
            for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
                let (sql, params) = inner.build_with_dialect(dialect).unwrap();
                assert_eq!(
                    params,
                    [
                        Value::BigInt(2),
                        Value::BigInt(2),
                        Value::BigInt(0),
                        Value::BigInt(5)
                    ]
                );
                if dialect != Dialect::Mysql {
                    assert!(sql.contains(&dialect.placeholder(4)));
                }
            }
            let pairs = inner.all(&cx, &db).await.expect("inner join");
            let names: Vec<_> = pairs
                .iter()
                .map(|(e, m)| (e.name.as_str(), m.name.as_str()))
                .collect();
            assert_eq!(names, [("Bea", "Ada"), ("Cy", "Ada"), ("Fay", "Bea")]);
            assert!(pairs.iter().all(|(e, m)| e.manager_id == Some(m.id)));

            let tx = db.begin(&cx).await.expect("begin");
            tx.execute(&cx, "INSERT INTO employees VALUES (6,'Gia',2)", &[])
                .await
                .expect("insert");
            let reader = TransactionReader::new(&tx, Dialect::Sqlite);
            let outer = staff()
                .left_join_rows(bosses(), "boss", on())
                .unwrap()
                .order_by(Expr::qualified("staff.role", "id").asc())
                .offset(2)
                .limit(3);
            let pairs = outer
                .into_compound()
                .all(&cx, &reader)
                .await
                .expect("outer join through a set operand");
            let names: Vec<_> = pairs
                .iter()
                .map(|(e, m)| (e.name.as_str(), m.as_ref().map(|boss| boss.name.as_str())))
                .collect();
            assert_eq!(
                names,
                [("Dee", None), ("Fay", Some("Bea")), ("Gia", Some("Bea"))]
            );
            tx.rollback(&cx).await.expect("rollback");
            assert_eq!(select!(Employee).count(&cx, &db).await.expect("count"), 5);
        });
}

#[test]
fn outer_join_distinguishes_absent_rows_from_matching_all_null_projections() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let db = employees();
            let right = || {
                select!(Employee)
                    .filter(Expr::col("id").eq(1_i64))
                    .project("__SQLMODEL_MATCH_0", Expr::null())
                    .project("value", Expr::null())
            };
            let join = || {
                select!(Employee)
                    .filter(Expr::col("id").le(2_i64))
                    .derived("staff")
                    .left_join_rows(
                        right(),
                        "optional",
                        Expr::qualified("staff", "id").eq(2_i64),
                    )
                    .unwrap()
                    .order_by(Expr::qualified("staff", "id").asc())
            };
            let rows = join().all(&cx, &db).await.expect("nullable results");
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].0.id, 1);
            assert!(rows[0].1.is_none());
            assert_eq!(rows[1].0.id, 2);
            let matched = rows[1].1.as_ref().expect("the projected row matched");
            assert_eq!(
                matched.column_names().collect::<Vec<_>>(),
                ["__SQLMODEL_MATCH_0", "value"]
            );
            assert!(matched.values().all(|v| v == &Value::Null));
            let (employee, matched) = join()
                .offset(1)
                .one(&cx, &db)
                .await
                .expect("decode single result");
            assert_eq!(employee.id, 2);
            assert!(matched.is_some());
            let invalid = select!(Employee)
                .derived("alias")
                .inner_join_rows(right(), "ALIAS", Expr::lit(true))
                .unwrap();
            assert!(invalid.build_with_dialect(Dialect::Sqlite).is_err());
        });
}

#[test]
fn all_stops_decoding_and_discards_results_when_an_operand_cancels() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    struct CancelOnRow {
        cx: Arc<Cx>,
        reads: Arc<AtomicUsize>,
        cancel_at: usize,
    }
    impl SetQuery for CancelOnRow {
        type Output = i64;

        fn render_operand(&self, dialect: Dialect) -> Result<(String, Vec<Value>)> {
            select!(Employee)
                .project("id", Expr::col("id"))
                .render_operand(dialect)
        }

        fn projection_labels(&self) -> Option<Vec<String>> {
            Some(vec!["id".into()])
        }

        fn decode_operand_row(&self, row: Row) -> Result<i64> {
            if self.reads.fetch_add(1, Ordering::Relaxed) + 1 == self.cancel_at {
                self.cx.set_cancel_requested(true);
            }
            row.get_as(0)
        }
    }

    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let db = employees();
            // Cancel once with unread rows, then with only the final result pending.
            for cancel_at in [2, 5] {
                for shape in ["derived", "joined", "compound"] {
                    let cx = Arc::new(Cx::for_testing());
                    let reads = Arc::new(AtomicUsize::new(0));
                    let operand = CancelOnRow {
                        cx: Arc::clone(&cx),
                        reads: Arc::clone(&reads),
                        cancel_at,
                    };
                    let result = match shape {
                        "derived" => operand
                            .derived("employee")
                            .all(&cx, &db)
                            .await
                            .map(|rows| rows.len()),
                        "joined" => select!(Employee)
                            .filter(Expr::col("id").eq(1))
                            .derived("employee")
                            .inner_join_rows(operand, "all_ids", Expr::lit(true))
                            .unwrap()
                            .all(&cx, &db)
                            .await
                            .map(|rows| rows.len()),
                        _ => operand
                            .into_compound()
                            .all(&cx, &db)
                            .await
                            .map(|rows| rows.len()),
                    };
                    assert!(
                        matches!(result, Outcome::Cancelled(_)),
                        "{shape} at {cancel_at}"
                    );
                    assert_eq!(reads.load(Ordering::Relaxed), cancel_at, "{shape}");
                }
            }
        });
}
