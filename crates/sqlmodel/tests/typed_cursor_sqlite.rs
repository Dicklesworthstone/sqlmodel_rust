#![cfg(feature = "c-sqlite")]

use asupersync::runtime::RuntimeBuilder;
use sqlmodel::SqliteConnection;
use sqlmodel::prelude::*;
use std::num::NonZeroUsize;
use std::sync::Arc;

#[derive(sqlmodel::Model, Clone, Debug)]
#[sqlmodel(table = "people")]
struct Person {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    manager: Option<i64>,
}

fn people() -> SqliteConnection {
    let db = SqliteConnection::open_memory().unwrap();
    db.execute_raw(
        "CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT, manager INTEGER);
        INSERT INTO people VALUES (1,'Ada',NULL), (2,'Bea',1), (3,'Cy',1), (4,'Dee',9);",
    )
    .unwrap();
    db
}

#[test]
fn cursors_batch_models_projections_and_joined_transaction_rows() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let db = people();
            let two = NonZeroUsize::new(2).unwrap();
            let query = select!(Person)
                .filter(Expr::col("id").ge(2_i64))
                .order_by(Expr::col("id").asc());
            let mut models = db
                .select_cursor(&cx, query)
                .await
                .expect("open model cursor");
            let first = models.fetch_many(&cx, two).await.expect("first two models");
            assert_eq!(
                (first[0].name.as_str(), first[1].name.as_str()),
                ("Bea", "Cy")
            );
            assert!(db.query_sync("SELECT 1", &[]).is_err());
            let last = models
                .fetch_many(&cx, two)
                .await
                .expect("short final batch");
            assert_eq!(last.len(), 1);
            assert_eq!(last[0].id, 4);
            assert!(db.query_sync("SELECT 1", &[]).is_ok());
            assert!(
                models
                    .fetch_many(&cx, two)
                    .await
                    .expect("exhausted")
                    .is_empty()
            );

            let projection = select!(Person)
                .project("person name", Expr::col("name"))
                .cte("names")
                .select()
                .order_by(Expr::col("person name").asc());
            let mut names = db
                .select_cursor(&cx, projection)
                .await
                .expect("open projected CTE");
            assert_eq!(
                names
                    .fetch_many(&cx, NonZeroUsize::MIN)
                    .await
                    .expect("projected row")[0]
                    .get_named::<String>("person name")
                    .unwrap(),
                "Ada"
            );
            drop(names);

            let tx = db.begin(&cx).await.expect("begin transaction");
            tx.execute(&cx, "INSERT INTO people VALUES (5,'Eve',2)", &[])
                .await
                .expect("uncommitted row");
            let query = select!(Person)
                .derived("employee")
                .left_join_rows(
                    select!(Person),
                    "boss",
                    Expr::qualified("employee", "manager").eq(Expr::qualified("boss", "id")),
                )
                .unwrap()
                .filter(Expr::qualified("employee", "id").ge(4_i64))
                .order_by(Expr::qualified("employee", "id").asc());
            let mut pairs = tx
                .select_cursor(&cx, query)
                .await
                .expect("open under transaction");
            let rows = pairs.fetch_many(&cx, two).await.expect("joined pairs");
            assert_eq!(rows[0].0.name, "Dee");
            assert!(rows[0].1.is_none());
            assert_eq!(rows[1].0.name, "Eve");
            assert_eq!(rows[1].1.as_ref().unwrap().name, "Bea");
            pairs.close();
            assert!(pairs.fetch_many(&cx, two).await.expect("closed").is_empty());
            drop(pairs);
            tx.rollback(&cx).await.expect("rollback");
            assert_eq!(
                select!(Person).count(&cx, &db).await.expect("rolled back"),
                4
            );
        });
}

// Request cancellation during decoding, after the native batch has been read.
struct CancelDuringDecode(Arc<Cx>);
impl SetQuery for CancelDuringDecode {
    type Output = i64;
    fn render_operand(&self, dialect: Dialect) -> Result<(String, Vec<Value>)> {
        select!(Person)
            .project("id", Expr::col("id"))
            .render_operand(dialect)
    }
    fn decode_operand_row(&self, row: Row) -> Result<i64> {
        self.0.set_cancel_requested(true);
        row.get_as(0)
    }
}

#[test]
fn model_errors_and_cancellation_release_even_full_batches_immediately() {
    RuntimeBuilder::current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let cx = Cx::for_testing();
            let db = people();
            let tx = db.begin(&cx).await.expect("begin");
            tx.execute(
                &cx,
                "INSERT INTO people VALUES (5,NULL,NULL),(6,'Fox',2)",
                &[],
            )
            .await
            .expect("bad model");
            let query = select!(Person)
                .filter(Expr::col("id").ge(4_i64))
                .order_by(Expr::col("id").asc());
            let mut models = tx.select_cursor(&cx, query).await.expect("open");
            assert_eq!(
                models
                    .fetch_many(&cx, NonZeroUsize::MIN)
                    .await
                    .expect("valid row")[0]
                    .id,
                4
            );
            assert!(matches!(
                models.fetch_many(&cx, NonZeroUsize::MIN).await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                tx.execute(&cx, "UPDATE people SET name='Eve' WHERE id=5", &[])
                    .await,
                Outcome::Ok(1)
            ));
            assert!(
                models
                    .fetch_many(&cx, NonZeroUsize::MIN)
                    .await
                    .expect("released")
                    .is_empty()
            );
            drop(models);

            let cancelled = Arc::new(Cx::for_testing());
            let mut cursor = tx
                .select_cursor(&cx, CancelDuringDecode(Arc::clone(&cancelled)))
                .await
                .expect("open for cancellation");
            assert!(matches!(
                cursor.fetch_many(&cancelled, NonZeroUsize::MIN).await,
                Outcome::Cancelled(_)
            ));
            assert!(matches!(
                tx.execute(&cx, "UPDATE people SET manager=1 WHERE id=5", &[])
                    .await,
                Outcome::Ok(1)
            ));
            drop(cursor);
            tx.rollback(&cx).await.expect("released transaction");

            let invalid = select!(Person).intersect_all(select!(Person));
            assert!(matches!(
                db.select_cursor(&cx, invalid).await,
                Outcome::Err(_)
            ));
            assert!(matches!(
                db.select_cursor(&cancelled, select!(Person)).await,
                Outcome::Cancelled(_)
            ));
            assert!(db.query_sync("SELECT 1", &[]).is_ok());
        });
}
