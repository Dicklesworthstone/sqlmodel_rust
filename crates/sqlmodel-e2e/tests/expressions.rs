//! Every `Expr` family executed through `select!` on every driver, with
//! driver-independent expectations. Anything a driver genuinely cannot do
//! (`ILIKE` outside PostgreSQL) is reported as skipped, never passed silently.
//!
//! The unit tests pin the SQL text these expressions render; this file proves
//! the databases agree about what that SQL means.

use asupersync::Cx;
use sqlmodel::prelude::*;
use sqlmodel::{Dialect, SchemaBuilder, Select, UpdateBuilder};
use sqlmodel_e2e::{DriverUnderTest, Scenario, expect_outcome, run_on_every_driver};
use sqlmodel_query::{Cte, SetOperation, WithQuery};

#[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
#[sqlmodel(table = "e2e_expr_items")]
struct Item {
    #[sqlmodel(primary_key)]
    id: i64,
    name: String,
    category: String,
    price: i32,
    #[sqlmodel(nullable)]
    weight: Option<i32>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_json_mutations")]
struct JsonMutationRecord {
    #[sqlmodel(primary_key)]
    id: i64,
    data: Option<serde_json::Value>,
    sql_null: Option<i64>,
}

fn item(id: i64, name: &str, category: &str, price: i32, weight: Option<i32>) -> Item {
    Item {
        id,
        name: name.into(),
        category: category.into(),
        price,
        weight,
    }
}

fn items() -> Vec<Item> {
    vec![
        item(1, "gear", "tools", 120, Some(10)),
        item(2, "spring", "tools", 300, None),
        item(3, "bolt", "hardware", 15, Some(2)),
        item(4, "gasket", "hardware", 45, None),
        item(5, "oil", "fluids", 800, Some(500)),
        item(6, "gel", "fluids", 60, Some(1)),
    ]
}

/// Run `query` ordered by id and return the ids it produced.
async fn ids<C: Connection>(cx: &Cx, conn: &C, query: Select<Item>, label: &str) -> Vec<i64> {
    expect_outcome(
        query.order_by(Expr::col("id").asc()).all(cx, conn).await,
        label,
    )
    .into_iter()
    .map(|i| i.id)
    .collect()
}

/// Integers come back as different `Value` widths (and MySQL returns
/// `SUM(INT)` as a DECIMAL string); compare them numerically.
fn as_i64(v: &Value) -> i64 {
    // The aggregates here are small integers; rounding a float is exact.
    #[allow(clippy::cast_possible_truncation)]
    let rounded = |f: f64| f.round() as i64;
    match v {
        Value::Text(s) | Value::Decimal(s) => rounded(
            s.parse::<f64>()
                .unwrap_or_else(|_| panic!("not numeric: {s}")),
        ),
        Value::Double(f) => rounded(*f),
        Value::Float(f) => rounded(f64::from(*f)),
        other => other
            .as_i64()
            .unwrap_or_else(|| panic!("not numeric: {other:?}")),
    }
}

/// JSON-valued extraction must be composable and retain JSON null separately
/// from an absent member. Scalar extraction remains the explicit unquoting API.
async fn assert_json_extraction<C: Connection>(cx: &Cx, conn: &C, driver: &DriverUnderTest) {
    let dialect = driver.dialect();
    let d = driver.name();
    let as_json = |expression: Expr| {
        if dialect == Dialect::Postgres {
            expression.cast("TEXT").cast("JSONB")
        } else {
            expression
        }
    };
    let document = serde_json::json!({
        "message": "hello \"world\"\n\\path",
        "null": null,
        "yes": true,
        "no": false,
        "number": 7,
        "json_text": "{\"inner\":1}",
        "nested": {"message": "nested", "null": null},
        "a.b": {"q\"\\key": "quoted"},
        "items": [null, true, {"leaf": "tail"}],
    });
    let doc = as_json(Expr::lit(document.to_string()));
    for (label, expression, expected) in [
        (
            "string",
            doc.clone().json_get("message"),
            serde_json::json!("hello \"world\"\n\\path"),
        ),
        ("true", doc.clone().json_get("yes"), serde_json::json!(true)),
        (
            "false",
            doc.clone().json_get("no"),
            serde_json::json!(false),
        ),
        (
            "number",
            doc.clone().json_get("number"),
            serde_json::json!(7),
        ),
        (
            "JSON null",
            doc.clone().json_get("null"),
            serde_json::Value::Null,
        ),
        (
            "object",
            doc.clone().json_get("nested"),
            serde_json::json!({"message": "nested", "null": null}),
        ),
        (
            "array",
            doc.clone().json_get("items"),
            serde_json::json!([null, true, {"leaf": "tail"}]),
        ),
        (
            "nested string",
            doc.clone().json_get("nested").json_get("message"),
            serde_json::json!("nested"),
        ),
        (
            "literal path labels",
            doc.clone().json_path(&["a.b", "q\"\\key"]),
            serde_json::json!("quoted"),
        ),
        (
            "array JSON null",
            doc.clone().json_get("items").json_get_index(0),
            serde_json::Value::Null,
        ),
        (
            "negative array index",
            doc.clone()
                .json_get("items")
                .json_get_index(-1)
                .json_get("leaf"),
            serde_json::json!("tail"),
        ),
        ("empty path", doc.clone().json_path(&[]), document),
    ] {
        // Bind markers around each expression to exercise composition through
        // the real projection builder, not only isolated SQL fragments.
        let rows = expect_outcome(
            Select::<Item>::new()
                .limit(1)
                .project("before", Expr::lit(91))
                .project("value", expression)
                .project("after", Expr::lit(37))
                .all(cx, conn)
                .await,
            &format!("{d}: JSON extraction {label}"),
        );
        assert_eq!(rows.len(), 1, "{d}: {label}");
        assert_eq!(rows[0].get_named::<i64>("before").unwrap(), 91);
        assert_eq!(rows[0].get_named::<i64>("after").unwrap(), 37);
        assert_eq!(
            rows[0].get_named::<serde_json::Value>("value").unwrap(),
            expected,
            "{d}: {label}"
        );
    }

    let string_type = if dialect == Dialect::Sqlite {
        "text"
    } else {
        "string"
    };
    for (label, predicate) in [
        (
            "string remains valid JSON when chained",
            doc.clone()
                .json_get("message")
                .json_typeof()
                .lower()
                .eq(string_type),
        ),
        (
            "JSON-looking string stays a string",
            doc.clone()
                .json_get("json_text")
                .json_typeof()
                .lower()
                .eq(string_type),
        ),
        (
            "JSON null remains a value",
            doc.clone().json_get("null").is_not_null(),
        ),
        (
            "nested JSON null remains JSON",
            doc.clone()
                .json_path(&["nested", "null"])
                .json_typeof()
                .lower()
                .eq("null"),
        ),
        (
            "missing key is SQL NULL",
            doc.clone().json_get("absent").is_null(),
        ),
        (
            "SQL NULL document remains SQL NULL",
            as_json(Expr::lit(Value::Null))
                .json_get("message")
                .is_null(),
        ),
        (
            "text extraction unquotes",
            doc.clone()
                .json_get("nested")
                .json_get_text("message")
                .eq("nested"),
        ),
    ] {
        let mut params = Vec::new();
        let sql = format!(
            "SELECT {}",
            predicate.build_with_dialect(dialect, &mut params, 0)
        );
        let rows = expect_outcome(conn.query(cx, &sql, &params).await, label);
        assert!(rows[0].get_as::<bool>(0).unwrap(), "{d}: {label}");
    }

    if dialect == Dialect::Sqlite {
        // SQLite's scalar form deliberately retains native SQL numbers,
        // booleans and NULL, while the JSON-valued form always returns JSON.
        let rows = expect_outcome(
            Select::<Item>::new()
                .limit(1)
                .project("number", doc.clone().json_get_text("number"))
                .project("boolean", doc.clone().json_get_text("yes"))
                .project("null", doc.clone().json_path_text(&["nested", "null"]))
                .project("sum", Expr::lit(2).add(3).json_path(&[]))
                .project(
                    "prefixed",
                    Expr::lit("prefix:").concat(doc.json_get("message")),
                )
                .all(cx, conn)
                .await,
            &format!("{d}: JSON scalar semantics and operator grouping"),
        );
        assert_eq!(rows[0].get_named::<i64>("number").unwrap(), 7);
        assert!(rows[0].get_named::<bool>("boolean").unwrap());
        assert!(
            rows[0]
                .get_named::<Option<String>>("null")
                .unwrap()
                .is_none()
        );
        assert_eq!(
            rows[0].get_named::<serde_json::Value>("sum").unwrap(),
            serde_json::json!(5)
        );
        assert_eq!(
            rows[0].get_named::<String>("prefixed").unwrap(),
            format!("prefix:{}", serde_json::json!("hello \"world\"\n\\path"))
        );
    }
}

/// Existing containers and in-range indexes have the same mutation meaning
/// on all four drivers. All document contents, keys, indexes and values bind.
async fn assert_json_mutations<C: Connection>(cx: &Cx, conn: &C, driver: &DriverUnderTest) {
    let dialect = driver.dialect();
    let d = driver.name();
    let table = dialect.quote_table(JsonMutationRecord::TABLE_NAME);
    expect_outcome(
        conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
            .await,
        "drop stale JSON mutation fixture",
    );
    for statement in SchemaBuilder::new()
        .dialect(dialect)
        .create_table::<JsonMutationRecord>()
        .build()
    {
        expect_outcome(
            conn.execute(cx, &statement, &[]).await,
            "create JSON mutation fixture",
        );
    }
    let document = serde_json::json!({
        "count":4,"keep":"safe","object":{"old":1},
        "items":[{"name":"old"},0],"obsolete":true,
    });
    for record in [
        JsonMutationRecord {
            id: 1,
            data: Some(document),
            sql_null: None,
        },
        JsonMutationRecord {
            id: 2,
            data: None,
            sql_null: None,
        },
    ] {
        expect_outcome(
            insert!(&record).execute(cx, conn).await,
            "insert JSON mutation fixture",
        );
    }
    let key = |name: &str| [JsonPath::Key(name.to_owned())];
    let integer_cast = if dialect == Dialect::Mysql {
        "SIGNED"
    } else {
        "BIGINT"
    };
    let increment = Expr::col("data")
        .json_get_text("count")
        .cast(integer_cast)
        .add(1_i64);
    let changed = Expr::col("data")
        .json_set(&key("count"), increment)
        .json_set(&key("string"), "[true,null]")
        .json_set_json(&key("object"), r#"{"flag":true}"#)
        .json_set_json(
            &key("array"),
            Value::Array(vec![Value::Bool(false), Value::Null, Value::from(2_i64)]),
        )
        .json_set(&key("boolean"), true)
        .json_set(&key("sql_null"), Expr::col("sql_null"))
        .json_set_json(&key("json_null"), Value::Json(serde_json::Value::Null))
        .json_replace(
            &[
                JsonPath::Key("items".into()),
                JsonPath::Index(0),
                JsonPath::Key("name".into()),
            ],
            "changed",
        )
        .json_replace_json(
            &[JsonPath::Key("items".into()), JsonPath::Index(1)],
            r#"{"leaf":7}"#,
        )
        .json_replace(&key("absent"), "must not appear")
        .json_remove(&key("obsolete"));
    expect_outcome(
        UpdateBuilder::<JsonMutationRecord>::empty()
            .set_expr("data", changed)
            .filter(Expr::col("id").ge(1_i64))
            .execute(cx, conn)
            .await,
        "atomic mixed JSON mutation",
    );
    let records = expect_outcome(
        select!(JsonMutationRecord)
            .order_by(Expr::col("id").asc())
            .all(cx, conn)
            .await,
        "read JSON mutation results",
    );
    assert_eq!(records.len(), 2, "{d}");
    assert_eq!(
        records[0].data,
        Some(serde_json::json!({
            "count":5,"keep":"safe","string":"[true,null]","object":{"flag":true},
            "array":[false,null,2],"boolean":true,"sql_null":null,"json_null":null,
            "items":[{"name":"changed"},{"leaf":7}],
        })),
        "{d}: scalar/JSON types and unrelated members must survive one UPDATE"
    );
    assert!(
        records[1].data.is_none(),
        "{d}: a SQL NULL document stays SQL NULL"
    );

    let projected = expect_outcome(
        select!(JsonMutationRecord)
            .filter(Expr::col("id").eq(1_i64))
            .project(
                "changed",
                Expr::col("data")
                    .json_replace_json(&key("object"), r#""a JSON string""#)
                    .json_remove(&[JsonPath::Key("items".into()), JsonPath::Index(0)]),
            )
            .all(cx, conn)
            .await,
        "project composed JSON mutations",
    );
    let projected = projected[0]
        .get_named::<serde_json::Value>("changed")
        .unwrap();
    assert_eq!(
        projected["object"],
        serde_json::json!("a JSON string"),
        "{d}"
    );
    assert_eq!(projected["items"], serde_json::json!([{"leaf":7}]), "{d}");
    expect_outcome(
        conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
        "drop JSON mutation fixture",
    );
}

async fn assert_derived_queries<C: Connection>(cx: &Cx, conn: &C, driver: &DriverUnderTest) {
    let d = driver.name();
    let winners = || {
        select!(Item)
            .project("id", Expr::col("id"))
            .project(
                "place",
                Expr::row_number()
                    .over()
                    .partition_by(Expr::col("category"))
                    .order_by(Expr::col("price").desc())
                    .order_by(Expr::col("id").asc())
                    .build(),
            )
            .derived("rank.ed")
            .filter(Expr::qualified("rank.ed", "place").eq(1_i64))
            .order_by(Expr::qualified("rank.ed", "id").asc())
            .project("id", Expr::qualified("rank.ed", "id"))
    };
    assert_eq!(
        expect_outcome(
            winners().values::<i64>(cx, conn).await,
            "outer window filter"
        ),
        [2, 4, 5],
        "{d}: window ranking precedes the outer filter"
    );

    let branch = |category: &str| {
        select!(Item)
            .filter(Expr::col("category").eq(category))
            .order_by(Expr::col("price").desc())
            .limit(1)
            .project("id", Expr::col("id"))
            .project("price", Expr::col("price"))
    };
    let compound = branch("tools").union_all(branch("fluids"));
    let total = compound.clone().derived("limited").project(
        "total",
        Expr::qualified("limited", "price").sum().add(9_i64),
    );
    let rows = expect_outcome(total.all(cx, conn).await, "aggregate paginated UNION ALL");
    assert_eq!(rows.len(), 1, "{d}");
    assert_eq!(
        as_i64(rows[0].get(0).unwrap()),
        1109,
        "{d}: local limits remain inside the union operands"
    );
    let after_cte = compound
        .cte("top prices")
        .derived("cte result")
        .filter(Expr::qualified("cte result", "price").gt(500_i64))
        .project("id", Expr::qualified("cte result", "id"));
    assert_eq!(
        expect_outcome(after_cte.values::<i64>(cx, conn).await, "outer CTE filter"),
        [5],
        "{d}"
    );

    let grouped = select!(Item)
        .filter(Expr::col("price").ge(100_i64))
        .group_by(&["category"])
        .project("category", Expr::col("category"))
        .project("total", Expr::col("price").sum());
    let joined = select!(Item)
        .derived("base")
        .join_query(
            JoinType::Left,
            grouped,
            "group.stats",
            Expr::qualified("base", "category").eq(Expr::qualified("group.stats", "category")),
        )
        .order_by(Expr::qualified("base", "id").asc());
    let decoded = expect_outcome(joined.all(cx, conn).await, "derived join model decoder");
    assert_eq!(
        decoded,
        items(),
        "{d}: joined columns do not change the model projection"
    );
    let rows = expect_outcome(
        joined
            .project("id", Expr::qualified("base", "id"))
            .project("total", Expr::qualified("group.stats", "total"))
            .all(cx, conn)
            .await,
        "left join grouped derived query",
    );
    let totals = rows
        .iter()
        .map(|row| match row.get(1).unwrap() {
            Value::Null => None,
            value => Some(as_i64(value)),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        totals,
        [Some(420), Some(420), None, None, Some(800), Some(800)],
        "{d}"
    );

    let tx = expect_outcome(conn.begin(cx).await, "begin derived reader transaction");
    let pending = item(99, "pending", "tools", 500, None);
    let (sql, params) = insert!(&pending).build_with_dialect(driver.dialect());
    expect_outcome(
        tx.execute(cx, &sql, &params).await,
        "insert before derived read",
    );
    let reader = sqlmodel::TransactionReader::new(&tx, driver.dialect());
    assert_eq!(
        expect_outcome(
            winners().values::<i64>(cx, &reader).await,
            "derived read inside caller transaction"
        ),
        [4, 5, 99],
        "{d}"
    );
    expect_outcome(
        tx.rollback(cx).await,
        "caller rolls back derived reader transaction",
    );
    assert_eq!(
        expect_outcome(
            winners().values::<i64>(cx, conn).await,
            "derived read after rollback"
        ),
        [2, 4, 5],
        "{d}"
    );
}

async fn assert_filtered_aggregates<C: Connection>(cx: &Cx, conn: &C, driver: &DriverUnderTest) {
    let d = driver.name();
    let rows = expect_outcome(
        select!(Item)
            .project("categories", Expr::col("category").count_distinct())
            .project(
                "premium categories",
                Aggregate::count(Expr::col("category"))
                    .distinct()
                    .filter(Expr::col("price").gt(100))
                    .build(),
            )
            .project("unweighed", Expr::count_where(Expr::col("weight").is_null()))
            .project(
                "nonnull weights",
                Aggregate::count(Expr::col("weight"))
                    .filter(Expr::col("weight").is_null())
                    .build(),
            )
            .project(
                "empty total",
                Aggregate::sum(Expr::col("price"))
                    .filter(Expr::col("price").gt(1000))
                    .build(),
            )
            .all(cx, conn)
            .await,
        &format!("{d}: independent filtered and distinct measures"),
    );
    let row = &rows[0];
    assert_eq!(row.get_named::<i64>("categories").unwrap(), 3);
    assert_eq!(row.get_named::<i64>("premium categories").unwrap(), 2);
    assert_eq!(row.get_named::<i64>("unweighed").unwrap(), 2);
    assert_eq!(row.get_named::<i64>("nonnull weights").unwrap(), 0);
    assert!(row.get_named::<Option<i64>>("empty total").unwrap().is_none());

    let running = Expr::count_where(Expr::col("weight").is_not_null())
        .over()
        .partition_by(Expr::col("category"))
        .order_by(Expr::col("id").asc())
        .build();
    let totals = expect_outcome(
        select!(Item)
            .order_by(Expr::col("id").asc())
            .project("weighed so far", running)
            .values::<i64>(cx, conn)
            .await,
        &format!("{d}: running filtered aggregate"),
    );
    assert_eq!(totals, [1, 1, 1, 1, 1, 2]);
}

struct Expressions;

impl Scenario for Expressions {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let table = dialect.quote_identifier(<Item as Model>::TABLE_NAME);
        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                .await,
            &format!("{d}: drop stale"),
        );
        for stmt in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<Item>()
            .build()
        {
            expect_outcome(conn.execute(cx, &stmt, &[]).await, &format!("{d}: ddl"));
        }
        for it in items() {
            expect_outcome(
                insert!(&it).execute(cx, conn).await,
                &format!("{d}: insert {}", it.id),
            );
        }

        assert_json_extraction(cx, conn, driver).await;
        assert_json_mutations(cx, conn, driver).await;
        assert_filtered_aggregates(cx, conn, driver).await;
        assert_derived_queries(cx, conn, driver).await;

        // A window result becomes a filterable column in a new SELECT scope.
        let ranked = select!(Item)
            .project("item id", Expr::col("id"))
            .project(
                "category rank",
                Expr::row_number()
                    .over()
                    .partition_by(Expr::col("category"))
                    .order_by(Expr::col("price").desc())
                    .build(),
            )
            .derived("ranked.items");
        let rank = ranked.col("category rank");
        let id = ranked.col("item id");
        let winners = ranked
            .filter(rank.eq(1_i64))
            .order_by(id.clone().asc())
            .project("winner", id)
            .values::<i64>(cx, conn)
            .await;
        assert_eq!(
            expect_outcome(winners, &format!("{d}: top item per category")),
            [2, 4, 5]
        );

        // JSON object labels are literal values, including path punctuation.
        let doc = Expr::lit(
            r#"{"a.b":{"O'Neil":"match"},"a":{"b":"other"},"q\"\\key":null,"items":["first","last"]}"#,
        );
        let doc = if dialect == Dialect::Postgres {
            doc.cast("TEXT").cast("JSONB")
        } else {
            doc
        };
        for (case, predicate, expected) in [
            (
                "nested literal keys",
                doc.clone().json_path_text(&["a.b", "O'Neil"]).eq("match"),
                true,
            ),
            (
                "quoted null key",
                doc.clone().json_has_key("q\"\\key"),
                true,
            ),
            (
                "all present",
                doc.clone().json_has_all_keys(&["a.b", "q\"\\key"]),
                true,
            ),
            (
                "any present",
                doc.clone().json_has_any_key(&["absent", "q\"\\key"]),
                true,
            ),
            (
                "missing member of set",
                doc.clone().json_has_all_keys(&["a.b", "absent"]),
                false,
            ),
            (
                "empty path selects root",
                doc.clone().json_path(&[]).json_has_key("a.b"),
                true,
            ),
            (
                "distinct from nested path",
                doc.clone().json_has_key("a.b.O'Neil"),
                false,
            ),
            ("all empty", doc.clone().json_has_all_keys(&[]), true),
            ("any empty", doc.clone().json_has_any_key(&[]), false),
            (
                "last array element",
                doc.json_get("items").json_get_text_index(-1).eq("last"),
                true,
            ),
        ] {
            let mut params = Vec::new();
            let predicate_sql = predicate.build_with_dialect(dialect, &mut params, 0);
            let sql = format!("SELECT {predicate_sql}");
            let rows = expect_outcome(conn.query(cx, &sql, &params).await, case);
            assert_eq!(rows[0].get_as::<bool>(0).unwrap(), expected, "{d}: {case}");
        }

        // Contained-by reverses the SQL argument order on MySQL. SQLite must
        // use structural containment, preserving entire array-element matches.
        let json = |value: &str| {
            let expr = Expr::lit(value);
            if dialect == Dialect::Postgres {
                expr.cast("TEXT").cast("JSONB")
            } else {
                expr
            }
        };
        for (candidate, target, expected) in [
            (r#"{"name":"Ada"}"#, r#"{"name":"Ada","active":true}"#, true),
            (
                r#"{"name":"Ada","active":true}"#,
                r#"{"name":"Ada"}"#,
                false,
            ),
            (r#"["rust"]"#, r#"["rust","sql"]"#, true),
            (r#"["rust","sql"]"#, r#"["rust"]"#, false),
            ("[3, 1, 1]", "[1, 2, 3]", true),
            (r#"{"nested":{}}"#, r#"{"nested":{"a":1}}"#, true),
            (r#"{"x":1.0}"#, r#"{"x":1.0,"y":2}"#, true),
            (r#"{"x":null}"#, r#"{"x":null,"y":2}"#, true),
            (r#"{"x":null}"#, "{}", false),
            (r#"{"x":true}"#, r#"{"x":1}"#, false),
            (r#"[{"a":1,"b":2}]"#, r#"[{"a":1},{"b":2}]"#, false),
            (r#"[{"a":1},{"b":2}]"#, r#"[{"a":1,"b":2}]"#, true),
            ("[]", "[]", true),
            ("{}", "[]", false),
            ("null", "[null]", true),
        ] {
            for reverse in [false, true] {
                let predicate = if reverse {
                    json(candidate).json_contained_by(json(target))
                } else {
                    json(target).json_contains(json(candidate))
                }
                .and(Expr::lit(11).eq(11));
                let mut params = Vec::new();
                let sql = format!(
                    "SELECT {}",
                    predicate.build_with_dialect(dialect, &mut params, 0)
                );
                let rows = expect_outcome(
                    conn.query(cx, &sql, &params).await,
                    "JSON containment semantics and bindings",
                );
                assert_eq!(
                    rows[0].get_as::<bool>(0).unwrap(),
                    expected,
                    "{d}: {candidate} contained by {target}; reverse={reverse}"
                );
            }
        }

        // Value accessors must preserve JSON booleans, strings and null when
        // they become operands of another JSON expression.
        for (key, candidate) in [("flag", "true"), ("name", r#""Ada""#), ("absent", "null")] {
            let predicate = json(r#"{"flag":true,"name":"Ada","absent":null}"#)
                .json_get(key)
                .json_contains(json(candidate));
            let mut params = Vec::new();
            let sql = format!(
                "SELECT {}",
                predicate.build_with_dialect(dialect, &mut params, 0)
            );
            let rows = expect_outcome(
                conn.query(cx, &sql, &params).await,
                "JSON extraction preserves containment operand types",
            );
            assert!(rows[0].get_as::<bool>(0).unwrap(), "{d}: {key}");
        }

        // These trees used to be flattened into a different computation or
        // an unsupported operator before any database execution occurred.
        for (label, expression, expected) in [
            ("nested modulo", Expr::lit(7).mul(Expr::lit(5).modulo(2)), 7),
            (
                "bitwise grouping",
                Expr::lit(8).bit_or(Expr::lit(4).bit_and(2)),
                8,
            ),
            ("xor", Expr::lit(17).bit_xor(5), 20),
            (
                "xor inside arithmetic",
                Expr::lit(7).add(Expr::lit(2).bit_xor(1)),
                10,
            ),
            ("double negation", Expr::lit(7).neg().neg(), 7),
        ] {
            let mut params = Vec::new();
            let sql = format!(
                "SELECT {}",
                expression.build_with_dialect(dialect, &mut params, 0)
            );
            let rows = expect_outcome(conn.query(cx, &sql, &params).await, label);
            assert_eq!(as_i64(rows[0].get(0).unwrap()), expected, "{d}: {label}");
        }
        let mut params = Vec::new();
        let sql = format!(
            "SELECT {}",
            Expr::lit(1)
                .add(2)
                .concat("x")
                .build_with_dialect(dialect, &mut params, 0)
        );
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            "arithmetic before concatenation",
        );
        assert_eq!(rows[0].get_as::<String>(0).unwrap(), "3x", "{d}");

        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("price").bit_xor(5).eq(10)),
                "XOR of an outer table column",
            )
            .await,
            [3],
            "{d}: XOR must correlate with each input row"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("weight").bit_xor(5).is_null()),
                "XOR of a nullable column",
            )
            .await,
            [2, 4],
            "{d}: XOR must preserve SQL NULL"
        );

        if dialect == Dialect::Sqlite {
            for (left, right) in [(i64::MIN, -1), (i64::MAX, -1), (i64::MIN, i64::MAX)] {
                let mut params = Vec::new();
                let sql = format!(
                    "SELECT {}",
                    Expr::lit(left)
                        .bit_xor(right)
                        .build_with_dialect(dialect, &mut params, 0)
                );
                let rows =
                    expect_outcome(conn.query(cx, &sql, &params).await, "signed XOR boundary");
                assert_eq!(
                    rows[0].get_as::<i64>(0).unwrap(),
                    left ^ right,
                    "{d}: {left} ^ {right}"
                );
            }
        }

        // Comparisons.
        let price = || Expr::col("price");
        assert_eq!(
            ids(cx, conn, select!(Item).filter(price().eq(300)), "eq").await,
            [2],
            "{d}"
        );
        assert_eq!(
            ids(cx, conn, select!(Item).filter(price().ne(300)), "ne").await,
            [1, 3, 4, 5, 6],
            "{d}"
        );
        assert_eq!(
            ids(cx, conn, select!(Item).filter(price().gt(100)), "gt").await,
            [1, 2, 5],
            "{d}"
        );
        assert_eq!(
            ids(cx, conn, select!(Item).filter(price().ge(120)), "ge").await,
            [1, 2, 5],
            "{d}"
        );
        assert_eq!(
            ids(cx, conn, select!(Item).filter(price().lt(50)), "lt").await,
            [3, 4],
            "{d}"
        );
        assert_eq!(
            ids(cx, conn, select!(Item).filter(price().le(60)), "le").await,
            [3, 4, 6],
            "{d}"
        );

        // NULL tests.
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("weight").is_null()),
                "is_null"
            )
            .await,
            [2, 4],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("weight").is_not_null()),
                "is_not_null"
            )
            .await,
            [1, 3, 5, 6],
            "{d}"
        );

        // NULL-safe equality treats NULL as a value on every driver.
        let weight = || Expr::col("weight");
        for (label, expression, expected) in [
            (
                "not distinct from null",
                weight().is_not_distinct_from(Expr::null()),
                vec![2, 4],
            ),
            (
                "distinct from null",
                weight().is_distinct_from(Expr::null()),
                vec![1, 3, 5, 6],
            ),
            (
                "not distinct from value",
                weight().is_not_distinct_from(10),
                vec![1],
            ),
            (
                "distinct from value",
                weight().is_distinct_from(10),
                vec![2, 3, 4, 5, 6],
            ),
            (
                "null not distinct from column",
                Expr::null().is_not_distinct_from(weight()),
                vec![2, 4],
            ),
            (
                "null distinct from column",
                Expr::null().is_distinct_from(weight()),
                vec![1, 3, 5, 6],
            ),
            (
                "not distinct from self",
                weight().is_not_distinct_from(weight()),
                vec![1, 2, 3, 4, 5, 6],
            ),
            (
                "distinct from self",
                weight().is_distinct_from(weight()),
                vec![],
            ),
        ] {
            assert_eq!(
                ids(cx, conn, select!(Item).filter(expression), label).await,
                expected,
                "{d}: {label}"
            );
        }

        // Pattern matching.
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("name").like("g%")),
                "like"
            )
            .await,
            [1, 4, 6],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("name").starts_with("sp")),
                "starts_with"
            )
            .await,
            [2],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("name").contains("el")),
                "contains"
            )
            .await,
            [6],
            "{d}"
        );
        if dialect == Dialect::Postgres {
            assert_eq!(
                ids(
                    cx,
                    conn,
                    select!(Item).filter(Expr::col("name").ilike("GA%")),
                    "ilike"
                )
                .await,
                [4],
                "{d}"
            );
        } else {
            eprintln!(
                "{d}: skipped ILIKE (PostgreSQL only; `Expr::ilike` is not translated for this dialect)"
            );
        }

        // Lists and ranges.
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("id").in_list(vec![1, 3, 5])),
                "in_list"
            )
            .await,
            [1, 3, 5],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(price().between(40, 130)),
                "between"
            )
            .await,
            [1, 4, 6],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(price().not_between(40, 130)),
                "not_between"
            )
            .await,
            [2, 3, 5],
            "{d}"
        );

        // Boolean composition.
        let composed = Expr::col("category")
            .eq("tools")
            .or(price().lt(20))
            .and(Expr::col("weight").is_null().not());
        assert_eq!(
            ids(cx, conn, select!(Item).filter(composed), "and/or/not").await,
            [1, 3],
            "{d}"
        );

        // String functions.
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("name").upper().eq("OIL")),
                "upper"
            )
            .await,
            [5],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("category").lower().eq("fluids")),
                "lower"
            )
            .await,
            [5, 6],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("name").length().gt(4)),
                "length"
            )
            .await,
            [2, 4],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("name").concat("!").eq("bolt!")),
                "concat"
            )
            .await,
            [3],
            "{d}: string concatenation must not turn into a boolean OR"
        );

        // Numeric and conditional functions.
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::col("weight").abs().gt(5)),
                "abs"
            )
            .await,
            [1, 5],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item)
                    .filter(Expr::coalesce(vec![Expr::col("weight"), Expr::from(0)]).lt(5)),
                "coalesce"
            )
            .await,
            [2, 3, 4, 6],
            "{d}"
        );
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(Expr::case().when(price().gt(100), 1).otherwise(0).eq(1)),
                "case"
            )
            .await,
            [1, 2, 5],
            "{d}"
        );

        // Aggregates with GROUP BY / HAVING, read as raw rows.
        let (sql, params) = select!(Item)
            .columns(&["category", "COUNT(*) AS n", "SUM(price) AS total"])
            .group_by(&["category"])
            .having(price().sum().gt(100))
            .order_by(Expr::col("category").asc())
            .build_with_dialect(dialect);
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            &format!("{d}: group by"),
        );
        let groups: Vec<(String, i64, i64)> = rows
            .iter()
            .map(|r| {
                (
                    r.get_named::<String>("category").unwrap(),
                    as_i64(&r.get_named::<Value>("n").unwrap()),
                    as_i64(&r.get_named::<Value>("total").unwrap()),
                )
            })
            .collect();
        assert_eq!(
            groups,
            vec![
                ("fluids".to_string(), 2, 860),
                ("tools".to_string(), 2, 420)
            ],
            "{d}: GROUP BY / HAVING"
        );

        // DISTINCT.
        let (sql, params) = select!(Item)
            .distinct()
            .columns(&["category"])
            .order_by(Expr::col("category").asc())
            .build_with_dialect(dialect);
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            &format!("{d}: distinct"),
        );
        let cats: Vec<String> = rows
            .iter()
            .map(|r| r.get_as::<String>(0).unwrap())
            .collect();
        assert_eq!(cats, ["fluids", "hardware", "tools"], "{d}");

        // ORDER BY DESC + LIMIT/OFFSET.
        let page: Vec<i64> = expect_outcome(
            select!(Item)
                .order_by(Expr::col("price").desc())
                .limit(2)
                .offset(1)
                .all(cx, conn)
                .await,
            &format!("{d}: paging"),
        )
        .into_iter()
        .map(|i| i.id)
        .collect();
        assert_eq!(page, [2, 1], "{d}: LIMIT 2 OFFSET 1 over price DESC");

        // Explicit NULL placement works in both directions. The bound value
        // occurs twice in MySQL's emulated ordering, after the WHERE binding.
        let weight_order = || Expr::col("weight").add(7);
        for (order, expected) in [
            (weight_order().asc().nulls_first(), vec![2, 4, 6, 3, 1, 5]),
            (weight_order().asc().nulls_last(), vec![6, 3, 1, 5, 2, 4]),
            (weight_order().desc().nulls_first(), vec![2, 4, 5, 1, 3, 6]),
            (weight_order().desc().nulls_last(), vec![5, 1, 3, 6, 2, 4]),
        ] {
            let rows = expect_outcome(
                select!(Item)
                    .filter(Expr::col("id").gt(0))
                    .order_by(order)
                    .order_by(Expr::col("id").asc())
                    .all(cx, conn)
                    .await,
                "explicit NULL ordering",
            );
            assert_eq!(
                rows.into_iter().map(|row| row.id).collect::<Vec<_>>(),
                expected,
                "{d}: NULL placement"
            );
        }
        let ranking = Expr::row_number()
            .over()
            .order_by(weight_order().asc().nulls_last())
            .order_by(Expr::col("id").asc())
            .build();
        let mut params = Vec::new();
        let ranking_sql = ranking.build_with_dialect(dialect, &mut params, 0);
        let position = dialect.quote_identifier("position");
        let sql = format!("SELECT id, {ranking_sql} AS {position} FROM {table} ORDER BY id");
        let rows = expect_outcome(conn.query(cx, &sql, &params).await, "window NULL ordering");
        assert_eq!(
            rows.iter()
                .map(|row| as_i64(row.get(1).unwrap()))
                .collect::<Vec<_>>(),
            [3, 5, 2, 6, 4, 1],
            "{d}: window ordering"
        );

        // Result-shape helpers.
        let one: Item = expect_outcome(
            select!(Item)
                .filter(Expr::col("id").eq(3))
                .one(cx, conn)
                .await,
            &format!("{d}: one"),
        );
        assert_eq!(one.name, "bolt", "{d}");
        let none: Option<Item> = expect_outcome(
            select!(Item)
                .filter(Expr::col("id").eq(99))
                .one_or_none(cx, conn)
                .await,
            &format!("{d}: one_or_none"),
        );
        assert!(none.is_none(), "{d}");
        let first: Option<Item> = expect_outcome(
            select!(Item)
                .filter(Expr::col("category").eq("tools"))
                .order_by(Expr::col("id").asc())
                .first(cx, conn)
                .await,
            &format!("{d}: first"),
        );
        assert_eq!(first.map(|i| i.id), Some(1), "{d}");
        let n = expect_outcome(
            select!(Item)
                .filter(Expr::col("category").eq("hardware"))
                .count(cx, conn)
                .await,
            &format!("{d}: count"),
        );
        assert_eq!(n, 2, "{d}: count()");

        // EXISTS subquery.
        let any_expensive = Select::<Item>::new().filter(price().gt(700)).into_exists();
        assert_eq!(
            ids(cx, conn, select!(Item).filter(any_expensive), "exists")
                .await
                .len(),
            6,
            "{d}: EXISTS true keeps every row"
        );
        let none_that_expensive = Select::<Item>::new().filter(price().gt(9000)).into_exists();
        assert!(
            ids(
                cx,
                conn,
                select!(Item).filter(none_that_expensive),
                "not exists"
            )
            .await
            .is_empty(),
            "{d}: EXISTS false removes every row"
        );

        let categories = select!(Item)
            .columns(&["category"])
            .distinct()
            .limit(1)
            .offset(1);
        assert_eq!(
            expect_outcome(categories.clone().count(cx, conn).await, "distinct total"),
            3,
            "{d}"
        );
        assert_eq!(
            expect_outcome(categories.count_page(cx, conn).await, "distinct page"),
            1,
            "{d}"
        );
        let groups = select!(Item)
            .columns(&["category", "SUM(price) AS total"])
            .group_by(&["category"])
            .having(price().sum().lt(100));
        assert_eq!(
            expect_outcome(groups.count(cx, conn).await, "count groups after HAVING"),
            1,
            "{d}: one qualifying group contains two rows"
        );
        assert!(
            expect_outcome(select!(Item).limit(0).first(cx, conn).await, "empty first").is_none(),
            "{d}"
        );
        let one = select!(Item)
            .order_by(Expr::col("id").asc())
            .offset(2)
            .limit(1);
        assert_eq!(
            expect_outcome(one.one(cx, conn).await, "bounded one").id,
            3,
            "{d}: one() must preserve a narrower LIMIT"
        );

        // A numeric function argument is not an output ordinal. On PostgreSQL
        // projecting every ungrouped model column would invalidate this query.
        let prefixes = select!(Item).group_by(&["substr(name, 1, 2)"]).offset(1);
        assert!(expect_outcome(
            prefixes.clone().exists(cx, conn).await,
            "grouped prefixes"
        ));
        assert_eq!(
            ids(
                cx,
                conn,
                select!(Item).filter(prefixes.into_exists()),
                "nested grouped prefixes"
            )
            .await,
            [1, 2, 3, 4, 5, 6],
            "{d}"
        );

        // EXISTS must preserve row cardinality, not only the WHERE predicate.
        for (label, query, expected_len) in [
            ("LIMIT 0", select!(Item).limit(0), 0),
            ("exhausted OFFSET", select!(Item).offset(6), 0),
            ("remaining OFFSET", select!(Item).offset(5), 6),
            (
                "default projection grouped by primary key position",
                select!(Item)
                    .filter(price().lt(100))
                    .group_by(&["1"])
                    .offset(1),
                6,
            ),
            (
                "exhausted positional groups",
                select!(Item)
                    .filter(price().lt(100))
                    .group_by(&["1"])
                    .offset(3),
                0,
            ),
            (
                "positional order on default projection",
                select!(Item)
                    .order_by(Expr::raw("2").asc())
                    .limit(1)
                    .offset(1),
                6,
            ),
            (
                "DISTINCT model before JOIN fan-out OFFSET",
                select!(Item)
                    .join(sqlmodel_query::Join::cross(<Item as Model>::TABLE_NAME).alias("copies"))
                    .filter(Expr::qualified(<Item as Model>::TABLE_NAME, "id").eq(1))
                    .distinct()
                    .offset(1),
                0,
            ),
            (
                "aggregate on empty input",
                select!(Item)
                    .columns(&["COUNT(*)"])
                    .filter(price().gt(9000)),
                6,
            ),
            (
                "DISTINCT before OFFSET",
                select!(Item)
                    .columns(&["category"])
                    .distinct()
                    .filter(Expr::col("category").eq("tools"))
                    .offset(1),
                0,
            ),
        ] {
            assert_eq!(
                expect_outcome(query.clone().exists(cx, conn).await, label),
                expected_len != 0,
                "{d}: terminal exists {label}"
            );
            assert_eq!(
                expect_outcome(query.clone().count_page(cx, conn).await, label) != 0,
                expected_len != 0,
                "{d}: count_page {label}"
            );
            assert_eq!(
                ids(cx, conn, select!(Item).filter(query.into_exists()), label)
                    .await
                    .len(),
                expected_len,
                "{d}: EXISTS {label}"
            );
        }
        assert_eq!(
            ids(cx, conn, select!(Item).offset(4), "OFFSET without LIMIT").await,
            [5, 6],
            "{d}: standalone OFFSET"
        );

        // Each independently built SELECT starts its parameters at one. Composing
        // them must preserve both values, including branch-local pagination.
        let (tools_sql, tools_params) = select!(Item)
            .columns(&["id"])
            .filter(Expr::col("category").eq("tools"))
            .build_with_dialect(dialect);
        let (hardware_sql, hardware_params) = select!(Item)
            .columns(&["id"])
            .filter(Expr::col("category").eq("hardware"))
            .build_with_dialect(dialect);
        let (sql, params) = SetOperation::new(tools_sql, tools_params)
            .union(hardware_sql, hardware_params)
            .order_by(Expr::col("id").asc())
            .build_with_dialect(dialect);
        let rows = expect_outcome(conn.query(cx, &sql, &params).await, "parameterized UNION");
        let combined: Vec<i64> = rows.iter().map(|r| r.get_as(0).unwrap()).collect();
        assert_eq!(
            combined,
            [1, 2, 3, 4],
            "{d}: UNION keeps each branch's bindings"
        );

        let (tools_sql, tools_params) = select!(Item)
            .columns(&["id"])
            .filter(Expr::col("category").eq("tools"))
            .order_by(Expr::col("id").desc())
            .limit(1)
            .build_with_dialect(dialect);
        let (fluids_sql, fluids_params) = select!(Item)
            .columns(&["id"])
            .filter(Expr::col("category").eq("fluids"))
            .order_by(Expr::col("id").asc())
            .limit(1)
            .build_with_dialect(dialect);
        let (sql, params) = SetOperation::new(tools_sql, tools_params)
            .union_all(fluids_sql, fluids_params)
            .order_by(Expr::col("id").asc())
            .build_with_dialect(dialect);
        let rows = expect_outcome(conn.query(cx, &sql, &params).await, "paginated UNION ALL");
        let combined: Vec<i64> = rows.iter().map(|r| r.get_as(0).unwrap()).collect();
        assert_eq!(
            combined,
            [2, 5],
            "{d}: branch-local ordering and limits survive"
        );

        // Chained operations apply to the accumulated result. PostgreSQL and
        // MySQL otherwise bind INTERSECT more tightly and admit extra rows.
        let subset = |predicate: Expr| {
            select!(Item)
                .columns(&["id"])
                .filter(predicate)
                .build_with_dialect(dialect)
        };
        let (a, a_params) = subset(price().ge(120));
        let (b, b_params) = subset(Expr::col("category").eq("hardware"));
        let (c, c_params) = subset(Expr::col("id").gt(3));
        let (sql, params) = SetOperation::new(a, a_params)
            .union(b, b_params)
            .intersect(c, c_params)
            .order_by(Expr::col("id").asc())
            .build_with_dialect(dialect);
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            "UNION followed by INTERSECT",
        );
        let selected: Vec<i64> = rows.iter().map(|row| row.get_as(0).unwrap()).collect();
        assert_eq!(
            selected,
            [4, 5],
            "{d}: intersection restricts the entire union"
        );

        let (a, a_params) = subset(Expr::col("id").ge(1));
        let (b, b_params) = subset(Expr::col("id").le(3));
        let (c, c_params) = subset(Expr::col("id").between(2, 4));
        let (sql, params) = SetOperation::new(a, a_params)
            .except(b, b_params)
            .intersect(c, c_params)
            .order_by(Expr::col("id").asc())
            .build_with_dialect(dialect);
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            "EXCEPT followed by INTERSECT",
        );
        let selected: Vec<i64> = rows.iter().map(|row| row.get_as(0).unwrap()).collect();
        assert_eq!(
            selected,
            [4],
            "{d}: intersection restricts the entire difference"
        );

        let (a, a_params) = subset(Expr::col("id").le(2));
        let (b, b_params) = subset(Expr::col("id").between(2, 3));
        let (c, c_params) = subset(Expr::col("id").in_list(vec![1, 3]));
        let (d_sql, d_params) = subset(Expr::col("id").between(4, 5));
        let (e, e_params) = subset(Expr::col("id").between(3, 4));
        let (sql, params) = SetOperation::new(a, a_params)
            .union_all(b, b_params)
            .intersect(c, c_params)
            .union(d_sql, d_params)
            .intersect(e, e_params)
            .order_by(Expr::col("id").desc())
            .limit(1)
            .offset(1)
            .build_with_dialect(dialect);
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            "repeated mixed set operations with global pagination",
        );
        let selected: Vec<i64> = rows.iter().map(|row| row.get_as(0).unwrap()).collect();
        assert_eq!(
            selected,
            [3],
            "{d}: repeated intersections precede final pagination"
        );

        // Compound results need an outer SELECT for general ORDER BY
        // expressions on PostgreSQL/SQLite and NULL ranking on MySQL.
        let (sql, params) = SetOperation::new(
            format!("SELECT {} AS score", dialect.placeholder(1)),
            vec![Value::Int(3)],
        )
        .union_all("SELECT NULL AS score", vec![])
        .union_all(
            format!("SELECT {} AS score", dialect.placeholder(1)),
            vec![Value::Int(9)],
        )
        .order_by(Expr::col("score").mul(-1).asc().nulls_last())
        .build_with_dialect(dialect);
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            "compound expression NULL ordering",
        );
        assert_eq!(rows.len(), 3, "{d}");
        assert_eq!(as_i64(rows[0].get(0).unwrap()), 9, "{d}");
        assert_eq!(as_i64(rows[1].get(0).unwrap()), 3, "{d}");
        assert!(
            matches!(rows[2].get(0), Some(Value::Null)),
            "{d}: NULL must sort last"
        );

        // Bindings in later CTEs and the main query follow all earlier CTEs.
        let (tools_sql, tools_params) = select!(Item)
            .columns(&["id"])
            .filter(Expr::col("category").eq("tools"))
            .build_with_dialect(dialect);
        let (costly_sql, costly_params) = select!(Item)
            .columns(&["id"])
            .filter(price().ge(100))
            .build_with_dialect(dialect);
        let (sql, params) = WithQuery::new()
            .with_cte(Cte::new("tool_ids").as_select_with_params(tools_sql, tools_params))
            .with_cte(Cte::new("costly_ids").as_select_with_params(costly_sql, costly_params))
            .select_with_params(
                format!(
                    "SELECT id FROM tool_ids WHERE id IN (SELECT id FROM costly_ids) AND id < {} ORDER BY id",
                    dialect.placeholder(1)
                ),
                vec![Value::BigInt(2)],
            )
            .build_with_dialect(dialect);
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            "parameterized CTE chain",
        );
        let selected: Vec<i64> = rows.iter().map(|r| r.get_as(0).unwrap()).collect();
        assert_eq!(
            selected,
            [1],
            "{d}: every CTE and the final query bind independently"
        );

        let sequence = Cte::recursive("item_sequence")
            .columns(&["id"])
            .as_select_with_params(
                format!(
                    "SELECT id FROM {table} WHERE id = {}",
                    dialect.placeholder(1)
                ),
                vec![Value::BigInt(1)],
            )
            .union_all_with_params(
                format!(
                    "SELECT id + {} FROM item_sequence WHERE id < {}",
                    dialect.placeholder(1),
                    dialect.placeholder(2)
                ),
                vec![Value::BigInt(1), Value::BigInt(4)],
            );
        let (sql, params) = WithQuery::new()
            .with_cte(sequence)
            .select_with_params(
                format!(
                    "SELECT id FROM item_sequence WHERE id > {} ORDER BY id",
                    dialect.placeholder(1)
                ),
                vec![Value::BigInt(2)],
            )
            .build_with_dialect(dialect);
        let rows = expect_outcome(
            conn.query(cx, &sql, &params).await,
            "parameterized recursive CTE",
        );
        let selected: Vec<i64> = rows.iter().map(|r| r.get_as(0).unwrap()).collect();
        assert_eq!(
            selected,
            [3, 4],
            "{d}: recursive and outer bindings remain distinct"
        );

        expect_outcome(
            conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
            &format!("{d}: drop"),
        );
    }
}

#[derive(sqlmodel::Model, Debug, Clone, PartialEq)]
#[sqlmodel(table = "e2e_expr_composite_records")]
struct CompositeRecord {
    #[sqlmodel(primary_key)]
    tenant_id: i64,
    #[sqlmodel(primary_key)]
    record_id: i64,
    label: String,
    #[sqlmodel(nullable)]
    score: Option<i32>,
}

#[derive(sqlmodel::Model, Debug, Clone)]
#[sqlmodel(table = "e2e_expr_tuple_limits")]
struct TupleLimit {
    #[sqlmodel(primary_key)]
    tenant_id: i64,
    minimum: i32,
}

fn composite_key() -> Expr {
    Expr::tuple([Expr::col("tenant_id"), Expr::col("record_id")])
}

fn key_value(tenant: i64, record: i64) -> Expr {
    Expr::tuple([Expr::lit(tenant), Expr::lit(record)])
}

async fn composite_ids<C: Connection>(
    cx: &Cx,
    conn: &C,
    query: Select<CompositeRecord>,
    label: &str,
) -> Vec<(i64, i64)> {
    expect_outcome(
        query
            .order_by(Expr::col("tenant_id").asc())
            .order_by(Expr::col("record_id").asc())
            .all(cx, conn)
            .await,
        label,
    )
    .into_iter()
    .map(|row| (row.tenant_id, row.record_id))
    .collect()
}

struct CompositeExpressions;

impl Scenario for CompositeExpressions {
    async fn run<C: Connection>(&self, cx: &Cx, conn: &C, driver: &DriverUnderTest) {
        let d = driver.name();
        let dialect = driver.dialect();
        let records = dialect.quote_table(CompositeRecord::TABLE_NAME);
        let limits = dialect.quote_table(TupleLimit::TABLE_NAME);
        for table in [&records, &limits] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE IF EXISTS {table}"), &[])
                    .await,
                "drop old tuple fixtures",
            );
        }
        for statement in SchemaBuilder::new()
            .dialect(dialect)
            .create_table::<CompositeRecord>()
            .create_table::<TupleLimit>()
            .build()
        {
            expect_outcome(
                conn.execute(cx, &statement, &[]).await,
                "create tuple fixtures",
            );
        }
        for (tenant_id, record_id, label, score) in [
            (1, 1, "first", Some(10)),
            (1, 2, "second", None),
            (2, 1, "third", Some(20)),
            (2, 2, "fourth", Some(30)),
            (2, 3, "fifth", None),
            (3, 1, "sixth", Some(40)),
        ] {
            let record = CompositeRecord {
                tenant_id,
                record_id,
                label: label.into(),
                score,
            };
            expect_outcome(
                insert!(&record).execute(cx, conn).await,
                "insert tuple record",
            );
        }
        for (tenant_id, minimum) in [(1, 10), (2, 25), (3, 0)] {
            let limit = TupleLimit { tenant_id, minimum };
            expect_outcome(
                insert!(&limit).execute(cx, conn).await,
                "insert tuple limit",
            );
        }

        let all = vec![(1, 1), (1, 2), (2, 1), (2, 2), (2, 3), (3, 1)];
        for (label, predicate, expected) in [
            (
                "complete tuple membership without cross-products",
                composite_key().in_list(vec![key_value(1, 1), key_value(2, 2), key_value(2, 2)]),
                vec![(1, 1), (2, 2)],
            ),
            (
                "complete tuple exclusion",
                composite_key().not_in_list(vec![key_value(1, 1), key_value(2, 2)]),
                vec![(1, 2), (2, 1), (2, 3), (3, 1)],
            ),
            (
                "tuple equality",
                composite_key().eq(key_value(2, 1)),
                vec![(2, 1)],
            ),
            (
                "tuple inequality",
                composite_key().ne(key_value(2, 1)),
                vec![(1, 1), (1, 2), (2, 2), (2, 3), (3, 1)],
            ),
            (
                "lexicographic lower bound",
                composite_key().lt(key_value(2, 2)),
                vec![(1, 1), (1, 2), (2, 1)],
            ),
            (
                "inclusive lexicographic lower bound",
                composite_key().le(key_value(2, 2)),
                vec![(1, 1), (1, 2), (2, 1), (2, 2)],
            ),
            (
                "inclusive lexicographic upper bound",
                composite_key().ge(key_value(2, 2)),
                vec![(2, 2), (2, 3), (3, 1)],
            ),
            (
                "empty tuple membership",
                composite_key().in_list(Vec::<Expr>::new()),
                vec![],
            ),
            (
                "empty tuple exclusion",
                composite_key().not_in_list(Vec::<Expr>::new()),
                all.clone(),
            ),
            (
                "empty membership followed by another comparison",
                composite_key().in_list(Vec::<Expr>::new()).eq(false),
                all.clone(),
            ),
            (
                "heterogeneous tuple fields",
                Expr::tuple([Expr::col("tenant_id"), Expr::col("label")])
                    .in_list(vec![Expr::tuple([Expr::lit(2), Expr::lit("fourth")])]),
                vec![(2, 2)],
            ),
            (
                "three-column tuple membership",
                Expr::tuple([
                    Expr::col("tenant_id"),
                    Expr::col("record_id"),
                    Expr::col("label"),
                ])
                .in_list(vec![Expr::tuple([
                    Expr::lit(2),
                    Expr::lit(1),
                    Expr::lit("third"),
                ])]),
                vec![(2, 1)],
            ),
        ] {
            assert_eq!(
                composite_ids(cx, conn, select!(CompositeRecord).filter(predicate), label).await,
                expected,
                "{d}: {label}"
            );
        }

        // Repeated record IDs across tenants make a partial-key cursor skip
        // or repeat rows at a page boundary. Seek over the complete key.
        let mut cursor = None;
        let mut pages = Vec::new();
        loop {
            let mut query = select!(CompositeRecord).limit(2);
            if let Some((tenant, record)) = cursor {
                query = query.filter(composite_key().gt(key_value(tenant, record)));
            }
            let page = composite_ids(cx, conn, query, "composite keyset page").await;
            if page.is_empty() {
                break;
            }
            assert!(pages.len() < 3, "{d}: keyset cursor did not advance");
            cursor = page.last().copied();
            pages.push(page);
        }
        assert_eq!(
            pages,
            vec![
                vec![(1, 1), (1, 2)],
                vec![(2, 1), (2, 2)],
                vec![(2, 3), (3, 1)]
            ],
            "{d}: complete-key pages"
        );

        let projection = || Expr::tuple([Expr::col("tenant_id"), Expr::col("record_id").add(0)]);
        for negated in [false, true] {
            let query = select!(CompositeRecord).filter(Expr::col("score").ge(20));
            let membership = if negated {
                composite_key().not_in_select(query, projection())
            } else {
                composite_key().in_select(query, projection())
            };
            let expected = if negated {
                vec![(1, 1), (1, 2), (2, 3)]
            } else {
                vec![(2, 1), (2, 2), (3, 1)]
            };
            assert_eq!(
                composite_ids(
                    cx,
                    conn,
                    select!(CompositeRecord)
                        .filter(Expr::col("record_id").gt(0))
                        .filter(membership),
                    "tuple model membership with projection bindings",
                )
                .await,
                expected,
                "{d}: tuple model membership, negated={negated}"
            );
        }

        let raw_projection = select!(CompositeRecord)
            .columns(&["tenant_id", "record_id"])
            .filter(Expr::col("score").ge(30))
            .into_query();
        assert_eq!(
            composite_ids(
                cx,
                conn,
                select!(CompositeRecord).filter(composite_key().in_query(raw_projection)),
                "multi-column deferred SELECT membership",
            )
            .await,
            [(2, 2), (3, 1)],
            "{d}"
        );

        // The tuple source remains correlated with each outer tenant's
        // threshold. The computed projection and both scopes bind values.
        for negated in [false, true] {
            let source = select!(CompositeRecord)
                .filter(Expr::col("score").ge(Expr::qualified(TupleLimit::TABLE_NAME, "minimum")))
                .filter(Expr::col("record_id").gt(0));
            let key = Expr::tuple([
                Expr::qualified(TupleLimit::TABLE_NAME, "tenant_id"),
                Expr::lit(2),
            ]);
            let membership = if negated {
                key.not_in_select(source, projection())
            } else {
                key.in_select(source, projection())
            };
            let rows = expect_outcome(
                select!(TupleLimit)
                    .filter(Expr::col("minimum").ge(0))
                    .filter(membership)
                    .order_by(Expr::col("tenant_id").asc())
                    .all(cx, conn)
                    .await,
                "correlated tuple membership",
            );
            let actual: Vec<_> = rows.into_iter().map(|row| row.tenant_id).collect();
            let expected = if negated { vec![1, 3] } else { vec![2] };
            assert_eq!(actual, expected, "{d}: correlated tuple, negated={negated}");
        }

        let highest = select!(CompositeRecord)
            .filter(Expr::col("score").is_not_null())
            .order_by(Expr::col("score").desc())
            .limit(1)
            .into_scalar(projection());
        assert_eq!(
            composite_ids(
                cx,
                conn,
                select!(CompositeRecord).filter(composite_key().eq(highest)),
                "row-valued scalar subquery",
            )
            .await,
            [(3, 1)],
            "{d}"
        );
        let absent = select!(CompositeRecord)
            .filter(Expr::col("tenant_id").eq(99))
            .into_scalar(projection());
        assert!(
            composite_ids(
                cx,
                conn,
                select!(CompositeRecord).filter(composite_key().eq(absent)),
                "empty row-valued scalar subquery",
            )
            .await
            .is_empty(),
            "{d}: absent row comparison must be unknown"
        );

        let nullable_key = || Expr::tuple([Expr::col("tenant_id"), Expr::col("score")]);
        let null_candidate = || Expr::tuple([Expr::lit(1), Expr::null()]);
        // PostgreSQL needs a type for the bound NULL, while MySQL requires
        // SIGNED rather than INTEGER as the integer CAST target.
        let integer_cast = if dialect == Dialect::Mysql {
            "SIGNED"
        } else {
            "INTEGER"
        };
        for (label, predicate, expected) in [
            (
                "tuple IN preserves unknown",
                nullable_key().in_list(vec![null_candidate()]),
                vec![
                    None,
                    None,
                    Some(false),
                    Some(false),
                    Some(false),
                    Some(false),
                ],
            ),
            (
                "tuple NOT IN preserves unknown",
                nullable_key().not_in_list(vec![null_candidate()]),
                vec![None, None, Some(true), Some(true), Some(true), Some(true)],
            ),
            (
                "true match dominates an unknown row",
                nullable_key().in_list(vec![
                    null_candidate(),
                    Expr::tuple([Expr::lit(1), Expr::lit(10)]),
                ]),
                vec![
                    Some(true),
                    None,
                    Some(false),
                    Some(false),
                    Some(false),
                    Some(false),
                ],
            ),
            (
                "row equality can decide after a NULL field",
                Expr::tuple([Expr::col("score"), Expr::col("tenant_id")])
                    .eq(Expr::tuple([Expr::null(), Expr::lit(3)])),
                vec![
                    Some(false),
                    Some(false),
                    Some(false),
                    Some(false),
                    Some(false),
                    None,
                ],
            ),
            (
                "row ordering stops at the first unequal field",
                nullable_key().lt(Expr::tuple([Expr::lit(2), Expr::lit(0)])),
                vec![
                    Some(true),
                    Some(true),
                    Some(false),
                    Some(false),
                    None,
                    Some(false),
                ],
            ),
            (
                "row NULL-safe equality",
                nullable_key().is_not_distinct_from(null_candidate()),
                vec![
                    Some(false),
                    Some(true),
                    Some(false),
                    Some(false),
                    Some(false),
                    Some(false),
                ],
            ),
            (
                "row NULL-safe inequality",
                nullable_key().is_distinct_from(null_candidate()),
                vec![
                    Some(true),
                    Some(false),
                    Some(true),
                    Some(true),
                    Some(true),
                    Some(true),
                ],
            ),
            (
                "partially NULL rows are not entirely NULL",
                nullable_key().is_null(),
                vec![Some(false); 6],
            ),
            (
                "row IS NOT NULL checks every field",
                nullable_key().is_not_null(),
                vec![
                    Some(true),
                    Some(false),
                    Some(true),
                    Some(true),
                    Some(false),
                    Some(true),
                ],
            ),
            (
                "all-NULL row checks",
                Expr::tuple([Expr::col("score"), Expr::null().cast(integer_cast)]).is_null(),
                vec![
                    Some(false),
                    Some(true),
                    Some(false),
                    Some(false),
                    Some(true),
                    Some(false),
                ],
            ),
        ] {
            let rows = expect_outcome(
                select!(CompositeRecord)
                    .order_by(Expr::col("tenant_id").asc())
                    .order_by(Expr::col("record_id").asc())
                    .project("predicate", predicate)
                    .all(cx, conn)
                    .await,
                label,
            );
            let actual: Vec<Option<bool>> = rows
                .iter()
                .map(|row| row.get_as::<Option<bool>>(0).unwrap())
                .collect();
            assert_eq!(actual, expected, "{d}: {label}");
        }

        for table in [&records, &limits] {
            expect_outcome(
                conn.execute(cx, &format!("DROP TABLE {table}"), &[]).await,
                "drop tuple fixtures",
            );
        }
    }
}

#[test]
fn composite_row_expressions_agree_on_every_available_driver() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &CompositeExpressions);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
}

#[test]
fn every_expression_family_agrees_on_every_available_driver() {
    let cx = Cx::for_testing();
    let ran = run_on_every_driver(&cx, &Expressions);
    assert!(ran.contains(&"frankensqlite"), "{ran:?}");
}
