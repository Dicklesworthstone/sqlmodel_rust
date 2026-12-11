# Chapter 2: Query Building

SQLModel Rust features a type-safe, chainable query builder that compiles directly into engine-specific SQL. Instead of string concatenation or untyped dictionaries, queries are built using `select!`, `insert!`, `insert_many!`, `update!`, and `delete!` macros combined with `Expr` trees.

---

## SELECT Queries

The `select!` macro creates a query builder targeted at a specific model type:

```rust
use sqlmodel::prelude::*;
use sqlmodel::Dialect;

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "players")]
pub struct Player {
    #[sqlmodel(primary_key, auto_increment)]
    pub id: Option<i64>,
    pub team_id: i64,
    pub name: String,
    pub score: i32,
    pub active: bool,
}

# fn main() {
let (sql, params) = select!(Player)
    .order_by(Expr::col("score").desc())
    .order_by(Expr::col("id").asc())
    .limit(10)
    .offset(20)
    .build_with_dialect(Dialect::Sqlite);

assert_eq!(
    sql,
    "SELECT * FROM \"players\" ORDER BY \"score\" DESC, \"id\" ASC LIMIT 10 OFFSET 20"
);
assert!(params.is_empty());
# }
```

### Filtering with Expressions (`Expr`)
Filters are attached using `.filter(...)`. Multiple filters are combined with boolean `AND`:

```rust
use sqlmodel::prelude::*;
use sqlmodel::Dialect;

# #[derive(Model, Debug, Clone)]
# #[sqlmodel(table = "players")]
# pub struct Player {
#     #[sqlmodel(primary_key)]
#     pub id: i64,
#     pub team_id: i64,
#     pub name: String,
#     pub score: i32,
# }
# fn main() {
let query = select!(Player)
    .filter(Expr::col("team_id").eq(1i64))
    .filter(Expr::col("score").ge(100i32));

let (sql, params) = query.build_with_dialect(Dialect::Sqlite);
assert_eq!(
    sql,
    "SELECT * FROM \"players\" WHERE \"team_id\" = ?1 AND \"score\" >= ?2"
);
assert_eq!(params, vec![Value::from(1i64), Value::from(100i32)]);
# }
```

Common expression methods on `Expr::col("...")`:
- Equality: `.eq(val)`, `.ne(val)`
- Comparisons: `.gt(val)`, `.ge(val)`, `.lt(val)`, `.le(val)`
- Pattern Matching: `.like("pattern%")`, `.ilike("pattern%")` (Postgres only)
- Range & Inclusion: `.between(low, high)`, `.in_list(vec![...])`
- Nullity: `.is_null()`, `.is_not_null()`
- Logical combinations: `expr1.and(expr2)`, `expr1.or(expr2)`, `expr.not()`

---

## Using a completed query inside another statement

To find the top scorers across two teams, project each team's scores,
combine them and take the maximum. The outer query returns all ties in
those teams. The database executes one statement.

```rust,ignore
use sqlmodel::prelude::*;

let scores = |team: i64| select!(Player)
    .filter(Expr::col("team_id").eq(team))
    .project("points", Expr::col("score"));
let best = scores(7)
    .union_all(scores(8))
    .derived("eligible")
    .project("best", Expr::qualified("eligible", "points").max())
    .into_scalar();
let leaders = select!(Player)
    .filter(Expr::col("team_id").in_list(vec![7_i64, 8_i64]))
    .filter(Expr::col("score").eq(best));
let (sql, params) = leaders.try_build_with_dialect(Dialect::Postgres)?;
```

The `SetQuery` trait in the prelude also works with CTEs and derived tables.
Use `into_scalar()` for one projected column and at most one row. An empty
scalar result becomes SQL NULL. Use `into_exists()` or `into_not_exists()` to
test whether a result contains rows after grouping and pagination.

For membership, pass the completed query to `Expr::in_set` or `not_in_set`.
A tuple such as `Expr::tuple([Expr::col("tenant_id"), Expr::col("id")])`
requires two projected columns in that order. SQL NULL rules still apply to
`NOT IN`. These expressions also work in ordinary UPDATE and DELETE predicates
and scalar UPDATE assignments. The enclosing statement orders the parameters
and chooses the SQL dialect.

On MariaDB, keep outer references in simple, unpaged projections. A paged
`IN` or an `EXISTS` with both DISTINCT and OFFSET needs a derived table,
which cannot refer to an outer table on MariaDB.

## INSERT Operations

Single-model and bulk inserts are constructed using `insert!` and `insert_many!`:

```rust
use sqlmodel::prelude::*;
use sqlmodel::Dialect;

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "teams")]
pub struct Team {
    #[sqlmodel(primary_key)]
    pub id: i64,
    pub name: String,
}

# fn main() {
let team = Team { id: 1, name: "Crimson".into() };
let (sql, params) = insert!(&team).build_with_dialect(Dialect::Sqlite);

assert_eq!(sql, "INSERT INTO \"teams\" (\"id\", \"name\") VALUES (?1, ?2)");
assert_eq!(params, vec![Value::from(1i64), Value::from("Crimson")]);
# }
```

### Upserts (`ON CONFLICT`)
To perform upserts (insert-or-update), chain `.on_conflict_do_update()` or `.on_conflict_do_nothing()`:

```rust
use sqlmodel::prelude::*;
use sqlmodel::Dialect;

# #[derive(Model, Debug, Clone)]
# #[sqlmodel(table = "teams")]
# pub struct Team {
#     #[sqlmodel(primary_key)]
#     pub id: i64,
#     pub name: String,
# }
# fn main() {
let team = Team { id: 1, name: "Crimson".into() };
let (sql, _) = insert!(&team)
    .on_conflict_do_update(&["name"])
    .build_with_dialect(Dialect::Sqlite);

assert_eq!(
    sql,
    "INSERT INTO \"teams\" (\"id\", \"name\") VALUES (?1, ?2) ON CONFLICT (\"id\") DO UPDATE SET \"name\" = EXCLUDED.\"name\""
);
# }
```

---

## UPDATE & DELETE Operations

Updates can target an existing model instance by primary key, or apply predicates over columns:

```rust
use sqlmodel::prelude::*;
use sqlmodel::Dialect;

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "teams")]
pub struct Team {
    #[sqlmodel(primary_key)]
    pub id: i64,
    pub name: String,
}

# fn main() {
let team = Team { id: 1, name: "Renamed".into() };

// UPDATE by model instance
let (update_sql, _) = update!(&team).build_with_dialect(Dialect::Sqlite);
assert_eq!(update_sql, "UPDATE \"teams\" SET \"name\" = ?1 WHERE \"id\" = ?2");

// DELETE with filter
let (delete_sql, _) = delete!(Team)
    .filter(Expr::col("id").eq(1))
    .build_with_dialect(Dialect::Sqlite);
assert_eq!(delete_sql, "DELETE FROM \"teams\" WHERE \"id\" = ?1");
# }
```

---

## RETURNING Clause Support

Calling `.returning()` on insert, update, or delete builders instructs the database to return the affected rows:
- On **PostgreSQL** and **SQLite**, `RETURNING *` is appended to the SQL.
- On **MySQL** (which lacks native `RETURNING`), SQLModel transparently snapshots and re-reads the affected rows by primary key inside a transaction.

```rust,no_run
use sqlmodel::prelude::*;

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "items")]
pub struct Item {
    #[sqlmodel(primary_key, auto_increment)]
    pub id: Option<i64>,
    pub name: String,
}

async fn create_item(cx: &Cx, conn: &impl Connection) -> Outcome<Option<Row>, Error> {
    let item = Item { id: None, name: "Widget".into() };
    insert!(&item).returning().execute_returning(cx, conn).await
}
```

---

## Mutations Inside an Existing Transaction

Use `execute_returning_in_transaction(cx, &tx, dialect)` for single or bulk
INSERT, UPDATE, or DELETE when your application already owns the transaction.
These methods return rows
without starting, committing, or rolling back that transaction. Joined models
return complete parent and child projections that can be decoded with
`Model::from_row`; ordinary models retain the database's native RETURNING
semantics. UPDATE also accepts SQL expression assignments and `set_only`.

Single INSERT returns `Option<Row>`: `None` means `ON CONFLICT DO NOTHING`
skipped the insert. Bulk INSERT returns `Vec<Row>` and omits skipped inputs.
Generated primary keys are included in the returned rows. Joined inserts and
MySQL upserts capture each input's complete post-image before another input can
change that identity; ordinary native bulk RETURNING retains the database's
row order. An empty batch returns an empty vector without issuing SQL.

```rust,no_run
use sqlmodel::prelude::*;
use sqlmodel::{TransactionOps, UpdateBuilder};

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "accounts")]
struct Account {
    #[sqlmodel(primary_key)]
    id: i64,
    balance: i64,
}

async fn credit(
    cx: &Cx,
    tx: &impl TransactionOps,
    dialect: Dialect,
) -> Outcome<Vec<Row>, Error> {
    UpdateBuilder::<Account>::empty()
        .set_expr("balance", Expr::col("balance").add(25_i64))
        .filter(Expr::col("id").eq(7_i64))
        .execute_returning_in_transaction(cx, tx, dialect)
        .await
}
```

The caller can combine the returned rows with other operations, then decide
whether to commit or roll back. Returned rows remain provisional until commit.
After an error, cancellation, panic, or dropped mutation future, roll back the
whole transaction, including any earlier successful statements. On MySQL, begin
with `IsolationLevel::RepeatableRead` or `IsolationLevel::Serializable`: locking
reads must protect both selected rows and absent destination keys. Joined MySQL
readback uses a current locking read even if the transaction has an older read
snapshot.

---

## Executing Queries

When executing queries against a live connection, builders provide async execution methods:
- `.all(cx, conn)`: Fetches all matching rows deserialized as models.
- `.first(cx, conn)`: Returns `Option<T>` for the first row, or `None`.
- `.one(cx, conn)`: Expects exactly one row, returning an error if zero or multiple rows match.
- `.execute(cx, conn)`: Executes the statement and returns rows affected count or generated ID.

---

## Differences from Python SQLModel

- **Compile-time Macro DSL**: Python SQLModel uses functions like `select(Hero)` and operator overloads (`Hero.age > 18`). Rust uses macros `select!(Hero)` and explicit expression builders `Expr::col("age").gt(18)`.
- **Dialect Awareness Before Execution**: Query builders can be rendered to dialect SQL strings (`build_with_dialect`) without opening a database connection or binding live drivers.
- **Dialect-Agnostic RETURNING**: Python applications must handle MySQL's lack of `RETURNING` manually; SQLModel Rust unifies `execute_returning` across all engines.
- **Cancel-Aware Async Execution**: All query execution methods take `&Cx` as their first parameter, honoring cooperative cancellation deadlines.
