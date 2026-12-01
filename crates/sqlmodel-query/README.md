# sqlmodel-query

Type-safe SQL query builder and expression DSL.

## Role in the SQLModel Rust System
- Provides select!/insert!/update!/delete! macros.
- Builds SQL + params across Postgres/MySQL/SQLite dialects.
- Executes via sqlmodel-core::Connection implementations.

## Usage
Most users should depend on `sqlmodel` and import from `sqlmodel::prelude::*`.
Use this crate directly if you are extending internals or building tooling around the core APIs.

## Composite keys and keyset pagination

Use row expressions to keep every component of a composite key together:

```rust,ignore
let key = Expr::tuple([Expr::col("tenant_id"), Expr::col("id")]);
let next_page = select!(Record)
    .filter(key.gt(Expr::tuple([Expr::lit(7), Expr::lit(42)])))
    .order_by(Expr::col("tenant_id").asc())
    .order_by(Expr::col("id").asc())
    .limit(20);

let requested = Expr::tuple([Expr::col("tenant_id"), Expr::col("id")])
    .in_list(vec![
        Expr::tuple([Expr::lit(7), Expr::lit(42)]),
        Expr::tuple([Expr::lit(8), Expr::lit(10)]),
    ]);
```

Tuple comparisons are lexicographic and preserve SQL NULL semantics. Tuples
require at least two scalar fields; comparison and membership widths must match.
MySQL/MariaDB row BETWEEN is rejected before binding; use tuple comparisons.
An empty IN list is false, and an empty NOT IN list is true. SQLite tuple lists
are rendered with VALUES. Pass a tuple as the projected expression to
`in_select` / `not_in_select` for multi-column membership, or to
`Select::into_scalar` for a one-row subquery compared against another tuple.

## Diagnostics

`sqlmodel-query` emits structured `tracing` events for inheritance mapping, polymorphic execution, and joined DML transactions:

- **`sqlmodel_query::inheritance`**:
  - `DEBUG`: mapping resolution on builder initialization (`model`, `strategy`, `parent`, `discriminator`).
  - `DEBUG`: joined DML multi-statement transactions (`table`, `op`, `pk_values`) for observable inserts, updates, and deletes without dumping entire rows.
  - `WARN`: ambiguous rows during polymorphic joined hydration when multiple child table prefixes are non-NULL.
- **`sqlmodel_query::polymorphic`**:
  - `TRACE`: generated polymorphic SQL query string, parameters, dialect, and child table prefixes.
- **Error Context**:
  - Parent hydration errors during joined inheritance row hydration are wrapped in `sqlmodel_core::Error::Type` containing the parent table name and column prefix context.

## Links
- Repository: https://github.com/Dicklesworthstone/sqlmodel_rust
- Documentation: https://docs.rs/sqlmodel-query

