# Chapter 4: Relationships & Loading

In relational databases, entities are connected by foreign keys. **SQLModel Rust** provides strongly-typed relationship wrappers that model one-to-one, one-to-many, and many-to-many associations while strictly preventing hidden **N+1 query** performance bugs.

---

## Declaring Relationships

Relationships are modeled using three specialized container types:
- `Related<T>`: Represents a to-one relationship loaded alongside the parent.
- `Lazy<T>`: Represents a to-one relationship that can be loaded on demand via a `Session`.
- `RelatedMany<T>`: Represents a to-many relationship holding a collection of related records.

```rust
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;
use sqlmodel_core::{Lazy, RelatedMany};

#[derive(Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "teams")]
pub struct Team {
    #[sqlmodel(primary_key, auto_increment)]
    pub id: Option<i64>,
    pub name: String,

    #[sqlmodel(relationship(model = "Player", foreign_key = "team_id", cascade_delete))]
    pub players: RelatedMany<Player>,
}

#[derive(Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "players")]
pub struct Player {
    #[sqlmodel(primary_key, auto_increment)]
    pub id: Option<i64>,

    #[sqlmodel(foreign_key = "teams.id", on_delete = "CASCADE")]
    pub team_id: i64,

    pub name: String,

    #[sqlmodel(relationship(model = "Team", foreign_key = "team_id"))]
    pub team: Lazy<Team>,
}
```

---

## Relationships with Composite Keys

Use ordered `local_keys` and `remote_keys` lists when a relationship compares more
than one column. Local columns belong to the model declaring the relationship;
remote columns belong to its related model. An unspecified side uses that model's
primary-key columns in declaration order.

```rust
use sqlmodel::prelude::*;
use sqlmodel::{Lazy, RelatedMany};

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "tenant_teams")]
struct TenantTeam {
    #[sqlmodel(primary_key)]
    tenant_id: i64,
    #[sqlmodel(primary_key)]
    team_no: i64,

    #[sqlmodel(relationship(
        model = "TenantPlayer",
        remote_keys = ["team_tenant", "team_no"],
        cascade_delete
    ))]
    players: RelatedMany<TenantPlayer>,

    #[sqlmodel(relationship(
        model = "TenantTag",
        link_table(
            table = "tenant_team_tags",
            local_columns = ["team_tenant", "team_no"],
            remote_columns = ["tag_tenant", "tag_no"]
        )
    ))]
    tags: RelatedMany<TenantTag>,
}

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "tenant_players")]
struct TenantPlayer {
    #[sqlmodel(primary_key)]
    id: i64,
    team_tenant: i64,
    team_no: i64,

    #[sqlmodel(relationship(
        model = "TenantTeam",
        local_keys = ["team_tenant", "team_no"]
    ))]
    team: Lazy<TenantTeam>,
}

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "tenant_tags")]
struct TenantTag {
    #[sqlmodel(primary_key)]
    tenant_id: i64,
    #[sqlmodel(primary_key)]
    tag_no: i64,
}
```

These declarations supply relationship metadata for eager joins and Session
cascade planning. The order is significant: `team_tenant` matches `tenant_id`,
and `team_no` matches `team_no`. A player's own primary key can still be a single
column while its foreign key references a composite team key.

Each link-table side can independently use a singular column or a list. For
example, a scalar parent can use `local_column = "owner_id"` with
`remote_columns = ["tag_tenant", "tag_no"]` for a composite child. The two link
sides do not need the same number of columns; each must match its corresponding
model key. Existing singular declarations retain their behavior.

The derive rejects empty or repeated tuple columns, competing scalar/plural
definitions of the same side, and key-length mismatches known from the declaring
model. Related-model key lengths are validated by the eager planner before SQL
runs. Eagerly hydrated `RelatedMany` collections retain the complete link
metadata and expose composite parent values as `Value::Array` through
`parent_pk()`; scalar parent values remain scalar.

The derive initializes `Lazy` and `Related` foreign keys from the row's mapped
local columns. A composite key is stored as `Value::Array`; a missing or NULL
component leaves the wrapper empty. `Lazy::load` and `Session::load_lazy`
resolve complete composite primary keys, including explicit remote columns in a
different order. Resetting an eager-loaded `Lazy` retains its foreign key and
lookup columns for a later reload. Batch primary-key lookups also preserve the
database's equality rules: text aliases under a case-insensitive collation
resolve to the stored primary key and share one tracked identity.

Alternate remote keys (for example, a unique name instead of the primary key)
work with eager loading, `Lazy::load` through a Session, `Session::load_lazy`,
and `Session::load_many`. Use `remote_key = "name"` or an ordered `remote_keys`
tuple to declare the related columns. Results are tracked by their actual
primary keys, and multiple matching identities return an error before any
relationship cache is populated. Batch loads group matching column mappings
and use bounded statements; database comparisons retain column collations.
Custom `LazyLoader` implementations that only provide `get` still reject
alternate keys; implement `get_by_lookup` to resolve them explicitly.

Pending inserts, edits, key moves and deletes are reflected in these lookups
without changing their unit-of-work state. Within one statement, stored rows
establish whether local keys compare equal under the database's collation when
their bound parameter types are compatible. For declared TEXT/VARCHAR keys,
optionally combined with integer columns, the Session can also compare pending
text/integer values directly in bounded database reads. This supports lookups
such as `(tenant_id, slug)`, including case-insensitive aliases, before the row
is inserted or its key change is flushed. These reads preserve column collation,
do not start a write transaction, and stage all results before updating caches.

An exact value match still works without a stored representative; a distinct
integer or UUID component can also rule out a tuple match. Mixed parameter
domains, custom SQL type overrides, CHAR, floating-point, decimal and array
keys retain the conservative path: when native equality cannot be established,
flush the pending changes (or enable autoflush) before retrying. A failed or
cancelled batch leaves every unloaded relationship cache untouched and
publishes no fetched identities.

The explicit `Session::load_many_to_many_pk` and `flush_related_many_pk`
methods accept complete parent tuples for composite link-table operations.

---

## Eager Loading (`EagerLoader`)

When fetching a parent entity, related entities can be loaded in a single query via `EagerLoader`:

```rust,no_run
use sqlmodel::prelude::*;
use sqlmodel::EagerLoader;

# #[derive(Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
# #[sqlmodel(table = "teams")]
# pub struct Team {
#     #[sqlmodel(primary_key)] pub id: Option<i64>,
#     pub name: String,
#     #[sqlmodel(relationship(model = "Player", foreign_key = "team_id"))]
#     pub players: sqlmodel_core::RelatedMany<Player>,
# }
# #[derive(Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
# #[sqlmodel(table = "players")]
# pub struct Player {
#     #[sqlmodel(primary_key)] pub id: Option<i64>,
#     pub team_id: i64,
#     pub name: String,
# }
async fn fetch_teams_with_players(cx: &Cx, conn: &impl Connection) -> Outcome<Vec<Team>, Error> {
    let loader = EagerLoader::new().include("players");

    select!(Team)
        .eager(loader)
        .all_eager(cx, conn)
        .await
}
```

Under the hood:
1. SQLModel builds an optimized `LEFT JOIN` between `teams` and `players`.
2. Emitted columns carry unambiguous aliases (e.g. `players__name`, `players__team_id`).
3. The query groups rows by each model's complete primary key. Generated
   `Model::hydrate_eager_relationship` implementations populate each requested
   wrapper, including its nested relationships, before returning the graph.

### Nested paths and self relationships

Use `include_nested` to follow a finite path through related models. For an
employee model with `manager`, `mentor`, and `reports` relationships:

```rust,ignore
let query = select!(Employee)
    .eager(
        EagerLoader::new()
            .include_nested("manager.manager")
            .include_nested("mentor.department")
            .include_nested("reports.skills"),
    );

// manager and mentor refer to the same table, so select the intended SQL role.
let mentor = query.eager_alias("mentor")?;
let employees = query
    .filter(Expr::qualified(mentor, "name").eq("Ada"))
    .order_by(Expr::qualified(Employee::TABLE_NAME, "id").asc())
    .limit(20)
    .all_eager(cx, conn)
    .await;
```

`Lazy<Employee>` and `Related<Employee>` can appear directly on
`Employee`; their cached objects are stored indirectly. Repeated target tables,
self joins, and shared many-to-many link tables receive separate SQL aliases.
Obtain `eager_alias` after configuring includes and explicit joins: changing
those can change the assigned qualifiers.

Duplicate includes and shared path prefixes are merged. Each relationship is
deduplicated independently, while all of its joined rows remain available to
hydrate descendant collections. This preserves complete collections when
several branches multiply the joined rows. LIMIT/OFFSET choose distinct parent
identities first and then load their collections; paginated eager queries
require a primary key and database window-function support.

Unknown paths and invalid key mappings return an error before SQL runs.
Missing LEFT JOIN targets become loaded `None` or loaded empty collections.
Single-table subtype predicates remain in JOIN conditions, so a missing subtype
does not remove its parent. For joined-table inheritance, each relationship
loads the child and its embedded base together. Two relationships to the same
child type each receive the base row for their own target. Use
`query.eager_base_alias("relationship")` with `Expr::qualified` to filter
or sort by a field stored in that target's base table.

Hand-written models can use `RelationshipInfo::related_model::<Target>()` for
deferred target metadata and implement `Model::hydrate_eager_relationship` with
`hydrate_eager_rows`. The existing `hydrate_relationship` hook supports leaf
includes; nested includes require the recursive hook.

---

## Explicit Lazy Loading

If a related entity is not eagerly loaded upfront, you can load it on demand using the `Session`:

```rust,no_run
use sqlmodel::prelude::*;
use sqlmodel::Session;

# #[derive(Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
# #[sqlmodel(table = "teams")]
# pub struct Team {
#     #[sqlmodel(primary_key)] pub id: Option<i64>,
#     pub name: String,
# }
# #[derive(Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
# #[sqlmodel(table = "players")]
# pub struct Player {
#     #[sqlmodel(primary_key)] pub id: Option<i64>,
#     pub team_id: i64,
#     pub name: String,
#     #[sqlmodel(relationship(model = "Team", foreign_key = "team_id"))]
#     pub team: sqlmodel_core::Lazy<Team>,
# }
async fn inspect_player_team(
    cx: &Cx,
    session: &mut Session<impl Connection>,
    player: &Player,
) -> Outcome<bool, Error> {
    // Explicitly load the lazy relationship
    session.load_lazy(&player.team, cx).await
}
```

---

## Batch Loading to Eliminate N+1 Queries

When dealing with lists of models, sequentially calling `load_lazy` in a loop produces $O(N)$ database queries. SQLModel provides batch loaders to fetch relations for an entire slice in a single round-trip:

`Session::load_many` uses every component of a composite foreign key and
normalizes explicitly reordered target columns before querying. Objects with
the same local ID in different tenants remain distinct. Duplicate references
receive their own populated wrappers, missing targets become loaded `None`,
and existing caches remain untouched. Every mapping and returned row must
validate before any new relationship cache is published. As with other batch
queries, the database's parameter and expression limits apply.

```rust,no_run
use sqlmodel::prelude::*;
use sqlmodel::Session;

# #[derive(Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
# #[sqlmodel(table = "teams")]
# pub struct Team {
#     #[sqlmodel(primary_key)] pub id: Option<i64>,
#     pub name: String,
# }
# #[derive(Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
# #[sqlmodel(table = "players")]
# pub struct Player {
#     #[sqlmodel(primary_key)] pub id: Option<i64>,
#     pub team_id: i64,
#     pub name: String,
#     #[sqlmodel(relationship(model = "Team", foreign_key = "team_id"))]
#     pub team: sqlmodel_core::Lazy<Team>,
# }
async fn load_all_teams(
    cx: &Cx,
    session: &mut Session<impl Connection>,
    players: &[Player],
) -> Outcome<usize, Error> {
    // Collects all unique team_ids and executes:
    // SELECT * FROM teams WHERE id IN (?, ?, ...)
    session.load_many(cx, players, |p| &p.team).await
}
```

---

## Opt-in N+1 Query Detection

To catch accidental loop loading during development, `Session` provides an active N+1 detector:

```rust,no_run
use sqlmodel::prelude::*;
use sqlmodel::Session;

fn configure_debugging(session: &mut Session<impl Connection>) {
    // Set threshold: log warning if same relationship query fires > 5 times
    session.enable_n1_detection(5);
}
```

You can query `session.n1_stats()` at the end of a request cycle to inspect relationship load frequency and identify opportunities for eager or batch loading.

---

## Differences from Python SQLModel

- **No Implicit I/O on Field Access**: Python SQLAlchemy intercepts `player.team` via property descriptors and fires synchronous database queries in the background. In Rust, field access never triggers hidden I/O; loading requires explicit calls to `load_lazy` or `all_eager`.
- **Type-Enforced Loading States**: A relationship's availability is visible in the type system (`Lazy<T>` vs loaded value), preventing uninitialized field panics.
- **Batch Loaders by Default**: While Python developers often reach for libraries like `strawberry` dataloaders to prevent N+1 issues, SQLModel Rust provides `Session::load_many` and `Session::load_one_to_many` out of the box.
- **Built-in N+1 Metrics**: An integrated query frequency detector alerts developers to repeated relationship loads before code reaches production.
