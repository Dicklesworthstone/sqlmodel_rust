# Chapter 5: Model Inheritance

In relational design, modeling polymorphic domain hierarchies typically uses one of three standard strategies:
1. **Single Table Inheritance (STI)**: All hierarchy classes share one table with a discriminator column.
2. **Joined Table Inheritance (JTI)**: The base class and each subclass have dedicated tables linked by primary keys.
3. **Concrete Table Inheritance (CTI)**: Each concrete subclass owns a table containing the full set of attributes; the base class is abstract.

**SQLModel Rust** supports all three strategies with compile-time metadata generation, automatic discriminator filters, and strongly-typed polymorphic queries.

---

## Joined Table Inheritance (JTI)

In Joined Table Inheritance, common fields live in a parent table, while subclass-specific fields live in a child table linked by foreign key:

```rust
use sqlmodel::prelude::*;
use sqlmodel::Dialect;

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "persons", inheritance = "joined")]
pub struct Person {
    #[sqlmodel(primary_key)]
    pub id: i64,
    pub name: String,
}

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "students", inherits = "Person")]
pub struct Student {
    #[sqlmodel(parent)]
    pub person: Person,

    #[sqlmodel(primary_key)]
    pub id: i64,
    pub grade: String,
}

# fn main() {
// Querying the child automatically constructs the INNER JOIN to the parent table
let (sql, _) = select!(Student).build_with_dialect(Dialect::Sqlite);
assert!(sql.contains("FROM \"students\" INNER JOIN \"persons\" ON \"students\".\"id\" = \"persons\".\"id\""));
# }
```

When inserting or updating a JTI child, the session and query builders coordinate writes across both tables in the correct parent-to-child order within a transaction.

### Bulk updates inside an application transaction

Use `UpdateBuilder::execute_in_transaction` to combine joined-table updates with
other application writes in an already-open transaction. Explicit assignments
can update parent and child columns together, including SQL expressions:

```rust,ignore
let outcome = sqlmodel::UpdateBuilder::<Student>::empty()
    .set_expr("name", Expr::col("name").upper())
    .set("grade", "A")
    .filter(Expr::table_column("students", "id").in_list([1_i64, 2]))
    .execute_in_transaction(cx, &tx, conn.dialect())
    .await;
```

The builder captures the complete matching child and parent identities before
writing, then applies both sets of assignments to those same rows. A parent
assignment that changes the original filter does not drop its child from the
update. Shared-parent aliases outside the selected scope and incomplete write
acknowledgements return an error. Expression assignments may reference stored
columns of their own physical table; cross-table expression reads are rejected
before either table is changed.

This method leaves commit and rollback to the caller. Roll back the entire
application transaction after an error or cancellation, using a live cleanup
context when the operation's context is cancelled. The returned count includes
affected physical rows: updating both tables for two students normally reports
four; MySQL's unchanged-row counts retain its native behavior.

### Relationships declared on the parent

A joined child inherits the relationship metadata of its embedded
`#[sqlmodel(parent)]` model. If `Person` declares `team` and `reports`, include
them directly on a `Student` query with `include("team")` and
`include_nested("reports.team")`. The hydrated values live on
`student.person.team` and `student.person.reports`; they do not need duplicate
fields on `Student`. The same paths work when another model loads students
through a relationship, including repeated student roles and paginated queries.

Inherited relationships retain the parent's declared local key mappings. When
local keys are omitted, they use the parent's primary key order even if the
child declares those primary key columns in a different order. Nested collections
hydrate all their rows, and optional to-one relationships remain loaded as `None`
when their joined target is absent. Lazy wrappers retain their lookup columns
and typed key values for a later reset and reload.

Child-specific relationships are added to the inherited metadata. Each name must
be unique across the parent and child; a conflicting declaration fails at
compile time even before a query accesses the child's metadata:

```compile_fail
use sqlmodel::prelude::*;

#[derive(Model)]
#[sqlmodel(table = "teams")]
struct Team { #[sqlmodel(primary_key)] id: i64 }

#[derive(Model)]
#[sqlmodel(table = "people", inheritance = "joined")]
struct Person {
    #[sqlmodel(primary_key)] id: i64,
    team_id: i64,
    #[sqlmodel(relationship(model = "Team", foreign_key = "team_id"))]
    team: Lazy<Team>,
}

#[derive(Model)]
#[sqlmodel(table = "students", inherits = "Person")]
struct Student {
    #[sqlmodel(parent)] person: Person,
    #[sqlmodel(primary_key)] id: i64,
    second_team_id: i64,
    #[sqlmodel(relationship(model = "Team", foreign_key = "second_team_id"))]
    team: Lazy<Team>, // Conflicts with Person::team; choose a distinct name.
}

let _ = Student::RELATIONSHIPS;
```

An inherited relationship's local key may overlap a child column only when that
column is a primary key in both tables. Reusing another parent key name for an
unrelated child column would make relationship loading and cascades ambiguous,
so the derive rejects it. This check uses physical column names, including
renamed fields, and also applies when the child declares no relationships:

```compile_fail
use sqlmodel::prelude::*;

#[derive(Model)]
#[sqlmodel(table = "teams")]
struct Team { #[sqlmodel(primary_key)] id: i64 }

#[derive(Model)]
#[sqlmodel(table = "people", inheritance = "joined")]
struct Person {
    #[sqlmodel(primary_key)] id: i64,
    team_id: i64,
    #[sqlmodel(relationship(model = "Team", foreign_key = "team_id"))]
    team: Lazy<Team>,
}

#[derive(Model)]
#[sqlmodel(table = "students", inherits = "Person")]
struct Student {
    #[sqlmodel(parent)] person: Person,
    #[sqlmodel(primary_key)] id: i64,
    #[sqlmodel(column = "team_id")]
    unrelated_identifier: i64, // Choose a distinct physical column name.
}
```


---

## Single Table Inheritance (STI)

In Single Table Inheritance, all variants share one physical database table:

```rust
use sqlmodel::prelude::*;

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "employees", inheritance = "single", discriminator = "role")]
pub struct Employee {
    #[sqlmodel(primary_key, auto_increment)]
    pub id: Option<i64>,
    pub name: String,
    pub role: String,
}

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "employees", inherits = "Employee", discriminator_value = "engineer")]
pub struct Engineer {
    #[sqlmodel(parent)]
    pub employee: Employee,
    #[sqlmodel(nullable)]
    pub programming_language: Option<String>,
}
```

Queries targeted at `select!(Engineer)` automatically append `WHERE "role" = 'engineer'` to prevent cross-contamination of sibling records.

---

## Concrete Table Inheritance (CTI)

In Concrete Table Inheritance, every concrete child model possesses its own standalone table containing both base and child columns:

```rust
use sqlmodel::prelude::*;

#[derive(Model, Debug, Clone)]
#[sqlmodel(table, inheritance = "concrete")]
pub struct Content {
    #[sqlmodel(primary_key)]
    pub id: i64,
    pub title: String,
}

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "articles", inheritance = "concrete", inherits = "Content")]
pub struct Article {
    #[sqlmodel(primary_key)]
    pub id: i64,
    pub title: String,
    pub body: String,
}

#[derive(Model, Debug, Clone)]
#[sqlmodel(table = "videos", inheritance = "concrete", inherits = "Content")]
pub struct Video {
    #[sqlmodel(primary_key)]
    pub id: i64,
    pub title: String,
    pub duration_seconds: i32,
}
```

---

## Polymorphic Querying

To query a base table and hydrate results into an enum of concrete types, SQLModel provides polymorphic builders:

```rust,no_run
use sqlmodel::prelude::*;

# #[derive(Model, Debug, Clone)]
# #[sqlmodel(table = "persons", inheritance = "joined")]
# pub struct Person { #[sqlmodel(primary_key)] pub id: i64, pub name: String }
# #[derive(Model, Debug, Clone)]
# #[sqlmodel(table = "students", inherits = "Person")]
# pub struct Student { #[sqlmodel(parent)] pub person: Person, #[sqlmodel(primary_key)] pub id: i64, pub grade: String }
# #[derive(Model, Debug, Clone)]
# #[sqlmodel(table = "teachers", inherits = "Person")]
# pub struct Teacher { #[sqlmodel(parent)] pub person: Person, #[sqlmodel(primary_key)] pub id: i64, pub subject: String }
#[derive(Debug, Clone)]
pub enum SchoolMember {
    Student(Student),
    Teacher(Teacher),
}

async fn fetch_all_members(cx: &Cx, conn: &impl Connection) -> Outcome<Vec<SchoolMember>, Error> {
    // PolymorphicJoined selects parent with outer joins to children and hydrates enum variants
    Outcome::Ok(vec![])
}
```

---

## Differences from Python SQLModel

- **Struct Composition vs Class Inheritance**: Rust lacks classical OOP inheritance. SQLModel Rust achieves model subtyping via struct composition using the `#[sqlmodel(parent)]` attribute.
- **Strongly-Typed Enum Polymorphism**: While Python returns heterogenous subclass instances dynamically typed at runtime, Rust maps polymorphic query results into algebraic `enum` types.
- **Automatic Discriminator Injection**: STI child queries automatically inject compile-time discriminator equality predicates into the query AST.
- **Explicit Table Separation**: JTI relationships clearly separate parent and child tables in schema generation and migrations without relying on implicit SQLAlchemy mapper registries.
