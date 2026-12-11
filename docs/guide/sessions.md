# Chapter 3: Session & Unit of Work

The `Session` in **SQLModel Rust** implements the **Unit of Work** and **Identity Map** patterns. Instead of issuing immediate, isolated database writes for every change, a `Session` tracks entity states in memory, automatically detects modifications, and flushes operations to the database in dependency-ordered batches within transactions.

---

## The Unit of Work Lifecycle

A `Session` wraps an underlying database connection:

```rust,no_run
use sqlmodel::prelude::*;
use sqlmodel::Session;

#[derive(Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
#[sqlmodel(table = "accounts")]
pub struct Account {
    #[sqlmodel(primary_key)]
    pub id: i64,
    pub balance: i64,
}

async fn transfer(
    cx: &Cx,
    conn: impl Connection + 'static,
    from_id: i64,
    to_id: i64,
    amount: i64,
) -> Outcome<(), Error> {
    let mut session = Session::new(conn);

    // Fetch accounts into the session identity map
    let mut from_acc: Account = match session.get(cx, from_id).await {
        Outcome::Ok(Some(a)) => a,
        Outcome::Ok(None) => return Outcome::Err(Error::Custom("Source account not found".into())),
        Outcome::Err(e) => return Outcome::Err(e),
        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
        Outcome::Panicked(p) => return Outcome::Panicked(p),
    };

    let mut to_acc: Account = match session.get(cx, to_id).await {
        Outcome::Ok(Some(a)) => a,
        Outcome::Ok(None) => return Outcome::Err(Error::Custom("Target account not found".into())),
        Outcome::Err(e) => return Outcome::Err(e),
        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
        Outcome::Panicked(p) => return Outcome::Panicked(p),
    };

    from_acc.balance -= amount;
    to_acc.balance += amount;

    // Register modifications
    session.add(&from_acc);
    session.add(&to_acc);

    // Commit automatically flushes dirty models inside a transaction
    session.commit(cx).await
}
```

---

## Identity Map & Reference Identity

The **Identity Map** ensures that within a single `Session`, any primary key maps to exactly one in-memory object:

1. Calling `session.get(cx, id)` for an already loaded ID returns the cached instance without querying the database again.
2. Changes made to an entity in one part of your code are immediately visible to any other part accessing that entity through the session.
3. It prevents duplicate memory allocations and prevents conflicting update statements from overwriting each other.

---

## Automatic Dirty Tracking

When models are added to a session or loaded via `session.get`, they are tracked by `TrackedModel<M>`:
- The session snapshots the initial column values upon load.
- When `session.flush(cx)` is called, the session compares current values against the initial snapshot.
- Only columns that actually changed are included in the generated `UPDATE ... SET ...` statement. If no columns were modified, no query is sent.

---

## Core Session Operations

| Method | Behavior |
|--------|----------|
| `session.add(model)` | Registers a new or updated model in the session's unit of work. |
| `session.bind_relationship(child, name, parent, setter)` | Connects a new child's declared to-one mapping to a tracked parent, including a parent whose key will be generated on flush. |
| `session.get(cx, pk)` | Looks up a model by primary key, checking the identity map first. |
| `session.delete(model)` | Marks an entity for deletion upon the next flush. |
| `session.flush(cx)` | Executes pending INSERTs, UPDATEs, and DELETEs to the database. |
| `session.commit(cx)` | Flushes pending changes and commits the transaction. |
| `session.rollback(cx)` | Discards uncommitted changes and resets the session identity map. |
| `session.refresh(cx, &mut model)` | Re-reads current column values from the database into the model. |
| `session.merge(cx, model, true)` | Resolves the model's key before deciding whether to update an existing row or queue an insert. |

### Looking up an unflushed natural key

Suppose `session.add(&draft)` queues a record keyed by `(7, "Alpha")`.
With autoflush off and a case-insensitive text column, looking up
`(7, "ALPHA")` returns a clone of the pending record. A checked merge
keeps the original spelling and insertion token and queues just one insert.
Case-sensitive columns keep those spellings distinct. A different tenant
also remains distinct.

On cache misses, `get`, `get_by_pk`, `get_many_by_pk` and checked merge use
the database's comparison rules. Pending-key comparisons support mapped
text and varchar keys, including composites with integer columns. They skip
generated placeholders, SQL type overrides and mismatched value types.
Ambiguous database matches fail before a batch publishes loaded rows.
Flush pending inserts before refreshing or locking them.

If another statement changes `Alpha` to `ALPHA` while an edit is queued,
the original tracked object still owns the edit. Reads through another
spelling, including `session.exec`, reuse that object. A queued deletion
stays hidden and checked merge refuses to restore it. Use explicit refresh
to discard an edit and adopt the stored spelling.

`add` and `merge_without_load` perform no lookup. Use
`merge(cx, model, true)` when different spellings might identify the same row.

### Generated keys in pending relationships

Use the insertion tokens returned by `add` to connect new models before their
database-generated IDs exist. `bind_relationship::<Child, Parent>` takes a
declared relationship name and a typed setter for its complete local foreign-key
tuple. A null foreign key alone does not create a binding.

For example, with a `Hero` relationship declared as
`#[sqlmodel(relationship(model = "Team", foreign_key = "team_id"))]`, both rows
can be queued and committed together:

```rust,ignore
let child = session.add(&hero);  // hero.id and hero.team_id are None
let parent = session.add(&team); // team.id is None

session.bind_relationship::<Hero, Team>(
    &child,
    "team",
    &parent,
    |hero, team| {
        hero.team_id = team.id;
        hero.team = Lazy::from_fk(team.id.expect("acknowledged parent"));
        Ok(())
    },
)?;

assert!(session.commit(cx).await.is_ok());
let saved_hero = session.tracked::<Hero>(&child).unwrap();
let saved_team = session.tracked::<Team>(&parent).unwrap();
assert_eq!(saved_hero.team_id, saved_team.id);
```

Flush orders explicitly connected rows parent first, including chains with
several generated identities and multiple parents for one child. The original
tokens continue to address the tracked models after generated-key assignment
and commit; a later new child can bind to one of those clean tracked parents.
The caller's original `hero` and `team` values remain unchanged.

The named mapping supplies column order. An omitted remote key means the
parent's complete primary key; explicit alternate and composite keys are also
supported. After the parent insert is acknowledged, the Session reads the
stored parent before running the setter, so a server default or trigger's
alternate-key value is used. The setter must assign exactly the declared tuple
and preserve all other persisted columns. It may initialize skipped fields and
relationship caches. All setters for one child are staged together; failure of
a later setter leaves earlier assignments unpublished.

The child must be pending insertion, and the parent must be new or clean and
tracked. Ordinary and single-table models are supported. Local columns must
be writable stored columns outside the primary key. Joined-table participants,
shared-primary-key relationships, incomplete composite mappings, overlapping
assignments, dirty parents and cycles are rejected before SQL. Pending writes
through another model view of the parent's table are also rejected unless
complete integer identities prove they affect a separate row; noninteger keys
can compare equal under database collation or coercion. If a bound local
value is edited before flush, register the binding again to acknowledge that
change. Deleting or expunging a new child withdraws its bindings; removing a
parent still required by another child causes that child's flush to fail before
writing.

A bound child's `before_insert` runs after its parents have supplied their
stored keys. It sees the resolved foreign keys and can change ordinary writable
payload fields, but cannot change columns used to plan relationship ordering.
A setter, deferred hook, readback or dependent insert failure requires rollback
once SQL has begun. A savepoint taken before flushing preserves the original
models, insertion tokens, and binding intents, so `rollback_to` restores the
whole queued graph for correction and retry. Outer rollback discards tracked
inserts under the usual Session contract. Closures must implement `Fn + Send +
Sync + 'static`; shared interior state and external side effects are outside
savepoint rollback.

### Instance lifecycle hooks

Implement `ModelEvents` and register the model type on each Session that should
run its hooks. Registration applies to already tracked objects as well as future
ones; repeated registration does not add duplicate listeners.

```rust,ignore
use serde::{Deserialize, Serialize};
use sqlmodel::prelude::*;

#[derive(Model, Debug, Clone, Serialize, Deserialize)]
#[sqlmodel(table = "eventful_accounts")]
struct EventfulAccount {
    #[sqlmodel(primary_key, auto_increment)]
    id: Option<i64>,
    email: String,
    #[sqlmodel(skip)]
    #[serde(skip)]
    local_notice: String,
}

impl ModelEvents for EventfulAccount {
    fn before_insert(&mut self) -> sqlmodel::Result<()> {
        self.email = self.email.trim().to_owned();
        if self.email.is_empty() {
            return Err(Error::Custom("email cannot be empty".into()));
        }
        Ok(())
    }

    fn after_insert(&mut self) -> sqlmodel::Result<()> {
        self.local_notice = format!("inserted with id {:?}", self.id);
        Ok(())
    }
}

let mut session = Session::new(connection);
session.enable_model_events::<EventfulAccount>();
```

Before-insert, attribute-change, and before-update hooks can change writable
stored non-key fields. The Session stages independent pending writes before
planning foreign-key dependencies, so a hook's new values drive the actual SQL.
Children registered through `bind_relationship` defer their before-insert hook
until their parent keys are resolved, as described above.
`on_attribute_change` receives Rust field names and old/new SQL values as JSON;
database column mappings and serde aliases do not hide changes. An unchanged
object does not receive update hooks merely because it was marked dirty.

Hooks preserve primary keys and subtype identity. Assign application-generated
keys before adding an object. After-write, delete, load, and refresh hooks may
initialize nonstored fields such as `local_notice`; changing a stored row there
is rejected because those values would not be represented by the completed SQL.
Before-write hooks also cannot change fields skipped for that write operation.

After-insert receives the checked generated key. After-update and after-delete
run after the required physical writes, once per logical tracked instance.
Fresh `get` and relationship materialization call `on_load`; explicit
`refresh` calls `on_refresh`. Identity-map cache hits and preserved pending
edits do not call load hooks. Lazy to-one, batch to-one, one-to-many and
many-to-many loaders stage every selected fresh callback before publishing
identities or caller caches. A rejected child leaves the whole batch
unpublished. Shared child identities receive one callback per materialization
batch, even when several parent collections include them.

A failed before hook publishes no candidates from its preparation batch. For a
bound child, that batch contains its staged setters and before-insert hook;
prerequisite parent writes can already have succeeded. Models must independently
clone mutable state changed by hooks; shared interior state and external side
effects cannot be rolled back. An error after SQL keeps the Session
rollback-required; call `rollback` or restore a preceding savepoint with
`rollback_to` before retrying or committing. After-write
hooks do not mean that the transaction committed. Use the existing Session
`on_after_commit` callback when confirmed durability is required.

Registration is opt-in. Direct query-builder statements, raw or bulk SQL, and
cascade deletes without an explicitly queued instance delete bypass the hooks.
This includes a tracked child removed only by its parent's cascade; queue that
child's deletion explicitly when its instance delete callbacks must run.

### Transaction acknowledgements and lifecycle events

PostgreSQL can respond to `COMMIT` with a `ROLLBACK` acknowledgement when a
previous statement aborted the transaction. `Session::commit` returns
`Error::Transaction` with `TransactionErrorKind::AlreadyRolledBack` in that
case. It marks the transaction inactive, removes tracked inserts whose rows
were rolled back, expires other affected persistent objects, and fires
`AfterRollback` exactly once. It does not fire `AfterCommit`. A failing
`AfterRollback` callback is logged without replacing the database's rollback
result.

A normal acknowledged commit still fires `AfterCommit`; explicit rollback
fires `AfterRollback`. PostgreSQL connections remain usable after these
completed exchanges. Other errors or cancellation do not establish a
definitive transaction outcome: the Session retains its conservative state
until rollback succeeds, and an interrupted PostgreSQL wire exchange closes
the socket to prevent unsafe reuse.

Connection adapters must forward `Connection::commit_transaction` and
`Connection::rollback_transaction` to their inner driver. Using the default
raw SQL implementation in a wrapper would discard a PostgreSQL driver's
command-tag checks. These hooks are for owners such as Session that issue
`BEGIN` directly; typed transactions returned by `Connection::begin` continue
to use their own `TransactionOps::commit` and `TransactionOps::rollback`.

---

## Resilient Transactions with `with_retry`

Transient database errors—such as serialization failures, deadlock aborts, or optimistic concurrency write-skew conflicts—can be automatically retried using `Session::with_retry`:

```rust,ignore
use sqlmodel::prelude::*;
use sqlmodel::{RetryPolicy, Session};

# #[derive(Model, Debug, Clone, serde::Serialize, serde::Deserialize)]
# #[sqlmodel(table = "counters")]
# pub struct Counter {
#     #[sqlmodel(primary_key)]
#     pub id: i64,
#     pub count: i64,
# }
async fn increment_counter(
    cx: &Cx,
    conn: impl Connection + 'static,
) -> Outcome<i64, Error> {
    let mut session = Session::new(conn);
    let policy = RetryPolicy::new().max_attempts(3);

    session.with_retry(cx, &policy, |cx, s| async move {
        let counter_opt: Option<Counter> = match s.get(cx, 1i64).await {
            Outcome::Ok(c) => c,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let mut counter: Counter = counter_opt.expect("counter exists");
        counter.count += 1;
        let new_val = counter.count;
        s.add(&counter);
        Outcome::Ok(new_val)
    }).await
}
```

Between retry attempts:

- The database must acknowledge rollback of the failed attempt.
- The identity map and pending queues are cleared after that acknowledgement.
- Backoff respects the `Cx` budget, and every new attempt checks the deadline
  before issuing `BEGIN` or entering the work closure. Immediate retry policies
  obey the same attempt boundary.

### Interrupted cleanup requires explicit recovery

If rollback returns an error, cancellation, or panic outcome, `with_retry`
stops without running another attempt. It retains the transaction flag,
tracked objects, pending operations, and inserted-object ownership. Dropping
the retry future during work or rollback also preserves that ownership and
marks the Session as requiring rollback.

Subsequent `begin`, `flush`, `commit`, `with_retry`, bulk writes, and relationship
flushes return `TransactionErrorKind::RollbackRequired` before issuing SQL.
Rejected relationship flushes leave the caller's pending links and unlinks
intact. Call `session.rollback` with a live context to recover. Only an
acknowledged rollback clears this state; PostgreSQL may instead have closed
an interrupted wire exchange, in which case the connection needs replacement.

When failed work returned an ordinary error, a failed cleanup's outcome is
returned immediately. If the original work was cancelled or panicked, that
original terminal outcome is preserved and the cleanup failure is logged.
Neither case permits another attempt before recovery.

### A committed attempt is never replayed automatically

An `AfterCommit` callback runs after the database has committed. Its error
does not undo those writes. `with_retry` returns the callback error directly,
preserves committed tracking, and never invokes the retry policy for that
attempt, even if the callback error is normally retryable.

The same rule applies if the work closure calls `Session::commit` itself and
then fails. If it starts another transaction after that commit, cleanup rolls
back the later transaction while retaining the earlier durable objects in the
identity map. Work is still not replayed. A failed cleanup retains the recovery
state described above.

These guarantees track Session-managed commits. Do not issue raw transaction
control through `session.connection()` or commit through an independent alias
inside retry work: those operations bypass the Session's commit tracking.
External effects such as sending a message also remain the application's
responsibility when designing retryable work.

---

## Differences from Python SQLModel

- **Explicit Concurrency & Bounds**: In Python SQLAlchemy/SQLModel, sessions rely on thread-local contexts or asyncio task contexts with hidden event loops. In Rust, `Session` takes explicit `&Cx` contexts and executes within structured concurrency regions.
- **Cancellation and ownership**: Interrupted retry work retains its transaction state for explicit rollback with a live context. PostgreSQL closes incomplete wire exchanges, and pool checkout rejects unfinished Session transactions before lending a connection to another borrower.
- **Typed Reference Identity**: Identity mapping uses `Arc<RwLock<M>>` internally for safe interior mutability and dirty checking without requiring Python's dynamic `__dict__` instrumentation.
- **Built-in Resilient Retries**: `Session::with_retry` handles clean identity map clearing, transaction rollbacks, and budget-aware backoff natively.
