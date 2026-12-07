//! Session and Unit of Work for SQLModel Rust.
//!
//! `sqlmodel-session` is the **unit-of-work layer**. It coordinates object identity,
//! change tracking, and transactional persistence in a way that mirrors Python SQLModel
//! while staying explicit and Rust-idiomatic.
//!
//! # Role In The Architecture
//!
//! - **Identity map**: ensures a single in-memory instance per primary key.
//! - **Change tracking**: records inserts, updates, and deletes before flush.
//! - **Transactional safety**: wraps flush/commit/rollback around a `Connection`.
//!
//! # Design Philosophy
//!
//! - **Explicit over implicit**: No autoflush by default.
//! - **Ownership clarity**: Session owns the connection or pooled connection.
//! - **Type erasure**: Identity map stores `Box<dyn Any>` for heterogeneous models.
//! - **Cancel-correct**: All async operations use `Cx` + `Outcome` via `sqlmodel-core`.
//!
//! # Example
//!
//! ```ignore
//! // Create session from pool
//! let mut session = Session::new(&pool).await?;
//!
//! // Add new objects (will be INSERTed on flush)
//! session.add(&hero);
//!
//! // Get by primary key (uses identity map)
//! let hero = session.get::<Hero>(1).await?;
//!
//! // Mark for deletion
//! session.delete(&hero);
//!
//! // Flush pending changes to DB
//! session.flush().await?;
//!
//! // Commit the transaction
//! session.commit().await?;
//! ```

pub mod change_tracker;
pub mod flush;
pub mod identity_map;
pub mod n1_detection;
pub mod unit_of_work;

pub use change_tracker::{ChangeTracker, ObjectSnapshot};
pub use flush::{
    FlushOrderer, FlushPlan, FlushResult, LinkTableOp, PendingOp, execute_link_table_ops,
};
pub use identity_map::{IdentityMap, ModelReadGuard, ModelRef, ModelWriteGuard, WeakIdentityMap};
pub use n1_detection::{CallSite, N1DetectionScope, N1QueryTracker, N1Stats};
pub use unit_of_work::{PendingCounts, UnitOfWork, UowError};

use asupersync::{CancelReason, Cx, Outcome};
use serde::{Deserialize, Serialize};
use sqlmodel_core::relationship::{
    RelationshipLookup, relationship_key_columns, relationship_key_values,
};
use sqlmodel_core::{
    Connection, Error, Lazy, LazyLoader, Model, RetryDecision, RetryPolicy, TransactionErrorKind,
    TransactionMode, Value, foreign_key_groups,
};
use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};

/// Budget/cancellation gate used at statement boundaries of multi-statement
/// operations (`flush`, `commit`).
///
/// An already-cancelled `Cx` yields [`Outcome::Cancelled`]; a `Cx` whose
/// budget the runtime has exhausted (deadline passed or poll quota spent)
/// yields [`Outcome::Err`]([`Error::Timeout`]), which [`Error::is_retryable`]
/// accepts — the caller may retry the operation with a live budget after
/// rolling back.
fn enforce_budget(cx: &Cx) -> Outcome<(), Error> {
    if cx.is_cancel_requested() {
        return Outcome::Cancelled(
            cx.cancel_reason()
                .unwrap_or_else(|| CancelReason::user("cancelled at statement boundary")),
        );
    }
    // A past budget deadline is enforced here (checkpoint does not fail on
    // it in this configuration): the caller sees Err(Timeout) at the next
    // statement boundary, never a partial durable state.
    if let Some(deadline) = cx.budget().deadline
        && cx.now() >= deadline
    {
        return Outcome::Err(Error::Timeout);
    }
    Outcome::Ok(())
}

/// Require recoverable writes and retain their uncertainty across every await.
/// The flag belongs to the complete flush, not just the current statement: a
/// later failure must not make an acknowledged prefix eligible for commit.
fn arm_flush_write(in_transaction: bool, rollback_required: &mut bool) -> Option<Error> {
    if !in_transaction {
        return Some(Error::Custom(
            "Session flush writes require an active transaction; call begin() or enable auto_begin"
                .to_string(),
        ));
    }
    *rollback_required = true;
    None
}

/// Borrow the Session's open transaction without transferring its lifecycle.
/// Query builders can issue parent/child DML through this view, while commit,
/// rollback, and recovery remain exclusively under Session control.
struct SessionWriteExecutor<'a, C: Connection> {
    connection: &'a C,
}

impl<C: Connection> sqlmodel_query::builder::DmlExecutor for SessionWriteExecutor<'_, C> {
    async fn execute_dml(&self, cx: &Cx, sql: &str, params: &[Value]) -> Outcome<u64, Error> {
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome.map(|()| 0);
        }
        self.connection.execute(cx, sql, params).await
    }

    async fn query_dml(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<Vec<sqlmodel_core::Row>, Error> {
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome.map(|()| Vec::new());
        }
        self.connection.query(cx, sql, params).await
    }

    async fn query_one_dml(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> Outcome<Option<sqlmodel_core::Row>, Error> {
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome.map(|()| None);
        }
        self.connection.query_one(cx, sql, params).await
    }
}

// ============================================================================
// Session Events
// ============================================================================

/// Type alias for session event callbacks.
///
/// Callbacks receive no arguments and return `Result<(), Error>`.
/// Returning `Err` will abort the operation (e.g., prevent commit).
type SessionEventFn = Box<dyn FnMut() -> Result<(), Error> + Send>;

/// Holds registered session-level event callbacks.
///
/// These are fired at key points in the session lifecycle:
/// before/after flush, commit, and rollback.
#[derive(Default)]
pub struct SessionEventCallbacks {
    before_flush: Vec<SessionEventFn>,
    after_flush: Vec<SessionEventFn>,
    before_commit: Vec<SessionEventFn>,
    after_commit: Vec<SessionEventFn>,
    after_rollback: Vec<SessionEventFn>,
}

impl std::fmt::Debug for SessionEventCallbacks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionEventCallbacks")
            .field("before_flush", &self.before_flush.len())
            .field("after_flush", &self.after_flush.len())
            .field("before_commit", &self.before_commit.len())
            .field("after_commit", &self.after_commit.len())
            .field("after_rollback", &self.after_rollback.len())
            .finish()
    }
}

impl SessionEventCallbacks {
    #[allow(clippy::result_large_err)]
    fn fire(&mut self, event: SessionEvent) -> Result<(), Error> {
        let callbacks = match event {
            SessionEvent::BeforeFlush => &mut self.before_flush,
            SessionEvent::AfterFlush => &mut self.after_flush,
            SessionEvent::BeforeCommit => &mut self.before_commit,
            SessionEvent::AfterCommit => &mut self.after_commit,
            SessionEvent::AfterRollback => &mut self.after_rollback,
        };
        for cb in callbacks.iter_mut() {
            cb()?;
        }
        Ok(())
    }
}

/// Session lifecycle events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionEvent {
    /// Fired before flush executes pending changes.
    BeforeFlush,
    /// Fired after flush completes successfully.
    AfterFlush,
    /// Fired before commit (after flush).
    BeforeCommit,
    /// Fired after commit completes successfully.
    AfterCommit,
    /// Fired after rollback completes.
    AfterRollback,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelEvent {
    BeforeInsert,
    AfterInsert,
    BeforeUpdate,
    AfterUpdate,
    BeforeDelete,
    AfterDelete,
    Load,
    Refresh,
}

type ModelEventDispatch =
    fn(&(dyn Any + Send + Sync), Option<&[Value]>, ModelEvent) -> Result<PreparedModelEvent, Error>;

/// Type-specific adapters keep ModelEvents opt-in without requiring every
/// Model to implement it or relying on specialization after type erasure.
#[derive(Default)]
struct ModelEventRegistry {
    dispatch: HashMap<TypeId, ModelEventDispatch>,
}

#[allow(clippy::result_large_err)]
impl ModelEventRegistry {
    fn prepare(
        &self,
        type_id: TypeId,
        object: &(dyn Any + Send + Sync),
        original_state: Option<&[Value]>,
        event: ModelEvent,
    ) -> Result<Option<PreparedModelEvent>, Error> {
        self.dispatch
            .get(&type_id)
            .map(|dispatch| dispatch(object, original_state, event))
            .transpose()
    }

    fn fire(
        &self,
        type_id: TypeId,
        tracked: &mut TrackedObject,
        event: ModelEvent,
    ) -> Result<bool, Error> {
        let Some(prepared) = self.prepare(
            type_id,
            tracked.object.as_ref(),
            tracked.original_state.as_deref(),
            event,
        )?
        else {
            return Ok(false);
        };
        prepared.publish(tracked);
        Ok(true)
    }
}

/// A successful callback is still unpublished until every callback in its
/// preflight or hydration batch succeeds.
struct PreparedModelEvent {
    object: Box<dyn Any + Send + Sync>,
    column_names: Vec<&'static str>,
    values: Vec<Value>,
    pk_values: Vec<Value>,
}

impl PreparedModelEvent {
    fn publish(self, tracked: &mut TrackedObject) {
        tracked.object = self.object;
        tracked.column_names = self.column_names;
        tracked.values = self.values;
        tracked.pk_values = self.pk_values;
    }
}

/// Compare actual bound values, including NaN payloads and signed zero.
fn same_bound_value(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Float(left), Value::Float(right)) => left.to_bits() == right.to_bits(),
        (Value::Double(left), Value::Double(right)) => left.to_bits() == right.to_bits(),
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| same_bound_value(left, right))
        }
        _ => left == right,
    }
}

#[allow(clippy::result_large_err)]
fn model_event_attribute_changes<M: Model>(
    model: &M,
    original_state: Option<&[Value]>,
) -> Result<Vec<sqlmodel_core::AttributeChange>, Error> {
    let Some(original_state) = original_state else {
        // An unknown baseline cannot provide trustworthy old values.
        return Ok(Vec::new());
    };
    let parent = model.joined_parent_row().unwrap_or_default();
    let inheritance = M::inheritance();
    let parent_fields = inheritance
        .parent_fields_fn
        .map_or(&[][..], |fields| fields());
    let rows = [(M::fields(), model.to_row()), (parent_fields, parent)];
    if original_state.len() != rows.iter().map(|(_, row)| row.len()).sum::<usize>() {
        return Err(Error::Custom(
            "model-event attribute snapshot does not match the complete mapped row".into(),
        ));
    }
    let mut original = original_state.iter();
    let mut changes = Vec::new();
    for (fields, row) in rows {
        for (column, value) in row {
            let previous = original.next().expect("snapshot length was checked");
            if same_bound_value(previous, &value) {
                continue;
            }
            let field = fields
                .iter()
                .find(|field| field.column_name == column)
                .ok_or_else(|| {
                    Error::Custom(format!("model-event column {column} has no field metadata"))
                })?;
            if !field.computed {
                changes.push(sqlmodel_core::AttributeChange {
                    field_name: field.name,
                    old_value: sqlmodel_core::value_to_json(previous.clone()),
                    new_value: sqlmodel_core::value_to_json(value),
                });
            }
        }
    }
    Ok(changes)
}

#[allow(clippy::result_large_err)]
fn prepare_model_event<M>(
    object: &(dyn Any + Send + Sync),
    original_state: Option<&[Value]>,
    event: ModelEvent,
) -> Result<PreparedModelEvent, Error>
where
    M: sqlmodel_core::ModelEvents + Clone + Send + Sync + 'static,
{
    let original = object.downcast_ref::<M>().ok_or_else(|| {
        Error::Custom("model-event adapter received an incompatible model type".into())
    })?;
    // Clone can retain shared interior state. Capture owned mapped values
    // before cloning or invoking callbacks so shared mutations cannot evade
    // identity and read-only checks. Shared side effects still cannot be undone.
    let previous_pk = original.primary_key_value();
    let inheritance = M::inheritance();
    let parent_fields = inheritance
        .parent_fields_fn
        .map_or(&[][..], |fields| fields());
    let fields = [M::fields(), parent_fields];
    let before = [
        original.to_row(),
        original.joined_parent_row().unwrap_or_default(),
    ];
    let changes = if event == ModelEvent::BeforeUpdate {
        model_event_attribute_changes(original, original_state)?
    } else {
        Vec::new()
    };
    let mut candidate = original.clone();
    match event {
        ModelEvent::BeforeInsert => candidate.before_insert()?,
        ModelEvent::AfterInsert => candidate.after_insert()?,
        ModelEvent::BeforeUpdate => {
            if !changes.is_empty() {
                candidate.on_attribute_change(&changes)?;
            }
            candidate.before_update()?;
        }
        ModelEvent::AfterUpdate => candidate.after_update()?,
        ModelEvent::BeforeDelete => candidate.before_delete()?,
        ModelEvent::AfterDelete => candidate.after_delete()?,
        ModelEvent::Load => candidate.on_load()?,
        ModelEvent::Refresh => candidate.on_refresh()?,
    }

    let pk_values = candidate.primary_key_value();
    if previous_pk.len() != pk_values.len()
        || !previous_pk
            .iter()
            .zip(&pk_values)
            .all(|(old, new)| same_bound_value(old, new))
    {
        return Err(Error::Custom(format!(
            "{event:?} model event cannot change a primary key"
        )));
    }

    let after = [
        candidate.to_row(),
        candidate.joined_parent_row().unwrap_or_default(),
    ];
    for ((before, after), fields) in before.iter().zip(&after).zip(fields) {
        if before.len() != after.len()
            || before
                .iter()
                .zip(after)
                .any(|((left, _), (right, _))| left != right)
        {
            return Err(Error::Custom(format!(
                "{event:?} model event cannot change the mapped column shape"
            )));
        }
        for ((column, previous), (_, current)) in before.iter().zip(after) {
            if same_bound_value(previous, current) {
                continue;
            }
            let field = fields.iter().find(|field| field.column_name == *column);
            let protected = M::PRIMARY_KEY.contains(column)
                || field.is_some_and(|field| field.primary_key)
                || inheritance.discriminator_column == Some(*column);
            let writable = match event {
                ModelEvent::BeforeInsert => {
                    field.is_some_and(|field| !field.computed && !field.skip_insert)
                }
                ModelEvent::BeforeUpdate => {
                    field.is_some_and(|field| !field.computed && !field.skip_update)
                }
                _ => false,
            };
            if protected || !writable {
                return Err(Error::Custom(format!(
                    "{event:?} model event cannot change mapped column {column}; only before-write hooks may change writable non-key fields"
                )));
            }
        }
    }
    let (column_names, values) = after
        .into_iter()
        .next()
        .expect("child row exists")
        .into_iter()
        .unzip();
    Ok(PreparedModelEvent {
        object: Box::new(candidate),
        column_names,
        values,
        pk_values,
    })
}

// ============================================================================
// Session Configuration
// ============================================================================

/// Configuration for Session behavior.
#[derive(Debug, Clone)]
pub struct SessionConfig {
    /// Whether to auto-begin a transaction on first operation.
    /// When disabled, call [`Session::begin`] before flushing any writes.
    pub auto_begin: bool,
    /// Flush pending model changes before a session lookup or relationship
    /// load issues a database query. Cache hits and empty batches do not
    /// flush. Explicit refresh bypasses autoflush to discard unflushed edits.
    /// A failed or interrupted write must be rolled back before a lookup,
    /// refresh, merge, or database-backed relationship load can observe its rows.
    /// [`Session::tracked`] still exposes the last local clone. Direct calls
    /// on [`Session::connection`] bypass the unit of work.
    pub auto_flush: bool,
    /// Whether to expire objects after commit (reload from DB on next access).
    pub expire_on_commit: bool,
    /// How the session's transactions are started.
    ///
    /// [`TransactionMode::Concurrent`] enables FrankenSQLite's `BEGIN CONCURRENT`
    /// (page-level MVCC, several writers at once) and is the native behavior on
    /// PostgreSQL/MySQL; the SQLite locking forms (`Immediate`, `Exclusive`,
    /// `Deferred`) are available on both SQLite drivers. A mode the connection
    /// does not support fails `begin()` with
    /// [`sqlmodel_core::TransactionErrorKind::UnsupportedMode`] rather than
    /// silently downgrading. Concurrent transactions can fail at commit with a
    /// retryable serialization error; see [`Session::commit`] and
    /// [`sqlmodel_core::Error::is_retryable`].
    pub transaction_mode: TransactionMode,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            auto_begin: true,
            auto_flush: false,
            expire_on_commit: true,
            transaction_mode: TransactionMode::Default,
        }
    }
}

impl SessionConfig {
    /// Start every session transaction with the given mode.
    #[must_use]
    pub fn with_transaction_mode(mut self, mode: TransactionMode) -> Self {
        self.transaction_mode = mode;
        self
    }
}

/// Options for `Session::get_with_options()`.
#[derive(Debug, Clone, Default)]
pub struct GetOptions {
    /// If true, use SELECT ... FOR UPDATE to lock the row.
    pub with_for_update: bool,
    /// If true, use SKIP LOCKED with FOR UPDATE (requires `with_for_update`).
    pub skip_locked: bool,
    /// If true, use NOWAIT with FOR UPDATE (requires `with_for_update`).
    pub nowait: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LookupPurpose {
    Get,
    Refresh,
    Merge,
}

impl LookupPurpose {
    fn deleted<T>(self) -> Outcome<Option<T>, Error> {
        let operation = match self {
            Self::Get => return Outcome::Ok(None),
            Self::Refresh => "refresh",
            Self::Merge => "merge",
        };
        Outcome::Err(Error::Custom(format!(
            "cannot {operation} an object pending deletion; rollback or re-add it first"
        )))
    }
}

impl GetOptions {
    /// Create new default options.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the `with_for_update` option (builder pattern).
    #[must_use]
    pub fn with_for_update(mut self, value: bool) -> Self {
        self.with_for_update = value;
        self
    }

    /// Set the `skip_locked` option (builder pattern).
    #[must_use]
    pub fn skip_locked(mut self, value: bool) -> Self {
        self.skip_locked = value;
        self
    }

    /// Set the `nowait` option (builder pattern).
    #[must_use]
    pub fn nowait(mut self, value: bool) -> Self {
        self.nowait = value;
        self
    }
}

// ============================================================================
// Object Key and State
// ============================================================================

/// Unique key for an object in the identity map.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ObjectKey {
    /// Type identifier for the Model type.
    type_id: TypeId,
    /// Hash of the primary key value(s).
    pk_hash: u64,
    /// Keeps transient identities separate from database primary keys.
    transient: bool,
}

#[allow(clippy::result_large_err)] // Checked identities use the public unboxed Error type.
impl ObjectKey {
    /// Create an object key from a model instance.
    ///
    /// An incomplete primary key produces a fresh transient token on each call.
    /// Keep that token to refer to the same unsaved object. Persistent-only APIs
    /// should use [`Self::try_from_model`] to reject incomplete keys instead.
    pub fn from_model<M: Model + 'static>(obj: &M) -> Self {
        Self::from_pk::<M>(&obj.primary_key_value())
    }

    /// Create an object key from type and primary key.
    ///
    /// Empty, incomplete, or incorrectly sized keys produce fresh transient
    /// tokens. Use [`Self::try_from_pk`] when a database identity is required.
    pub fn from_pk<M: Model + 'static>(pk: &[Value]) -> Self {
        Self::try_from_pk::<M>(pk).unwrap_or_else(|_| Self::transient::<M>())
    }

    /// Create a persistent identity, rejecting an incomplete primary key.
    pub fn try_from_model<M: Model + 'static>(obj: &M) -> Result<Self, Error> {
        Self::try_from_pk::<M>(&obj.primary_key_value())
    }

    /// Create a persistent identity from a complete primary key.
    ///
    /// The number of values must match the model's nonempty primary key, and no
    /// component may be `NULL` or `DEFAULT`. Integer widths share one identity.
    pub fn try_from_pk<M: Model + 'static>(pk: &[Value]) -> Result<Self, Error> {
        if M::PRIMARY_KEY.is_empty()
            || pk.len() != M::PRIMARY_KEY.len()
            || pk
                .iter()
                .any(|value| matches!(value, Value::Null | Value::Default))
        {
            return Err(Error::Custom(format!(
                "{} requires a complete primary key with {} value(s); use Session::add for generated keys",
                M::TABLE_NAME,
                M::PRIMARY_KEY.len()
            )));
        }
        Ok(Self {
            type_id: TypeId::of::<M>(),
            pk_hash: hash_values(pk),
            transient: false,
        })
    }

    /// Whether this token identifies an unsaved object instead of a database row.
    pub fn is_transient(&self) -> bool {
        self.transient
    }

    fn require_persistent(&self) -> Result<(), Error> {
        if self.transient {
            return Err(Error::Custom(
                "a complete persistent identity is required; use Session for unsaved objects"
                    .to_string(),
            ));
        }
        Ok(())
    }

    fn validate_model<M: Model + 'static>(&self, model: &M) -> Result<(), Error> {
        if *self != Self::try_from_model(model)? {
            return Err(Error::Custom(format!(
                "object key does not match the {} model's primary key",
                M::TABLE_NAME
            )));
        }
        Ok(())
    }

    fn transient<M: Model + 'static>() -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT_TRANSIENT: AtomicU64 = AtomicU64::new(1);
        let id = NEXT_TRANSIENT
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("session transient identity space exhausted");
        Self {
            type_id: TypeId::of::<M>(),
            pk_hash: id,
            transient: true,
        }
    }

    /// Get the primary key hash.
    pub fn pk_hash(&self) -> u64 {
        self.pk_hash
    }

    /// Get the type identifier.
    pub fn type_id(&self) -> TypeId {
        self.type_id
    }
}

/// Hash a slice of values for use as a primary key hash.
fn hash_values(values: &[Value]) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    let mut hasher = DefaultHasher::new();
    for v in values {
        hash_value(v, &mut hasher);
    }
    hasher.finish()
}

/// Hash a single value into the hasher.
fn hash_value(v: &Value, hasher: &mut impl Hasher) {
    match v {
        Value::Null => 0u8.hash(hasher),
        Value::Bool(b) => {
            1u8.hash(hasher);
            b.hash(hasher);
        }
        // Drivers can decode the same database integer using different widths.
        // Normalize recursively so composite and array keys agree everywhere.
        Value::TinyInt(i) => {
            5u8.hash(hasher);
            i64::from(*i).hash(hasher);
        }
        Value::SmallInt(i) => {
            5u8.hash(hasher);
            i64::from(*i).hash(hasher);
        }
        Value::Int(i) => {
            5u8.hash(hasher);
            i64::from(*i).hash(hasher);
        }
        Value::BigInt(i) => {
            5u8.hash(hasher);
            i.hash(hasher);
        }
        Value::Float(f) => {
            6u8.hash(hasher);
            f.to_bits().hash(hasher);
        }
        Value::Double(f) => {
            7u8.hash(hasher);
            f.to_bits().hash(hasher);
        }
        Value::Decimal(s) => {
            8u8.hash(hasher);
            s.hash(hasher);
        }
        Value::Text(s) => {
            9u8.hash(hasher);
            s.hash(hasher);
        }
        Value::Bytes(b) => {
            10u8.hash(hasher);
            b.hash(hasher);
        }
        Value::Date(d) => {
            11u8.hash(hasher);
            d.hash(hasher);
        }
        Value::Time(t) => {
            12u8.hash(hasher);
            t.hash(hasher);
        }
        Value::Timestamp(ts) => {
            13u8.hash(hasher);
            ts.hash(hasher);
        }
        Value::TimestampTz(ts) => {
            14u8.hash(hasher);
            ts.hash(hasher);
        }
        Value::Uuid(u) => {
            15u8.hash(hasher);
            u.hash(hasher);
        }
        Value::Json(j) => {
            16u8.hash(hasher);
            j.to_string().hash(hasher);
        }
        Value::Array(arr) => {
            17u8.hash(hasher);
            arr.len().hash(hasher);
            for item in arr {
                hash_value(item, hasher);
            }
        }
        Value::Default => {
            18u8.hash(hasher);
        }
    }
}

/// State of a tracked object in the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectState {
    /// New object, needs INSERT on flush.
    New,
    /// Persistent object loaded from database.
    Persistent,
    /// Object marked for deletion, needs DELETE on flush.
    Deleted,
    /// Object detached from session.
    Detached,
    /// Object expired, needs reload from database.
    Expired,
}

/// A tracked object in the session.
struct TrackedObject {
    /// The actual object (type-erased).
    object: Box<dyn Any + Send + Sync>,
    /// Preserve the concrete model, including skipped fields and relationships,
    /// when a Session savepoint captures its unit of work.
    clone_object: CloneTrackedModel,
    /// Retains the caller's insertion token after a generated key is assigned.
    insert_tracking: Option<InsertTracking>,
    /// Extract the embedded parent of a joined-table model after type erasure.
    parent_row: fn(&TrackedObject) -> Option<ModelRow>,
    /// Original child values followed by any embedded parent values.
    original_state: Option<RowSnapshot>,
    /// Decode database values through the model before capturing a snapshot,
    /// preserving its integer widths, custom conversions and skipped fields.
    snapshot_row: fn(&sqlmodel_core::Row) -> Result<RowSnapshot, Error>,
    /// Read this concrete model by primary key, including any inherited
    /// projections or subtype predicate used by ordinary Session lookups.
    snapshot_query: fn(sqlmodel_core::Dialect, &[Value]) -> (String, Cow<'_, [Value]>),
    /// Convert raw driver key values using this concrete model's checked hook,
    /// without mutating its tracked object or discarding non-key fields.
    normalize_key: NormalizeTrackedKey,
    /// Subtype identity used by writes after the concrete model is erased.
    inheritance: sqlmodel_core::InheritanceInfo,
    /// A different tracked model wrote this row. Reattaching an older clone
    /// can submit its edited fields but cannot validate its other fields.
    shared_row_stale: bool,
    /// Current object state.
    state: ObjectState,
    /// Table name for this object.
    table_name: &'static str,
    /// Column names for this object.
    column_names: Vec<&'static str>,
    /// Current values for each column (for INSERT/UPDATE).
    values: Vec<Value>,
    /// Primary key column names.
    pk_columns: Vec<&'static str>,
    /// Primary key values (for DELETE/UPDATE WHERE clause).
    pk_values: Vec<Value>,
    /// Static relationship metadata for this object's model type.
    relationships: &'static [sqlmodel_core::RelationshipInfo],
    /// Static column metadata for this object's model type (`skip_insert`,
    /// `skip_update`).
    fields: &'static [sqlmodel_core::FieldInfo],
    /// Set of expired attribute names (None = all expired, Some(empty) = none expired).
    /// When Some(non-empty), only those specific attributes need reload.
    expired_attributes: Option<std::collections::HashSet<String>>,
}

#[derive(Clone, Copy)]
struct InsertTracking {
    key: ObjectKey,
    assign_key: fn(&mut TrackedObject, &str, i64) -> Result<(), Error>,
}

type ModelRow = Vec<(&'static str, Value)>;
type JoinedParentRow = (&'static str, &'static [sqlmodel_core::FieldInfo], ModelRow);
type NormalizeTrackedKey = fn(
    &TrackedObject,
    sqlmodel_core::Dialect,
    &[&str],
    &[Value],
    bool,
) -> Result<Vec<Value>, Error>;
type CloneTrackedModel = fn(&(dyn Any + Send + Sync)) -> Result<Box<dyn Any + Send + Sync>, Error>;

#[allow(clippy::result_large_err)]
fn clone_tracked_model<M>(
    object: &(dyn Any + Send + Sync),
) -> Result<Box<dyn Any + Send + Sync>, Error>
where
    M: Model + Clone + 'static,
{
    let original = object.downcast_ref::<M>().ok_or_else(|| {
        Error::Custom("savepoint clone adapter received an incompatible model type".into())
    })?;
    // Capture mapped state before user-defined Clone can touch shared state.
    // External effects and shared interior mutations cannot be rolled back.
    let key = original.primary_key_value();
    let before = [
        original.to_row(),
        original.joined_parent_row().unwrap_or_default(),
    ];
    let candidate = original.clone();
    let cloned_key = candidate.primary_key_value();
    let after = [
        candidate.to_row(),
        candidate.joined_parent_row().unwrap_or_default(),
    ];
    if key.len() != cloned_key.len()
        || !key
            .iter()
            .zip(&cloned_key)
            .all(|(a, b)| same_bound_value(a, b))
        || before.iter().zip(&after).any(|(before, after)| {
            before.len() != after.len()
                || before
                    .iter()
                    .zip(after)
                    .any(|((name, value), (other, cloned))| {
                        name != other || !same_bound_value(value, cloned)
                    })
        })
    {
        return Err(Error::Custom(
            "a model's Clone implementation changed its mapped state while capturing a savepoint"
                .into(),
        ));
    }
    Ok(Box::new(candidate))
}

/// A physical row affected by one pending write. Both rows of a joined model
/// contribute foreign-key dependencies to the same operation.
struct FlushTableRow<'a> {
    object: usize,
    table: &'static str,
    fields: &'static [sqlmodel_core::FieldInfo],
    columns: Cow<'a, [&'static str]>,
    values: Cow<'a, [Value]>,
}

/// A mapped reference can be scalar field metadata or an ORM relationship
/// with a complete composite key. Tables name the owning model or physical row.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct FlushReference {
    child_table: &'static str,
    child_columns: Vec<&'static str>,
    parent_table: &'static str,
    parent_columns: Vec<&'static str>,
}

impl FlushReference {
    fn tuple(
        rows: &[FlushTableRow<'_>],
        object: usize,
        table: &str,
        columns: &[&str],
    ) -> Option<Value> {
        let row = rows
            .iter()
            .find(|row| row.object == object && row.table == table)?;
        let mut values = Vec::with_capacity(columns.len());
        for column in columns {
            // A relationship declared on a joined child may use its parent's
            // columns. Child columns retain precedence for overlapping names.
            let value = row.value(column).or_else(|| {
                rows.iter()
                    .filter(|row| row.object == object)
                    .find_map(|row| row.value(column))
            })?;
            if matches!(value, Value::Null | Value::Default) {
                return None;
            }
            values.push(value.clone());
        }
        (!values.is_empty()).then_some(Value::Array(values))
    }
}

impl FlushTableRow<'_> {
    fn value(&self, column: &str) -> Option<&Value> {
        self.columns
            .iter()
            .position(|name| *name == column)
            .and_then(|index| self.values.get(index))
    }
}

fn plain_flush_identifier(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|character| character == '_' || character.is_alphanumeric())
}

fn flush_table_parts(table: &str) -> Option<(Option<&str>, &str)> {
    let (schema, name) = table
        .split_once('.')
        .map_or((None, table), |(schema, name)| (Some(schema), name));
    (plain_flush_identifier(name) && schema.is_none_or(plain_flush_identifier))
        .then_some((schema, name))
}

/// Resolve a model FK to a tracked physical table without assuming where an
/// unqualified model lives. In particular, SQLite references stay in the owning
/// table's schema; an unqualified owner could be in main or temp.
#[allow(clippy::result_large_err)]
fn resolve_flush_foreign_table(
    dialect: sqlmodel_core::Dialect,
    owner: &'static str,
    reference: &'static str,
    tables: impl IntoIterator<Item = &'static str>,
) -> Result<Option<&'static str>, Error> {
    let same = |left: &str, right: &str| {
        if dialect == sqlmodel_core::Dialect::Sqlite {
            left.eq_ignore_ascii_case(right)
        } else {
            left == right
        }
    };
    let target = flush_table_parts(reference);
    let owner_schema = flush_table_parts(owner).and_then(|(schema, _)| schema);
    let mut resolved = None;
    for table in tables {
        let matches = match (target, flush_table_parts(table)) {
            (Some((declared_schema, name)), Some((candidate_schema, candidate_name))) => {
                let schema = declared_schema.or(owner_schema);
                let same_schema = match (schema, candidate_schema) {
                    (Some(left), Some(right)) => same(left, right),
                    (None, None) => true,
                    _ => false,
                };
                same(name, candidate_name) && same_schema
            }
            // Preserve exact historical spellings of hand-written quoted
            // metadata, but do not guess their namespace by splitting dots.
            _ => reference == table,
        };
        if !matches {
            continue;
        }
        if resolved.is_some_and(|previous| previous != table) {
            return Err(Error::Custom(format!(
                "foreign key from `{owner}` to `{reference}` matches multiple tracked table spellings; use consistent physical table names"
            )));
        }
        resolved = Some(table);
    }
    Ok(resolved)
}

#[derive(Default)]
struct PreDeleteSaves {
    inserts: Vec<ObjectKey>,
    updates: Vec<ObjectKey>,
    snapshots: HashMap<ObjectKey, RowSnapshot>,
}

/// Matches established in the referenced parent's SQL domain. A child's
/// stored spelling is not an identity: foreign keys can use the parent's
/// collation and affinity even when the child column has different settings.
#[derive(Default)]
struct FlushReferenceMatches {
    deleted: HashSet<usize>,
    inserts: HashMap<usize, Vec<usize>>,
    unresolved_inserts: Vec<(usize, String)>,
}

fn flush_reference_field(
    tracked: &TrackedObject,
    table: &str,
    column: &str,
) -> Option<(&'static str, &'static sqlmodel_core::FieldInfo)> {
    let parent = tracked
        .inheritance
        .parent
        .filter(|_| tracked.inheritance.strategy.requires_join())
        .zip(tracked.inheritance.parent_fields_fn);
    if table == tracked.table_name
        && let Some(field) = tracked
            .fields
            .iter()
            .find(|field| field.column_name == column && !field.computed)
    {
        return Some((tracked.table_name, field));
    }
    let (parent_table, fields) = parent?;
    if table != tracked.table_name && table != parent_table {
        return None;
    }
    fields()
        .iter()
        .find(|field| field.column_name == column && !field.computed)
        .map(|field| (parent_table, field))
}

/// The typed lookup keeps inherited projections, subtype predicates, physical
/// namespaces and the complete stored primary key. Pending parents use a
/// zero-row projection only to retain catalog types and collations.
#[allow(clippy::result_large_err)]
fn flush_reference_source(
    tracked: &TrackedObject,
    reference: &FlushReference,
    dialect: sqlmodel_core::Dialect,
    pending: bool,
) -> Result<InheritedRelationshipSource, Error> {
    if tracked.pk_columns.is_empty()
        || tracked.pk_columns.len() != tracked.pk_values.len()
        || (!pending
            && tracked
                .pk_values
                .iter()
                .any(|value| matches!(value, Value::Null | Value::Default)))
    {
        return Err(Error::Custom(
            "native flush dependency lookup requires the parent's complete primary key".into(),
        ));
    }
    let nulls;
    let primary_key = if pending {
        nulls = vec![Value::Null; tracked.pk_columns.len()];
        &nulls
    } else {
        &tracked.pk_values
    };
    let (mut sql, params) = (tracked.snapshot_query)(dialect, primary_key);
    // MySQL requires the lock inside the derived source. Locking just the
    // outer SELECT does not protect rows read by a nested subquery.
    if !pending && dialect != sqlmodel_core::Dialect::Sqlite {
        sql.push_str(" FOR UPDATE");
    }
    let alias = dialect.quote_identifier("__sqlmodel_related");
    let joined =
        tracked.inheritance.strategy.requires_join() && tracked.inheritance.parent.is_some();
    let mut columns = Vec::with_capacity(reference.parent_columns.len());
    for column in &reference.parent_columns {
        let (table, _) = flush_reference_field(tracked, reference.parent_table, column)
            .ok_or_else(|| {
                Error::Custom(format!(
                    "native flush dependency lookup cannot resolve {}.{column}",
                    reference.parent_table,
                ))
            })?;
        let name = if joined {
            format!("{table}__{column}")
        } else {
            (*column).to_string()
        };
        columns.push((
            *column,
            format!("{alias}.{}", dialect.quote_identifier(&name)),
        ));
    }
    Ok(InheritedRelationshipSource {
        from: format!("({sql}) AS {alias}"),
        projection: Vec::new(),
        columns,
        params: params.into_owned(),
    })
}

fn flush_reference_has_exact_integer_domain(
    tracked: &TrackedObject,
    reference: &FlushReference,
) -> bool {
    reference.parent_columns.iter().all(|column| {
        flush_reference_field(tracked, reference.parent_table, column).is_some_and(|(_, field)| {
            field.sql_type_override.is_none()
                && matches!(
                    field.sql_type,
                    sqlmodel_core::SqlType::TinyInt
                        | sqlmodel_core::SqlType::SmallInt
                        | sqlmodel_core::SqlType::Integer
                        | sqlmodel_core::SqlType::BigInt
                )
        })
    })
}

fn flush_pending_reference_domain_supported(
    tracked: &TrackedObject,
    reference: &FlushReference,
    keys: &[Value],
) -> bool {
    reference
        .parent_columns
        .iter()
        .enumerate()
        .all(|(index, column)| {
            let Some((_, field)) = flush_reference_field(tracked, reference.parent_table, column)
            else {
                return false;
            };
            field.sql_type_override.is_none()
                && keys.iter().all(|key| {
                    let Value::Array(values) = key else {
                        return false;
                    };
                    values.len() == reference.parent_columns.len()
                        && values.get(index).is_some_and(|value| {
                            matches!(
                                (&field.sql_type, value),
                                (
                                    sqlmodel_core::SqlType::Text
                                        | sqlmodel_core::SqlType::VarChar(_),
                                    Value::Text(_),
                                ) | (
                                    sqlmodel_core::SqlType::TinyInt
                                        | sqlmodel_core::SqlType::SmallInt
                                        | sqlmodel_core::SqlType::Integer
                                        | sqlmodel_core::SqlType::BigInt,
                                    Value::TinyInt(_)
                                        | Value::SmallInt(_)
                                        | Value::Int(_)
                                        | Value::BigInt(_),
                                )
                            )
                        })
                })
        })
}

fn tracked_parent_row<M: Model + 'static>(tracked: &TrackedObject) -> Option<ModelRow> {
    tracked.object.downcast_ref::<M>()?.joined_parent_row()
}

#[allow(clippy::result_large_err)]
fn normalize_tracked_key<M: Model + Clone + 'static>(
    tracked: &TrackedObject,
    dialect: sqlmodel_core::Dialect,
    columns: &[&str],
    values: &[Value],
    parent: bool,
) -> Result<Vec<Value>, Error> {
    let invalid = || {
        Error::Custom(format!(
            "cannot normalize the complete tracked primary key of {} before a joined cascade",
            M::TABLE_NAME
        ))
    };
    if columns.len() != values.len() || columns.len() != M::PRIMARY_KEY.len() {
        return Err(invalid());
    }
    let same = |left: &str, right: &str| match dialect {
        sqlmodel_core::Dialect::Postgres => left == right,
        _ => left.eq_ignore_ascii_case(right),
    };
    let mut model = tracked
        .object
        .downcast_ref::<M>()
        .ok_or_else(invalid)?
        .clone();
    for (column, value) in columns.iter().zip(values) {
        let column = M::PRIMARY_KEY
            .iter()
            .find(|key| same(key, column))
            .ok_or_else(invalid)?;
        model.set_primary_key(column, value.clone())?;
    }
    let row = if parent {
        model.joined_parent_row().ok_or_else(invalid)?
    } else {
        M::PRIMARY_KEY
            .iter()
            .copied()
            .zip(model.primary_key_value())
            .collect()
    };
    columns
        .iter()
        .map(|column| {
            row.iter()
                .find(|(name, _)| same(name, column))
                .map(|(_, value)| value.clone())
                .ok_or_else(invalid)
        })
        .collect()
}

fn key_needs_model_conversion(stored: &Value, raw: &Value) -> bool {
    if stored.as_i64().is_some() && raw.as_i64().is_some() {
        return false;
    }
    match (stored, raw) {
        (Value::Float(_) | Value::Double(_), Value::Float(_) | Value::Double(_)) => false,
        (Value::Array(stored), Value::Array(raw)) => {
            stored.len() == raw.len()
                && stored
                    .iter()
                    .zip(raw)
                    .any(|(stored, raw)| key_needs_model_conversion(stored, raw))
        }
        _ => std::mem::discriminant(stored) != std::mem::discriminant(raw),
    }
}

// Child columns retain their original positions for dependency and cascade
// planning. Rollback snapshots also carry the parent's values in field order.
#[derive(Clone, Debug)]
struct RowSnapshot(Vec<Value>);

impl std::ops::Deref for RowSnapshot {
    type Target = [Value];

    fn deref(&self) -> &[Value] {
        &self.0
    }
}

impl PartialEq for RowSnapshot {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len()
            && self
                .iter()
                .zip(other.iter())
                .all(|(left, right)| same_bound_value(left, right))
    }
}

fn snapshot_values(values: &[Value], parent: Option<&[(&str, Value)]>) -> RowSnapshot {
    RowSnapshot(
        values
            .iter()
            .chain(parent.unwrap_or_default().iter().map(|(_, value)| value))
            .cloned()
            .collect(),
    )
}

#[allow(clippy::result_large_err)]
fn snapshot_model_row<M: Model>(row: &sqlmodel_core::Row) -> Result<RowSnapshot, Error> {
    let model = M::from_row(row)?;
    let values: Vec<_> = model.to_row().into_iter().map(|(_, value)| value).collect();
    Ok(snapshot_values(
        &values,
        model.joined_parent_row().as_deref(),
    ))
}

/// Use the same subtype filtering and row aliases as a typed SELECT. Plain
/// models can reuse the caller's key bindings without allocating a new tuple.
fn model_lookup_query<M: Model>(
    dialect: sqlmodel_core::Dialect,
    pk_values: &[Value],
) -> (String, Cow<'_, [Value]>) {
    let inheritance = M::inheritance();
    if (inheritance.strategy.requires_join() && inheritance.parent.is_some())
        || (inheritance.discriminator_column.is_some() && inheritance.discriminator_value.is_some())
    {
        let mut query = sqlmodel_query::Select::<M>::new().limit(1);
        for (column, value) in M::PRIMARY_KEY.iter().zip(pk_values) {
            // The typed projection retains its physical table reference. A
            // schema-qualified model name is not one literal SQL alias.
            query = query.filter(
                sqlmodel_query::Expr::table_column(M::TABLE_NAME, *column).eq(value.clone()),
            );
        }
        let (sql, params) = query.build_with_dialect(dialect);
        return (sql, Cow::Owned(params));
    }

    let predicates: Vec<_> = M::PRIMARY_KEY
        .iter()
        .enumerate()
        .map(|(index, column)| {
            format!(
                "{} = {}",
                dialect.quote_identifier(column),
                dialect.placeholder(index + 1)
            )
        })
        .collect();
    let sql = format!(
        "SELECT * FROM {} WHERE {} LIMIT 1",
        dialect.quote_table(M::TABLE_NAME),
        predicates.join(" AND ")
    );
    (sql, Cow::Borrowed(pk_values))
}

/// Build one portable relationship lookup without losing tuple correlation.
/// Keys have already been normalized to the model's primary-key order. An
/// array is a tuple only when the primary key contains multiple columns.
#[allow(clippy::result_large_err)]
fn build_lazy_batch_select(
    dialect: sqlmodel_core::Dialect,
    table_name: &str,
    pk_columns: &[&str],
    keys: &[Value],
) -> Result<(String, Vec<Value>), Error> {
    build_relationship_batch_select(dialect, table_name, pk_columns, keys, &[])
}

#[allow(clippy::result_large_err)]
fn build_relationship_batch_select(
    dialect: sqlmodel_core::Dialect,
    table_name: &str,
    pk_columns: &[&str],
    keys: &[Value],
    aliases: &[String],
) -> Result<(String, Vec<Value>), Error> {
    let table = dialect.quote_table(table_name);
    let columns: Vec<_> = pk_columns
        .iter()
        .map(|column| {
            let column = dialect.quote_identifier(column);
            if aliases.is_empty() {
                column
            } else {
                format!("{table}.{column}")
            }
        })
        .collect();
    let (predicate, params) = relationship_batch_predicate(dialect, table_name, &columns, keys, 0)?;
    let mut projection = "*".to_string();
    for (column, alias) in columns.iter().zip(aliases) {
        projection.push_str(&format!(
            ", {column} AS {}",
            dialect.quote_identifier(alias)
        ));
    }
    Ok((
        format!("SELECT {projection} FROM {table} WHERE {predicate}"),
        params,
    ))
}

/// Preserve typed SELECT joins, subtype predicates and hydration aliases when
/// a relationship targets an inherited model. Link/FK predicates are applied
/// outside this complete projection instead of selecting a physical child row.
struct InheritedRelationshipSource {
    from: String,
    projection: Vec<String>,
    columns: Vec<(&'static str, String)>,
    params: Vec<Value>,
}

impl InheritedRelationshipSource {
    #[allow(clippy::result_large_err)]
    fn for_model<M: Model>(dialect: sqlmodel_core::Dialect) -> Result<Option<Self>, Error> {
        let inheritance = M::inheritance();
        let joined = inheritance.strategy.requires_join() && inheritance.parent.is_some();
        if !joined
            && !(inheritance.discriminator_column.is_some()
                && inheritance.discriminator_value.is_some())
        {
            return Ok(None);
        }
        let parent = if joined {
            match (inheritance.parent, inheritance.parent_fields_fn) {
                (Some(table), Some(fields))
                    if table != M::TABLE_NAME && !M::PRIMARY_KEY.is_empty() =>
                {
                    Some((table, fields()))
                }
                _ => {
                    return Err(Error::Custom(
                        "joined relationship targets require distinct parent/child tables, parent fields and a primary key".into(),
                    ));
                }
            }
        } else {
            None
        };
        let alias = dialect.quote_identifier("__sqlmodel_related");
        let mut projection = Vec::new();
        let mut columns = Vec::new();
        let mut names: Vec<String> = Vec::new();
        for (table, fields) in std::iter::once((M::TABLE_NAME, M::fields())).chain(parent) {
            // Model metadata includes computed Rust fields, but SELECT and
            // the derived table contain only stored database columns.
            for field in fields.iter().filter(|field| !field.computed) {
                let name = if joined {
                    format!("{table}__{}", field.column_name)
                } else {
                    field.column_name.to_string()
                };
                if names.iter().any(|previous| {
                    if dialect == sqlmodel_core::Dialect::Postgres {
                        previous == &name
                    } else {
                        previous.eq_ignore_ascii_case(&name)
                    }
                }) {
                    return Err(Error::Custom(
                        "inherited relationship projection has ambiguous column aliases".into(),
                    ));
                }
                let expression = format!("{alias}.{}", dialect.quote_identifier(&name));
                names.push(name);
                projection.push(expression.clone());
                columns.push((field.column_name, expression));
            }
        }
        if projection.is_empty() {
            return Err(Error::Custom(
                "inherited relationship targets require mapped fields".into(),
            ));
        }
        let (sql, params) = sqlmodel_query::Select::<M>::new().build_with_dialect(dialect);
        Ok(Some(Self {
            from: format!("({sql}) AS {alias}"),
            projection,
            columns,
            params,
        }))
    }

    #[allow(clippy::result_large_err)]
    fn column(&self, name: &str) -> Result<String, Error> {
        self.columns
            .iter()
            .find(|(column, _)| *column == name)
            .map(|(_, expression)| expression.clone())
            .ok_or_else(|| {
                Error::Custom(format!(
                    "inherited relationship target has no mapped column {name}"
                ))
            })
    }

    #[allow(clippy::result_large_err)]
    fn batch_select(
        &self,
        dialect: sqlmodel_core::Dialect,
        table_name: &str,
        key_columns: &[&str],
        keys: &[Value],
        aliases: &[String],
    ) -> Result<(String, Vec<Value>), Error> {
        let columns = key_columns
            .iter()
            .map(|name| self.column(name))
            .collect::<Result<Vec<_>, _>>()?;
        let (predicate, bindings) =
            relationship_batch_predicate(dialect, table_name, &columns, keys, self.params.len())?;
        let mut projection = self.projection.clone();
        projection.extend(
            columns
                .iter()
                .zip(aliases)
                .map(|(column, alias)| format!("{column} AS {}", dialect.quote_identifier(alias))),
        );
        let mut params = self.params.clone();
        params.extend(bindings);
        Ok((
            format!(
                "SELECT {} FROM {} WHERE {predicate}",
                projection.join(", "),
                self.from
            ),
            params,
        ))
    }
}

/// Associate database matches with their requested tuples, retaining native
/// column collation and parameter type inference. Only integer request indices
/// enter the derived table; every bound key is compared directly to its target
/// column instead of acquiring a new type/collation in a UNION of parameters.
#[allow(clippy::result_large_err)]
fn build_alternate_batch_select(
    dialect: sqlmodel_core::Dialect,
    table_name: &str,
    columns: &[&str],
    keys: &[Value],
    inherited: Option<&InheritedRelationshipSource>,
    first_index: usize,
    result_alias: &str,
) -> Result<(String, Vec<Value>), Error> {
    let related = dialect.quote_identifier("__sqlmodel_related");
    let (from, projection, columns, mut params) = if let Some(source) = inherited {
        (
            source.from.clone(),
            source.projection.join(", "),
            columns
                .iter()
                .map(|column| source.column(column))
                .collect::<Result<Vec<_>, _>>()?,
            source.params.clone(),
        )
    } else {
        (
            format!("{} AS {related}", dialect.quote_table(table_name)),
            format!("{related}.*"),
            columns
                .iter()
                .map(|column| format!("{related}.{}", dialect.quote_identifier(column)))
                .collect(),
            Vec::new(),
        )
    };
    let (join, index, bindings) = indexed_relationship_requests(
        dialect,
        table_name,
        &columns,
        keys,
        params.len(),
        first_index,
    )?;
    params.extend(bindings);
    Ok((
        format!(
            "SELECT {projection}, {index} AS {} FROM {from} {join}",
            dialect.quote_identifier(result_alias),
        ),
        params,
    ))
}

/// Preserve the database's association between each request and every matching
/// row. Comparing a returned key in Rust loses column collation and coercion.
#[allow(clippy::result_large_err)]
fn indexed_relationship_requests(
    dialect: sqlmodel_core::Dialect,
    table_name: &str,
    columns: &[String],
    keys: &[Value],
    offset: usize,
    first_index: usize,
) -> Result<(String, String, Vec<Value>), Error> {
    if keys.is_empty() || keys.len() > 500 {
        return Err(Error::Custom(
            "indexed relationship lookup requires between 1 and 500 request tuples".into(),
        ));
    }
    let requests = dialect.quote_identifier("__sqlmodel_requests");
    let slot = dialect.quote_identifier("lookup_index");
    let index_expression = format!("{requests}.{slot}");
    let mut params = Vec::new();
    let mut indexes = Vec::with_capacity(keys.len());
    let mut predicates = Vec::with_capacity(keys.len());
    for (index, key) in keys.iter().enumerate() {
        let index = first_index
            .checked_add(index)
            .and_then(|index| i64::try_from(index).ok())
            .ok_or_else(|| Error::Custom("relationship lookup index is out of range".into()))?;
        indexes.push(format!("SELECT {index} AS {slot}"));
        let (predicate, bindings) = relationship_batch_predicate(
            dialect,
            table_name,
            columns,
            std::slice::from_ref(key),
            offset + params.len(),
        )?;
        predicates.push(format!("({index_expression} = {index} AND {predicate})"));
        params.extend(bindings);
    }
    Ok((
        format!(
            "JOIN ({}) AS {requests} ON {}",
            indexes.join(" UNION ALL "),
            predicates.join(" OR "),
        ),
        index_expression,
        params,
    ))
}

/// Extract a pending model's current lookup tuple, including joined parent
/// fields. Unset/default values cannot identify an unflushed related object.
#[allow(clippy::result_large_err)]
fn model_relationship_value<M: Model>(model: &M, columns: &[&str]) -> Result<Option<Value>, Error> {
    let row = model.to_row();
    let parent = model.joined_parent_row().unwrap_or_default();
    let mut values = Vec::with_capacity(columns.len());
    for column in columns {
        let value = row
            .iter()
            .chain(&parent)
            .find(|(name, _)| name == column)
            .map(|(_, value)| value)
            .ok_or_else(|| {
                Error::Custom(format!(
                    "relationship target {} omitted mapped lookup column {column}",
                    M::TABLE_NAME
                ))
            })?;
        if matches!(value, Value::Null | Value::Default) {
            return Ok(None);
        }
        values.push(value.clone());
    }
    Ok(Some(if values.len() == 1 {
        values.pop().expect("one lookup value")
    } else {
        Value::Array(values)
    }))
}

#[derive(Debug, PartialEq, Eq)]
struct ManyToManyMapping {
    /// Empty retains the caller-supplied parent key for the legacy APIs.
    local: Vec<&'static str>,
    remote: Vec<&'static str>,
}

#[allow(clippy::result_large_err)]
fn many_to_many_mapping<P: Model, Child: Model>(
    related: &sqlmodel_core::RelatedMany<Child>,
    link: &sqlmodel_core::LinkTableInfo,
    dialect: sqlmodel_core::Dialect,
) -> Result<ManyToManyMapping, Error> {
    if Child::PRIMARY_KEY.is_empty() {
        return Err(Error::Custom(
            "many-to-many targets require a primary-key identity".into(),
        ));
    }
    if link.table_name.is_empty() {
        return Err(Error::Custom(
            "many-to-many link table must have a name".into(),
        ));
    }
    for columns in [link.local_cols(), link.remote_cols()] {
        if columns.is_empty()
            || columns.iter().enumerate().any(|(index, column)| {
                column.is_empty()
                    || columns[..index].iter().any(|previous| {
                        if dialect == sqlmodel_core::Dialect::Postgres {
                            previous == column
                        } else {
                            previous.eq_ignore_ascii_case(column)
                        }
                    })
            })
        {
            return Err(Error::Custom(
                "link-table key columns must be nonempty and distinct".into(),
            ));
        }
    }
    if related
        .link_table()
        .is_some_and(|configured| configured != link)
    {
        return Err(Error::Custom(
            "collection and supplied link-table mappings disagree".into(),
        ));
    }

    let make_mapping = |local: &[&str], remote: &[&str]| -> Result<ManyToManyMapping, Error> {
        let local = if local.is_empty() {
            Vec::new()
        } else {
            relationship_key_columns::<P>(local, dialect)?
        };
        let remote = relationship_key_columns::<Child>(
            if remote.is_empty() {
                Child::PRIMARY_KEY
            } else {
                remote
            },
            dialect,
        )?;
        if (!local.is_empty() && local.len() != link.local_cols().len())
            || remote.len() != link.remote_cols().len()
        {
            return Err(Error::Custom(
                "model-side and link-table key columns must have matching arity".into(),
            ));
        }
        Ok(ManyToManyMapping { local, remote })
    };

    // Derived rows carry their field's mapping. For manually constructed or
    // deserialized collections, use matching static metadata only if it names
    // one unambiguous mapping; an accessor alone cannot identify a field name.
    if !related.local_columns().is_empty() || !related.link_remote_columns().is_empty() {
        return make_mapping(related.local_columns(), related.link_remote_columns());
    }
    let mut mapping = None;
    for relationship in P::RELATIONSHIPS.iter().filter(|relationship| {
        relationship.kind == sqlmodel_core::RelationshipKind::ManyToMany
            && relationship.related_table == Child::TABLE_NAME
            && relationship.link_table.as_ref() == Some(link)
    }) {
        let candidate = make_mapping(
            relationship.local_key_cols(),
            relationship.remote_key_cols(),
        )?;
        if mapping
            .as_ref()
            .is_some_and(|previous| previous != &candidate)
        {
            return Err(Error::Custom(
                "ambiguous many-to-many mapping; construct the collection with explicit link-table keys".into(),
            ));
        }
        mapping = Some(candidate);
    }
    match mapping {
        Some(mapping) => Ok(mapping),
        None => make_mapping(&[], &[]),
    }
}

/// Update only a known-complete inverse view. An unloaded collection must stay
/// unloaded; treating one assigned child as its complete contents would hide
/// other database members. These are cache changes, not link-table writes.
#[allow(clippy::result_large_err)]
fn sync_loaded_inverse<Child: Model + Clone + 'static>(
    related: &mut sqlmodel_core::RelatedMany<Child>,
    child: &Child,
    include: bool,
) -> Result<(), Error> {
    if related.is_many_to_many() {
        return Err(Error::Custom(
            "to-one synchronization requires a one-to-many inverse collection".into(),
        ));
    }
    let Some(loaded) = related.get() else {
        return Ok(());
    };
    if !include && loaded.is_empty() {
        return Ok(());
    }
    let key = ObjectKey::try_from_pk::<Child>(&child.primary_key_value()).map_err(|error| {
        Error::Custom(format!(
            "cannot synchronize a loaded inverse collection without a complete child identity; flush a generated-key child and retrieve its tracked clone first: {error}"
        ))
    })?;
    let mut children = Vec::with_capacity(loaded.len() + usize::from(include));
    let mut replaced = false;
    for member in loaded {
        if ObjectKey::try_from_pk::<Child>(&member.primary_key_value()).ok() == Some(key) {
            if include && !replaced {
                children.push(child.clone());
                replaced = true;
            }
        } else {
            // Other pending generated children have no complete identity yet.
            // They cannot equal this complete key and retain their own entries.
            children.push(member.clone());
        }
    }
    if include && !replaced {
        children.push(child.clone());
    }
    related.reset();
    let _ = related.set_loaded(children);
    Ok(())
}

/// Only declared integer columns with integer parameters have the same exact
/// identity representation before and after a database comparison. Text,
/// arrays, decimals, missing metadata and explicit SQL overrides need indexed
/// database matches even when the relationship references the primary key.
fn relationship_lookup_has_exact_integer_identity<M: Model>(
    lookup: &RelationshipLookup<M>,
) -> bool {
    lookup.is_primary_key()
        && relationship_columns_are_integer::<M>(lookup.columns())
        && lookup.values().iter().all(|value| {
            matches!(
                value,
                Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_)
            )
        })
}

fn is_plain_integer_field(field: &sqlmodel_core::FieldInfo) -> bool {
    use sqlmodel_core::SqlType;
    field.sql_type_override.is_none()
        && matches!(
            field.sql_type,
            SqlType::TinyInt | SqlType::SmallInt | SqlType::Integer | SqlType::BigInt
        )
}

fn relationship_columns_are_integer<M: Model>(columns: &[&str]) -> bool {
    let parent = M::inheritance()
        .parent_fields_fn
        .map_or(&[][..], |fields| fields());
    !columns.is_empty()
        && columns.iter().all(|column| {
            M::fields()
                .iter()
                .chain(parent)
                .find(|field| field.column_name == *column)
                .is_some_and(is_plain_integer_field)
        })
}

/// A compact collection IN query is sufficient only when both the mapped
/// columns and every parameter use the same exact integer identity domain.
fn relationship_columns_have_exact_integer_identity<M: Model>(
    columns: &[&str],
    keys: &[Value],
) -> bool {
    relationship_columns_are_integer::<M>(columns)
        && !keys.is_empty()
        && (0..columns.len()).all(|index| {
            keys.iter().all(|key| {
                let value = if columns.len() == 1 {
                    Some(key)
                } else if let Value::Array(values) = key {
                    values.get(index).filter(|_| values.len() == columns.len())
                } else {
                    None
                };
                matches!(
                    value,
                    Some(Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_))
                )
            })
        })
}

/// SQL comparisons against text can change meaning when one parameter is
/// numeric (notably in MySQL). A stored row is an equality witness only for
/// compatible parameter domains; integer widths share one exact domain.
fn relationship_keys_share_parameter_domains(left: &Value, right: &Value) -> bool {
    let integer = |value: &Value| {
        matches!(
            value,
            Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_)
        )
    };
    match (left, right) {
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| relationship_keys_share_parameter_domains(left, right))
        }
        (left, right) if integer(left) && integer(right) => true,
        (left, right) => std::mem::discriminant(left) == std::mem::discriminant(right),
    }
}

/// Typed derived tables preserve text collation, but do not reliably reproduce
/// SQLite numeric affinity or arbitrary SQL casts. Only these concrete domains
/// can compare pending values without a stored equality-class representative.
fn relationship_pending_comparison_supported<M: Model>(columns: &[&str], keys: &[Value]) -> bool {
    use sqlmodel_core::SqlType;

    if keys.is_empty() {
        return false;
    }
    let parent = M::inheritance()
        .parent_fields_fn
        .map_or(&[][..], |fields| fields());
    let mut has_text = false;
    for (index, column) in columns.iter().enumerate() {
        let Some(field) = M::fields()
            .iter()
            .chain(parent)
            .find(|field| field.column_name == *column)
        else {
            return false;
        };
        if field.sql_type_override.is_some() {
            return false;
        }
        let text = matches!(field.sql_type, SqlType::Text | SqlType::VarChar(_));
        let integer = matches!(
            field.sql_type,
            SqlType::TinyInt | SqlType::SmallInt | SqlType::Integer | SqlType::BigInt
        );
        if !text && !integer {
            return false;
        }
        has_text |= text;
        for key in keys {
            let value = if columns.len() == 1 {
                key
            } else if let Value::Array(values) = key {
                let Some(value) = values.get(index).filter(|_| values.len() == columns.len())
                else {
                    return false;
                };
                value
            } else {
                return false;
            };
            if !(text && matches!(value, Value::Text(_))
                || integer
                    && matches!(
                        value,
                        Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_)
                    ))
            {
                return false;
            }
        }
    }
    has_text
}

/// Compare concrete text/integer tuples using the mapped column collations.
/// Zero-row catalog projections establish each derived column's native type;
/// unsupported coercion domains are excluded by the caller before dispatch.
#[allow(clippy::result_large_err)]
fn build_pending_relationship_comparison(
    dialect: sqlmodel_core::Dialect,
    table_name: &str,
    columns: &[&str],
    requests: &[(usize, &Value)],
    probes: &[(usize, &Value)],
    inherited: Option<&InheritedRelationshipSource>,
) -> Result<(String, Vec<Value>), Error> {
    if columns.is_empty()
        || requests.is_empty()
        || probes.is_empty()
        || requests.len() > 499
        || probes.len() > 499
    {
        return Err(Error::Custom(
            "pending relationship comparison requires complete batches of at most 499 tuples"
                .into(),
        ));
    }
    let related = dialect.quote_identifier("__sqlmodel_related");
    let (source, columns, source_params) = if let Some(source) = inherited {
        (
            source.from.clone(),
            columns
                .iter()
                .map(|column| source.column(column))
                .collect::<Result<Vec<_>, _>>()?,
            source.params.clone(),
        )
    } else {
        (
            format!("{} AS {related}", dialect.quote_table(table_name)),
            columns
                .iter()
                .map(|column| format!("{related}.{}", dialect.quote_identifier(column)))
                .collect(),
            Vec::new(),
        )
    };
    let slot = dialect.quote_identifier("lookup_index");
    let aliases: Vec<_> = (0..columns.len())
        .map(|index| dialect.quote_identifier(&format!("lookup_key_{index}")))
        .collect();
    let mut params = Vec::new();
    let mut relations = Vec::new();
    for tuples in [probes, requests] {
        if dialect == sqlmodel_core::Dialect::Mysql || params.is_empty() {
            // Numbered source bindings can be reused; MySQL needs the second
            // seed's bindings after the first relation's tuple parameters.
            params.extend(source_params.iter().cloned());
        }
        let mut seed = vec![format!("-1 AS {slot}")];
        seed.extend(
            columns
                .iter()
                .zip(&aliases)
                .map(|(column, alias)| format!("{column} AS {alias}")),
        );
        let mut arms = vec![format!(
            "SELECT {} FROM {source} WHERE 1 = 0",
            seed.join(", ")
        )];
        for (index, key) in tuples {
            let index = i64::try_from(*index)
                .map_err(|_| Error::Custom("relationship lookup index is out of range".into()))?;
            let values = if columns.len() == 1 {
                std::slice::from_ref(*key)
            } else if let Value::Array(values) = key {
                values.as_slice()
            } else {
                return Err(Error::Custom(
                    "pending relationship comparison requires complete tuples".into(),
                ));
            };
            if values.len() != columns.len()
                || values
                    .iter()
                    .any(|value| matches!(value, Value::Null | Value::Default))
            {
                return Err(Error::Custom(
                    "pending relationship comparison tuple has the wrong arity".into(),
                ));
            }
            let mut projection = vec![format!("{index} AS {slot}")];
            for (value, alias) in values.iter().zip(&aliases) {
                params.push(value.clone());
                projection.push(format!("{} AS {alias}", dialect.placeholder(params.len())));
            }
            arms.push(format!("SELECT {}", projection.join(", ")));
        }
        relations.push(arms.join(" UNION ALL "));
    }
    let local = dialect.quote_identifier("__sqlmodel_pending");
    let requested = dialect.quote_identifier("__sqlmodel_requested");
    let predicate = aliases
        .iter()
        .map(|column| format!("{local}.{column} = {requested}.{column}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    Ok((
        format!(
            "SELECT {requested}.{slot} AS {}, {local}.{slot} AS {} FROM ({}) AS {local} JOIN ({}) AS {requested} ON {predicate}",
            dialect.quote_identifier("__sqlmodel_request_index"),
            dialect.quote_identifier("__sqlmodel_probe_index"),
            relations[0],
            relations[1],
        ),
        params,
    ))
}

#[derive(Default)]
struct PendingRelationshipComparisons {
    requested_count: usize,
    probes: HashSet<usize>,
    matching: HashMap<usize, HashSet<usize>>,
    collection: bool,
}

impl PendingRelationshipComparisons {
    fn matches(&self, request: usize, probe: usize) -> Option<bool> {
        (request < self.requested_count && self.probes.contains(&probe)).then(|| {
            self.matching
                .get(&request)
                .is_some_and(|matches| matches.contains(&probe))
        })
    }
}

/// A differing integer/UUID component proves two complete tuples cannot alias.
/// Other SQL domains may coerce, round, pad or collate unequal Rust values, so
/// only the database can establish their equality when no exact match exists.
fn relationship_keys_provably_distinct<M: Model>(
    columns: &[&str],
    left: &Value,
    right: &Value,
) -> bool {
    use sqlmodel_core::SqlType;

    let (left, right) = if columns.len() == 1 {
        (std::slice::from_ref(left), std::slice::from_ref(right))
    } else if let (Value::Array(left), Value::Array(right)) = (left, right) {
        (left.as_slice(), right.as_slice())
    } else {
        return false;
    };
    let parent = M::inheritance()
        .parent_fields_fn
        .map_or(&[][..], |fields| fields());
    columns
        .iter()
        .zip(left.iter().zip(right))
        .any(|(column, (left, right))| {
            let Some(field) = M::fields()
                .iter()
                .chain(parent)
                .find(|field| field.column_name == *column)
            else {
                return false;
            };
            if field.sql_type_override.is_some() {
                return false;
            }
            match (&field.sql_type, left, right) {
                (
                    SqlType::TinyInt | SqlType::SmallInt | SqlType::Integer | SqlType::BigInt,
                    left,
                    right,
                ) => left
                    .as_i64()
                    .zip(right.as_i64())
                    .is_some_and(|(left, right)| left != right),
                (SqlType::Boolean, Value::Bool(left), Value::Bool(right)) => left != right,
                (SqlType::Uuid, Value::Uuid(left), Value::Uuid(right)) => left != right,
                _ => false,
            }
        })
}

#[allow(clippy::result_large_err)]
fn record_relationship_match(
    matches: &mut [Option<ObjectKey>],
    index: usize,
    key: ObjectKey,
    table: &str,
    columns: &[&str],
) -> Result<(), Error> {
    if let Some(previous) = matches[index]
        && previous != key
    {
        return Err(Error::Custom(format!(
            "ambiguous to-one relationship to {table} through {columns:?}: multiple identities match the same lookup"
        )));
    }
    matches[index] = Some(key);
    Ok(())
}

#[allow(clippy::result_large_err)]
fn relationship_batch_capacity(
    dialect: sqlmodel_core::Dialect,
    width: usize,
    reserved_bindings: usize,
    max_batch_keys: usize,
) -> Result<usize, Error> {
    let bindings = match dialect {
        sqlmodel_core::Dialect::Sqlite => 32_766,
        _ => usize::from(u16::MAX),
    };
    let capacity = bindings
        .checked_sub(reserved_bindings)
        .and_then(|available| available.checked_div(width))
        .map(|capacity| {
            let capacity = if width == 1 {
                capacity
            } else {
                capacity.min(500)
            };
            capacity.min(max_batch_keys)
        })
        .filter(|capacity| *capacity > 0);
    capacity.ok_or_else(|| {
        Error::Custom(
            "relationship lookup needs a complete key within the statement bind limit".into(),
        )
    })
}

#[allow(clippy::result_large_err)]
fn relationship_batch_predicate(
    dialect: sqlmodel_core::Dialect,
    table_name: &str,
    columns: &[String],
    keys: &[Value],
    offset: usize,
) -> Result<(String, Vec<Value>), Error> {
    if columns.is_empty() || keys.is_empty() {
        return Err(Error::Custom(format!(
            "batch relationship lookup on {table_name} requires primary-key columns and values"
        )));
    }

    let mut params = Vec::new();
    let mut predicates = Vec::with_capacity(keys.len());
    for key in keys {
        let values = if columns.len() == 1 {
            std::slice::from_ref(key)
        } else if let Value::Array(values) = key {
            values.as_slice()
        } else {
            return Err(Error::Custom(format!(
                "batch relationship lookup on {table_name} requires complete composite key tuples"
            )));
        };
        if values.len() != columns.len()
            || values
                .iter()
                .any(|value| matches!(value, Value::Null | Value::Default))
        {
            return Err(Error::Custom(format!(
                "batch relationship lookup on {table_name} requires {} concrete primary-key values per tuple",
                columns.len()
            )));
        }

        let mut components = Vec::with_capacity(columns.len());
        for (column, value) in columns.iter().zip(values) {
            params.push(value.clone());
            let placeholder = dialect.placeholder(offset + params.len());
            if columns.len() == 1 {
                components.push(placeholder);
            } else {
                components.push(format!("{column} = {placeholder}"));
            }
        }
        predicates.push(if columns.len() == 1 {
            components.join("")
        } else {
            format!("({})", components.join(" AND "))
        });
    }

    let predicate = if let [column] = columns {
        format!("{column} IN ({})", predicates.join(", "))
    } else {
        predicates.join(" OR ")
    };
    Ok((predicate, params))
}

fn lookup_index_alias<M: Model>(
    dialect: sqlmodel_core::Dialect,
    inherited: Option<&InheritedRelationshipSource>,
) -> String {
    let mut alias = collection_parent_alias::<M>("__sqlmodel_lookup_index".into());
    while inherited.is_some_and(|source| {
        let expression = format!(
            "{}.{}",
            dialect.quote_identifier("__sqlmodel_related"),
            dialect.quote_identifier(&alias)
        );
        source.projection.iter().any(|column| column.eq_ignore_ascii_case(&expression))
    }) {
        alias.push('_');
    }
    alias
}

fn collection_parent_alias<M: Model>(mut alias: String) -> String {
    while M::fields()
        .iter()
        .any(|field| field.column_name.eq_ignore_ascii_case(&alias))
    {
        alias.push('_');
    }
    alias
}

#[allow(clippy::result_large_err)]
fn collection_result_index(
    row: &sqlmodel_core::Row,
    alias: &str,
    requested_count: usize,
) -> Result<usize, Error> {
    let index = row.get_named::<i64>(alias)?;
    usize::try_from(index)
        .ok()
        .filter(|&index| index < requested_count)
        .ok_or_else(|| Error::Custom("collection query returned an invalid request index".into()))
}

/// Resolve repeated parents by exact tuple identity after numeric-width normalization.
#[derive(Default)]
struct CollectionBatchKeys {
    values: Vec<Value>,
    by_hash: HashMap<u64, Vec<usize>>,
}

impl CollectionBatchKeys {
    // Keep bound parameter types intact. SQLite returns BOOLEAN as an integer
    // and REAL as a double, including within composite lookups.
    fn hash(key: &Value) -> u64 {
        fn component(value: &Value, hasher: &mut impl Hasher) {
            match value {
                Value::Bool(value) => hash_value(&Value::BigInt(i64::from(*value)), hasher),
                Value::Float(value) => {
                    let value = if *value == 0.0 {
                        0.0
                    } else {
                        f64::from(*value)
                    };
                    hash_value(&Value::Double(value), hasher);
                }
                Value::Double(value) if *value == 0.0 => hash_value(&Value::Double(0.0), hasher),
                Value::Array(values) => {
                    17u8.hash(hasher);
                    values.len().hash(hasher);
                    for value in values {
                        component(value, hasher);
                    }
                }
                other => hash_value(other, hasher),
            }
        }
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        component(key, &mut hasher);
        hasher.finish()
    }

    #[allow(clippy::float_cmp)] // Keys match exactly, without epsilon rounding.
    fn equivalent(left: &Value, right: &Value) -> bool {
        match (left, right) {
            (Value::Float(a), Value::Double(b)) | (Value::Double(b), Value::Float(a)) => {
                f64::from(*a) == *b
            }
            (Value::Array(a), Value::Array(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(a, b)| Self::equivalent(a, b))
            }
            _ => match (left.as_i64(), right.as_i64()) {
                (Some(a), Some(b)) => a == b,
                _ => left == right,
            },
        }
    }

    fn lookup(&self, key: &Value) -> Option<usize> {
        self.by_hash
            .get(&Self::hash(key))?
            .iter()
            .copied()
            .find(|&index| Self::equivalent(key, &self.values[index]))
    }

    fn insert(&mut self, key: Value) -> usize {
        if let Some(index) = self.lookup(&key) {
            return index;
        }
        self.push(key)
    }

    /// Indexed relationship requests must retain distinct parameter domains.
    /// SQLite result normalization remains useful for collection matching, but
    /// merging BOOL/INT or FLOAT/DOUBLE here would replace a caller's binding
    /// before the database or pending-key domain guard could validate it.
    fn insert_relationship_lookup(&mut self, key: Value) -> usize {
        if let Some(index) = self.by_hash.get(&Self::hash(&key)).and_then(|indices| {
            indices.iter().copied().find(|&index| {
                relationship_keys_share_parameter_domains(&key, &self.values[index])
                    && Self::equivalent(&key, &self.values[index])
            })
        }) {
            return index;
        }
        self.push(key)
    }

    fn push(&mut self, key: Value) -> usize {
        let index = self.values.len();
        self.by_hash
            .entry(Self::hash(&key))
            .or_default()
            .push(index);
        self.values.push(key);
        index
    }
}

#[allow(clippy::result_large_err)]
fn assign_generated_key<M: Model + 'static>(
    tracked: &mut TrackedObject,
    column: &str,
    id: i64,
) -> Result<(), Error> {
    let object = tracked.object.downcast_mut::<M>().ok_or_else(|| {
        Error::Custom("session generated-key callback has an incompatible model type".to_string())
    })?;
    object.set_generated_primary_key(column, Value::BigInt(id))?;
    let row = object.to_row();
    tracked.column_names = row.iter().map(|(name, _)| *name).collect();
    tracked.values = row.into_iter().map(|(_, value)| value).collect();
    tracked.pk_values = object.primary_key_value();
    Ok(())
}

struct SessionInsert {
    sql: String,
    values: Vec<Value>,
    generated_column: Option<&'static str>,
}

impl TrackedObject {
    #[allow(clippy::result_large_err)]
    fn snapshot_clone(&self) -> Result<Self, Error> {
        Ok(Self {
            object: (self.clone_object)(self.object.as_ref())?,
            clone_object: self.clone_object,
            insert_tracking: self.insert_tracking,
            parent_row: self.parent_row,
            original_state: self.original_state.clone(),
            snapshot_row: self.snapshot_row,
            snapshot_query: self.snapshot_query,
            normalize_key: self.normalize_key,
            inheritance: self.inheritance,
            shared_row_stale: self.shared_row_stale,
            state: self.state,
            table_name: self.table_name,
            column_names: self.column_names.clone(),
            values: self.values.clone(),
            pk_columns: self.pk_columns.clone(),
            pk_values: self.pk_values.clone(),
            relationships: self.relationships,
            fields: self.fields,
            expired_attributes: self.expired_attributes.clone(),
        })
    }

    /// Different model types can declare the same composite key in different
    /// orders and decode its components at different integer widths.
    fn physical_key_hash(&self) -> u64 {
        let mut columns: Vec<_> = self.pk_columns.iter().zip(&self.pk_values).collect();
        columns.sort_unstable_by_key(|(column, _)| **column);
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        for (column, value) in columns {
            column.hash(&mut hasher);
            CollectionBatchKeys::hash(value).hash(&mut hasher);
        }
        hasher.finish()
    }

    fn same_primary_key(&self, other: &Self) -> bool {
        self.pk_columns.len() == self.pk_values.len()
            && self.pk_columns.len() == other.pk_columns.len()
            && other.pk_columns.len() == other.pk_values.len()
            && self
                .pk_columns
                .iter()
                .zip(&self.pk_values)
                .all(|(name, value)| {
                    other
                        .pk_columns
                        .iter()
                        .position(|column| column == name)
                        .is_some_and(|i| {
                            CollectionBatchKeys::equivalent(value, &other.pk_values[i])
                        })
                })
    }

    fn has_integer_identity(&self) -> bool {
        !self.pk_columns.is_empty()
            && self.pk_columns.len() == self.pk_values.len()
            && self
                .pk_columns
                .iter()
                .zip(&self.pk_values)
                .all(|(column, value)| {
                    matches!(
                        value,
                        Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_)
                    ) && self
                        .fields
                        .iter()
                        .find(|field| field.column_name == *column)
                        .is_some_and(is_plain_integer_field)
                })
    }

    fn flush_table_rows<'a>(
        &'a self,
        object: usize,
        stored_values: Option<&[Value]>,
        rows: &mut Vec<FlushTableRow<'a>>,
    ) {
        // DELETE acts on stored FKs and alternate keys, even if a tracked
        // clone has since been edited. Joined snapshots store child values
        // first, followed by the embedded parent's to_row() order.
        let mut snapshot = stored_values.map(<[Value]>::to_vec);
        if self.inheritance.strategy.requires_join()
            && let Some(table) = self.inheritance.parent
            && let Some(fields) = self.inheritance.parent_fields_fn
            && let Some(parent) = (self.parent_row)(self)
        {
            let (columns, mut values): (Vec<_>, Vec<_>) = parent.into_iter().unzip();
            if let Some(before) = snapshot.as_mut()
                && before.len() == self.column_names.len() + columns.len()
            {
                values = before.split_off(self.column_names.len());
            }
            rows.push(FlushTableRow {
                object,
                table,
                fields: fields(),
                columns: Cow::Owned(columns),
                values: Cow::Owned(values),
            });
        }
        rows.push(FlushTableRow {
            object,
            table: self.table_name,
            fields: self.fields,
            columns: Cow::Borrowed(&self.column_names),
            values: snapshot.map_or_else(|| Cow::Borrowed(self.values.as_slice()), Cow::Owned),
        });
    }

    fn row_snapshot(&self) -> RowSnapshot {
        snapshot_values(&self.values, (self.parent_row)(self).as_deref())
    }

    fn discriminator(&self) -> Option<(&'static str, &'static str)> {
        self.inheritance
            .discriminator_column
            .zip(self.inheritance.discriminator_value)
    }

    fn update_statement<'a>(
        &self,
        dialect: sqlmodel_core::Dialect,
        table: &str,
        fields: &[sqlmodel_core::FieldInfo],
        row: impl Iterator<Item = (&'a str, &'a Value)>,
        before: Option<&[Value]>,
    ) -> Option<(String, Vec<Value>)> {
        let mut assignments = Vec::new();
        let mut params = Vec::new();
        for (index, (column, value)) in row.enumerate() {
            if self.pk_columns.contains(&column)
                || before
                    .and_then(|values| values.get(index))
                    .is_some_and(|old| same_bound_value(old, value))
                || fields
                    .iter()
                    .any(|field| field.column_name == column && field.skip_update)
            {
                continue;
            }
            params.push(value.clone());
            assignments.push(format!(
                "{} = {}",
                dialect.quote_identifier(column),
                dialect.placeholder(params.len())
            ));
        }
        if assignments.is_empty() {
            return None;
        }
        let predicate = self.write_predicate(dialect, &mut params);
        let table = dialect.quote_table(table);
        Some((
            format!(
                "UPDATE {table} SET {} WHERE {predicate}",
                assignments.join(", ")
            ),
            params,
        ))
    }

    fn write_predicate(&self, dialect: sqlmodel_core::Dialect, params: &mut Vec<Value>) -> String {
        let mut parts = Vec::with_capacity(self.pk_columns.len() + 1);
        for (column, value) in self.pk_columns.iter().zip(&self.pk_values) {
            params.push(value.clone());
            parts.push(format!(
                "{} = {}",
                dialect.quote_identifier(column),
                dialect.placeholder(params.len())
            ));
        }
        if let Some((column, value)) = self.discriminator() {
            params.push(Value::from(value));
            parts.push(format!(
                "{} = {}",
                dialect.quote_identifier(column),
                dialect.placeholder(params.len())
            ));
        }
        parts.join(" AND ")
    }

    /// Probe a physical row even if a trigger replaced it with another subtype.
    /// Use a current read on transactional network drivers.
    fn physical_identity_query(&self, dialect: sqlmodel_core::Dialect, table: &str) -> String {
        let predicate = self
            .pk_columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                format!(
                    "{} = {}",
                    dialect.quote_identifier(column),
                    dialect.placeholder(index + 1)
                )
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let lock = if dialect == sqlmodel_core::Dialect::Sqlite {
            ""
        } else {
            " FOR UPDATE"
        };
        format!(
            "SELECT 1 FROM {} WHERE {predicate}{lock}",
            dialect.quote_table(table)
        )
    }

    #[allow(clippy::result_large_err)]
    fn validate_discriminator(&self) -> Result<(), Error> {
        if let Some((column, expected)) = self.discriminator()
            && let Some(index) = self.column_names.iter().position(|name| *name == column)
            && self.values[index] != Value::from(expected)
        {
            return Err(Error::Custom(format!(
                "tracked subtype of {} requires {} = {expected:?}",
                self.table_name, column
            )));
        }
        Ok(())
    }

    fn missing_subtype(&self) -> Error {
        Error::Custom(format!(
            "tracked subtype row in {} no longer matches its primary key and discriminator",
            self.table_name
        ))
    }

    #[allow(clippy::result_large_err)]
    fn insert_statement(&self, dialect: sqlmodel_core::Dialect) -> Result<SessionInsert, Error> {
        self.validate_discriminator()?;
        let joined = self.inheritance.strategy.requires_join() && self.inheritance.parent.is_some();
        let required_keys = if joined {
            self.pk_columns.as_slice()
        } else {
            &[]
        };
        SessionInsert::build(
            dialect,
            self.table_name,
            self.fields,
            self.column_names.iter().copied().zip(&self.values),
            self.discriminator(),
            required_keys,
        )
    }

    /// Plan the embedded parent's insert before issuing either half. Both models
    /// represent the same entity, so every supplied key component must agree.
    #[allow(clippy::result_large_err)]
    fn validated_parent(&self) -> Result<Option<JoinedParentRow>, Error> {
        let Some(parent) = self
            .inheritance
            .parent
            .filter(|_| self.inheritance.strategy.requires_join())
        else {
            return Ok(None);
        };
        let fields = self.inheritance.parent_fields_fn.ok_or_else(|| {
            Error::Custom("joined Session insert requires parent field metadata".into())
        })?();
        let row = (self.parent_row)(self).ok_or_else(|| {
            Error::Custom("joined Session insert requires an embedded parent row".into())
        })?;
        if self.pk_columns.is_empty()
            || self.pk_columns.len() != self.pk_values.len()
            || fields.iter().filter(|field| field.primary_key).count() != self.pk_columns.len()
        {
            return Err(Error::Custom(
                "joined parent and child primary keys must match".into(),
            ));
        }
        for (column, child_key) in self.pk_columns.iter().zip(&self.pk_values) {
            let key_field = fields
                .iter()
                .find(|field| field.primary_key && field.column_name == *column);
            let parent_key = row
                .iter()
                .find(|(name, _)| name == column)
                .map(|(_, value)| value);
            let Some((field, parent_key)) = key_field.zip(parent_key) else {
                return Err(Error::Custom(format!(
                    "missing shared joined primary key {column}"
                )));
            };
            let placeholders = matches!(parent_key, Value::Null | Value::Default)
                && matches!(child_key, Value::Null | Value::Default);
            let matches = parent_key == child_key
                || parent_key
                    .as_i64()
                    .zip(child_key.as_i64())
                    .is_some_and(|(a, b)| a == b);
            if (placeholders && !field.auto_increment)
                || (!placeholders && !matches)
                || (field.skip_insert && !field.auto_increment)
                || !self.column_names.contains(column)
            {
                return Err(Error::Custom(format!(
                    "joined parent and child require the same primary key {column}"
                )));
            }
        }
        Ok(Some((parent, fields, row)))
    }

    #[allow(clippy::result_large_err)]
    fn parent_insert(
        &self,
        dialect: sqlmodel_core::Dialect,
    ) -> Result<Option<SessionInsert>, Error> {
        let Some((parent, fields, row)) = self.validated_parent()? else {
            return Ok(None);
        };
        SessionInsert::build(
            dialect,
            parent,
            fields,
            row.iter().map(|(column, value)| (*column, value)),
            None,
            &[],
        )
        .map(Some)
    }
}

impl SessionInsert {
    #[allow(clippy::result_large_err)]
    fn build<'a>(
        dialect: sqlmodel_core::Dialect,
        table: &str,
        fields: &[sqlmodel_core::FieldInfo],
        row: impl IntoIterator<Item = (&'static str, &'a Value)>,
        discriminator: Option<(&str, &str)>,
        required_keys: &[&str],
    ) -> Result<Self, Error> {
        let mut generated_column = None;
        let mut columns = Vec::new();
        let mut values = Vec::new();
        for (column, value) in row {
            if required_keys.contains(&column) {
                if matches!(value, Value::Null | Value::Default) {
                    return Err(Error::Custom(format!(
                        "joined child is missing primary key {column}"
                    )));
                }
                columns.push(dialect.quote_identifier(column));
                values.push(value.clone());
                continue;
            }
            if discriminator.is_some_and(|(tag, _)| column == tag) {
                continue; // Written once from the concrete model's metadata below.
            }
            let field = fields.iter().find(|field| field.column_name == column);
            let generated = field.is_some_and(|field| {
                field.primary_key
                    && field.auto_increment
                    && (field.skip_insert || matches!(value, Value::Null | Value::Default))
            });
            if generated {
                if generated_column.replace(column).is_some() {
                    return Err(Error::Custom(
                        "Session insert supports one generated primary-key column per row"
                            .to_string(),
                    ));
                }
                continue;
            }
            if field.is_some_and(|field| field.skip_insert) || matches!(value, Value::Default) {
                continue;
            }
            columns.push(dialect.quote_identifier(column));
            values.push(value.clone());
        }

        if let Some((column, value)) = discriminator {
            columns.push(dialect.quote_identifier(column));
            values.push(Value::from(value));
        }

        let table = dialect.quote_table(table);
        let mut sql = if columns.is_empty() {
            if dialect == sqlmodel_core::Dialect::Mysql {
                format!("INSERT INTO {table} () VALUES ()")
            } else {
                format!("INSERT INTO {table} DEFAULT VALUES")
            }
        } else {
            let placeholders: Vec<String> = (1..=values.len())
                .map(|index| dialect.placeholder(index))
                .collect();
            format!(
                "INSERT INTO {table} ({}) VALUES ({})",
                columns.join(", "),
                placeholders.join(", ")
            )
        };
        if let Some(column) = generated_column
            && dialect == sqlmodel_core::Dialect::Postgres
        {
            sql.push_str(" RETURNING ");
            sql.push_str(&dialect.quote_identifier(column));
        }
        Ok(SessionInsert {
            sql,
            values,
            generated_column,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CascadeChildDeleteKey {
    table: &'static str,
    fk_cols: Vec<&'static str>,
}

/// A joined cascade owns both physical rows. Capture their complete keys only
/// after pending moves have been saved; a remote FK may live on either table.
struct JoinedCascadeDelete {
    child_table: &'static str,
    parent_table: &'static str,
    primary_key: Vec<&'static str>,
    parent_primary_key: Vec<&'static str>,
    foreign_key: Vec<(&'static str, &'static str)>,
    sources: Vec<Vec<Value>>,
    source_owner: ObjectKey,
    source_query: String,
    source_columns: Vec<String>,
    source_params: Vec<Value>,
    /// Passive cascades reconcile identities after this owner's DELETE, while
    /// the database remains responsible for deleting the physical rows.
    passive_owner: Option<ObjectKey>,
}

#[derive(Default)]
struct JoinedCascadeKeys {
    child: Vec<Vec<Value>>,
    parent: Vec<Vec<Value>>,
    tracked: HashSet<ObjectKey>,
}

impl JoinedCascadeDelete {
    #[allow(clippy::result_large_err)]
    fn new(
        dialect: sqlmodel_core::Dialect,
        owner: ObjectKey,
        tracked: &TrackedObject,
        relationship: &'static sqlmodel_core::RelationshipInfo,
        source: Vec<Value>,
    ) -> Result<Self, Error> {
        let invalid = |detail: &str| {
            Error::Custom(format!(
                "invalid joined cascade to {} through {}: {detail}",
                relationship.related_table, relationship.name
            ))
        };
        let same = |left: &str, right: &str| match dialect {
            sqlmodel_core::Dialect::Postgres => left == right,
            _ => left.eq_ignore_ascii_case(right),
        };
        let inheritance = (relationship.related_inheritance_fn)();
        let parent_table = inheritance
            .parent
            .filter(|_| inheritance.strategy.requires_join())
            .ok_or_else(|| invalid("missing joined parent table"))?;
        if relationship.related_table.is_empty()
            || parent_table.is_empty()
            || same(relationship.related_table, parent_table)
        {
            return Err(invalid("child and parent require distinct physical tables"));
        }
        let parent_fields = inheritance
            .parent_fields_fn
            .ok_or_else(|| invalid("missing parent field metadata"))?();
        let child_fields = (relationship.related_fields_fn)();
        let declared = (relationship.related_primary_key_fn)();
        let primary_key: Vec<_> = if declared.is_empty() {
            child_fields
                .iter()
                .filter(|field| field.primary_key)
                .map(|field| field.column_name)
                .collect()
        } else {
            declared.to_vec()
        };
        if primary_key.is_empty()
            || parent_fields
                .iter()
                .filter(|field| field.primary_key)
                .count()
                != primary_key.len()
            || child_fields
                .iter()
                .filter(|field| field.primary_key)
                .count()
                != primary_key.len()
        {
            return Err(invalid(
                "child and parent require the same complete primary key",
            ));
        }
        let mut parent_primary_key = Vec::with_capacity(primary_key.len());
        for (index, column) in primary_key.iter().enumerate() {
            if column.is_empty()
                || primary_key[..index]
                    .iter()
                    .any(|previous| same(previous, column))
                || !child_fields.iter().any(|field| {
                    same(field.column_name, column) && field.primary_key && !field.computed
                })
            {
                return Err(invalid(
                    "child primary-key metadata is incomplete or ambiguous",
                ));
            }
            let parent = parent_fields.iter().find(|field| {
                same(field.column_name, column) && field.primary_key && !field.computed
            });
            parent_primary_key.push(
                parent
                    .ok_or_else(|| invalid("a child primary key is missing from its parent"))?
                    .column_name,
            );
        }

        let remote = relationship.remote_key_cols();
        if remote.is_empty() || remote.len() != source.len() {
            return Err(invalid(
                "source and remote keys require equally sized nonempty tuples",
            ));
        }
        // Keep the owner anchored by its complete primary key. Pending saves
        // can fire triggers that change an alternate relationship key before
        // capture; the later query must compare its current database value.
        let local = if relationship.local_key_cols().is_empty() {
            tracked.pk_columns.as_slice()
        } else {
            relationship.local_key_cols()
        };
        if local.len() != remote.len() {
            return Err(invalid(
                "source and remote column tuples have different widths",
            ));
        }
        let source_joined = tracked.inheritance.strategy.requires_join();
        let source_parent = if source_joined {
            Some((
                tracked
                    .inheritance
                    .parent
                    .ok_or_else(|| invalid("missing source parent table"))?,
                tracked
                    .inheritance
                    .parent_fields_fn
                    .ok_or_else(|| invalid("missing source parent fields"))?(),
            ))
        } else {
            None
        };
        let source_alias = dialect.quote_identifier("__sqlmodel_cascade_owner");
        let mut source_columns = Vec::with_capacity(local.len());
        for column in local {
            let physical = tracked
                .fields
                .iter()
                .find(|field| !field.computed && same(field.column_name, column))
                .map(|field| (tracked.table_name, field.column_name))
                .or_else(|| {
                    source_parent.and_then(|(table, fields)| {
                        fields
                            .iter()
                            .find(|field| !field.computed && same(field.column_name, column))
                            .map(|field| (table, field.column_name))
                    })
                })
                .ok_or_else(|| invalid("a source key is not a stored model column"))?;
            let projected = if source_joined {
                format!("{}__{}", physical.0, physical.1)
            } else {
                physical.1.to_string()
            };
            source_columns.push(format!(
                "{source_alias}.{}",
                dialect.quote_identifier(&projected)
            ));
        }
        let (mut source_query, source_params) =
            (tracked.snapshot_query)(dialect, &tracked.pk_values);
        if dialect != sqlmodel_core::Dialect::Sqlite {
            source_query.push_str(" FOR UPDATE");
        }
        let source_params = source_params.into_owned();
        let mut foreign_key = Vec::with_capacity(remote.len());
        for (index, column) in remote.iter().enumerate() {
            if column.is_empty()
                || remote[..index]
                    .iter()
                    .any(|previous| same(previous, column))
            {
                return Err(invalid("remote key columns must be distinct and nonempty"));
            }
            let child = child_fields
                .iter()
                .find(|field| same(field.column_name, column));
            let parent = parent_fields
                .iter()
                .find(|field| same(field.column_name, column));
            if child.is_some_and(|field| field.computed)
                || parent.is_some_and(|field| field.computed)
            {
                return Err(invalid("a remote key cannot be a computed field"));
            }
            let physical = match (child, parent) {
                (Some(child), Some(_)) if primary_key.iter().any(|key| same(key, column)) => {
                    (relationship.related_table, child.column_name)
                }
                (Some(_), Some(_)) => {
                    return Err(invalid(
                        "a remote key is ambiguous between child and parent",
                    ));
                }
                (Some(child), None) => (relationship.related_table, child.column_name),
                (None, Some(parent)) => (parent_table, parent.column_name),
                (None, None) => return Err(invalid("a remote key is not a stored model column")),
            };
            foreign_key.push(physical);
        }
        if let Some(&(table, _)) = foreign_key.first()
            && foreign_key.iter().any(|(owner, _)| *owner != table)
        {
            // Shared PK columns belong to both physical rows. Prefer the
            // complete parent tuple when it exists, so a base-only view can
            // still move an inherited composite FK such as (tenant, owner).
            let parent_tuple: Option<Vec<_>> = remote
                .iter()
                .map(|column| {
                    parent_fields
                        .iter()
                        .find(|field| !field.computed && same(field.column_name, column))
                        .map(|field| (parent_table, field.column_name))
                })
                .collect();
            if let Some(parent_tuple) = parent_tuple {
                foreign_key = parent_tuple;
            } else {
                // A base-only tracked view cannot supply the child's components
                // when planning a pending FK move. Refuse before any write rather
                // than deleting that row using an incomplete dependency tuple.
                return Err(invalid(
                    "remote key spans child and parent tables; mixed physical cascade mappings require explicit Session deletions",
                ));
            }
        }

        let passive_owner = (relationship.passive_deletes
            == sqlmodel_core::PassiveDeletes::Passive)
            .then_some(owner);
        if let Some(descendant) = (relationship.related_relationships_fn)()
            .iter()
            .find(|rel| {
                rel.cascade_delete
                    && rel.passive_deletes != sqlmodel_core::PassiveDeletes::All
                    && rel.kind != sqlmodel_core::RelationshipKind::ManyToOne
            })
        {
            let mode = if descendant.passive_deletes == sqlmodel_core::PassiveDeletes::Active {
                "active"
            } else {
                "passive cache"
            };
            return Err(Error::Custom(format!(
                "joined cascade to {} requires transitive {mode} cascade {}; use explicit Session deletions instead of this relationship cascade, or database-managed passive_deletes=all when no descendant cache reconciliation is needed",
                relationship.related_table, descendant.name,
            )));
        }
        Ok(Self {
            child_table: relationship.related_table,
            parent_table,
            primary_key,
            parent_primary_key,
            foreign_key,
            sources: vec![source],
            source_owner: owner,
            source_query,
            source_columns,
            source_params,
            passive_owner,
        })
    }

    fn same_target(&self, other: &Self) -> bool {
        self.child_table == other.child_table
            && self.parent_table == other.parent_table
            && self.primary_key == other.primary_key
            && self.parent_primary_key == other.parent_primary_key
            && self.foreign_key == other.foreign_key
            && self.source_owner == other.source_owner
            && self.source_columns == other.source_columns
            && self.passive_owner == other.passive_owner
    }

    fn keys(tuples: &[Vec<Value>]) -> Vec<Value> {
        tuples
            .iter()
            .map(|tuple| match tuple.as_slice() {
                [value] => value.clone(),
                _ => Value::Array(tuple.clone()),
            })
            .collect()
    }

    #[allow(clippy::result_large_err)]
    fn keyed_source(
        dialect: sqlmodel_core::Dialect,
        table: &str,
        columns: &[&str],
        tuples: &[Vec<Value>],
    ) -> Result<(String, Vec<Value>), Error> {
        let table_sql = dialect.quote_table(table);
        let columns = columns
            .iter()
            .map(|column| format!("{table_sql}.{}", dialect.quote_identifier(column)))
            .collect::<Vec<_>>();
        let (predicate, params) =
            relationship_batch_predicate(dialect, table, &columns, &Self::keys(tuples), 0)?;
        Ok((format!("FROM {table_sql} WHERE {predicate}"), params))
    }

    #[allow(clippy::result_large_err)]
    fn capture_sql(&self, dialect: sqlmodel_core::Dialect) -> Result<(String, Vec<Value>), Error> {
        relationship_batch_capacity(dialect, self.source_params.len(), 0, 1)?;
        let child_table = dialect.quote_table(self.child_table);
        let parent_table = dialect.quote_table(self.parent_table);
        let child = dialect.quote_identifier("__sqlmodel_cascade_child");
        let parent = dialect.quote_identifier("__sqlmodel_cascade_base");
        let projection = self
            .primary_key
            .iter()
            .map(|column| format!("{child}.{}", dialect.quote_identifier(column)))
            .chain(
                self.parent_primary_key
                    .iter()
                    .map(|column| format!("{parent}.{}", dialect.quote_identifier(column))),
            )
            .collect::<Vec<_>>()
            .join(", ");
        let join = self
            .primary_key
            .iter()
            .zip(&self.parent_primary_key)
            .map(|(left, right)| {
                // Referenced-key equality owns the relationship, including a
                // parent's native collation when the child column differs.
                let rhs = if dialect == sqlmodel_core::Dialect::Sqlite {
                    "+"
                } else {
                    ""
                };
                format!(
                    "{parent}.{} = {rhs}{child}.{}",
                    dialect.quote_identifier(right),
                    dialect.quote_identifier(left)
                )
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let reference = self
            .source_columns
            .iter()
            .zip(&self.foreign_key)
            .map(|(source, (table, column))| {
                // SQLite FK comparison applies the referenced column's affinity
                // and collation. Unary + strips only the child column's affinity.
                let rhs = if dialect == sqlmodel_core::Dialect::Sqlite {
                    "+"
                } else {
                    ""
                };
                let table_alias = if *table == self.child_table {
                    &child
                } else {
                    &parent
                };
                format!(
                    "{source} = {rhs}{table_alias}.{}",
                    dialect.quote_identifier(column)
                )
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let source_alias = dialect.quote_identifier("__sqlmodel_cascade_owner");
        let source_query = &self.source_query;
        let lock = if dialect == sqlmodel_core::Dialect::Sqlite {
            ""
        } else {
            " FOR UPDATE"
        };
        Ok((
            format!(
                "SELECT {projection} FROM {child_table} AS {child} JOIN {parent_table} AS {parent} ON {join} WHERE EXISTS (SELECT 1 FROM ({source_query}) AS {source_alias} WHERE {reference}){lock}"
            ),
            self.source_params.clone(),
        ))
    }
}

// ============================================================================
// Session
// ============================================================================

/// The Session is the central unit-of-work manager.
///
/// It tracks objects loaded from or added to the database and coordinates
/// flushing changes back to the database.
///
/// # Identity map semantics
///
/// The session hands out *clones*: `get` returns an owned copy of the tracked
/// object, never a shared pointer, so two `get`s are equal but not identical.
/// What the identity map guarantees is about queries, not pointers: a second
/// `get` for a tracked, non-expired object issues no SELECT; `expire`,
/// `expire_all` (which `commit` applies when `expire_on_commit` is set) and
/// `rollback` make the next `get` reload; `refresh` reloads immediately.
/// Rows fetched with the query builders (`select!` on the connection) never
/// consult or update the identity map; only `get`, `merge`, `add` and the
/// relationship loaders do.
pub struct Session<C: Connection> {
    /// The database connection.
    connection: C,
    /// Whether we're in a transaction.
    in_transaction: bool,
    /// An interrupted attempt or rollback must finish before more writes run.
    rollback_required: bool,
    /// COMMIT may be durable even if a later cleanup ROLLBACK succeeds. Keep
    /// this uncertainty separate from transaction ownership and forbid replay.
    commit_outcome_unknown: bool,
    /// Acknowledged commits, used to detect durable effects within a retry attempt.
    commit_generation: u64,
    /// Identity map: ObjectKey -> TrackedObject.
    identity_map: HashMap<ObjectKey, TrackedObject>,
    /// Objects marked as new (need INSERT).
    pending_new: Vec<ObjectKey>,
    /// Objects marked as deleted (need DELETE).
    pending_delete: Vec<ObjectKey>,
    /// Objects that are dirty (need UPDATE).
    pending_dirty: Vec<ObjectKey>,
    /// Objects whose INSERT ran inside the current transaction. A rollback
    /// makes them transient again (their rows are gone); a commit forgets them.
    inserted_in_transaction: std::collections::HashSet<ObjectKey>,
    /// First database snapshot displaced by an UPDATE or reload in this
    /// transaction. Subsequent flushes compare against the latest write/read.
    rollback_snapshots: HashMap<ObjectKey, RowSnapshot>,
    /// A rollback can invalidate a row first observed after an untracked
    /// write, so even the first saved snapshot need not describe durable data.
    /// Keep this separately from ObjectState: add/merge/delete can replace the
    /// Expired state without reloading the database's foreign-key values.
    rollback_expired_snapshots: std::collections::HashSet<ObjectKey>,
    /// Previously persistent objects removed by acknowledged DELETEs. Keep
    /// their identities out of normal reads until commit or rollback decides
    /// whether the rows are gone. A replacement INSERT may reuse the same key.
    deleted_in_transaction: HashMap<ObjectKey, TrackedObject>,
    /// Acknowledged database savepoints and the matching unit-of-work state.
    savepoints: Vec<SessionSavepoint>,
    /// Configuration.
    config: SessionConfig,
    /// N+1 query detection tracker (optional).
    n1_tracker: Option<N1QueryTracker>,
    /// Session-level event callbacks.
    event_callbacks: SessionEventCallbacks,
    /// Opt-in model lifecycle adapters.
    model_events: ModelEventRegistry,
}

struct SessionSavepoint {
    name: String,
    state: SessionSnapshot,
}

/// A savepoint must restore tracking as well as SQL rows. Keep the outer
/// transaction's rollback history, generated-key tokens and pending queues so
/// partial recovery cannot acknowledge, forget or replay unrelated work.
struct SessionSnapshot {
    identity_map: HashMap<ObjectKey, TrackedObject>,
    pending_new: Vec<ObjectKey>,
    pending_delete: Vec<ObjectKey>,
    pending_dirty: Vec<ObjectKey>,
    inserted_in_transaction: HashSet<ObjectKey>,
    rollback_snapshots: HashMap<ObjectKey, RowSnapshot>,
    rollback_expired_snapshots: HashSet<ObjectKey>,
    deleted_in_transaction: HashMap<ObjectKey, TrackedObject>,
}

#[allow(clippy::result_large_err)]
fn clone_tracked_objects(
    objects: &HashMap<ObjectKey, TrackedObject>,
) -> Result<HashMap<ObjectKey, TrackedObject>, Error> {
    objects
        .iter()
        .map(|(key, object)| object.snapshot_clone().map(|object| (*key, object)))
        .collect()
}

#[allow(clippy::result_large_err)]
impl SessionSnapshot {
    fn capture<C: Connection>(session: &Session<C>) -> Result<Self, Error> {
        Ok(Self {
            identity_map: clone_tracked_objects(&session.identity_map)?,
            pending_new: session.pending_new.clone(),
            pending_delete: session.pending_delete.clone(),
            pending_dirty: session.pending_dirty.clone(),
            inserted_in_transaction: session.inserted_in_transaction.clone(),
            rollback_snapshots: session.rollback_snapshots.clone(),
            rollback_expired_snapshots: session.rollback_expired_snapshots.clone(),
            deleted_in_transaction: clone_tracked_objects(&session.deleted_in_transaction)?,
        })
    }

    fn snapshot_clone(&self) -> Result<Self, Error> {
        Ok(Self {
            identity_map: clone_tracked_objects(&self.identity_map)?,
            pending_new: self.pending_new.clone(),
            pending_delete: self.pending_delete.clone(),
            pending_dirty: self.pending_dirty.clone(),
            inserted_in_transaction: self.inserted_in_transaction.clone(),
            rollback_snapshots: self.rollback_snapshots.clone(),
            rollback_expired_snapshots: self.rollback_expired_snapshots.clone(),
            deleted_in_transaction: clone_tracked_objects(&self.deleted_in_transaction)?,
        })
    }

    fn restore<C: Connection>(self, session: &mut Session<C>) {
        session.identity_map = self.identity_map;
        session.pending_new = self.pending_new;
        session.pending_delete = self.pending_delete;
        session.pending_dirty = self.pending_dirty;
        session.inserted_in_transaction = self.inserted_in_transaction;
        session.rollback_snapshots = self.rollback_snapshots;
        session.rollback_expired_snapshots = self.rollback_expired_snapshots;
        session.deleted_in_transaction = self.deleted_in_transaction;
    }
}

/// Retain the need for recovery when a retry future is dropped or unwinds.
/// The Session keeps its objects and queues; this guard performs no async work.
struct RetryAttemptGuard<'session, C: Connection> {
    session: &'session mut Session<C>,
}

impl<C: Connection> RetryAttemptGuard<'_, C> {
    fn session(&mut self) -> &mut Session<C> {
        self.session
    }
}

impl<C: Connection> Drop for RetryAttemptGuard<'_, C> {
    fn drop(&mut self) {
        if self.session.in_transaction {
            self.session.rollback_required = true;
        }
    }
}

impl<C: Connection> Session<C> {
    /// Create a new session from an existing connection.
    pub fn new(connection: C) -> Self {
        Self::with_config(connection, SessionConfig::default())
    }

    /// Create a new session with custom configuration.
    pub fn with_config(connection: C, config: SessionConfig) -> Self {
        Self {
            connection,
            in_transaction: false,
            rollback_required: false,
            commit_outcome_unknown: false,
            commit_generation: 0,
            identity_map: HashMap::new(),
            pending_new: Vec::new(),
            pending_delete: Vec::new(),
            pending_dirty: Vec::new(),
            inserted_in_transaction: std::collections::HashSet::new(),
            rollback_snapshots: HashMap::new(),
            rollback_expired_snapshots: std::collections::HashSet::new(),
            deleted_in_transaction: HashMap::new(),
            savepoints: Vec::new(),
            config,
            n1_tracker: None,
            event_callbacks: SessionEventCallbacks::default(),
            model_events: ModelEventRegistry::default(),
        }
    }

    /// Get a reference to the underlying connection.
    /// Give the connection back, discarding the session's tracking state. A
    /// transaction the session left open stays open on the connection.
    pub fn into_connection(self) -> C {
        self.connection
    }

    pub fn connection(&self) -> &C {
        &self.connection
    }

    /// Get the session configuration.
    pub fn config(&self) -> &SessionConfig {
        &self.config
    }

    // ========================================================================
    // Session Events
    // ========================================================================

    /// Enable this model's [`sqlmodel_core::ModelEvents`] hooks in this Session.
    ///
    /// Registration applies to already tracked and subsequently added or loaded
    /// instances. Registering the same type again does not duplicate callbacks.
    /// Before-insert/update and attribute-change hooks may change writable
    /// non-key fields. Every hook must preserve primary keys and subtype identity.
    /// After-write, delete, load and refresh hooks may initialize nonstored fields,
    /// but cannot change mapped values that the database has not acknowledged.
    ///
    /// Hooks run on cloned candidates. Their isolation requires independently
    /// cloned mutable model state: shared interior state and external effects
    /// cannot be undone. The complete pending batch is prepared before foreign-key
    /// ordering and cascade planning; one rejected candidate publishes no prepared
    /// candidate from that batch. After-write callbacks run
    /// only after identity verification, with generated keys already assigned.
    /// Their errors leave the transaction requiring rollback. External effects
    /// of a callback are not transactional, and after-write does not mean commit.
    ///
    /// Attribute comparisons preserve floating-point bits, including non-finite
    /// values. JSON event payloads represent non-finite values as null.
    ///
    /// These are instance events for tracked Session writes, single-object
    /// get/refresh/merge, SELECT roots and relationship materialization. Batch loaders prepare
    /// every selected fresh model before publishing any identity or caller cache.
    /// Direct query builders, raw/bulk SQL, and cascade deletes without an
    /// explicitly queued instance delete bypass these hooks.
    pub fn enable_model_events<M>(&mut self)
    where
        M: sqlmodel_core::ModelEvents + Clone + Send + Sync + 'static,
    {
        self.model_events
            .dispatch
            .insert(TypeId::of::<M>(), prepare_model_event::<M>);
    }

    /// Prepare a newly chosen database model without enrolling its identity.
    /// Batch loaders can prepare every candidate before publishing any of them.
    #[allow(clippy::result_large_err)]
    fn prepare_loaded_model<M>(&self, model: M, event: ModelEvent) -> Result<M, Error>
    where
        M: Model + Send + Sync + 'static,
    {
        let Some(prepared) = self
            .model_events
            .prepare(TypeId::of::<M>(), &model, None, event)?
        else {
            return Ok(model);
        };
        prepared
            .object
            .downcast::<M>()
            .map(|model| *model)
            .map_err(|_| Error::Custom("model-event adapter changed the loaded model type".into()))
    }

    #[allow(clippy::result_large_err)]
    fn prepare_relationship_model<M>(
        &self,
        model: M,
        key: Option<ObjectKey>,
        initialized: &mut HashMap<ObjectKey, M>,
    ) -> Result<M, Error>
    where
        M: Model + Clone + Send + Sync + 'static,
    {
        if !self.model_events.dispatch.contains_key(&TypeId::of::<M>()) {
            return Ok(model);
        }
        if let Some(key) = key {
            // The caller reconciles local membership and deletion. Database
            // candidates that cannot replace those identities receive no hook.
            if self.identity_map.get(&key).is_some_and(|tracked| {
                matches!(tracked.state, ObjectState::New | ObjectState::Deleted)
                    || self.pending_dirty.contains(&key)
            }) {
                return Ok(model);
            }
            // One child may occur in several collection groups. Initialize its
            // fresh identity once and use the same candidate in every result.
            if let Some(model) = initialized.get(&key) {
                return Ok(model.clone());
            }
        }
        let model = self.prepare_loaded_model(model, ModelEvent::Load)?;
        if let Some(key) = key {
            initialized.insert(key, model.clone());
        }
        Ok(model)
    }

    #[allow(clippy::result_large_err)]
    fn prepare_flush_model_events(&mut self) -> Result<(), Error> {
        if self.model_events.dispatch.is_empty() {
            return Ok(());
        }
        let mut prepared = Vec::new();
        let mut seen = HashSet::new();
        for (event, keys) in [
            (ModelEvent::BeforeInsert, &self.pending_new),
            (ModelEvent::BeforeUpdate, &self.pending_dirty),
            (ModelEvent::BeforeDelete, &self.pending_delete),
        ] {
            for key in keys {
                let Some(tracked) = self.identity_map.get(key) else {
                    continue;
                };
                let applicable = match event {
                    ModelEvent::BeforeInsert => tracked.state == ObjectState::New,
                    ModelEvent::BeforeUpdate => matches!(
                        tracked.state,
                        ObjectState::Persistent | ObjectState::Expired
                    ),
                    ModelEvent::BeforeDelete => tracked.state == ObjectState::Deleted,
                    _ => false,
                };
                if !applicable
                    || !self.model_events.dispatch.contains_key(&key.type_id)
                    || !seen.insert(*key)
                {
                    continue;
                }
                if event == ModelEvent::BeforeUpdate {
                    let current = tracked.row_snapshot();
                    if tracked.original_state.as_ref() == Some(&current) {
                        continue;
                    }
                }
                if let Some(candidate) = self.model_events.prepare(
                    key.type_id,
                    tracked.object.as_ref(),
                    tracked.original_state.as_deref(),
                    event,
                )? {
                    prepared.push((*key, candidate));
                }
            }
        }
        for (key, candidate) in prepared {
            if let Some(tracked) = self.identity_map.get_mut(&key) {
                candidate.publish(tracked);
            }
        }
        Ok(())
    }

    /// Register a callback to run before flush.
    ///
    /// The callback can abort the flush by returning `Err`.
    pub fn on_before_flush(&mut self, f: impl FnMut() -> Result<(), Error> + Send + 'static) {
        self.event_callbacks.before_flush.push(Box::new(f));
    }

    /// Register a callback to run after a successful flush.
    pub fn on_after_flush(&mut self, f: impl FnMut() -> Result<(), Error> + Send + 'static) {
        self.event_callbacks.after_flush.push(Box::new(f));
    }

    /// Register a callback to run before commit (after flush).
    ///
    /// The callback can abort the commit by returning `Err`.
    pub fn on_before_commit(&mut self, f: impl FnMut() -> Result<(), Error> + Send + 'static) {
        self.event_callbacks.before_commit.push(Box::new(f));
    }

    /// Register a callback to run after a successful commit.
    pub fn on_after_commit(&mut self, f: impl FnMut() -> Result<(), Error> + Send + 'static) {
        self.event_callbacks.after_commit.push(Box::new(f));
    }

    /// Register a callback to run after rollback.
    pub fn on_after_rollback(&mut self, f: impl FnMut() -> Result<(), Error> + Send + 'static) {
        self.event_callbacks.after_rollback.push(Box::new(f));
    }

    // ========================================================================
    // Object Tracking
    // ========================================================================

    /// Queue a new object for insertion or register edits to a tracked row.
    ///
    /// Adding a model with a tracked primary key replaces the session's clone.
    /// Flush updates columns changed since its database snapshot. Re-adding a
    /// deleted or detached clone reattaches it.
    ///
    /// Returns a token for [`Self::tracked`], which retrieves the session's
    /// cloned model, including its generated key after flush. The supplied
    /// object itself is never mutated. Each call with an incomplete primary
    /// key queues a distinct clone, even when their field values are identical.
    pub fn add<M: Model + Clone + Send + Sync + Serialize + 'static>(
        &mut self,
        obj: &M,
    ) -> ObjectKey {
        let pk_values = obj.primary_key_value();
        let key = ObjectKey::from_pk::<M>(&pk_values);

        if let Some(tracked) = self.identity_map.get_mut(&key) {
            tracked.object = Box::new(obj.clone());
            (tracked.column_names, tracked.values) = obj.to_row().into_iter().unzip();
            tracked.pk_values = pk_values;

            if tracked.state == ObjectState::Deleted {
                self.pending_delete.retain(|pending| *pending != key);
            }
            if let Some(snapshot) = &tracked.original_state {
                let changed = tracked.row_snapshot() != *snapshot;
                if changed {
                    tracked.state = ObjectState::Persistent;
                    tracked.expired_attributes = None;
                    if !self.pending_dirty.contains(&key) {
                        self.pending_dirty.push(key);
                    }
                } else {
                    self.pending_dirty.retain(|pending| *pending != key);
                    // An unchanged clone of an expired row still needs a reload.
                    if tracked.state != ObjectState::Expired {
                        tracked.state = ObjectState::Persistent;
                        tracked.expired_attributes = None;
                    }
                }
            } else {
                tracked.state = ObjectState::New;
                if !self.pending_new.contains(&key) {
                    self.pending_new.push(key);
                }
            }
            return tracked.insert_tracking.map_or(key, |insert| insert.key);
        }

        // An untracked insert-skipped generated key cannot identify the future
        // row. The database assigns its actual identity during flush.
        let inheritance = M::inheritance();
        let key_fields = if inheritance.strategy.requires_join() && inheritance.parent.is_some() {
            inheritance
                .parent_fields_fn
                .map_or_else(M::fields, |fields| fields())
        } else {
            M::fields()
        };
        let key = if !key.is_transient()
            && key_fields
                .iter()
                .any(|field| field.primary_key && field.auto_increment && field.skip_insert)
        {
            ObjectKey::transient::<M>()
        } else {
            key
        };

        // Extract column data from the model while we have the concrete type
        let row_data = obj.to_row();
        let column_names: Vec<&'static str> = row_data.iter().map(|(name, _)| *name).collect();
        let values: Vec<Value> = row_data.into_iter().map(|(_, v)| v).collect();

        // Extract primary key info
        let pk_columns: Vec<&'static str> = M::PRIMARY_KEY.to_vec();
        let tracked = TrackedObject {
            object: Box::new(obj.clone()),
            clone_object: clone_tracked_model::<M>,
            insert_tracking: Some(InsertTracking {
                key,
                assign_key: assign_generated_key::<M>,
            }),
            original_state: None, // New objects have no original state
            parent_row: tracked_parent_row::<M>,
            snapshot_row: snapshot_model_row::<M>,
            snapshot_query: model_lookup_query::<M>,
            normalize_key: normalize_tracked_key::<M>,
            inheritance: M::inheritance(),
            shared_row_stale: false,
            state: ObjectState::New,
            table_name: M::TABLE_NAME,
            column_names,
            values,
            pk_columns,
            pk_values,
            relationships: M::RELATIONSHIPS,
            fields: M::fields(),
            expired_attributes: None,
        };

        self.identity_map.insert(key, tracked);
        self.pending_new.push(key);
        key
    }

    /// Get the last tracked clone for a token returned by [`Self::add`].
    ///
    /// This performs no database query. A token continues to identify the
    /// model after a generated primary key is assigned and after a reload.
    /// Expired models return their cached snapshot; use `get` or `refresh`
    /// when a fresh database value is needed. Deleted, detached, and rolled
    /// back new objects return `None`. Tokens are specific to their session.
    pub fn tracked<M: Model + Clone + 'static>(&self, key: &ObjectKey) -> Option<M> {
        let resolved = self.resolve_tracked_key(key)?;
        let tracked = self.identity_map.get(&resolved)?;
        if matches!(tracked.state, ObjectState::Deleted | ObjectState::Detached) {
            return None;
        }
        tracked.object.downcast_ref::<M>().cloned()
    }

    fn resolve_tracked_key(&self, key: &ObjectKey) -> Option<ObjectKey> {
        if self.identity_map.contains_key(key) {
            return Some(*key);
        }
        self.identity_map.iter().find_map(|(current, tracked)| {
            tracked
                .insert_tracking
                .is_some_and(|insert| insert.key == *key)
                .then_some(*current)
        })
    }

    /// Add multiple objects to the session at once.
    ///
    /// This is equivalent to calling `add()` for each object, but provides a more
    /// convenient API for bulk operations.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let users = vec![user1, user2, user3];
    /// session.add_all(&users);
    ///
    /// // Or with an iterator
    /// session.add_all(users.iter());
    /// ```
    ///
    /// All objects will be INSERTed on the next `flush()` call. Returns their
    /// insertion tokens in input order; use [`Self::tracked`] to retrieve each
    /// clone and its generated primary key after flushing.
    pub fn add_all<'a, M, I>(&mut self, objects: I) -> Vec<ObjectKey>
    where
        M: Model + Clone + Send + Sync + Serialize + 'static,
        I: IntoIterator<Item = &'a M>,
    {
        objects.into_iter().map(|obj| self.add(obj)).collect()
    }

    /// Delete an object from the session.
    ///
    /// The object will be DELETEd on the next `flush()` call.
    /// For a queued object without a primary key, use [`Self::delete_tracked`]
    /// with the token returned by [`Self::add`].
    pub fn delete<M: Model + 'static>(&mut self, obj: &M) {
        self.delete_tracked(&ObjectKey::from_model(obj));
    }

    /// Schedule deletion by complete primary key, including rows that have
    /// never been loaded into this Session. Returns the number of distinct
    /// identities newly scheduled or withdrawn. Missing and already-deleted
    /// rows contribute zero. Several spellings of one stored key count once.
    ///
    /// All keys resolve through [`Self::get_many_by_pk`] before the first
    /// deletion is scheduled. The next [`Self::flush`] executes normal tracked
    /// deletes with relationship cascades and enabled model events, within the
    /// Session transaction. [`Self::rollback`] can undo those database writes.
    /// As with [`Self::delete`], selecting a still-pending insert withdraws it.
    /// Autoflush, when enabled, can flush earlier work to resolve a cache miss.
    pub async fn delete_by_pks<M>(
        &mut self,
        cx: &Cx,
        keys: &[Vec<Value>],
    ) -> Outcome<usize, Error>
    where
        M: Model + Clone + Send + Sync + 'static,
    {
        let targets = match self.get_many_by_pk::<M>(cx, keys).await {
            Outcome::Ok(targets) => targets,
            failure => return failure.map(|_| 0),
        };
        let mut seen = HashSet::new();
        for target in targets.into_iter().flatten() {
            let key = ObjectKey::from_model(&target);
            if seen.insert(key) {
                self.delete_tracked(&key);
            }
        }
        Outcome::Ok(seen.len())
    }

    /// Delete the exact tracked object identified by an insertion token.
    ///
    /// Before insertion this withdraws only that queued clone. After insertion
    /// it schedules a DELETE using the generated primary key. Unknown tokens
    /// have no effect.
    pub fn delete_tracked(&mut self, key: &ObjectKey) {
        let Some(key) = self.resolve_tracked_key(key) else {
            return;
        };

        if let Some(tracked) = self.identity_map.get_mut(&key) {
            match tracked.state {
                ObjectState::New => {
                    // If it's new, just remove it entirely
                    self.identity_map.remove(&key);
                    self.rollback_expired_snapshots.remove(&key);
                    self.pending_new.retain(|k| k != &key);
                }
                ObjectState::Persistent | ObjectState::Expired => {
                    tracked.state = ObjectState::Deleted;
                    self.pending_delete.push(key);
                    self.pending_dirty.retain(|k| k != &key);
                }
                ObjectState::Deleted | ObjectState::Detached => {
                    // Already deleted or detached, nothing to do
                }
            }
        }
    }

    /// Mark an object as dirty (modified) so it will be UPDATEd on flush.
    ///
    /// This updates the stored values from the object and schedules an UPDATE.
    /// Only works for objects that are already tracked as Persistent.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut hero = session.get::<Hero>(1).await?.unwrap();
    /// hero.name = "New Name".to_string();
    /// session.mark_dirty(&hero);  // Schedule for UPDATE
    /// session.flush(cx).await?;   // Execute the UPDATE
    /// ```
    pub fn mark_dirty<M: Model + Clone + Send + Sync + Serialize + 'static>(&mut self, obj: &M) {
        let key = ObjectKey::from_model(obj);

        if let Some(tracked) = self.identity_map.get_mut(&key) {
            // Persistent objects, and expired ones (every object is expired
            // after `commit`, and after `rollback`): the caller supplies the
            // full current state, so the object is persistent again and
            // dirty. Ignoring expired objects silently dropped every change
            // made after a commit (found 2026-09 by the e2e Session scenario).
            if !matches!(
                tracked.state,
                ObjectState::Persistent | ObjectState::Expired
            ) {
                return;
            }
            tracked.state = ObjectState::Persistent;
            tracked.expired_attributes = None;

            // Update the stored object and values
            tracked.object = Box::new(obj.clone());
            let row_data = obj.to_row();
            tracked.column_names = row_data.iter().map(|(name, _)| *name).collect();
            tracked.values = row_data.into_iter().map(|(_, v)| v).collect();
            tracked.pk_values = obj.primary_key_value();

            // Add to pending dirty if not already there
            if !self.pending_dirty.contains(&key) {
                self.pending_dirty.push(key);
            }
        }
    }

    /// Execute a typed SELECT and track its root models in this Session.
    ///
    /// SQL determines membership, order, duplicates and pagination. Autoflush
    /// makes pending writes visible to that SQL when enabled. Otherwise a
    /// selected identity with a pending edit returns its local clone and a
    /// pending deletion is omitted. Unflushed inserts do not add result rows.
    ///
    /// Ordinary reads reuse clean tracked roots. Eager and locking reads
    /// refresh clean roots. An eager graph contains the selected database
    /// relationships; only the root models are enrolled. Pending roots retain
    /// their local relationship state. Every row and load hook must succeed
    /// before any new or refreshed identity is published.
    ///
    /// A locking SELECT participates in the Session transaction through commit
    /// or rollback. With `auto_begin = false`, call [`Self::begin`] first.
    ///
    /// ```ignore
    /// let heroes = session.exec(&cx, select!(Hero).filter(Expr::col("active").eq(true))).await?;
    /// for mut hero in heroes {
    ///     hero.name = hero.name.trim().to_string();
    ///     session.mark_dirty(&hero);
    /// }
    /// session.commit(&cx).await?;
    /// ```
    pub async fn exec<M>(
        &mut self,
        cx: &Cx,
        query: sqlmodel_query::Select<M>,
    ) -> Outcome<Vec<M>, Error>
    where
        M: Model + Clone + Send + Sync + 'static,
    {
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        let plan = match query.prepare_for_tracking(self.connection.dialect()) {
            Ok(plan) => plan,
            Err(error) => return Outcome::Err(error),
        };
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome.map(|()| Vec::new());
        }
        if plan.locks_rows() {
            match self.ensure_transaction(cx).await {
                Outcome::Ok(()) => {}
                failure => return failure.map(|()| Vec::new()),
            }
        }
        match self.flush_before_query(cx).await {
            Outcome::Ok(()) => {}
            failure => return failure.map(|()| Vec::new()),
        }
        let (sql, params) = plan.statement();
        // A dropped locking query can leave an open transaction holding locks.
        if plan.locks_rows() {
            self.rollback_required = true;
        }
        let rows = match self.connection.query(cx, sql, params).await {
            Outcome::Ok(rows) => rows,
            failure => return failure.map(|_| Vec::new()),
        };
        if plan.locks_rows() {
            self.rollback_required = false;
        }
        let models = match plan.decode(&rows) {
            Ok(models) => models,
            Err(error) => return Outcome::Err(error),
        };

        let refresh_clean = plan.loads_relationships() || plan.locks_rows();
        match self.reconcile_selected_models(models, refresh_clean) {
            Ok(results) => Outcome::Ok(results.into_iter().flatten().collect()),
            Err(error) => Outcome::Err(error),
        }
    }

    /// Stage every load hook and complete stored identity before publishing
    /// any row. Preserve one slot per input, including pending deletions.
    #[allow(clippy::result_large_err)]
    fn reconcile_selected_models<M>(
        &mut self,
        models: Vec<M>,
        refresh_clean: bool,
    ) -> Result<Vec<Option<M>>, Error>
    where
        M: Model + Clone + Send + Sync + 'static,
    {
        let mut staged = HashMap::<ObjectKey, (M, Vec<Value>)>::new();
        let mut results = Vec::with_capacity(models.len());
        for model in models {
            let pk = model.primary_key_value();
            let key = ObjectKey::try_from_pk::<M>(&pk)?;
            if let Some(tracked) = self.identity_map.get(&key) {
                if tracked.state == ObjectState::Deleted {
                    results.push(None);
                    continue;
                }
                if (tracked.state == ObjectState::New
                    || self.pending_dirty.contains(&key)
                    || (tracked.state == ObjectState::Persistent
                        && !tracked.shared_row_stale
                        && !refresh_clean))
                    && let Some(local) = tracked.object.downcast_ref::<M>()
                {
                    results.push(Some(local.clone()));
                    continue;
                }
            }
            let entry = match staged.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let model = self.prepare_loaded_model(model, ModelEvent::Load)?;
                    entry.insert((model, pk))
                }
            };
            results.push(Some(entry.0.clone()));
        }
        for (key, (model, pk)) in staged {
            self.track_loaded_model(&model, key, pk);
        }
        Ok(results)
    }

    /// Get an object by primary key.
    ///
    /// First checks the identity map, then queries the database if not found.
    /// Composite keys require [`Self::get_by_pk`] with all components.
    /// An object scheduled for deletion returns `None` until rollback or an
    /// explicit [`Self::add`] restores it, even before the DELETE is flushed.
    pub async fn get<
        M: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    >(
        &mut self,
        cx: &Cx,
        pk: impl Into<Value>,
    ) -> Outcome<Option<M>, Error> {
        self.get_by_pk::<M>(cx, &[pk.into()]).await
    }

    /// Get an object by composite primary key.
    ///
    /// First checks the identity map, then queries the database if not found.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Composite PK lookup
    /// let item = session.get_by_pk::<OrderItem>(&[
    ///     Value::BigInt(order_id),
    ///     Value::BigInt(product_id),
    /// ]).await?;
    /// ```
    pub async fn get_by_pk<
        M: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    >(
        &mut self,
        cx: &Cx,
        pk_values: &[Value],
    ) -> Outcome<Option<M>, Error> {
        self.get_with_options::<M>(cx, pk_values, &GetOptions::default())
            .await
    }

    /// Read many primary keys in bounded batches. Each output position matches
    /// the input tuple at that position, including duplicates and missing rows.
    /// Supply a one-element tuple for a scalar key. Composite components follow
    /// the model's primary-key order.
    ///
    /// Exact cache hits behave like [`Self::get_by_pk`]. When there are misses,
    /// autoflush runs before the database read and the database resolves aliases
    /// using each column's native comparison rules. All fetched rows must decode
    /// and pass load hooks before the Session publishes any new identity.
    pub async fn get_many_by_pk<M>(
        &mut self,
        cx: &Cx,
        keys: &[Vec<Value>],
    ) -> Outcome<Vec<Option<M>>, Error>
    where
        M: Model + Clone + Send + Sync + 'static,
    {
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome.map(|()| Vec::new());
        }
        let identities = match keys.iter().map(|pk| ObjectKey::try_from_pk::<M>(pk)).collect::<Result<Vec<_>, _>>() {
            Ok(identities) => identities,
            Err(error) => return Outcome::Err(error),
        };
        if let Some(hits) = identities.iter().map(|key| self.cached_pk_result::<M>(key)).collect::<Option<Vec<_>>>() {
            return Outcome::Ok(hits.into_iter().map(|hit| hit.cloned()).collect());
        }
        let dialect = self.connection.dialect();
        let inherited = match InheritedRelationshipSource::for_model::<M>(dialect) {
            Ok(source) => source,
            Err(error) => return Outcome::Err(error),
        };
        let slot = lookup_index_alias::<M>(dialect, inherited.as_ref());
        let tuple = |pk: &[Value]| match pk {
            [value] => value.clone(),
            values => Value::Array(values.to_vec()),
        };
        // Check the mapped source before an autoflush can write. Re-evaluate
        // cache hits afterwards: a flush can assign keys or invalidate aliases.
        let reserved = inherited.as_ref().map_or(0, |source| source.params.len());
        if let Err(error) = relationship_batch_capacity(dialect, M::PRIMARY_KEY.len(), reserved, 500) {
            return Outcome::Err(error);
        }
        if let Err(error) = build_alternate_batch_select(
            dialect, M::TABLE_NAME, M::PRIMARY_KEY, &[tuple(&keys[0])], inherited.as_ref(), 0, &slot,
        ) {
            return Outcome::Err(error);
        }
        match self.flush_before_query(cx).await {
            Outcome::Ok(()) => {}
            failure => return failure.map(|()| Vec::new()),
        }
        let mut results = vec![None; keys.len()];
        let mut missing = CollectionBatchKeys::default();
        let mut positions = Vec::new();
        for (index, (key, pk)) in identities.iter().zip(keys).enumerate() {
            if let Some(hit) = self.cached_pk_result::<M>(key) {
                results[index] = hit.cloned();
            } else {
                positions.push((index, missing.insert_relationship_lookup(tuple(pk))));
            }
        }
        let rows = match self.query_indexed_models::<M>(cx, M::PRIMARY_KEY, &missing.values, inherited.as_ref(), &slot).await {
            Outcome::Ok(rows) => rows,
            failure => return failure.map(|_| Vec::new()),
        };
        let mut models = Vec::with_capacity(rows.len());
        let mut matches = vec![None; missing.values.len()];
        for row in rows {
            let index = match row.get_named::<i64>(&slot).and_then(|value| {
                usize::try_from(value).ok().filter(|&index| index < matches.len())
                    .ok_or_else(|| Error::Custom("invalid primary-key batch result index".into()))
            }) {
                Ok(index) => index,
                Err(error) => return Outcome::Err(error),
            };
            if matches[index].replace(models.len()).is_some() {
                return Outcome::Err(Error::Custom("primary-key lookup matched multiple database rows".into()));
            }
            match M::from_row(&row) {
                Ok(model) => models.push(model),
                Err(error) => return Outcome::Err(error),
            }
        }
        let selected = match self.reconcile_selected_models(models, false) {
            Ok(selected) => selected,
            Err(error) => return Outcome::Err(error),
        };
        let mut absent = HashSet::new();
        for (index, request) in positions {
            if let Some(position) = matches[request] {
                results[index] = selected[position].clone();
            } else if self.identity_map.contains_key(&identities[index]) {
                absent.insert(identities[index]);
            }
        }
        if !absent.is_empty() {
            // Different statements may see different database versions. Keep
            // identities that another request found through a native alias.
            for model in selected.iter().flatten() {
                absent.remove(&ObjectKey::from_model(model));
            }
            for key in absent {
                self.forget_missing_clean_object(&key);
            }
        }
        Outcome::Ok(results)
    }

    // None needs a database read; Some(None) is a known pending deletion.
    fn cached_pk_result<M: Model + 'static>(&self, key: &ObjectKey) -> Option<Option<&M>> {
        let tracked = self.identity_map.get(key)?;
        if tracked.state == ObjectState::Deleted {
            return Some(None);
        }
        if !tracked.shared_row_stale && matches!(tracked.state, ObjectState::New | ObjectState::Persistent) {
            return tracked.object.downcast_ref::<M>().map(Some);
        }
        None
    }

    /// Get an object by primary key with options.
    ///
    /// This is the most flexible form of `get()` supporting:
    /// - Composite primary keys via `&[Value]`
    /// - `with_for_update` for row locking
    /// - Joined-inheritance parent fields and single-table subtype discrimination
    ///
    /// PostgreSQL and MySQL hold a requested row lock until this session commits
    /// or rolls back. With `auto_begin = false`, call [`Self::begin`] first.
    /// SQLite does not support SELECT FOR UPDATE. NOWAIT and SKIP LOCKED
    /// require a locking read and are mutually exclusive.
    /// Pending deletions return `None`, including when row locking is requested.
    /// A missing stored row retires its clean tracked identity. With SKIP LOCKED,
    /// an empty result preserves that identity because the row may still exist.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let options = GetOptions::default().with_for_update(true);
    /// let user = session.get_with_options::<User>(&[Value::BigInt(1)], &options).await?;
    /// ```
    pub async fn get_with_options<
        M: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    >(
        &mut self,
        cx: &Cx,
        pk_values: &[Value],
        options: &GetOptions,
    ) -> Outcome<Option<M>, Error> {
        self.get_with_options_impl(cx, pk_values, options, LookupPurpose::Get)
            .await
    }

    async fn get_with_options_impl<
        M: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    >(
        &mut self,
        cx: &Cx,
        pk_values: &[Value],
        options: &GetOptions,
        purpose: LookupPurpose,
    ) -> Outcome<Option<M>, Error> {
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        let refresh = purpose == LookupPurpose::Refresh;
        let key = match ObjectKey::try_from_pk::<M>(pk_values) {
            Ok(key) => key,
            Err(error) => return Outcome::Err(error),
        };

        if (options.skip_locked || options.nowait) && !options.with_for_update {
            return Outcome::Err(Error::Custom(
                "SKIP LOCKED and NOWAIT require with_for_update".to_string(),
            ));
        }
        if options.skip_locked && options.nowait {
            return Outcome::Err(Error::Custom(
                "SKIP LOCKED and NOWAIT are mutually exclusive".to_string(),
            ));
        }

        if let Some(tracked) = self.identity_map.get(&key) {
            if tracked.state == ObjectState::Deleted {
                return purpose.deleted();
            }
            if refresh && tracked.state == ObjectState::New {
                return Outcome::Err(Error::Custom(
                    "flush a pending INSERT before refreshing its row".to_string(),
                ));
            }
            if tracked.state == ObjectState::New
                && options.with_for_update
                && !self.config.auto_flush
            {
                return Outcome::Err(Error::Custom(
                    "flush a pending INSERT before locking its row".to_string(),
                ));
            }
            if !refresh
                && !options.with_for_update
                && !tracked.shared_row_stale
                && matches!(tracked.state, ObjectState::New | ObjectState::Persistent)
            {
                return Outcome::Ok(tracked.object.downcast_ref::<M>().cloned());
            }
        }

        let dialect = self.connection.dialect();
        let (mut sql, params) = model_lookup_query::<M>(dialect, pk_values);

        // Add FOR UPDATE if requested
        if options.with_for_update {
            if dialect == sqlmodel_core::Dialect::Sqlite {
                return Outcome::Err(Error::Custom(
                    "SQLite does not support SELECT FOR UPDATE".to_string(),
                ));
            }
            match self.ensure_transaction(cx).await {
                Outcome::Ok(()) => {}
                failure => return failure.map(|()| None),
            }
            sql.push_str(" FOR UPDATE");
            if options.skip_locked {
                sql.push_str(" SKIP LOCKED");
            } else if options.nowait {
                sql.push_str(" NOWAIT");
            }
        }

        // Resolve a merge's stored identity before autoflush can erase a
        // pending deletion. Otherwise a collated alias becomes a false miss
        // and merge queues a replacement INSERT for the just-deleted row.
        if !refresh && !(purpose == LookupPurpose::Merge && !self.pending_delete.is_empty()) {
            match self.flush_before_query(cx).await {
                Outcome::Ok(()) => {}
                failure => return failure.map(|()| None),
            }
        }

        // An interrupted locking statement can leave locks held or the backend
        // transaction aborted. Only a confirmed response allows more writes.
        if options.with_for_update {
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome.map(|()| None);
            }
            self.rollback_required = true;
        }
        let rows = match self.connection.query(cx, &sql, &params).await {
            Outcome::Ok(rows) => {
                if options.with_for_update {
                    self.rollback_required = false;
                }
                rows
            }
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        if rows.is_empty() {
            // An authoritative primary-key miss invalidates a clean baseline,
            // including an ordinary row removed by another writer. A skipped
            // lock says nothing about existence. Keep unsaved work for flush.
            if !refresh && !options.skip_locked {
                self.forget_missing_clean_object(&key);
            }
            return Outcome::Ok(None);
        }

        // Convert row to model
        let obj = match M::from_row(&rows[0]) {
            Ok(obj) => obj,
            Err(e) => return Outcome::Err(e),
        };

        // Native equality can resolve a differently spelled text key (or a
        // different driver representation) to the same stored identity. Only
        // the returned primary key owns a Session entry. Recheck its state:
        // an alias must not overwrite pending edits or resurrect a deletion.
        let obj_pk_values = obj.primary_key_value();
        let key = match ObjectKey::try_from_pk::<M>(&obj_pk_values) {
            Ok(key) => key,
            Err(error) => return Outcome::Err(error),
        };
        if let Some(tracked) = self.identity_map.get(&key) {
            if tracked.state == ObjectState::Deleted {
                return purpose.deleted();
            }
            if refresh && tracked.state == ObjectState::New {
                return Outcome::Err(Error::Custom(
                    "flush a pending INSERT before refreshing its row".to_string(),
                ));
            }
            if tracked.state == ObjectState::New
                && options.with_for_update
                && !self.config.auto_flush
            {
                return Outcome::Err(Error::Custom(
                    "flush a pending INSERT before locking its row".to_string(),
                ));
            }
            if !refresh
                && (tracked.state == ObjectState::New
                    || self.pending_dirty.contains(&key)
                    || (!options.with_for_update
                        && !tracked.shared_row_stale
                        && tracked.state == ObjectState::Persistent))
            {
                return Outcome::Ok(tracked.object.downcast_ref::<M>().cloned());
            }
        }

        let obj = match self.prepare_loaded_model(
            obj,
            if refresh {
                ModelEvent::Refresh
            } else {
                ModelEvent::Load
            },
        ) {
            Ok(obj) => obj,
            Err(error) => return Outcome::Err(error),
        };

        // Extract column data from the model while we have the concrete type
        let row_data = obj.to_row();
        let column_names: Vec<&'static str> = row_data.iter().map(|(name, _)| *name).collect();
        let values: Vec<Value> = row_data.into_iter().map(|(_, v)| v).collect();

        // Preserve the mapped row for dirty checking.
        let snapshot = snapshot_values(&values, obj.joined_parent_row().as_deref());

        // Extract primary key info
        let pk_cols: Vec<&'static str> = M::PRIMARY_KEY.to_vec();

        let tracked = TrackedObject {
            object: Box::new(obj.clone()),
            clone_object: clone_tracked_model::<M>,
            insert_tracking: self.identity_map.get(&key).and_then(|t| t.insert_tracking),
            original_state: Some(snapshot),
            parent_row: tracked_parent_row::<M>,
            snapshot_row: snapshot_model_row::<M>,
            snapshot_query: model_lookup_query::<M>,
            normalize_key: normalize_tracked_key::<M>,
            inheritance: M::inheritance(),
            shared_row_stale: false,
            state: ObjectState::Persistent,
            table_name: M::TABLE_NAME,
            column_names,
            values,
            pk_columns: pk_cols,
            pk_values: obj_pk_values,
            relationships: M::RELATIONSHIPS,
            fields: M::fields(),
            expired_attributes: None,
        };

        // A refresh can observe a raw/bulk UPDATE performed in the current
        // transaction. Preserve the prior snapshot just as a normal flush
        // does, so rollback cannot retain that uncommitted foreign-key state.
        self.remember_rollback_snapshot(&key);
        self.identity_map.insert(key, tracked);
        self.rollback_expired_snapshots.remove(&key);
        if refresh {
            // refresh() may have received an alias spelling too; retire the
            // actual object's pending edit only after its reload succeeds.
            self.pending_dirty.retain(|pending| pending != &key);
        }

        Outcome::Ok(Some(obj))
    }

    /// Check if an object is tracked by this session.
    pub fn contains<M: Model + 'static>(&self, obj: &M) -> bool {
        let key = ObjectKey::from_model(obj);
        self.identity_map.contains_key(&key)
    }

    /// Detach an object from the session.
    /// For an object without a primary key, use [`Self::expunge_tracked`].
    pub fn expunge<M: Model + 'static>(&mut self, obj: &M) {
        self.expunge_tracked(&ObjectKey::from_model(obj));
    }

    /// Detach the exact object identified by an insertion token, including a
    /// queued clone that has not yet received its generated key. A flushed
    /// deletion also stays detached if a later rollback restores its row.
    pub fn expunge_tracked(&mut self, key: &ObjectKey) {
        let deleted_key = if self.deleted_in_transaction.contains_key(key) {
            Some(*key)
        } else {
            self.deleted_in_transaction
                .iter()
                .find_map(|(current, tracked)| {
                    tracked
                        .insert_tracking
                        .is_some_and(|insert| insert.key == *key)
                        .then_some(*current)
                })
        };
        if let Some(deleted_key) = deleted_key
            && let Some(tracked) = self.deleted_in_transaction.get_mut(&deleted_key)
        {
            tracked.state = ObjectState::Detached;
        }
        let Some(key) = self.resolve_tracked_key(key) else {
            return;
        };
        if let Some(tracked) = self.identity_map.get_mut(&key) {
            tracked.state = ObjectState::Detached;
        }
        self.pending_new.retain(|k| k != &key);
        self.pending_delete.retain(|k| k != &key);
        self.pending_dirty.retain(|k| k != &key);
    }

    /// Detach all objects from the session.
    pub fn expunge_all(&mut self) {
        for tracked in self.identity_map.values_mut() {
            tracked.state = ObjectState::Detached;
        }
        for tracked in self.deleted_in_transaction.values_mut() {
            tracked.state = ObjectState::Detached;
        }
        self.pending_new.clear();
        self.pending_delete.clear();
        self.pending_dirty.clear();
    }

    // ========================================================================
    // Dirty Checking
    // ========================================================================

    /// Check if an object has pending changes.
    ///
    /// Returns `true` if:
    /// - Object is new (pending INSERT)
    /// - Object has been modified since load (pending UPDATE)
    /// - Object is marked for deletion (pending DELETE)
    ///
    /// Returns `false` if:
    /// - Object is not tracked
    /// - Object is clean (unchanged since load)
    /// - Object is detached or expired
    ///
    /// # Example
    ///
    /// ```ignore
    /// let user = session.get::<User>(1).await?.unwrap();
    /// assert!(!session.is_modified(&user));  // Fresh from DB
    ///
    /// // Modify and re-check
    /// let mut user_mut = user.clone();
    /// user_mut.name = "New Name".to_string();
    /// session.mark_dirty(&user_mut);
    /// assert!(session.is_modified(&user_mut));  // Now dirty
    /// ```
    pub fn is_modified<M: Model + Serialize + 'static>(&self, obj: &M) -> bool {
        let key = ObjectKey::from_model(obj);

        let Some(tracked) = self.identity_map.get(&key) else {
            return false;
        };

        match tracked.state {
            // New objects are always "modified" (pending INSERT)
            ObjectState::New => true,

            // Deleted objects are "modified" (pending DELETE)
            ObjectState::Deleted => true,

            ObjectState::Detached => false,
            ObjectState::Expired => self.pending_dirty.contains(&key),

            // For persistent objects, compare current values to original
            ObjectState::Persistent => {
                // Check if explicitly marked dirty
                if self.pending_dirty.contains(&key) {
                    return true;
                }

                let current_state = tracked.row_snapshot();
                tracked.original_state.as_ref() != Some(&current_state)
            }
        }
    }

    /// Get the list of modified attribute names for an object.
    ///
    /// Returns the column names that have changed since the object was loaded.
    /// Returns an empty vector if:
    /// - Object is not tracked
    /// - Object is new (all fields are "modified")
    /// - Object is clean (no changes)
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut user = session.get::<User>(1).await?.unwrap();
    /// user.name = "New Name".to_string();
    /// session.mark_dirty(&user);
    ///
    /// let changed = session.modified_attributes(&user);
    /// assert!(changed.contains(&"name"));
    /// ```
    pub fn modified_attributes<M: Model + Serialize + 'static>(
        &self,
        obj: &M,
    ) -> Vec<&'static str> {
        let key = ObjectKey::from_model(obj);

        let Some(tracked) = self.identity_map.get(&key) else {
            return Vec::new();
        };

        if !(tracked.state == ObjectState::Persistent
            || (tracked.state == ObjectState::Expired && self.pending_dirty.contains(&key)))
        {
            return Vec::new();
        }

        // Need original state for comparison
        let Some(original_values) = &tracked.original_state else {
            return Vec::new();
        };

        let parent = (tracked.parent_row)(tracked).unwrap_or_default();
        let columns = tracked
            .column_names
            .iter()
            .copied()
            .zip(&tracked.values)
            .chain(parent.iter().map(|(name, value)| (*name, value)));
        let mut modified = Vec::new();
        for (i, (column, current)) in columns.enumerate() {
            if original_values
                .get(i)
                .is_none_or(|old| !same_bound_value(old, current))
                && !modified.contains(&column)
            {
                modified.push(column);
            }
        }

        modified
    }

    /// Get the state of a tracked object.
    ///
    /// Returns `None` if the object is not tracked by this session.
    pub fn object_state<M: Model + 'static>(&self, obj: &M) -> Option<ObjectState> {
        let key = ObjectKey::from_model(obj);
        self.identity_map.get(&key).map(|t| t.state)
    }

    // ========================================================================
    // Expiration
    // ========================================================================

    /// Expire an object's cached attributes, forcing reload on next access.
    ///
    /// After calling this method, the next `get()` call for this object will reload
    /// from the database instead of returning the cached version.
    ///
    /// # Arguments
    ///
    /// * `obj` - The object to expire.
    /// * `attributes` - Optional list of attribute names to expire. If `None`, all
    ///   attributes are expired.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Expire all attributes
    /// session.expire(&user, None);
    ///
    /// // Expire specific attributes
    /// session.expire(&user, Some(&["name", "email"]));
    ///
    /// // Next get() will reload from database
    /// let refreshed = session.get::<User>(cx, user.id).await?;
    /// ```
    ///
    /// # Notes
    ///
    /// - Expiring an object does not discard pending changes. If the object has been
    ///   modified but not flushed, those changes remain pending.
    /// - Expiring a detached or new object has no effect.
    #[tracing::instrument(level = "debug", skip(self, obj), fields(table = M::TABLE_NAME))]
    pub fn expire<M: Model + 'static>(&mut self, obj: &M, attributes: Option<&[&str]>) {
        let key = ObjectKey::from_model(obj);

        let Some(tracked) = self.identity_map.get_mut(&key) else {
            tracing::debug!("Object not tracked, nothing to expire");
            return;
        };

        // Only expire persistent objects
        match tracked.state {
            ObjectState::New | ObjectState::Detached | ObjectState::Deleted => {
                tracing::debug!(state = ?tracked.state, "Cannot expire object in this state");
                return;
            }
            ObjectState::Persistent | ObjectState::Expired => {}
        }

        match attributes {
            None => {
                // Expire all attributes
                tracked.state = ObjectState::Expired;
                tracked.expired_attributes = None;
                tracing::debug!("Expired all attributes");
            }
            Some(attrs) => {
                // Expire specific attributes
                let mut expired = tracked.expired_attributes.take().unwrap_or_default();
                for attr in attrs {
                    expired.insert((*attr).to_string());
                }
                tracked.expired_attributes = Some(expired);

                // If any attributes are expired, mark the object as expired
                if tracked.state == ObjectState::Persistent {
                    tracked.state = ObjectState::Expired;
                }
                tracing::debug!(attributes = ?attrs, "Expired specific attributes");
            }
        }
    }

    /// Expire all objects in the session.
    ///
    /// After calling this method, all tracked objects will be marked as expired.
    /// The next access to any object will reload from the database.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Expire everything in the session
    /// session.expire_all();
    ///
    /// // All subsequent get() calls will reload from database
    /// let user = session.get::<User>(cx, 1).await?;  // Reloads from DB
    /// let team = session.get::<Team>(cx, 1).await?;  // Reloads from DB
    /// ```
    ///
    /// # Notes
    ///
    /// - This does not affect new or deleted objects.
    /// - Pending changes are not discarded.
    #[tracing::instrument(level = "debug", skip(self))]
    pub fn expire_all(&mut self) {
        let mut expired_count = 0;
        for tracked in self.identity_map.values_mut() {
            if tracked.state == ObjectState::Persistent {
                tracked.state = ObjectState::Expired;
                tracked.expired_attributes = None;
                expired_count += 1;
            }
        }
        tracing::debug!(count = expired_count, "Expired all session objects");
    }

    /// Check if an object is expired (needs reload from database).
    ///
    /// Returns `true` if the object is marked as expired and will be reloaded
    /// on the next access.
    pub fn is_expired<M: Model + 'static>(&self, obj: &M) -> bool {
        let key = ObjectKey::from_model(obj);
        self.identity_map
            .get(&key)
            .is_some_and(|t| t.state == ObjectState::Expired)
    }

    /// Get the list of expired attribute names for an object.
    ///
    /// Returns:
    /// - `None` if the object is not tracked or not expired
    /// - `Some(None)` if all attributes are expired
    /// - `Some(Some(set))` if only specific attributes are expired
    pub fn expired_attributes<M: Model + 'static>(
        &self,
        obj: &M,
    ) -> Option<Option<&std::collections::HashSet<String>>> {
        let key = ObjectKey::from_model(obj);
        let tracked = self.identity_map.get(&key)?;

        if tracked.state != ObjectState::Expired {
            return None;
        }

        Some(tracked.expired_attributes.as_ref())
    }

    /// Refresh an object by reloading it from the database.
    ///
    /// Pending inserts and deletes cannot be refreshed before flush.
    /// This method immediately reloads the object from the database, updating
    /// the cached copy in the session. Unlike `expire()`, which defers the reload
    /// until the next access, `refresh()` performs the reload immediately.
    ///
    /// # Arguments
    ///
    /// * `cx` - The async context for database operations.
    /// * `obj` - The object to refresh.
    ///
    /// # Returns
    ///
    /// Returns `Ok(Some(refreshed))` if the object was found in the database,
    /// `Ok(None)` if the object no longer exists in the database, or an error.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Immediately reload from database
    /// let refreshed = session.refresh(&cx, &user).await?;
    ///
    /// if let Some(user) = refreshed {
    ///     println!("Refreshed: {}", user.name);
    /// } else {
    ///     println!("User was deleted from database");
    /// }
    /// ```
    ///
    /// # Notes
    ///
    /// - This discards any changes in the session's cached copy.
    /// - If the object has pending changes, they will be lost.
    /// - An object pending deletion cannot be refreshed; rollback or re-add it first.
    /// - If the object no longer exists in the database, it is removed from the session.
    #[tracing::instrument(level = "debug", skip(self, cx, obj), fields(table = M::TABLE_NAME))]
    pub async fn refresh<
        M: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    >(
        &mut self,
        cx: &Cx,
        obj: &M,
    ) -> Outcome<Option<M>, Error> {
        let pk_values = obj.primary_key_value();
        let key = ObjectKey::from_model(obj);

        tracing::debug!(pk = ?pk_values, "Refreshing object from database");

        // Keep the tracked snapshot and its insertion token until the query
        // succeeds. Failure, cancellation, or dropping this future cannot
        // discard identity or pending edits.
        let result = self
            .get_with_options_impl::<M>(
                cx,
                &pk_values,
                &GetOptions::default(),
                LookupPurpose::Refresh,
            )
            .await;

        match &result {
            Outcome::Ok(Some(_)) => {
                self.pending_dirty.retain(|pending| pending != &key);
                tracing::debug!("Object refreshed successfully");
            }
            Outcome::Ok(None) => {
                self.forget_deleted_object(&key);
                self.pending_dirty.retain(|pending| pending != &key);
                tracing::debug!("Object no longer exists in database");
            }
            _ => {}
        }

        result
    }

    // ========================================================================
    // Transaction Management
    // ========================================================================

    fn remember_rollback_snapshot(&mut self, key: &ObjectKey) {
        if self.in_transaction
            && !self.inserted_in_transaction.contains(key)
            && !self.deleted_in_transaction.contains_key(key)
            && let Some(snapshot) = self
                .identity_map
                .get(key)
                .and_then(|tracked| tracked.original_state.as_ref())
        {
            self.rollback_snapshots
                .entry(*key)
                .or_insert_with(|| snapshot.clone());
        }
    }

    /// An earlier cascade may erase a separately queued DELETE before the
    /// explicit delete loop reaches it. Acknowledge only those queued instances,
    /// after their removal is verified and before their identities are retired.
    /// Stage the complete callback group so an error keeps every identity queued
    /// for the caller's already-required rollback.
    #[allow(clippy::result_large_err)]
    fn acknowledge_cascaded_model_events(
        &mut self,
        keys: impl IntoIterator<Item = ObjectKey>,
    ) -> Result<(), Error> {
        let mut prepared = Vec::new();
        let mut seen = HashSet::new();
        for key in keys {
            if !self.pending_delete.contains(&key) || !seen.insert(key) {
                continue;
            }
            let Some(tracked) = self.identity_map.get(&key) else {
                continue;
            };
            if tracked.state != ObjectState::Deleted {
                continue;
            }
            if let Some(candidate) = self.model_events.prepare(
                key.type_id,
                tracked.object.as_ref(),
                tracked.original_state.as_deref(),
                ModelEvent::AfterDelete,
            )? {
                prepared.push((key, candidate));
            }
        }
        for (key, candidate) in prepared {
            if let Some(tracked) = self.identity_map.get_mut(&key) {
                candidate.publish(tracked);
            }
        }
        Ok(())
    }

    /// A complete primary-key lookup that found no row can retire a clean
    /// baseline. Keep unsaved work until flush or an explicit refresh.
    fn forget_missing_clean_object(&mut self, key: &ObjectKey) {
        if self.identity_map.get(key).is_some_and(|row| {
            matches!(
                row.state,
                ObjectState::Persistent | ObjectState::Expired | ObjectState::Detached
            )
        }) && !self.pending_dirty.contains(key)
        {
            self.forget_deleted_object(key);
        }
    }

    /// Hide an acknowledged deletion without throwing away the row's identity
    /// before the transaction is durable. Never restore a rolled-back INSERT.
    fn forget_deleted_object(&mut self, key: &ObjectKey) {
        self.rollback_expired_snapshots.remove(key);
        if let Some(tracked) = self.identity_map.remove(key)
            && self.in_transaction
            && !self.inserted_in_transaction.contains(key)
            && tracked.original_state.is_some()
        {
            self.deleted_in_transaction.entry(*key).or_insert(tracked);
        }
    }

    /// Expire other model views before dispatch. The native lookup on their
    /// next read decides whether the row still exists. This also preserves
    /// pending edits' original snapshots and journals an observed absence
    /// through the normal stale-row read path for rollback.
    fn expire_ordinary_delete_views(&mut self, source_key: &ObjectKey) {
        let Some(source) = self.identity_map.get(source_key) else {
            return;
        };
        if source.state != ObjectState::Deleted
            || (source.inheritance.strategy.requires_join() && source.inheritance.parent.is_some())
        {
            return;
        }
        let dialect = self.connection.dialect();
        let same = |left: &str, right: &str| {
            if dialect == sqlmodel_core::Dialect::Postgres {
                left == right
            } else {
                left.eq_ignore_ascii_case(right)
            }
        };
        let may_share_table = |table: &str| match (
            flush_table_parts(source.table_name),
            flush_table_parts(table),
        ) {
            (Some((left_schema, left)), Some((right_schema, right))) => {
                same(left, right)
                    && left_schema
                        .zip(right_schema)
                        .is_none_or(|(a, b)| same(a, b))
            }
            // Quoting or a search path can make a Rust string comparison
            // inconclusive. Expiration is safe even if the two tables differ.
            _ => true,
        };
        let integer_key = source.has_integer_identity();
        let stale: Vec<_> = self
            .identity_map
            .iter()
            .filter_map(|(key, row)| {
                if !matches!(row.state, ObjectState::Persistent | ObjectState::Expired) {
                    return None;
                }
                let parent = row
                    .inheritance
                    .parent
                    .filter(|_| row.inheritance.strategy.requires_join());
                if !std::iter::once(row.table_name)
                    .chain(parent)
                    .any(may_share_table)
                {
                    return None;
                }
                // Native collations and alternate model-side key mappings make
                // a Rust key mismatch inconclusive outside exact integer domains.
                if integer_key
                    && row.has_integer_identity()
                    && row.pk_columns.len() == source.pk_columns.len()
                    && source
                        .pk_columns
                        .iter()
                        .all(|column| row.pk_columns.contains(column))
                    && !source.same_primary_key(row)
                {
                    return None;
                }
                Some(*key)
            })
            .collect();
        for key in stale {
            if let Some(row) = self.identity_map.get_mut(&key) {
                row.shared_row_stale = true;
                row.state = ObjectState::Expired;
                row.expired_attributes = None;
            }
        }
    }

    /// Lock the specific joined entity before either physical row, or its
    /// dependents, can change. The caller owns the transaction and has armed
    /// its rollback guard before this potentially locking read.
    async fn lock_joined_row(
        connection: &C,
        cx: &Cx,
        tracked: &TrackedObject,
    ) -> Outcome<sqlmodel_core::Row, Error> {
        let Some(fields) = tracked.inheritance.parent_fields_fn else {
            return Outcome::Err(Error::Custom(
                "joined write requires parent field metadata".into(),
            ));
        };
        let fields = fields();
        if tracked.pk_columns.is_empty()
            || tracked.pk_columns.len() != tracked.pk_values.len()
            || tracked
                .pk_values
                .iter()
                .any(|key| matches!(key, Value::Null | Value::Default))
            || fields.iter().filter(|field| field.primary_key).count() != tracked.pk_columns.len()
            || !tracked.pk_columns.iter().all(|name| {
                fields
                    .iter()
                    .any(|field| field.primary_key && field.column_name == *name)
            })
        {
            return Outcome::Err(Error::Custom(
                "joined write requires complete matching primary keys".into(),
            ));
        }
        let dialect = connection.dialect();
        let (mut sql, params) = (tracked.snapshot_query)(dialect, &tracked.pk_values);
        if dialect != sqlmodel_core::Dialect::Sqlite {
            sql.push_str(" FOR UPDATE");
        }
        match connection.query(cx, &sql, &params).await {
            Outcome::Ok(mut rows) => match rows.len() {
                1 => Outcome::Ok(rows.swap_remove(0)),
                0 => Outcome::Err(Error::Custom(format!(
                    "joined row in {} no longer has both its child and parent",
                    tracked.table_name
                ))),
                _ => Outcome::Err(Error::Custom(format!(
                    "joined row in {} has an ambiguous complete primary key",
                    tracked.table_name
                ))),
            },
            Outcome::Err(error) => Outcome::Err(error),
            Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => Outcome::Panicked(payload),
        }
    }

    /// Confirm that an ordinary keyed write left its complete typed identity
    /// in the database. Affected counts and RETURNING values precede AFTER
    /// triggers, which may delete, rekey, or reclassify the written row.
    async fn verify_written_row(
        connection: &C,
        cx: &Cx,
        tracked: &TrackedObject,
        operation: &'static str,
    ) -> Outcome<(), Error> {
        // Keyless models can be inserted, but have no identity to read back.
        // Their INSERT still must acknowledge exactly one affected row.
        if tracked.pk_columns.is_empty() {
            return Outcome::Ok(());
        }
        if tracked.pk_columns.len() != tracked.pk_values.len()
            || tracked
                .pk_values
                .iter()
                .any(|key| matches!(key, Value::Null | Value::Default))
        {
            return Outcome::Err(Error::Custom(format!(
                "Session {operation} did not supply a complete primary key",
            )));
        }
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }
        let dialect = connection.dialect();
        let mut params = Vec::new();
        let predicate = tracked.write_predicate(dialect, &mut params);
        let mut sql = format!(
            "SELECT 1 AS {} FROM {} WHERE {predicate}",
            dialect.quote_identifier(if operation == "INSERT" {
                "__sqlmodel_inserted"
            } else {
                "__sqlmodel_updated"
            }),
            dialect.quote_table(tracked.table_name),
        );
        // A current read is required on MySQL even under REPEATABLE READ.
        // Keep the acknowledged row locked until this unit of work ends.
        if dialect != sqlmodel_core::Dialect::Sqlite {
            sql.push_str(" FOR UPDATE");
        }
        match connection.query(cx, &sql, &params).await {
            Outcome::Ok(rows) if rows.len() == 1 => Outcome::Ok(()),
            Outcome::Ok(rows) => Outcome::Err(Error::Custom(format!(
                "Session {operation} in {} expected one surviving typed row, found {}",
                tracked.table_name,
                rows.len(),
            ))),
            failure => failure.map(|_| ()),
        }
    }

    /// Resolve the parent side in relationship declaration order. An alternate
    /// key can change independently of the Session's clone. Read it from the
    /// actual row in the deleting transaction, locking it until finalization.
    async fn cascade_source(
        connection: &C,
        in_transaction: bool,
        cx: &Cx,
        parent: &TrackedObject,
        joined_row: Option<&sqlmodel_core::Row>,
        relationship: &'static sqlmodel_core::RelationshipInfo,
        target_columns: &[&str],
    ) -> Outcome<Option<Vec<Value>>, Error> {
        let invalid = |reason: &str| {
            Error::Custom(format!(
                "invalid cascade mapping for {}.{}: {reason}",
                parent.table_name, relationship.name
            ))
        };
        let local = if relationship.local_key.is_some() || relationship.local_keys.is_some() {
            relationship.local_key_cols()
        } else {
            &parent.pk_columns
        };
        let dialect = connection.dialect();
        let has_invalid_columns = |columns: &[&str]| {
            columns.iter().enumerate().any(|(index, column)| {
                column.is_empty()
                    || columns[..index].iter().any(|previous| {
                        if dialect == sqlmodel_core::Dialect::Postgres {
                            previous == column
                        } else {
                            previous.eq_ignore_ascii_case(column)
                        }
                    })
            })
        };
        if local.is_empty()
            || local.len() != target_columns.len()
            || has_invalid_columns(local)
            || has_invalid_columns(target_columns)
        {
            return Outcome::Err(invalid(
                "source and target require equally sized tuples of distinct named columns",
            ));
        }
        if parent.pk_columns.is_empty()
            || parent.pk_columns.len() != parent.pk_values.len()
            || parent
                .pk_values
                .iter()
                .any(|v| matches!(v, Value::Null | Value::Default))
        {
            return Outcome::Err(invalid("the parent requires a complete primary key"));
        }
        let primary_values: Option<Vec<_>> = local
            .iter()
            .map(|column| {
                parent
                    .pk_columns
                    .iter()
                    .position(|pk| pk == column)
                    .map(|index| parent.pk_values[index].clone())
            })
            .collect();
        if parent.discriminator().is_none()
            && let Some(values) = primary_values
        {
            return Outcome::Ok(Some(values));
        }
        if let Some(row) = joined_row {
            // The joined projection already contains the current alternate key
            // under its physical table alias. Reuse the locked version.
            let mut values = Vec::with_capacity(local.len());
            for column in local {
                let table = if parent
                    .fields
                    .iter()
                    .any(|field| field.column_name == *column)
                {
                    parent.table_name
                } else if let Some(base) = parent.inheritance.parent {
                    base
                } else {
                    return Outcome::Err(invalid("missing joined parent table"));
                };
                match row.get_named::<Value>(&format!("{table}__{column}")) {
                    Ok(Value::Null) => return Outcome::Ok(None),
                    Ok(Value::Default) => {
                        return Outcome::Err(invalid("database returned a DEFAULT key"));
                    }
                    Ok(value) => values.push(value),
                    Err(error) => return Outcome::Err(error),
                }
            }
            return Outcome::Ok(Some(values));
        }
        if !in_transaction {
            return Outcome::Err(Error::Custom(
                "Session cascade deletes require an active transaction; call begin() or enable auto_begin".to_string()
            ));
        }
        let table = dialect.quote_table(parent.table_name);
        let projection = local
            .iter()
            .map(|column| format!("{table}.{}", dialect.quote_identifier(column)))
            .collect::<Vec<_>>()
            .join(", ");
        let mut params = Vec::new();
        let predicate = parent.write_predicate(dialect, &mut params);
        // SQLite protects the read snapshot on upgrade to a writer; a stale
        // snapshot fails its write instead of applying a stale cascade.
        let lock = if dialect == sqlmodel_core::Dialect::Sqlite {
            ""
        } else {
            " FOR UPDATE"
        };
        let sql = format!("SELECT {projection} FROM {table} WHERE {predicate}{lock}");
        let rows = match connection.query(cx, &sql, &params).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        let Some(row) = rows.first() else {
            if parent.discriminator().is_some() {
                return Outcome::Err(parent.missing_subtype());
            }
            return Outcome::Ok(None);
        };
        let mut values = Vec::with_capacity(local.len());
        for column in local {
            match row.get_named::<Value>(column) {
                Ok(Value::Null) => return Outcome::Ok(None),
                Ok(Value::Default) => {
                    return Outcome::Err(invalid("database returned a DEFAULT key"));
                }
                Ok(value) => values.push(value),
                Err(error) => return Outcome::Err(error),
            }
        }
        Outcome::Ok(Some(values))
    }

    async fn capture_joined_cascade(
        &mut self,
        cx: &Cx,
        cascade: &JoinedCascadeDelete,
    ) -> Outcome<JoinedCascadeKeys, Error> {
        let dialect = self.connection.dialect();
        let mut seen_child = CollectionBatchKeys::default();
        let mut seen_parent = CollectionBatchKeys::default();
        let mut keys = JoinedCascadeKeys::default();
        let (sql, params) = match cascade.capture_sql(dialect) {
            Ok(statement) => statement,
            Err(error) => return Outcome::Err(error),
        };
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome.map(|()| JoinedCascadeKeys::default());
        }
        if let Some(error) = arm_flush_write(self.in_transaction, &mut self.rollback_required) {
            return Outcome::Err(error);
        }
        let rows = match self.connection.query(cx, &sql, &params).await {
            Outcome::Ok(rows) => rows,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        for row in rows {
            if row.len() != cascade.primary_key.len() * 2 {
                return Outcome::Err(Error::Custom(
                    "joined cascade lookup returned an incomplete primary key".into(),
                ));
            }
            for (offset, seen, target) in [
                (0, &mut seen_child, &mut keys.child),
                (
                    cascade.primary_key.len(),
                    &mut seen_parent,
                    &mut keys.parent,
                ),
            ] {
                let mut key = Vec::with_capacity(cascade.primary_key.len());
                for index in offset..offset + cascade.primary_key.len() {
                    match row.get(index) {
                        Some(value) if !matches!(value, Value::Null | Value::Default) => {
                            key.push(value.clone());
                        }
                        _ => {
                            return Outcome::Err(Error::Custom(
                                "joined cascade lookup requires concrete primary-key values".into(),
                            ));
                        }
                    }
                }
                let identity = Value::Array(key.clone());
                if seen.lookup(&identity).is_none() {
                    seen.insert(identity);
                    target.push(key);
                }
            }
        }
        keys.tracked = match self
            .capture_joined_cascade_identities(cx, cascade, &keys)
            .await
        {
            Outcome::Ok(tracked) => tracked,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        };
        Outcome::Ok(keys)
    }

    async fn execute_joined_cascade(
        &mut self,
        cx: &Cx,
        cascade: &JoinedCascadeDelete,
        keys: &JoinedCascadeKeys,
    ) -> Outcome<(), Error> {
        let dialect = self.connection.dialect();
        let capacity = match relationship_batch_capacity(dialect, cascade.primary_key.len(), 0, 500)
        {
            Ok(capacity) => capacity,
            Err(error) => return Outcome::Err(error),
        };
        // All child chunks must finish before any base can cascade to them.
        // Each side uses its own actual stored key spelling and bind values.
        let tables = [
            (cascade.child_table, &cascade.primary_key, &keys.child),
            (
                cascade.parent_table,
                &cascade.parent_primary_key,
                &keys.parent,
            ),
        ];
        for (table, columns, values) in tables {
            for chunk in values.chunks(capacity) {
                let (source, params) =
                    match JoinedCascadeDelete::keyed_source(dialect, table, columns, chunk) {
                        Ok(statement) => statement,
                        Err(error) => return Outcome::Err(error),
                    };
                let sql = format!("DELETE {source}");
                if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                    return outcome;
                }
                if let Some(error) =
                    arm_flush_write(self.in_transaction, &mut self.rollback_required)
                {
                    return Outcome::Err(error);
                }
                match self.connection.execute(cx, &sql, &params).await {
                    Outcome::Ok(count) if count == chunk.len() as u64 => {}
                    Outcome::Ok(count) => {
                        return Outcome::Err(Error::Custom(format!(
                            "joined cascade expected {} rows in {table}, affected {count}",
                            chunk.len()
                        )));
                    }
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                }
            }
        }
        // A trigger on any of these batches can restore a row from an earlier
        // batch or the other table. Verify the full captured set before any
        // cascade callbacks or cache changes acknowledge these deletions.
        let lock = if dialect == sqlmodel_core::Dialect::Sqlite {
            ""
        } else {
            " FOR UPDATE"
        };
        for (table, columns, values) in tables {
            for chunk in values.chunks(capacity) {
                if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                    return outcome;
                }
                let (source, params) =
                    match JoinedCascadeDelete::keyed_source(dialect, table, columns, chunk) {
                        Ok(statement) => statement,
                        Err(error) => return Outcome::Err(error),
                    };
                let sql = format!("SELECT 1 {source} LIMIT 1{lock}");
                match self.connection.query_one(cx, &sql, &params).await {
                    Outcome::Ok(None) => {}
                    Outcome::Ok(Some(_)) => {
                        return Outcome::Err(Error::Custom(format!(
                            "joined cascade DELETE left a captured primary key in {table}"
                        )));
                    }
                    failure => return failure.map(|_| ()),
                }
            }
        }
        Outcome::Ok(())
    }

    /// Resolve cache identities before deleting anything. Raw driver keys may
    /// differ from the Model's values (UUID blobs and temporal text on SQLite).
    async fn capture_joined_cascade_identities(
        &mut self,
        cx: &Cx,
        cascade: &JoinedCascadeDelete,
        keys: &JoinedCascadeKeys,
    ) -> Outcome<HashSet<ObjectKey>, Error> {
        let mut child_identities = CollectionBatchKeys::default();
        let mut parent_identities = CollectionBatchKeys::default();
        for (identities, values) in [
            (&mut child_identities, &keys.child),
            (&mut parent_identities, &keys.parent),
        ] {
            for key in values {
                identities.insert(Value::Array(key.clone()));
            }
        }
        let dialect = self.connection.dialect();
        let same = |left: &str, right: &str| match dialect {
            sqlmodel_core::Dialect::Postgres => left == right,
            _ => left.eq_ignore_ascii_case(right),
        };
        let mut removed = HashSet::new();
        for (key, tracked) in &self.identity_map {
            let aliases_parent = tracked.inheritance.strategy.requires_join()
                && tracked.inheritance.parent == Some(cascade.parent_table);
            if matches!(tracked.state, ObjectState::New | ObjectState::Detached)
                || (tracked.table_name != cascade.child_table
                    && tracked.table_name != cascade.parent_table
                    && !aliases_parent)
            {
                continue;
            }
            let (table, columns, identities, captured) =
                if tracked.table_name == cascade.child_table {
                    (
                        cascade.child_table,
                        &cascade.primary_key,
                        &child_identities,
                        &keys.child,
                    )
                } else {
                    (
                        cascade.parent_table,
                        &cascade.parent_primary_key,
                        &parent_identities,
                        &keys.parent,
                    )
                };
            if captured.is_empty() {
                continue;
            }
            let from_parent = tracked.table_name != cascade.child_table && aliases_parent;
            let values: Option<Vec<_>> = if from_parent {
                // A sibling's child-key spelling may differ too. Its embedded
                // parent holds the physical base identity returned by SQL.
                (tracked.parent_row)(tracked).and_then(|parent| {
                    columns
                        .iter()
                        .map(|column| {
                            parent
                                .iter()
                                .find(|(name, _)| same(name, column))
                                .map(|(_, value)| value.clone())
                        })
                        .collect()
                })
            } else {
                if tracked.pk_columns.len() != columns.len()
                    || tracked.pk_columns.len() != tracked.pk_values.len()
                {
                    return Outcome::Err(Error::Custom(
                        "joined cascade cannot reconcile an incomplete tracked identity".into(),
                    ));
                }
                columns
                    .iter()
                    .map(|column| {
                        tracked
                            .pk_columns
                            .iter()
                            .position(|name| same(name, column))
                            .map(|index| tracked.pk_values[index].clone())
                    })
                    .collect()
            };
            let Some(values) = values else {
                return Outcome::Err(Error::Custom(
                    "joined cascade cannot resolve a tracked physical identity".into(),
                ));
            };
            let identity = Value::Array(values.clone());
            if identities.lookup(&identity).is_some() {
                removed.insert(*key);
                continue;
            }
            let converted_match = captured.iter().any(|raw| {
                values
                    .iter()
                    .zip(raw)
                    .any(|(stored, raw)| key_needs_model_conversion(stored, raw))
                    && (tracked.normalize_key)(tracked, dialect, columns, raw, from_parent)
                        .is_ok_and(|normalized| {
                            CollectionBatchKeys::equivalent(&identity, &Value::Array(normalized))
                        })
            });
            if converted_match {
                removed.insert(*key);
                continue;
            }
            // Use the same conservative integer domain as dependency planning:
            // no custom SQL type and concrete integer values on both sides.
            let integer = |value: &Value| {
                matches!(
                    value,
                    Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_)
                )
            };
            if values.iter().all(integer)
                && captured.iter().flatten().all(integer)
                && columns.iter().all(|column| {
                    flush_reference_field(tracked, table, column).is_some_and(|(_, field)| {
                        field.sql_type_override.is_none()
                            && matches!(
                                field.sql_type,
                                sqlmodel_core::SqlType::TinyInt
                                    | sqlmodel_core::SqlType::SmallInt
                                    | sqlmodel_core::SqlType::Integer
                                    | sqlmodel_core::SqlType::BigInt
                            )
                    })
                })
            {
                continue;
            }
            // from_row may canonicalize within the same Value domain, such as
            // lowercase TEXT under a NOCASE primary key. Conversion success
            // or equal enum variants cannot disprove native key equivalence.
            // Compare one tracked tuple against bounded captured-key batches,
            // rather than making a SQL request for every pair of identities.
            let capacity =
                match relationship_batch_capacity(dialect, columns.len(), columns.len(), 500) {
                    Ok(capacity) => capacity,
                    Err(error) => return Outcome::Err(error),
                };
            let physical_table = dialect.quote_table(table);
            let native_columns = columns
                .iter()
                .map(|column| format!("{physical_table}.{}", dialect.quote_identifier(column)))
                .collect::<Vec<_>>();
            let stored = native_columns
                .iter()
                .enumerate()
                .map(|(index, column)| format!("{column} = {}", dialect.placeholder(index + 1)))
                .collect::<Vec<_>>()
                .join(" AND ");
            let lock = if dialect == sqlmodel_core::Dialect::Sqlite {
                ""
            } else {
                " FOR UPDATE"
            };
            for chunk in captured.chunks(capacity) {
                let (membership, bindings) = match relationship_batch_predicate(
                    dialect,
                    table,
                    &native_columns,
                    &JoinedCascadeDelete::keys(chunk),
                    values.len(),
                ) {
                    Ok(statement) => statement,
                    Err(error) => return Outcome::Err(error),
                };
                let mut params = values.clone();
                params.extend(bindings);
                let sql = format!(
                    "SELECT 1 FROM {physical_table} WHERE ({stored}) AND ({membership}) LIMIT 1{lock}"
                );
                if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                    return outcome.map(|()| HashSet::new());
                }
                if let Some(error) =
                    arm_flush_write(self.in_transaction, &mut self.rollback_required)
                {
                    return Outcome::Err(error);
                }
                match self.connection.query_one(cx, &sql, &params).await {
                    Outcome::Ok(Some(_)) => {
                        removed.insert(*key);
                        break;
                    }
                    Outcome::Ok(None) => {}
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                }
            }
        }
        Outcome::Ok(removed)
    }

    /// Only acknowledged physical deletes publish the prevalidated cache
    /// changes. Pending replacement INSERTs stay queued and rollback retains
    /// the original tracked objects through the ordinary deletion journal.
    #[allow(clippy::result_large_err)]
    fn detach_joined_cascade(
        &mut self,
        _cascade: &JoinedCascadeDelete,
        keys: &JoinedCascadeKeys,
    ) -> Result<(), Error> {
        self.acknowledge_cascaded_model_events(keys.tracked.iter().copied())?;
        for key in &keys.tracked {
            self.forget_deleted_object(key);
        }
        self.pending_dirty.retain(|key| !keys.tracked.contains(key));
        self.pending_delete
            .retain(|key| !keys.tracked.contains(key));
        Ok(())
    }

    /// Passive relationships may use SET NULL or triggers instead of deleting
    /// every dependent row. Stage native existence checks before changing any
    /// child cache entry, and keep queued edits on rows that still exist.
    async fn reconcile_passive_joined_cascades(
        &mut self,
        cx: &Cx,
        groups: &[(JoinedCascadeDelete, JoinedCascadeKeys)],
    ) -> Outcome<(), Error> {
        let candidates: HashSet<_> = groups
            .iter()
            .flat_map(|(_, keys)| keys.tracked.iter().copied())
            .collect();
        let dialect = self.connection.dialect();
        let mut absent = HashSet::new();
        let mut survivors = Vec::new();
        for key in candidates {
            let Some(tracked) = self.identity_map.get(&key) else {
                continue;
            };
            if matches!(tracked.state, ObjectState::New | ObjectState::Detached) {
                continue;
            }
            if tracked.pk_columns.is_empty()
                || tracked.pk_columns.len() != tracked.pk_values.len()
                || tracked
                    .pk_values
                    .iter()
                    .any(|value| matches!(value, Value::Null | Value::Default))
            {
                return Outcome::Err(Error::Custom(
                    "passive joined reconciliation requires a complete primary key".into(),
                ));
            }
            if let Err(error) = relationship_batch_capacity(dialect, tracked.pk_values.len(), 0, 1)
            {
                return Outcome::Err(error);
            }
            let sql = tracked.physical_identity_query(dialect, tracked.table_name);
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            if let Some(error) = arm_flush_write(self.in_transaction, &mut self.rollback_required) {
                return Outcome::Err(error);
            }
            match self.connection.query(cx, &sql, &tracked.pk_values).await {
                Outcome::Ok(rows) => match rows.len() {
                    0 => {
                        absent.insert(key);
                    }
                    1 => survivors.push(key),
                    _ => {
                        return Outcome::Err(Error::Custom(
                            "passive joined reconciliation found an ambiguous primary key".into(),
                        ));
                    }
                },
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            }
        }
        if let Err(error) = self.acknowledge_cascaded_model_events(absent.iter().copied()) {
            return Outcome::Err(error);
        }
        for key in &absent {
            self.forget_deleted_object(key);
        }
        self.pending_dirty.retain(|key| !absent.contains(key));
        self.pending_delete.retain(|key| !absent.contains(key));
        for key in survivors {
            if let Some(tracked) = self.identity_map.get_mut(&key) {
                tracked.shared_row_stale = true;
                if tracked.state != ObjectState::Deleted {
                    tracked.state = ObjectState::Expired;
                    tracked.expired_attributes = None;
                }
            }
        }
        Outcome::Ok(())
    }

    async fn detach_cascaded_children(
        &mut self,
        cx: &Cx,
        table: &str,
        columns: &[&str],
        parent_tuples: &[Vec<Value>],
        snapshots: &HashMap<ObjectKey, RowSnapshot>,
    ) -> Outcome<(), Error> {
        let mut parents: HashMap<u64, Vec<&[Value]>> = HashMap::new();
        for tuple in parent_tuples {
            parents.entry(hash_values(tuple)).or_default().push(tuple);
        }
        let mut removed: std::collections::HashSet<_> = self
            .identity_map
            .iter()
            .filter_map(|(key, child)| {
                if child.table_name != table {
                    return None;
                }
                // Compare the last acknowledged FK. Pre-delete reference saves
                // have already advanced this snapshot for children that moved.
                let row = snapshots
                    .get(key)
                    .map(std::ops::Deref::deref)
                    .or(child.original_state.as_deref())
                    .unwrap_or(&child.values);
                let mut hasher = std::collections::hash_map::DefaultHasher::new();
                let mut components = Vec::with_capacity(columns.len());
                for column in columns {
                    let index = child.column_names.iter().position(|name| name == column)?;
                    let value = row.get(index)?;
                    hash_value(value, &mut hasher);
                    components.push(value);
                }
                parents
                    .get(&hasher.finish())?
                    .iter()
                    .any(|parent| {
                        components.iter().zip(*parent).all(|(&left, right)| {
                            match (left.as_i64(), right.as_i64()) {
                                (Some(a), Some(b)) => a == b,
                                _ => left == right,
                            }
                        })
                    })
                    .then_some(*key)
            })
            .collect();
        let queued: HashSet<_> = self
            .pending_dirty
            .iter()
            .chain(&self.pending_delete)
            .copied()
            .collect();
        let exact_queued: HashSet<_> = removed.intersection(&queued).copied().collect();
        // A database-managed action may retain a row (SET NULL), whereas an
        // actual cascade removes it. A pending UPDATE/DELETE must follow that
        // acknowledged outcome, including when native FK aliases differ.
        removed.retain(|key| !queued.contains(key));
        // Native FK equality can remove differently spelled/coerced rows that
        // did not match the Rust tuples above. Keep pending baselines, but make
        // every possibly affected stored view recheck its actual identity on
        // the next clean read. An exact integer mismatch remains conclusive.
        let exact_parent_integers = parent_tuples.iter().all(|tuple| {
            tuple.iter().all(|value| {
                matches!(
                    value,
                    Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_)
                )
            })
        });
        for (key, child) in &mut self.identity_map {
            if child.table_name != table
                || removed.contains(key)
                || !matches!(
                    child.state,
                    ObjectState::Persistent | ObjectState::Expired | ObjectState::Deleted
                )
            {
                continue;
            }
            let exact_child_integers = columns.iter().all(|column| {
                child
                    .column_names
                    .iter()
                    .position(|name| name == column)
                    .and_then(|index| child.values.get(index))
                    .is_some_and(|value| {
                        matches!(
                            value,
                            Value::TinyInt(_)
                                | Value::SmallInt(_)
                                | Value::Int(_)
                                | Value::BigInt(_)
                        )
                    })
            });
            if !exact_parent_integers || !exact_child_integers || exact_queued.contains(key) {
                child.shared_row_stale = true;
                if child.state != ObjectState::Deleted {
                    child.state = ObjectState::Expired;
                }
                child.expired_attributes = None;
            }
        }
        let mut seen = HashSet::new();
        let candidates: Vec<_> = self
            .pending_dirty
            .iter()
            .chain(&self.pending_delete)
            .filter(|key| seen.insert(**key))
            .filter(|key| {
                self.identity_map
                    .get(key)
                    .is_some_and(|row| row.table_name == table && row.shared_row_stale)
            })
            .copied()
            .collect();
        let dialect = self.connection.dialect();
        let mut missing = Vec::new();
        for key in candidates {
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            let tracked = &self.identity_map[&key];
            if tracked.pk_columns.is_empty()
                || tracked.pk_columns.len() != tracked.pk_values.len()
                || tracked
                    .pk_values
                    .iter()
                    .any(|value| matches!(value, Value::Null | Value::Default))
            {
                return Outcome::Err(Error::Custom(
                    "cascade reconciliation requires a complete stored primary key".into(),
                ));
            }
            // Check the physical row, without a subtype or joined projection:
            // a surviving sibling/half-row must still reach the normal write
            // guard instead of being mistaken for an acknowledged deletion.
            let sql = tracked.physical_identity_query(dialect, table);
            let rows = match self.connection.query(cx, &sql, &tracked.pk_values).await {
                Outcome::Ok(rows) => rows,
                failure => return failure.map(|_| ()),
            };
            if rows.len() > 1 {
                return Outcome::Err(Error::Custom(
                    "cascade reconciliation returned an ambiguous stored primary key".into(),
                ));
            }
            if rows.is_empty() {
                missing.push(key);
            }
        }
        // Keep clean siblings as well as pending identities until every
        // readback and callback succeeds. A rejected acknowledgement must not
        // retire an earlier cache prefix. The flush recovery flag stays armed.
        if let Err(error) = self.acknowledge_cascaded_model_events(missing.iter().copied()) {
            return Outcome::Err(error);
        }
        removed.extend(missing);
        for key in &removed {
            self.forget_deleted_object(key);
        }
        self.pending_new.retain(|key| !removed.contains(key));
        self.pending_dirty.retain(|key| !removed.contains(key));
        self.pending_delete.retain(|key| !removed.contains(key));
        Outcome::Ok(())
    }

    fn rollback_required_error(&self) -> Option<Error> {
        if self.commit_outcome_unknown {
            return Some(Self::unknown_commit_error(None));
        }
        self.rollback_required.then(|| {
            Error::Transaction(sqlmodel_core::error::TransactionError {
                kind: TransactionErrorKind::RollbackRequired,
                message: "Session transaction recovery is incomplete; rollback must succeed before more writes or retries"
                    .to_string(),
            })
        })
    }

    /// Only a read that will reach the database can trigger a flush. Internal
    /// reads used by flush itself bypass this hook.
    async fn flush_before_query(&mut self, cx: &Cx) -> Outcome<(), Error> {
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        if !self.config.auto_flush {
            return Outcome::Ok(());
        }
        if !self.pending_new.is_empty()
            || !self.pending_dirty.is_empty()
            || !self.pending_delete.is_empty()
        {
            match self.flush(cx).await {
                Outcome::Ok(()) => {}
                failure => return failure,
            }
        }
        enforce_budget(cx)
    }

    /// Stage the complete read before the caller publishes any caches. Keep each
    /// key tuple intact and restart numbered placeholders in each statement.
    /// A bounded OR chain also avoids SQLite's default 1000-level expression
    /// limit for composite lookups. Scalar IN lists use the bind limit directly.
    async fn query_relationship_batches(
        &mut self,
        cx: &Cx,
        width: usize,
        reserved_bindings: usize,
        max_batch_keys: usize,
        keys: &[Value],
        mut build: impl FnMut(&[Value]) -> Result<(String, Vec<Value>), Error>,
    ) -> Outcome<Vec<sqlmodel_core::Row>, Error> {
        let per_batch = match relationship_batch_capacity(
            self.connection.dialect(),
            width,
            reserved_bindings,
            max_batch_keys,
        ) {
            Ok(capacity) => capacity,
            Err(error) => return Outcome::Err(error),
        };
        let mut rows = Vec::new();
        for (index, chunk) in keys.chunks(per_batch).enumerate() {
            let (sql, params) = match build(chunk) {
                Ok(statement) => statement,
                Err(error) => return Outcome::Err(error),
            };
            let ready = if index == 0 {
                self.flush_before_query(cx).await
            } else {
                enforce_budget(cx)
            };
            if !matches!(ready, Outcome::Ok(())) {
                return ready.map(|()| Vec::new());
            }
            match self.connection.query(cx, &sql, &params).await {
                Outcome::Ok(batch) if rows.is_empty() => rows = batch,
                Outcome::Ok(batch) => rows.extend(batch),
                failure => return failure,
            }
        }
        Outcome::Ok(rows)
    }

    /// Acquire or reuse the session transaction for operations that must keep
    /// their database effects or locks until the caller commits or rolls back.
    async fn ensure_transaction(&mut self, cx: &Cx) -> Outcome<(), Error> {
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        if self.in_transaction {
            return Outcome::Ok(());
        }
        if !self.config.auto_begin {
            return Outcome::Err(Error::Custom(
                "this Session operation requires an active transaction; call begin() or enable auto_begin"
                    .to_string(),
            ));
        }
        self.begin(cx).await
    }

    /// Resolve rollback-expired dependency snapshots before planning writes.
    /// Dirty rows participating in a delete also need their actual stored FKs:
    /// their first observation may have followed a raw, subsequently rolled-back
    /// write. Stage every read before replacing any original snapshot.
    async fn refresh_rollback_dependency_snapshots(&mut self, cx: &Cx) -> Outcome<(), Error> {
        let keys: Vec<_> = self
            .pending_delete
            .iter()
            .chain(
                self.pending_dirty
                    .iter()
                    .filter(|_| !self.pending_delete.is_empty()),
            )
            .filter(|key| self.rollback_expired_snapshots.contains(key))
            .filter(|key| {
                self.identity_map.get(key).is_some_and(|tracked| {
                    matches!(
                        tracked.state,
                        ObjectState::Deleted | ObjectState::Persistent | ObjectState::Expired
                    )
                })
            })
            .copied()
            .collect();
        if keys.is_empty() {
            return Outcome::Ok(());
        }
        match self.ensure_transaction(cx).await {
            Outcome::Ok(()) => {}
            failure => return failure,
        }

        let dialect = self.connection.dialect();
        let mut snapshots = Vec::with_capacity(keys.len());
        for key in keys {
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            let tracked = &self.identity_map[&key];
            if tracked.pk_columns.is_empty()
                || tracked.pk_columns.len() != tracked.pk_values.len()
                || tracked
                    .pk_values
                    .iter()
                    .any(|value| matches!(value, Value::Null | Value::Default))
            {
                return Outcome::Err(Error::Custom(
                    "a rollback-expired DELETE requires a complete primary key".to_string(),
                ));
            }
            let (sql, params) = (tracked.snapshot_query)(dialect, &tracked.pk_values);
            let rows = match self.connection.query(cx, &sql, &params).await {
                Outcome::Ok(rows) => rows,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            };
            let snapshot = if let Some(row) = rows.first() {
                match (tracked.snapshot_row)(row) {
                    Ok(snapshot) => Some(snapshot),
                    Err(error) => return Outcome::Err(error),
                }
            } else {
                None
            };
            snapshots.push((key, snapshot));
        }
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }

        for (key, snapshot) in snapshots {
            if let Some(snapshot) = snapshot {
                if let Some(tracked) = self.identity_map.get_mut(&key) {
                    tracked.original_state = Some(snapshot);
                }
                self.rollback_expired_snapshots.remove(&key);
            } else {
                // A raw INSERT first observed in the aborted transaction can
                // disappear on rollback. It must not cause relationship
                // cascades against a parent that no longer exists.
                self.forget_deleted_object(&key);
                self.pending_delete.retain(|pending| pending != &key);
                self.pending_dirty.retain(|pending| pending != &key);
            }
        }
        Outcome::Ok(())
    }

    fn unknown_commit_error(cause: Option<&Error>) -> Error {
        let mut message = "COMMIT was dispatched without an authoritative acknowledgement; durability is unknown. A later ROLLBACK cannot prove that the transaction did not commit. Inspect durable state before replaying work in a new Session"
            .to_string();
        if let Some(cause) = cause {
            message.push_str(&format!("; original error: {cause}"));
        }
        Error::Transaction(sqlmodel_core::error::TransactionError {
            kind: TransactionErrorKind::CommitOutcomeUnknown,
            message,
        })
    }

    /// Network drivers attach SQLSTATE only to a parsed server error. Local
    /// SQLite constraint/locking failures also definitively reject a command;
    /// generic engine/I/O errors and client-generated errors remain uncertain.
    fn transaction_command_was_rejected(&self, error: &Error) -> bool {
        matches!(error, Error::Query(query) if query.sqlstate.is_some()
            || (self.connection.dialect() == sqlmodel_core::Dialect::Sqlite
                && matches!(query.kind,
                    sqlmodel_core::error::QueryErrorKind::Constraint
                    | sqlmodel_core::error::QueryErrorKind::Syntax
                    | sqlmodel_core::error::QueryErrorKind::NotFound
                    | sqlmodel_core::error::QueryErrorKind::Permission
                    | sqlmodel_core::error::QueryErrorKind::Deadlock
                    | sqlmodel_core::error::QueryErrorKind::Serialization
                    | sqlmodel_core::error::QueryErrorKind::Timeout)))
    }

    /// Order actual pending rows, rather than rejecting every schema-level
    /// cycle. NULL references and references to existing rows need no edge;
    /// self-referential trees still require parents before their children.
    /// If no order can satisfy all required edges, preserve the entire caller
    /// order and let the database enforce its possibly deferred constraints.
    #[allow(clippy::result_large_err)]
    fn ordered_pending(
        &self,
        keys: &[ObjectKey],
        state: ObjectState,
        locked_snapshots: &HashMap<ObjectKey, RowSnapshot>,
    ) -> Result<Vec<ObjectKey>, Error> {
        use std::collections::HashSet;

        let objects: Vec<_> = keys
            .iter()
            .filter_map(|key| {
                self.identity_map
                    .get(key)
                    .filter(|tracked| tracked.state == state)
                    .map(|tracked| (*key, tracked))
            })
            .collect();
        let mut rows = Vec::with_capacity(objects.len());
        let children_first = state == ObjectState::Deleted;
        for (object, (key, tracked)) in objects.iter().enumerate() {
            let stored_values = if children_first {
                locked_snapshots
                    .get(key)
                    .map(std::ops::Deref::deref)
                    .or(tracked.original_state.as_deref())
            } else {
                None
            };
            tracked.flush_table_rows(object, stored_values, &mut rows);
        }
        let physical_tables: HashSet<_> = rows.iter().map(|row| row.table).collect();
        let groups: Vec<_> = rows
            .iter()
            .map(|row| {
                let mut groups = Vec::new();
                for mut group in foreign_key_groups(row.fields)? {
                    if let Some(table) = resolve_flush_foreign_table(
                        self.connection.dialect(),
                        row.table,
                        group.foreign_table,
                        physical_tables.iter().copied(),
                    )? {
                        group.foreign_table = table;
                        groups.push(group);
                    }
                }
                Ok::<_, Error>(groups)
            })
            .collect::<Result<_, _>>()?;
        if objects.len() < 2 {
            return Ok(objects.into_iter().map(|(key, _)| key).collect());
        }
        let references: HashSet<_> = groups
            .iter()
            .flatten()
            .map(|group| (group.foreign_table, group.foreign_columns.clone()))
            .collect();
        // Index complete referenced tuples, retaining the owner whose entire
        // operation must be ordered. A matching tenant or ID on its own is not
        // a dependency. Confirm tuple equality after hashing.
        let mut candidates: HashMap<(&str, Vec<&str>, u64), Vec<(usize, Value)>> = HashMap::new();
        for row in &rows {
            for (table, columns) in &references {
                if *table != row.table {
                    continue;
                }
                let values: Option<Vec<_>> = columns
                    .iter()
                    .map(|column| {
                        let value = row.value(column)?;
                        if matches!(value, Value::Null | Value::Default)
                            || (!children_first
                                && row.fields.iter().any(|field| {
                                    field.column_name == *column
                                        && (field.skip_insert || field.computed)
                                }))
                        {
                            None
                        } else {
                            Some(value.clone())
                        }
                    })
                    .collect();
                let Some(values) = values else {
                    continue;
                };
                let tuple = Value::Array(values);
                candidates
                    .entry((
                        row.table,
                        columns.clone(),
                        CollectionBatchKeys::hash(&tuple),
                    ))
                    .or_default()
                    .push((row.object, tuple));
            }
        }

        let mut outgoing = vec![Vec::new(); objects.len()];
        let mut required = vec![Vec::new(); objects.len()];
        let mut cascading = vec![Vec::new(); objects.len()];
        for (row, groups) in rows.iter().zip(&groups) {
            let child = row.object;
            for group in groups {
                if !children_first
                    && group
                        .fields
                        .iter()
                        .any(|field| field.skip_insert || field.computed)
                {
                    continue;
                }
                let values: Option<Vec<_>> = group
                    .fields
                    .iter()
                    .map(|field| {
                        let value = row.value(field.column_name)?;
                        // MATCH SIMPLE: any NULL component exempts the entire
                        // foreign key; DEFAULT is not yet an acknowledged key.
                        (!matches!(value, Value::Null | Value::Default)).then(|| value.clone())
                    })
                    .collect();
                let Some(values) = values else {
                    continue;
                };
                let tuple = Value::Array(values);
                let lookup = (
                    group.foreign_table,
                    group.foreign_columns.clone(),
                    CollectionBatchKeys::hash(&tuple),
                );
                let Some(parents) = candidates.get(&lookup) else {
                    continue;
                };
                for (parent, parent_tuple) in parents {
                    let parent = *parent;
                    // One row referring to itself is handled by a single
                    // INSERT or DELETE and needs no ordering edge.
                    if parent == child {
                        continue;
                    }
                    if !CollectionBatchKeys::equivalent(&tuple, parent_tuple) {
                        continue;
                    }
                    let (before, after) = if children_first {
                        (child, parent)
                    } else {
                        (parent, child)
                    };
                    if !outgoing[before].contains(&after) {
                        outgoing[before].push(after);
                    }
                    let database_managed = children_first
                        && (matches!(
                            group.fields[0].on_delete,
                            Some(sqlmodel_core::ReferentialAction::Cascade)
                        ) || (group.fields.iter().all(|field| field.nullable)
                            && matches!(
                                group.fields[0].on_delete,
                                Some(sqlmodel_core::ReferentialAction::SetNull)
                            )));
                    if !database_managed && !required[before].contains(&after) {
                        required[before].push(after);
                    }
                    if children_first
                        && matches!(
                            group.fields[0].on_delete,
                            Some(sqlmodel_core::ReferentialAction::Cascade)
                        )
                        && !cascading[before].contains(&after)
                    {
                        cascading[before].push(after);
                    }
                }
            }
        }
        let tables: Vec<_> = objects
            .iter()
            .map(|(_, tracked)| tracked.table_name)
            .collect();
        let ranks = if children_first {
            flush::delete_dependency_ranks(&tables, &outgoing, &required, &cascading)
        } else {
            flush::dependency_ranks(&tables, &outgoing)
        };
        let Ok(ranks) = ranks else {
            // A cycle can be legal within a caller-managed transaction, so do
            // not reject it or reorder only its independent prefix.
            return Ok(objects.into_iter().map(|(key, _)| key).collect());
        };
        let mut order: Vec<_> = (0..objects.len()).collect();
        order.sort_by_key(|&index| ranks[index]);
        Ok(order.into_iter().map(|index| objects[index].0).collect())
    }
    /// Resolve dependency edges through the parent columns themselves. Stored
    /// parents are constrained by their full typed identity; pending parents
    /// use bounded, catalog-typed comparisons in supported concrete domains.
    async fn native_flush_reference_matches(
        connection: &C,
        cx: &Cx,
        reference: &FlushReference,
        parents: &[(usize, &TrackedObject, Value)],
        keys: &[Value],
    ) -> Outcome<FlushReferenceMatches, Error> {
        let dialect = connection.dialect();
        let width = reference.parent_columns.len();
        let to_lookup = |key: &Value| -> Result<Value, Error> {
            let Value::Array(values) = key else {
                return Err(Error::Custom(
                    "flush dependency requires a complete tuple".into(),
                ));
            };
            if values.len() != width || values.is_empty() {
                return Err(Error::Custom(
                    "flush dependency tuple has the wrong width".into(),
                ));
            }
            Ok(if width == 1 {
                values[0].clone()
            } else {
                key.clone()
            })
        };
        let requests: Vec<_> = match keys.iter().map(to_lookup).collect::<Result<_, _>>() {
            Ok(keys) => keys,
            Err(error) => return Outcome::Err(error),
        };
        let mut matches = FlushReferenceMatches::default();
        for (parent_index, tracked, tuple) in parents {
            let pending = tracked.state == ObjectState::New;
            if pending {
                let mut compared = keys.to_vec();
                compared.push(tuple.clone());
                if !flush_pending_reference_domain_supported(tracked, reference, &compared) {
                    matches.unresolved_inserts.push((*parent_index, format!(
                        "cannot compare unflushed parent keys for {} through {:?} in their native SQL domain; flush these parent INSERTs before deleting referenced rows",
                        reference.parent_table, reference.parent_columns,
                    )));
                    continue;
                }
            }
            let source = match flush_reference_source(tracked, reference, dialect, pending) {
                Ok(source) => source,
                Err(error) if pending => {
                    matches
                        .unresolved_inserts
                        .push((*parent_index, error.to_string()));
                    continue;
                }
                Err(error) => return Outcome::Err(error),
            };
            let reserved = if pending && dialect == sqlmodel_core::Dialect::Mysql {
                source.params.len().saturating_mul(2)
            } else {
                source.params.len()
            };
            // A pending parent adds one probe tuple to each comparison.
            let capacity = match relationship_batch_capacity(
                dialect,
                width,
                reserved.saturating_add(if pending { width } else { 0 }),
                if pending { 499 } else { 500 },
            ) {
                Ok(capacity) => capacity,
                Err(error) => return Outcome::Err(error),
            };
            let mut seen = HashSet::new();
            for (batch, chunk) in requests.chunks(capacity).enumerate() {
                let first = batch * capacity;
                let statement = if pending {
                    let requested: Vec<_> = chunk
                        .iter()
                        .enumerate()
                        .map(|(index, value)| (first + index, value))
                        .collect();
                    let probe = match to_lookup(tuple) {
                        Ok(probe) => probe,
                        Err(error) => return Outcome::Err(error),
                    };
                    build_pending_relationship_comparison(
                        dialect,
                        reference.parent_table,
                        &reference.parent_columns,
                        &requested,
                        &[(*parent_index, &probe)],
                        Some(&source),
                    )
                } else {
                    let columns: Vec<_> =
                        source.columns.iter().map(|(_, sql)| sql.clone()).collect();
                    indexed_relationship_requests(
                        dialect,
                        reference.parent_table,
                        &columns,
                        chunk,
                        source.params.len(),
                        first,
                    )
                    .map(|(join, index, bindings)| {
                        let mut params = source.params.clone();
                        params.extend(bindings);
                        (
                            format!(
                                "SELECT {index} AS {} FROM {} {join}",
                                dialect.quote_identifier("__sqlmodel_request_index"),
                                source.from,
                            ),
                            params,
                        )
                    })
                };
                let (sql, params) = match statement {
                    Ok(statement) => statement,
                    Err(error) => return Outcome::Err(error),
                };
                if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                    return outcome.map(|()| matches);
                }
                let rows = match connection.query(cx, &sql, &params).await {
                    Outcome::Ok(rows) => rows,
                    failure => return failure.map(|_| matches),
                };
                for row in rows {
                    let index = match collection_result_index(
                        &row,
                        "__sqlmodel_request_index",
                        requests.len(),
                    ) {
                        Ok(index) if (first..first + chunk.len()).contains(&index) => index,
                        Ok(_) => return Outcome::Err(Error::Custom(
                            "native flush dependency lookup returned an index outside its batch"
                                .into(),
                        )),
                        Err(error) => return Outcome::Err(error),
                    };
                    if !seen.insert(index) {
                        return Outcome::Err(Error::Custom(
                            "native flush dependency lookup returned an ambiguous parent identity"
                                .into(),
                        ));
                    }
                    if pending {
                        match row.get_named::<i64>("__sqlmodel_probe_index") {
                            Ok(probe) if usize::try_from(probe).ok() == Some(*parent_index) => {}
                            Ok(_) => return Outcome::Err(Error::Custom(
                                "native flush dependency lookup returned an invalid parent index"
                                    .into(),
                            )),
                            Err(error) => return Outcome::Err(error),
                        }
                        matches
                            .inserts
                            .entry(index)
                            .or_default()
                            .push(*parent_index);
                    } else {
                        matches.deleted.insert(index);
                    }
                }
            }
        }
        Outcome::Ok(matches)
    }

    /// Save reference changes that would otherwise be erased or rejected by
    /// a pending parent DELETE. Insert only the new rows those saves require.
    async fn saves_before_deletes(
        &mut self,
        cx: &Cx,
        locked_snapshots: &HashMap<ObjectKey, RowSnapshot>,
        cascade_targets: &HashMap<FlushReference, CollectionBatchKeys>,
    ) -> Outcome<PreDeleteSaves, Error> {
        use std::collections::HashSet;

        if self.pending_delete.is_empty() || self.pending_dirty.is_empty() {
            return Outcome::Ok(PreDeleteSaves::default());
        }
        let mut seen = HashSet::new();
        let objects: Vec<_> = self
            .pending_dirty
            .iter()
            .chain(&self.pending_new)
            .chain(&self.pending_delete)
            .filter(|key| seen.insert(**key))
            .filter_map(|key| self.identity_map.get(key).map(|object| (*key, object)))
            .collect();
        let mut before = Vec::new();
        let mut original = Vec::new();
        let mut current = Vec::new();
        let mut references = HashSet::new();
        for (index, (key, tracked)) in objects.iter().enumerate() {
            let snapshot = locked_snapshots
                .get(key)
                .map(std::ops::Deref::deref)
                .or(tracked.original_state.as_deref());
            tracked.flush_table_rows(index, snapshot, &mut before);
            tracked.flush_table_rows(index, tracked.original_state.as_deref(), &mut original);
            tracked.flush_table_rows(index, None, &mut current);
            for relationship in tracked.relationships {
                let (child_table, child_columns, parent_table, parent_columns) =
                    match relationship.kind {
                        sqlmodel_core::RelationshipKind::OneToMany
                        | sqlmodel_core::RelationshipKind::OneToOne
                            if !relationship.remote_key_cols().is_empty() =>
                        {
                            (
                                relationship.related_table,
                                relationship.remote_key_cols().to_vec(),
                                tracked.table_name,
                                if relationship.local_key_cols().is_empty() {
                                    tracked.pk_columns.clone()
                                } else {
                                    relationship.local_key_cols().to_vec()
                                },
                            )
                        }
                        sqlmodel_core::RelationshipKind::ManyToOne => (
                            tracked.table_name,
                            relationship.local_key_cols().to_vec(),
                            relationship.related_table,
                            if relationship.remote_key_cols().is_empty() {
                                let declared = (relationship.related_primary_key_fn)();
                                if declared.is_empty() {
                                    (relationship.related_fields_fn)()
                                        .iter()
                                        .filter(|field| field.primary_key)
                                        .map(|field| field.column_name)
                                        .collect()
                                } else {
                                    declared.to_vec()
                                }
                            } else {
                                relationship.remote_key_cols().to_vec()
                            },
                        ),
                        _ => continue,
                    };
                if !child_columns.is_empty() && child_columns.len() == parent_columns.len() {
                    references.insert(FlushReference {
                        child_table,
                        child_columns,
                        parent_table,
                        parent_columns,
                    });
                }
            }
        }
        let physical_tables: HashSet<_> = before.iter().map(|row| row.table).collect();
        for row in &mut current {
            let tracked = objects[row.object].1;
            let prior = before
                .iter()
                .find(|prior| prior.object == row.object && prior.table == row.table);
            // A shared-table writer can change columns the caller never edited.
            // Project the actual result of changed-column UPDATEs onto the
            // freshly locked row before reasoning about its FK dependencies.
            if tracked.state != ObjectState::Deleted
                && locked_snapshots.contains_key(&objects[row.object].0)
            {
                let baseline = original
                    .iter()
                    .find(|previous| previous.object == row.object && previous.table == row.table);
                for (index, column) in row.columns.iter().enumerate() {
                    if row.values.get(index) == baseline.and_then(|previous| previous.value(column))
                        && let Some(stored) = prior.and_then(|previous| previous.value(column))
                    {
                        row.values.to_mut()[index] = stored.clone();
                    }
                }
            }
            let groups = match foreign_key_groups(row.fields) {
                Ok(groups) => groups,
                Err(error) => return Outcome::Err(error),
            };
            for group in groups {
                let parent_table = match resolve_flush_foreign_table(
                    self.connection.dialect(),
                    row.table,
                    group.foreign_table,
                    physical_tables.iter().copied(),
                ) {
                    Ok(Some(table)) => table,
                    Ok(None) => continue,
                    Err(error) => return Outcome::Err(error),
                };
                references.insert(FlushReference {
                    child_table: row.table,
                    child_columns: group.fields.iter().map(|field| field.column_name).collect(),
                    parent_table,
                    parent_columns: group.foreign_columns,
                });
            }
            for field in row.fields {
                let Some(index) = row
                    .columns
                    .iter()
                    .position(|column| *column == field.column_name)
                else {
                    continue;
                };
                // Plan the values SQL can actually write. Skipped columns
                // cannot establish a new dependency or rescue a deleted child.
                if tracked.state == ObjectState::New && (field.skip_insert || field.computed) {
                    row.values.to_mut()[index] = Value::Default;
                } else if tracked.state != ObjectState::New
                    && field.skip_update
                    && let Some(value) = prior.and_then(|prior| prior.value(field.column_name))
                {
                    row.values.to_mut()[index] = value.clone();
                }
            }
        }
        references.extend(cascade_targets.keys().cloned());
        let removed: HashSet<_> = objects
            .iter()
            .enumerate()
            .filter_map(|(index, (_, tracked))| {
                let deleted_through_another_view =
                    objects.iter().enumerate().any(|(other, (_, candidate))| {
                        candidate.state == ObjectState::Deleted
                            && candidate.same_primary_key(tracked)
                            && current.iter().filter(|row| row.object == index).any(|row| {
                                current.iter().any(|other_row| {
                                    other_row.object == other && other_row.table == row.table
                                })
                            })
                    });
                deleted_through_another_view.then_some(index)
            })
            .collect();
        let mut updates = HashSet::new();
        let mut still_referenced = HashSet::new();
        let mut prerequisites = vec![HashSet::new(); objects.len()];
        let mut unresolved_prerequisites = vec![None; objects.len()];
        let mut references: Vec<_> = references.into_iter().collect();
        references.sort_unstable();
        for reference in references {
            let mut deleted = CollectionBatchKeys::default();
            if let Some(targets) = cascade_targets.get(&reference) {
                for tuple in &targets.values {
                    deleted.insert(tuple.clone());
                }
            }
            let mut inserts: HashMap<u64, Vec<(usize, Value)>> = HashMap::new();
            let mut parents = Vec::new();
            for (index, (_, tracked)) in objects.iter().enumerate() {
                let rows = if tracked.state == ObjectState::Deleted {
                    &before
                } else {
                    &current
                };
                let tuple = FlushReference::tuple(
                    rows,
                    index,
                    reference.parent_table,
                    &reference.parent_columns,
                );
                if tracked.state == ObjectState::Deleted {
                    if let Some(tuple) = tuple {
                        deleted.insert(tuple.clone());
                        parents.push((index, *tracked, tuple));
                    } else if reference.parent_columns.iter().all(|column| {
                        flush_reference_field(tracked, reference.parent_table, column).is_some()
                    }) {
                        // A cached nullable alternate key may have changed
                        // through another view or raw SQL. Its complete primary
                        // key, not the stale alternate tuple, owns this lookup.
                        parents.push((
                            index,
                            *tracked,
                            Value::Array(vec![Value::Null; reference.parent_columns.len()]),
                        ));
                    }
                } else if tracked.state == ObjectState::New
                    && let Some(tuple) = tuple
                {
                    inserts
                        .entry(CollectionBatchKeys::hash(&tuple))
                        .or_default()
                        .push((index, tuple.clone()));
                    parents.push((index, *tracked, tuple));
                }
            }

            let mut requested = CollectionBatchKeys::default();
            let mut tuples = Vec::with_capacity(objects.len());
            for (index, (_, tracked)) in objects.iter().enumerate() {
                let eligible = matches!(
                    tracked.state,
                    ObjectState::New | ObjectState::Persistent | ObjectState::Expired
                );
                let previous = eligible
                    .then(|| {
                        FlushReference::tuple(
                            &before,
                            index,
                            reference.child_table,
                            &reference.child_columns,
                        )
                    })
                    .flatten();
                let next = eligible
                    .then(|| {
                        FlushReference::tuple(
                            &current,
                            index,
                            reference.child_table,
                            &reference.child_columns,
                        )
                    })
                    .flatten();
                let previous_index = previous
                    .as_ref()
                    .map(|tuple| requested.insert_relationship_lookup(tuple.clone()));
                let next_index = next
                    .as_ref()
                    .map(|tuple| requested.insert_relationship_lookup(tuple.clone()));
                tuples.push((previous, next, previous_index, next_index));
            }
            let integer_tuple = |tuple: &Value| {
                matches!(
                    tuple,
                    Value::Array(values) if values.iter().all(|value| matches!(
                        value,
                        Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_)
                    ))
                )
            };
            let exact_integer = parents.iter().all(|(_, parent, tuple)| {
                flush_reference_has_exact_integer_domain(parent, &reference) && integer_tuple(tuple)
            }) && requested.values.iter().all(integer_tuple);
            let native = if parents.is_empty() || requested.values.is_empty() || exact_integer {
                None
            } else {
                match Self::native_flush_reference_matches(
                    &self.connection,
                    cx,
                    &reference,
                    &parents,
                    &requested.values,
                )
                .await
                {
                    Outcome::Ok(matches) => Some(matches),
                    failure => return failure.map(|_| PreDeleteSaves::default()),
                }
            };
            for (index, (key, tracked)) in objects.iter().enumerate() {
                if !matches!(
                    tracked.state,
                    ObjectState::New | ObjectState::Persistent | ObjectState::Expired
                ) {
                    continue;
                }
                let (previous, next, previous_index, next_index) = &tuples[index];
                let next_deleted = native.as_ref().map_or_else(
                    || {
                        next.as_ref()
                            .is_some_and(|tuple| deleted.lookup(tuple).is_some())
                    },
                    |native| next_index.is_some_and(|index| native.deleted.contains(&index)),
                );
                let previous_deleted = native.as_ref().map_or_else(
                    || {
                        previous
                            .as_ref()
                            .is_some_and(|tuple| deleted.lookup(tuple).is_some())
                    },
                    |native| previous_index.is_some_and(|index| native.deleted.contains(&index)),
                );
                if next_deleted {
                    still_referenced.insert(index);
                }
                if self.pending_dirty.contains(key)
                    && !removed.contains(&index)
                    && let Some(previous) = previous
                    && previous_deleted
                    && !next
                        .as_ref()
                        .is_some_and(|next| CollectionBatchKeys::equivalent(previous, next))
                    && !next_deleted
                {
                    updates.insert(index);
                }
                if let Some(native) = &native {
                    if next.is_some()
                        && let Some((_, reason)) = native
                            .unresolved_inserts
                            .iter()
                            .find(|(parent, _)| *parent != index)
                    {
                        unresolved_prerequisites[index] = Some(reason.clone());
                    }
                    if let Some(parents) = next_index.and_then(|index| native.inserts.get(&index)) {
                        for parent in parents {
                            if *parent != index {
                                prerequisites[index].insert(*parent);
                            }
                        }
                    }
                } else if let Some(next) = next
                    && let Some(parents) = inserts.get(&CollectionBatchKeys::hash(next))
                {
                    for (parent, tuple) in parents {
                        if *parent != index && CollectionBatchKeys::equivalent(next, tuple) {
                            prerequisites[index].insert(*parent);
                        }
                    }
                }
            }
        }
        updates.retain(|index| !still_referenced.contains(index));
        let mut queue: Vec<_> = updates.iter().copied().collect();
        let mut needed = HashSet::new();
        while let Some(index) = queue.pop() {
            // An unrelated pending model must not make an ordinary flush
            // fail. Refuse an unresolved edge only if this row really needs
            // an early save (or is one of that save's INSERT prerequisites).
            if let Some(reason) = &unresolved_prerequisites[index] {
                return Outcome::Err(Error::Custom(reason.clone()));
            }
            for parent in &prerequisites[index] {
                if needed.insert(*parent) {
                    queue.push(*parent);
                }
            }
        }
        let mut insert_indices: Vec<_> = (0..objects.len())
            .filter(|index| needed.contains(index))
            .collect();
        let positions: HashMap<_, _> = insert_indices
            .iter()
            .enumerate()
            .map(|(position, index)| (*index, position))
            .collect();
        let mut outgoing = vec![Vec::new(); insert_indices.len()];
        for child in &insert_indices {
            for parent in &prerequisites[*child] {
                if let Some(position) = positions.get(parent) {
                    outgoing[*position].push(positions[child]);
                }
            }
        }
        let tables: Vec<_> = insert_indices
            .iter()
            .map(|index| objects[*index].1.table_name)
            .collect();
        if let Ok(ranks) = flush::dependency_ranks(&tables, &outgoing) {
            insert_indices.sort_by_key(|index| ranks[positions[index]]);
        }
        let insert_keys = insert_indices
            .into_iter()
            .map(|index| objects[index].0)
            .collect();
        let update_keys = objects
            .iter()
            .enumerate()
            .filter(|(index, _)| updates.contains(index))
            .map(|(_, (key, _))| *key)
            .collect();
        let mut snapshots = HashMap::new();
        for index in updates {
            let (key, tracked) = objects[index];
            let Some(row) = current
                .iter()
                .find(|row| row.object == index && row.table == tracked.table_name)
            else {
                continue;
            };
            let parent = tracked
                .inheritance
                .parent
                .filter(|_| tracked.inheritance.strategy.requires_join())
                .and_then(|table| {
                    current
                        .iter()
                        .find(|row| row.object == index && row.table == table)
                })
                .map(|row| {
                    row.columns
                        .iter()
                        .copied()
                        .zip(row.values.iter().cloned())
                        .collect::<Vec<_>>()
                });
            let snapshot = snapshot_values(&row.values, parent.as_deref());
            snapshots.insert(key, snapshot);
        }
        Outcome::Ok(PreDeleteSaves {
            inserts: insert_keys,
            updates: update_keys,
            snapshots,
        })
    }

    async fn flush_inserts(&mut self, cx: &Cx, inserts: &[ObjectKey]) -> Outcome<(), Error> {
        let dialect = self.connection.dialect();
        for key in inserts {
            let mut persisted_key = *key;
            if let Some(tracked) = self.identity_map.get_mut(key) {
                // A prerequisite save may already have inserted this queued row.
                if tracked.state != ObjectState::New {
                    continue;
                }

                let mut parent = match tracked.parent_insert(dialect) {
                    Ok(parent) => parent,
                    Err(error) => return Outcome::Err(error),
                };
                let joined = parent.is_some();
                // A joined row inserts the parent first. Build the child statement
                // only after its database-assigned parent key has reached the model.
                loop {
                    let writing_parent = parent.is_some();
                    let insert_kind = if !joined {
                        "Session"
                    } else if writing_parent {
                        "joined parent"
                    } else {
                        "joined child"
                    };
                    let mut insert = match parent
                        .take()
                        .map_or_else(|| tracked.insert_statement(dialect), Ok)
                    {
                        Ok(insert) => insert,
                        Err(error) => return Outcome::Err(error),
                    };
                    if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx)
                    {
                        return outcome;
                    }
                    if let Some(error) =
                        arm_flush_write(self.in_transaction, &mut self.rollback_required)
                    {
                        return Outcome::Err(error);
                    }
                    let generated = if let Some(column) = insert.generated_column {
                        let Some(tracking) = tracked.insert_tracking else {
                            return Outcome::Err(Error::Custom(
                                "Session has no generated-key assignment callback for this model"
                                    .into(),
                            ));
                        };
                        let id = if dialect != sqlmodel_core::Dialect::Mysql {
                            // An ignored SQLite INSERT can leave last_insert_rowid
                            // pointing at an unrelated row. RETURNING proves
                            // that this statement actually supplied the key.
                            if dialect == sqlmodel_core::Dialect::Sqlite {
                                insert.sql.push_str(" RETURNING ");
                                insert.sql.push_str(&dialect.quote_identifier(column));
                            }
                            let rows = match self
                                .connection
                                .query(cx, &insert.sql, &insert.values)
                                .await
                            {
                                Outcome::Ok(rows) => rows,
                                failure => return failure.map(|_| ()),
                            };
                            self.inserted_in_transaction.insert(*key);
                            if rows.len() != 1 {
                                return Outcome::Err(Error::Custom(format!(
                                    "{insert_kind} INSERT must return exactly one generated key"
                                )));
                            }
                            match rows[0].get_as::<i64>(0) {
                                Ok(id) => id,
                                Err(error) => return Outcome::Err(error),
                            }
                        } else {
                            match self
                                .connection
                                .insert(cx, &insert.sql, &insert.values)
                                .await
                            {
                                Outcome::Ok(id) => {
                                    self.inserted_in_transaction.insert(*key);
                                    // MySQL's driver uses the current INSERT's OK
                                    // packet, not a stale SQL LAST_INSERT_ID()
                                    // register. Zero still does not identify a
                                    // generated row and must never attach the
                                    // pending model to an existing zero key.
                                    if id == 0 {
                                        return Outcome::Err(Error::Custom(format!(
                                            "{insert_kind} INSERT returned no generated key"
                                        )));
                                    }
                                    id
                                }
                                Outcome::Err(error) => return Outcome::Err(error),
                                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                            }
                        };
                        Some((tracking, column, id))
                    } else {
                        match self
                            .connection
                            .execute(cx, &insert.sql, &insert.values)
                            .await
                        {
                            Outcome::Ok(count) => {
                                self.inserted_in_transaction.insert(*key);
                                if count != 1 {
                                    return Outcome::Err(Error::Custom(format!(
                                        "{insert_kind} INSERT expected one row, affected {count}"
                                    )));
                                }
                                None
                            }
                            Outcome::Err(error) => return Outcome::Err(error),
                            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                        }
                    };
                    if let Some((tracking, column, id)) = generated {
                        if let Err(error) = (tracking.assign_key)(tracked, column, id) {
                            return Outcome::Err(error);
                        }
                        persisted_key = ObjectKey {
                            type_id: key.type_id,
                            pk_hash: hash_values(&tracked.pk_values),
                            transient: false,
                        };
                    }
                    if !writing_parent {
                        break;
                    }
                }
                if joined {
                    if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx)
                    {
                        return outcome;
                    }
                    // AFTER triggers can move or remove either physical row
                    // after its INSERT was acknowledged. Validate the complete
                    // typed identity in SQL before publishing persistence.
                    match Self::lock_joined_row(&self.connection, cx, tracked).await {
                        Outcome::Ok(_) => {}
                        failure => return failure.map(|_| ()),
                    }
                } else {
                    match Self::verify_written_row(&self.connection, cx, tracked, "INSERT").await {
                        Outcome::Ok(()) => {}
                        failure => return failure,
                    }
                }
                if let Err(error) =
                    self.model_events
                        .fire(key.type_id, tracked, ModelEvent::AfterInsert)
                {
                    return Outcome::Err(error);
                }
                tracked.state = ObjectState::Persistent;
                tracked.original_state = Some(tracked.row_snapshot());
            }
            if persisted_key != *key {
                if self.identity_map.contains_key(&persisted_key) {
                    return Outcome::Err(Error::Custom(
                        "generated primary key conflicts with another tracked model".to_string(),
                    ));
                }
                if let Some(tracked) = self.identity_map.remove(key) {
                    self.identity_map.insert(persisted_key, tracked);
                }
                self.inserted_in_transaction.remove(key);
                self.inserted_in_transaction.insert(persisted_key);
            }
            self.pending_new.retain(|pending| pending != key);
        }

        Outcome::Ok(())
    }

    async fn flush_updates(&mut self, cx: &Cx, dirty: &[ObjectKey]) -> Outcome<(), Error> {
        let dialect = self.connection.dialect();
        let mut shared_writes: HashMap<(&'static str, u64), Vec<ObjectKey>> = HashMap::new();
        for key in dirty {
            if let Some(tracked) = self.identity_map.get_mut(key) {
                // Explicit expiration preserves queued edits until flush.
                if !matches!(
                    tracked.state,
                    ObjectState::Persistent | ObjectState::Expired
                ) {
                    continue;
                }

                // Skip objects without primary keys - cannot safely UPDATE without WHERE clause
                if tracked.pk_columns.is_empty() || tracked.pk_values.is_empty() {
                    tracing::warn!(
                        table = tracked.table_name,
                        "Skipping UPDATE for object without primary key - cannot identify row"
                    );
                    continue;
                }

                if tracked.pk_columns.len() != tracked.pk_values.len() {
                    return Outcome::Err(Error::Custom("incomplete UPDATE primary key".into()));
                }

                if tracked.shared_row_stale {
                    // Keep the old snapshot for changed-column comparison. Reads
                    // after this flush must still reload the rest of this clone.
                    tracked.state = ObjectState::Expired;
                    tracked.expired_attributes = None;
                }

                // Compare the current bound values with the last acknowledged row.
                let current_state = tracked.row_snapshot();
                let is_dirty = tracked.original_state.as_ref() != Some(&current_state);

                if !is_dirty {
                    continue;
                }

                if let Err(error) = tracked.validate_discriminator() {
                    return Outcome::Err(error);
                }

                // Build the UPDATE from the columns that changed since the
                // snapshot. Setting every column resent every value and turned
                // concurrent updates of different columns into lost updates
                // (found 2026-09; SQLAlchemy only SETs changed attributes).
                // Without a baseline every writable non-key column is set.
                let snapshot = tracked.original_state.as_deref();
                let parent = match tracked.validated_parent() {
                    Ok(parent) => parent,
                    Err(error) => return Outcome::Err(error),
                };
                let parent_update = parent.as_ref().and_then(|(table, fields, row)| {
                    tracked.update_statement(
                        dialect,
                        table,
                        fields,
                        row.iter().map(|(column, value)| (*column, value)),
                        snapshot.and_then(|values| values.get(tracked.values.len()..)),
                    )
                });
                let child_update = tracked.update_statement(
                    dialect,
                    tracked.table_name,
                    tracked.fields,
                    tracked.column_names.iter().copied().zip(&tracked.values),
                    snapshot,
                );
                if parent_update.is_none() && child_update.is_none() {
                    continue;
                }
                if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                    return outcome;
                }
                if let Some(error) =
                    arm_flush_write(self.in_transaction, &mut self.rollback_required)
                {
                    return Outcome::Err(error);
                }
                if parent.is_some() {
                    // Protect the shared base even for a parent-only edit. A
                    // removed child must never let its stale clone edit the base.
                    match Self::lock_joined_row(&self.connection, cx, tracked).await {
                        Outcome::Ok(_) => {}
                        Outcome::Err(error) => return Outcome::Err(error),
                        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                        Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                    }
                }
                // Plain model types can also map the same physical table.
                // Every write must invalidate other views of this complete key.
                let hash = tracked.physical_key_hash();
                if parent_update.is_some()
                    && let Some((table, _, _)) = &parent
                {
                    shared_writes.entry((*table, hash)).or_default().push(*key);
                }
                if child_update.is_some() {
                    shared_writes
                        .entry((tracked.table_name, hash))
                        .or_default()
                        .push(*key);
                }
                for (sql, params) in [parent_update, child_update].into_iter().flatten() {
                    if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx)
                    {
                        return outcome;
                    }
                    let affected = match self.connection.execute(cx, &sql, &params).await {
                        Outcome::Ok(affected) => affected,
                        Outcome::Err(error) => return Outcome::Err(error),
                        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                        Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                    };
                    if affected == 0 && parent.is_some() && dialect != sqlmodel_core::Dialect::Mysql
                    {
                        return Outcome::Err(Error::Custom(
                            "joined Session update did not affect the locked row".into(),
                        ));
                    }
                    if affected == 0 && dialect != sqlmodel_core::Dialect::Mysql {
                        return Outcome::Err(if tracked.discriminator().is_some() {
                            tracked.missing_subtype()
                        } else {
                            Error::Custom(format!(
                                "Session update did not affect the tracked row in {}",
                                tracked.table_name
                            ))
                        });
                    }
                }
                // The last physical UPDATE can trigger removal, rekeying or
                // subtype changes after its affected-row acknowledgement. Do
                // not advance the snapshot or retire this edit until its full
                // stored identity survives. The same current read accepts a
                // legitimate unchanged-row acknowledgement from MySQL.
                if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                    return outcome;
                }
                let verified = if parent.is_some() {
                    Self::lock_joined_row(&self.connection, cx, tracked)
                        .await
                        .map(|_| ())
                } else {
                    Self::verify_written_row(&self.connection, cx, tracked, "UPDATE").await
                };
                match verified {
                    Outcome::Ok(()) => {}
                    failure => return failure,
                }
                if let Err(error) =
                    self.model_events
                        .fire(key.type_id, tracked, ModelEvent::AfterUpdate)
                {
                    return Outcome::Err(error);
                }
                let previous = tracked.original_state.replace(current_state);
                if self.in_transaction
                    && !self.inserted_in_transaction.contains(key)
                    && !self.deleted_in_transaction.contains_key(key)
                    && let Some(snapshot) = previous
                {
                    self.rollback_snapshots.entry(*key).or_insert(snapshot);
                }
            }
        }
        self.pending_dirty.retain(|key| !dirty.contains(key));

        // Every queued edit has now used its own original snapshot. Expiring
        // another view earlier could discard its pending child or parent edit.
        if !shared_writes.is_empty() {
            let stale: Vec<_> = self
                .identity_map
                .iter()
                .filter_map(|(key, row)| {
                    if !matches!(row.state, ObjectState::Persistent | ObjectState::Expired) {
                        return None;
                    }
                    let base = row
                        .inheritance
                        .parent
                        .filter(|_| row.inheritance.strategy.requires_join());
                    let hash = row.physical_key_hash();
                    let changed_by_another =
                        std::iter::once(row.table_name).chain(base).any(|table| {
                            shared_writes.get(&(table, hash)).is_some_and(|writers| {
                                writers.iter().any(|writer| {
                                    writer != key
                                        && self
                                            .identity_map
                                            .get(writer)
                                            .is_some_and(|source| source.same_primary_key(row))
                                })
                            })
                        });
                    changed_by_another.then_some(*key)
                })
                .collect();
            for key in stale {
                if let Some(row) = self.identity_map.get_mut(&key) {
                    row.shared_row_stale = true;
                    row.state = ObjectState::Expired;
                    row.expired_attributes = None;
                }
            }
        }

        Outcome::Ok(())
    }

    /// Begin a transaction in the session's configured [`TransactionMode`].
    ///
    /// The statement is chosen per dialect (`BEGIN`, `BEGIN CONCURRENT`,
    /// `BEGIN IMMEDIATE`, ...). A mode the connection does not advertise via
    /// [`Connection::supports_transaction_mode`] is refused with
    /// [`sqlmodel_core::TransactionErrorKind::UnsupportedMode`].
    pub async fn begin(&mut self, cx: &Cx) -> Outcome<(), Error> {
        if cx.is_cancel_requested() {
            return Outcome::Cancelled(
                cx.cancel_reason()
                    .unwrap_or_else(|| CancelReason::user("Session::begin cancelled")),
            );
        }
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }
        if self.in_transaction {
            return Outcome::Ok(());
        }

        let mode = self.config.transaction_mode;
        let dialect = self.connection.dialect();
        if !self.connection.supports_transaction_mode(mode) {
            return Outcome::Err(Error::unsupported_transaction_mode(mode, dialect));
        }
        let Some(begin_sql) = mode.begin_statement(dialect) else {
            return Outcome::Err(Error::unsupported_transaction_mode(mode, dialect));
        };

        // BEGIN may reach the database before its future returns. Retain the
        // need for rollback if that future is dropped or its response is lost.
        self.rollback_required = true;
        match self.connection.execute(cx, begin_sql, &[]).await {
            Outcome::Ok(_) => {
                self.in_transaction = true;
                self.rollback_required = false;
                Outcome::Ok(())
            }
            Outcome::Err(e) => {
                if self.transaction_command_was_rejected(&e) {
                    self.rollback_required = false;
                }
                Outcome::Err(e)
            }
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    /// Create a database savepoint and capture this Session's unit of work.
    ///
    /// This begins the Session transaction when `auto_begin` is enabled, but
    /// does **not** flush. New objects, edits and deletions already queued at
    /// this boundary remain pending. If they are flushed later and the
    /// savepoint is rolled back, they become pending again with their original
    /// insertion tokens and pre-savepoint generated keys. Call [`Self::flush`]
    /// first when those writes should precede the database savepoint as well.
    ///
    /// Names must be unique among active savepoints (ignoring ASCII case),
    /// at most 63 ASCII bytes, and contain only letters, digits, `_` or `$`,
    /// with a letter or `_` first. These rules avoid dialect truncation and
    /// name-resolution differences. SQL identifiers are still quoted.
    ///
    /// The snapshot clones tracked models, including their relationship caches
    /// and skipped fields. Model clones must own their mutable state: shared
    /// interior mutations, external effects and already-fired event callbacks
    /// cannot be undone. Callback registration and query statistics are not
    /// transactional. Savepoint commands do not fire commit/rollback events.
    ///
    /// Failed or dropped commands block further writes until an acknowledged
    /// earlier savepoint or the whole transaction is rolled back. A savepoint
    /// whose creation was not acknowledged cannot be used for recovery.
    pub async fn savepoint(&mut self, cx: &Cx, name: &str) -> Outcome<(), Error> {
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }
        if name.len() > 63
            || !name
                .bytes()
                .next()
                .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$'))
        {
            return Outcome::Err(Error::Custom(
                "savepoint names must be 1-63 ASCII identifier bytes, starting with a letter or underscore"
                    .into(),
            ));
        }
        if self
            .savepoints
            .iter()
            .any(|savepoint| savepoint.name.eq_ignore_ascii_case(name))
        {
            return Outcome::Err(Error::Custom(format!(
                "Session savepoint {name:?} already exists"
            )));
        }
        // Clone before opening or touching a transaction. A broken model
        // Clone must not dispatch a savepoint with unusable recovery state.
        let state = match SessionSnapshot::capture(self) {
            Ok(state) => state,
            Err(error) => return Outcome::Err(error),
        };
        match self.ensure_transaction(cx).await {
            Outcome::Ok(()) => {}
            failure => return failure,
        }
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }
        let sql = format!(
            "SAVEPOINT {}",
            self.connection.dialect().quote_identifier(name)
        );
        self.rollback_required = true;
        match self.connection.execute(cx, &sql, &[]).await {
            Outcome::Ok(_) => {
                self.savepoints.push(SessionSavepoint {
                    name: name.to_string(),
                    state,
                });
                self.rollback_required = false;
                Outcome::Ok(())
            }
            failure => failure.map(|_| ()),
        }
    }

    #[allow(clippy::result_large_err)]
    fn savepoint_index(&self, name: &str) -> Result<usize, Error> {
        self.savepoints
            .iter()
            .position(|savepoint| savepoint.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                Error::Transaction(sqlmodel_core::error::TransactionError {
                    kind: TransactionErrorKind::SavepointNotFound,
                    message: format!("Session has no acknowledged savepoint {name:?}"),
                })
            })
    }

    /// Roll back SQL changes and tracking to an acknowledged savepoint.
    ///
    /// This can recover a failed flush without abandoning earlier transaction
    /// work. Models first tracked after the boundary are detached; earlier
    /// models, pending queues, generated-key tokens and outer rollback history
    /// are restored. Caller-owned clones are not changed. Later savepoints are
    /// discarded; the named savepoint remains active and can be reused.
    ///
    /// Recovery is published only after the database acknowledges `ROLLBACK
    /// TO SAVEPOINT`. An error, cancellation or dropped future keeps the
    /// current tracking and recovery requirement; retry with a live context or
    /// roll back the entire transaction. A server that already aborted the
    /// whole transaction cannot acknowledge the old savepoint, so that error
    /// cannot incorrectly make the Session writable. An uncertain COMMIT is
    /// never recoverable through a savepoint.
    pub async fn rollback_to(&mut self, cx: &Cx, name: &str) -> Outcome<(), Error> {
        if self.commit_outcome_unknown {
            return Outcome::Err(Self::unknown_commit_error(None));
        }
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }
        let index = match self.savepoint_index(name) {
            Ok(index) => index,
            Err(error) => return Outcome::Err(error),
        };
        // Prepare a reusable copy before dispatch, so no fallible model clone
        // separates the database acknowledgement from state restoration.
        let state = match self.savepoints[index].state.snapshot_clone() {
            Ok(state) => state,
            Err(error) => return Outcome::Err(error),
        };
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }
        let sql = format!(
            "ROLLBACK TO SAVEPOINT {}",
            self.connection
                .dialect()
                .quote_identifier(&self.savepoints[index].name)
        );
        self.rollback_required = true;
        match self.connection.execute(cx, &sql, &[]).await {
            Outcome::Ok(_) => {
                state.restore(self);
                self.savepoints.truncate(index + 1);
                self.rollback_required = false;
                Outcome::Ok(())
            }
            failure => failure.map(|_| ()),
        }
    }

    /// Release the innermost savepoint without committing or flushing.
    ///
    /// The Session retains all current tracking and pending writes, and an
    /// enclosing savepoint or whole-transaction rollback still undoes them.
    /// Releasing only the innermost boundary gives identical semantics on
    /// PostgreSQL, MySQL and SQLite. To discard multiple nested boundaries,
    /// release them in reverse creation order or roll back to an earlier one.
    /// A failed flush must be recovered before its savepoint can be released.
    pub async fn release(&mut self, cx: &Cx, name: &str) -> Outcome<(), Error> {
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }
        let index = match self.savepoint_index(name) {
            Ok(index) => index,
            Err(error) => return Outcome::Err(error),
        };
        if index + 1 != self.savepoints.len() {
            return Outcome::Err(Error::Custom(
                "only the innermost Session savepoint can be released".into(),
            ));
        }
        let sql = format!(
            "RELEASE SAVEPOINT {}",
            self.connection
                .dialect()
                .quote_identifier(&self.savepoints[index].name)
        );
        self.rollback_required = true;
        match self.connection.execute(cx, &sql, &[]).await {
            Outcome::Ok(_) => {
                self.savepoints.pop();
                self.rollback_required = false;
                Outcome::Ok(())
            }
            failure => failure.map(|_| ()),
        }
    }

    /// Flush pending changes to the database.
    ///
    /// This executes INSERT, UPDATE, and DELETE statements but does NOT commit.
    /// All writes require an active session transaction: the default configuration
    /// begins one automatically; with `auto_begin = false`, call [`Self::begin`]
    /// first. A flush that issues no writes may run without a transaction.
    /// Once a write is dispatched, an error, cancellation, panic, or dropped
    /// future requires [`Self::rollback`] before further writes or commit. Only
    /// a completely successful flush releases this recovery requirement.
    /// An UPDATE that affects no row is an error. On SQLite and PostgreSQL this
    /// also rejects writes suppressed by a trigger. MySQL unchanged-row counts
    /// are checked against a current locking read so an existing row succeeds.
    ///
    /// Pending INSERTs and DELETEs are ordered by their concrete foreign-key
    /// values declared in model field metadata, including self-referential
    /// trees. INSERT parents run first; DELETE children run first. Database-
    /// managed DELETE cycles retain all external child dependencies. If no
    /// ordering satisfies the known dependencies, the entire group retains
    /// caller order so the database can enforce deferred constraints at commit
    /// or reject an immediate constraint violation during the flush.
    /// Moves away from deleted parents are saved before their cascades. New
    /// rows needed by those moves are inserted first, including their own
    /// foreign-key prerequisites. Other insertions still follow deletions.
    /// Refresh a model after direct SQL changes its references before submitting
    /// further edits through this Session. Bulk writes and tracked shared-table
    /// views participate in dependency reconciliation automatically.
    /// Foreign keys must already contain their target values. Flush a parent
    /// that needs a generated key before assigning its ID to a new child.
    /// After rollback, pending DELETEs reload their database snapshots before
    /// dependency planning. All refreshes must succeed before any write runs.
    /// Cascades to joined models delete both physical rows by locked complete
    /// identities. Transitive cascades requiring ORM writes or descendant
    /// cache reconciliation are refused; delete those objects explicitly.
    /// A cascade's complete remote key must live on one physical table so
    /// pending moves through separately tracked base views remain recoverable.
    /// Passive relationships leave physical deletion to the database, and
    /// `passive_deletes = "all"` explicitly opts out of cache reconciliation.
    pub async fn flush(&mut self, cx: &Cx) -> Outcome<(), Error> {
        // A flush requested under an already-cancelled `Cx` must not touch the
        // database: the pending changes stay pending so a later flush with a
        // live `Cx` (or a rollback) can decide what happens to them.
        if cx.is_cancel_requested() {
            return Outcome::Cancelled(
                cx.cancel_reason()
                    .unwrap_or_else(|| CancelReason::user("Session::flush cancelled")),
            );
        }

        // Same for an exhausted `Cx` budget: nothing executes and nothing is
        // taken from the pending sets. A live budget is re-checked at every
        // statement boundary below.
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome;
        }
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        // Hand-written Model metadata is checked as well as derives. Validate
        // every pending physical table before callbacks, BEGIN, or a write
        // prefix can make a malformed composite constraint partially effective.
        for key in self
            .pending_new
            .iter()
            .chain(&self.pending_dirty)
            .chain(&self.pending_delete)
        {
            let Some(tracked) = self.identity_map.get(key) else {
                continue;
            };
            let parent_fields = tracked
                .inheritance
                .parent_fields_fn
                .filter(|_| tracked.inheritance.strategy.requires_join())
                .map(|fields| fields());
            for fields in std::iter::once(tracked.fields).chain(parent_fields) {
                let groups = match foreign_key_groups(fields) {
                    Ok(groups) => groups,
                    Err(error) => return Outcome::Err(error),
                };
                for group in groups {
                    if group.name.is_some()
                        && (flush_table_parts(group.foreign_table).is_none()
                            || group
                                .foreign_columns
                                .iter()
                                .any(|column| !plain_flush_identifier(column)))
                    {
                        return Outcome::Err(Error::Custom(
                            "Session grouped foreign keys require unquoted table and column metadata; dialect quoting is applied when SQL is generated".into(),
                        ));
                    }
                }
            }
        }
        if let Err(e) = self.event_callbacks.fire(SessionEvent::BeforeFlush) {
            return Outcome::Err(e);
        }

        // A row first loaded after a raw write has no reliable transaction-
        // start snapshot. Refresh rollback-expired rows participating in DELETE
        // ordering or cascades, including re-submitted reference changes.
        match self.refresh_rollback_dependency_snapshots(cx).await {
            Outcome::Ok(()) => {}
            failure => return failure,
        }

        // Instance hooks may change concrete foreign-key tuples. Prepare the
        // entire batch before either dependency ordering or cascade planning,
        // and publish no candidate if any callback rejects the batch.
        if let Err(error) = self.prepare_flush_model_events() {
            return Outcome::Err(error);
        }

        // Plan both write groups before a cascading DELETE can detach rows.
        // Keep the original queues owned by the session across every await.
        let inserts =
            match self.ordered_pending(&self.pending_new, ObjectState::New, &HashMap::new()) {
                Ok(inserts) => inserts,
                Err(error) => return Outcome::Err(error),
            };
        // Auto-begin transaction if configured
        if self.config.auto_begin && !self.in_transaction {
            match self.begin(cx).await {
                Outcome::Ok(()) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }

        let dialect = self.connection.dialect();

        // 1. Execute DELETEs first (to respect FK constraints), including explicit cascades.
        // Keep the queue owned by the session across every await. Dropping this
        // future must not discard work that has not completed.

        // Cascade planning: use relationship metadata on each deleted parent to proactively
        // delete dependent rows (and clean up link tables) when `passive_deletes` is not set.
        //
        // Lock the typed parent before cascading from a subtype, including PK-only
        // relationships. Other parents only need a lookup for non-PK source columns.
        let mut cascade_child_deletes_single: HashMap<(&'static str, &'static str), Vec<Value>> =
            HashMap::new();
        let mut cascade_child_deletes_composite: HashMap<CascadeChildDeleteKey, Vec<Vec<Value>>> =
            HashMap::new();
        let mut cascade_link_deletes_single: HashMap<(&'static str, &'static str), Vec<Value>> =
            HashMap::new();
        let mut cascade_link_deletes_composite: HashMap<CascadeChildDeleteKey, Vec<Vec<Value>>> =
            HashMap::new();
        let mut passive_children: HashMap<ObjectKey, Vec<(CascadeChildDeleteKey, Vec<Value>)>> =
            HashMap::new();
        let mut joined_cascades: Vec<JoinedCascadeDelete> = Vec::new();
        let mut passive_joined: HashMap<ObjectKey, Vec<(JoinedCascadeDelete, JoinedCascadeKeys)>> =
            HashMap::new();

        let mut base_aliases: HashMap<ObjectKey, Vec<ObjectKey>> = HashMap::new();
        let mut covered_base_deletes = std::collections::HashSet::new();
        let mut locked_snapshots = HashMap::new();
        // Bulk updates and other tracked model views retain the caller's dirty
        // baseline, but may already have moved its stored FK. Read that current
        // row while the transaction owns its lock before choosing early saves.
        if !self.pending_delete.is_empty() {
            for key in &self.pending_dirty {
                let Some(tracked) = self
                    .identity_map
                    .get(key)
                    .filter(|row| row.shared_row_stale)
                else {
                    continue;
                };
                if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                    return outcome;
                }
                if let Some(error) =
                    arm_flush_write(self.in_transaction, &mut self.rollback_required)
                {
                    return Outcome::Err(error);
                }
                let (mut sql, params) = (tracked.snapshot_query)(dialect, &tracked.pk_values);
                if dialect != sqlmodel_core::Dialect::Sqlite {
                    sql.push_str(" FOR UPDATE");
                }
                let rows = match self.connection.query(cx, &sql, &params).await {
                    Outcome::Ok(rows) => rows,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                };
                if let Some(row) = rows.first() {
                    match (tracked.snapshot_row)(row) {
                        Ok(snapshot) => {
                            locked_snapshots.insert(*key, snapshot);
                        }
                        Err(error) => return Outcome::Err(error),
                    }
                }
            }
        }
        let mut cascade_targets: HashMap<FlushReference, CollectionBatchKeys> = HashMap::new();
        for key in &self.pending_delete {
            let Some(tracked) = self.identity_map.get(key) else {
                continue;
            };
            if tracked.state != ObjectState::Deleted {
                continue;
            }
            let joined_row = if let Some(base) = tracked
                .inheritance
                .parent
                .filter(|_| tracked.inheritance.strategy.requires_join())
            {
                if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                    return outcome;
                }
                if let Some(error) =
                    arm_flush_write(self.in_transaction, &mut self.rollback_required)
                {
                    return Outcome::Err(error);
                }
                let row = match Self::lock_joined_row(&self.connection, cx, tracked).await {
                    Outcome::Ok(row) => row,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                };
                // The base or child may have been updated through another
                // tracked view or raw SQL. Plan from the row we just locked.
                if self.pending_delete.len() > 1 {
                    match (tracked.snapshot_row)(&row) {
                        Ok(snapshot) => {
                            locked_snapshots.insert(*key, snapshot);
                        }
                        Err(error) => return Outcome::Err(error),
                    }
                }
                // A separately tracked base is the same database row. Remove
                // its identity only after the two table DELETEs are acknowledged.
                for (base_key, candidate) in &self.identity_map {
                    if candidate.table_name != base
                        || candidate.state == ObjectState::New
                        || candidate.pk_columns.len() != tracked.pk_columns.len()
                    {
                        continue;
                    }
                    if candidate.same_primary_key(tracked) {
                        base_aliases.entry(*key).or_default().push(*base_key);
                        covered_base_deletes.insert(*base_key);
                    }
                }
                Some(row)
            } else {
                None
            };
            for rel in tracked.relationships {
                if !rel.cascade_delete || rel.is_passive_deletes_all() {
                    continue;
                }

                let target_columns = match rel.kind {
                    sqlmodel_core::RelationshipKind::OneToMany
                    | sqlmodel_core::RelationshipKind::OneToOne => rel.remote_key_cols(),
                    sqlmodel_core::RelationshipKind::ManyToMany => {
                        let Some(link) = rel.link_table.as_ref() else {
                            continue;
                        };
                        if rel.passive_deletes == sqlmodel_core::PassiveDeletes::Passive {
                            continue;
                        }
                        link.local_cols()
                    }
                    sqlmodel_core::RelationshipKind::ManyToOne => continue,
                };
                // A to-one relationship without an explicit reverse FK does
                // not describe children for an ORM-managed cascade.
                if target_columns.is_empty()
                    && rel.remote_keys.is_none()
                    && rel.link_table.is_none()
                {
                    continue;
                }
                let source = match Self::cascade_source(
                    &self.connection,
                    self.in_transaction,
                    cx,
                    tracked,
                    joined_row.as_ref(),
                    rel,
                    target_columns,
                )
                .await
                {
                    Outcome::Ok(Some(values)) => values,
                    Outcome::Ok(None) => continue,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                };
                match rel.kind {
                    sqlmodel_core::RelationshipKind::OneToMany
                    | sqlmodel_core::RelationshipKind::OneToOne => {
                        let parent_columns = if rel.local_key_cols().is_empty() {
                            tracked.pk_columns.clone()
                        } else {
                            rel.local_key_cols().to_vec()
                        };
                        cascade_targets
                            .entry(FlushReference {
                                child_table: rel.related_table,
                                child_columns: target_columns.to_vec(),
                                parent_table: tracked.table_name,
                                parent_columns: parent_columns.clone(),
                            })
                            .or_default()
                            .insert(Value::Array(source.clone()));
                        let inheritance = (rel.related_inheritance_fn)();
                        if inheritance.strategy.requires_join() && inheritance.parent.is_some() {
                            let cascade =
                                match JoinedCascadeDelete::new(dialect, *key, tracked, rel, source)
                                {
                                    Ok(cascade) => cascade,
                                    Err(error) => return Outcome::Err(error),
                                };
                            if let Some(&(physical_table, _)) = cascade.foreign_key.first()
                                && physical_table != cascade.child_table
                                && cascade
                                    .foreign_key
                                    .iter()
                                    .all(|(table, _)| *table == physical_table)
                            {
                                // A separately tracked base model can move the
                                // same FK without owning a child-table view.
                                cascade_targets
                                    .entry(FlushReference {
                                        child_table: physical_table,
                                        child_columns: cascade
                                            .foreign_key
                                            .iter()
                                            .map(|(_, column)| *column)
                                            .collect(),
                                        parent_table: tracked.table_name,
                                        parent_columns,
                                    })
                                    .or_default()
                                    .insert(Value::Array(cascade.sources[0].clone()));
                            }
                            if let Some(existing) = joined_cascades
                                .iter_mut()
                                .find(|existing| existing.same_target(&cascade))
                            {
                                existing.sources.extend(cascade.sources);
                            } else {
                                joined_cascades.push(cascade);
                            }
                            continue;
                        }
                        // With passive_deletes, the DB will delete children when the parent is deleted.
                        // Orphan tracking for Passive is handled after the parent delete succeeds.
                        if matches!(rel.passive_deletes, sqlmodel_core::PassiveDeletes::Passive) {
                            passive_children.entry(*key).or_default().push((
                                CascadeChildDeleteKey {
                                    table: rel.related_table,
                                    fk_cols: target_columns.to_vec(),
                                },
                                source,
                            ));
                            continue;
                        }
                        let subtype = inheritance
                            .discriminator_column
                            .zip(inheritance.discriminator_value);
                        if let [value] = source.as_slice()
                            && subtype.is_none()
                        {
                            cascade_child_deletes_single
                                .entry((rel.related_table, target_columns[0]))
                                .or_default()
                                .push(value.clone());
                        } else {
                            let mut columns = target_columns.to_vec();
                            let mut tuple = source;
                            if let Some((tag, kind)) = subtype {
                                // A shared table's FK also matches sibling kinds.
                                // Use the same typed tuple for SQL and cache cleanup.
                                columns.push(tag);
                                tuple.push(Value::from(kind));
                            }
                            cascade_child_deletes_composite
                                .entry(CascadeChildDeleteKey {
                                    table: rel.related_table,
                                    fk_cols: columns,
                                })
                                .or_default()
                                .push(tuple);
                        }
                    }
                    sqlmodel_core::RelationshipKind::ManyToMany => {
                        let Some(link) = rel.link_table else {
                            continue;
                        };
                        if let [value] = source.as_slice() {
                            cascade_link_deletes_single
                                .entry((link.table_name, target_columns[0]))
                                .or_default()
                                .push(value.clone());
                        } else {
                            cascade_link_deletes_composite
                                .entry(CascadeChildDeleteKey {
                                    table: link.table_name,
                                    fk_cols: target_columns.to_vec(),
                                })
                                .or_default()
                                .push(source);
                        }
                    }
                    sqlmodel_core::RelationshipKind::ManyToOne => {}
                }
            }
        }

        // Persist moves away from deleted parents before either ORM or
        // database cascades run. Their new targets may themselves need INSERTs.
        // Dependency reads can acquire locks and can be interrupted before
        // their acknowledgement. Keep recovery armed across the complete plan.
        if !self.pending_delete.is_empty()
            && !self.pending_dirty.is_empty()
            && let Some(error) = arm_flush_write(self.in_transaction, &mut self.rollback_required)
        {
            return Outcome::Err(error);
        }
        let saves = match self
            .saves_before_deletes(cx, &locked_snapshots, &cascade_targets)
            .await
        {
            Outcome::Ok(saves) => saves,
            failure => return failure.map(|_| ()),
        };
        match self.flush_inserts(cx, &saves.inserts).await {
            Outcome::Ok(()) => {}
            failure => return failure,
        }
        match self.flush_updates(cx, &saves.updates).await {
            Outcome::Ok(()) => {}
            failure => return failure,
        }
        // Cascade cache cleanup must compare the FK that was just written,
        // including shared columns preserved from the locked database row.
        locked_snapshots.extend(saves.snapshots);

        // A joined DELETE owns its base row. Exclude separately queued aliases
        // before ranking so their cached FKs cannot introduce spurious edges.
        let delete_keys: Cow<'_, [ObjectKey]> = if covered_base_deletes.is_empty() {
            Cow::Borrowed(&self.pending_delete)
        } else {
            Cow::Owned(
                self.pending_delete
                    .iter()
                    .copied()
                    .filter(|key| !covered_base_deletes.contains(key))
                    .collect(),
            )
        };
        let deletes =
            match self.ordered_pending(&delete_keys, ObjectState::Deleted, &locked_snapshots) {
                Ok(deletes) => deletes,
                Err(error) => return Outcome::Err(error),
            };

        let dedup_by_hash = |vals: &mut Vec<Value>| {
            let mut seen: std::collections::HashSet<u64> = std::collections::HashSet::new();
            vals.retain(|v| seen.insert(hash_values(std::slice::from_ref(v))));
        };

        // (a) Delete children first (one-to-many / one-to-one).
        for ((child_table, fk_col), mut pks) in cascade_child_deletes_single {
            dedup_by_hash(&mut pks);
            if pks.is_empty() {
                continue;
            }

            let placeholders: Vec<String> =
                (1..=pks.len()).map(|i| dialect.placeholder(i)).collect();
            let sql = format!(
                "DELETE FROM {table} WHERE {table}.{} IN ({})",
                dialect.quote_identifier(fk_col),
                placeholders.join(", "),
                table = dialect.quote_table(child_table)
            );

            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            if let Some(error) = arm_flush_write(self.in_transaction, &mut self.rollback_required) {
                return Outcome::Err(error);
            }
            match self.connection.execute(cx, &sql, &pks).await {
                Outcome::Ok(_) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }

            let tuples = pks.into_iter().map(|pk| vec![pk]).collect::<Vec<_>>();
            match self
                .detach_cascaded_children(cx, child_table, &[fk_col], &tuples, &locked_snapshots)
                .await
            {
                Outcome::Ok(()) => {}
                failure => return failure,
            }
        }

        // (a2) Delete children for composite foreign keys using row-value IN.
        for (key, mut tuples) in cascade_child_deletes_composite {
            if tuples.is_empty() {
                continue;
            }

            let mut seen: std::collections::HashSet<u64> = std::collections::HashSet::new();
            tuples.retain(|t| seen.insert(hash_values(t)));

            if tuples.is_empty() {
                continue;
            }

            let col_list = key
                .fk_cols
                .iter()
                .map(|c| {
                    format!(
                        "{}.{}",
                        dialect.quote_table(key.table),
                        dialect.quote_identifier(c)
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");

            let mut params: Vec<Value> = Vec::with_capacity(tuples.len() * key.fk_cols.len());
            let mut idx = 1;
            let tuple_sql: Vec<String> = tuples
                .iter()
                .map(|t| {
                    for v in t {
                        params.push(v.clone());
                    }
                    let inner = (0..key.fk_cols.len())
                        .map(|_| {
                            let ph = dialect.placeholder(idx);
                            idx += 1;
                            ph
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("({})", inner)
                })
                .collect();

            let sql = format!(
                "DELETE FROM {} WHERE ({}) IN ({})",
                dialect.quote_table(key.table),
                col_list,
                tuple_sql.join(", ")
            );

            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            if let Some(error) = arm_flush_write(self.in_transaction, &mut self.rollback_required) {
                return Outcome::Err(error);
            }
            match self.connection.execute(cx, &sql, &params).await {
                Outcome::Ok(_) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }

            match self
                .detach_cascaded_children(cx, key.table, &key.fk_cols, &tuples, &locked_snapshots)
                .await
            {
                Outcome::Ok(()) => {}
                failure => return failure,
            }
        }

        // (b) Clean up link-table rows for many-to-many relationships (association rows only).
        for ((link_table, local_col), mut pks) in cascade_link_deletes_single {
            dedup_by_hash(&mut pks);
            if pks.is_empty() {
                continue;
            }

            let placeholders: Vec<String> =
                (1..=pks.len()).map(|i| dialect.placeholder(i)).collect();
            let sql = format!(
                "DELETE FROM {table} WHERE {table}.{} IN ({})",
                dialect.quote_identifier(local_col),
                placeholders.join(", "),
                table = dialect.quote_table(link_table)
            );

            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }

            if let Some(error) = arm_flush_write(self.in_transaction, &mut self.rollback_required) {
                return Outcome::Err(error);
            }
            match self.connection.execute(cx, &sql, &pks).await {
                Outcome::Ok(_) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }

        // (b2) Clean up link-table rows for composite parent keys using row-value IN.
        for (key, mut tuples) in cascade_link_deletes_composite {
            if tuples.is_empty() {
                continue;
            }

            let mut seen: std::collections::HashSet<u64> = std::collections::HashSet::new();
            tuples.retain(|t| seen.insert(hash_values(t)));

            if tuples.is_empty() {
                continue;
            }

            let col_list = key
                .fk_cols
                .iter()
                .map(|c| {
                    format!(
                        "{}.{}",
                        dialect.quote_table(key.table),
                        dialect.quote_identifier(c)
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");

            let mut params: Vec<Value> = Vec::with_capacity(tuples.len() * key.fk_cols.len());
            let mut idx = 1;
            let tuple_sql: Vec<String> = tuples
                .iter()
                .map(|t| {
                    for v in t {
                        params.push(v.clone());
                    }
                    let inner = (0..key.fk_cols.len())
                        .map(|_| {
                            let ph = dialect.placeholder(idx);
                            idx += 1;
                            ph
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("({})", inner)
                })
                .collect();

            let sql = format!(
                "DELETE FROM {} WHERE ({}) IN ({})",
                dialect.quote_table(key.table),
                col_list,
                tuple_sql.join(", ")
            );

            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            if let Some(error) = arm_flush_write(self.in_transaction, &mut self.rollback_required) {
                return Outcome::Err(error);
            }
            match self.connection.execute(cx, &sql, &params).await {
                Outcome::Ok(_) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }

        // Capture after pending FK moves and association cleanup. Selecting
        // the complete joined identities prevents both orphan bases and a
        // later DELETE from reevaluating an inherited FK against another row.
        for cascade in joined_cascades {
            let keys = match self.capture_joined_cascade(cx, &cascade).await {
                Outcome::Ok(keys) => keys,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            };
            if let Some(owner) = cascade.passive_owner {
                passive_joined
                    .entry(owner)
                    .or_default()
                    .push((cascade, keys));
            } else {
                match self.execute_joined_cascade(cx, &cascade, &keys).await {
                    Outcome::Ok(()) => {
                        if let Err(error) = self.detach_joined_cascade(&cascade, &keys) {
                            return Outcome::Err(error);
                        }
                    }
                    failure => return failure,
                }
            }
        }

        for key in &deletes {
            self.expire_ordinary_delete_views(key);
            if let Some(tracked) = self.identity_map.get_mut(key) {
                // Skip if object was un-deleted (state changed from Deleted)
                if tracked.state != ObjectState::Deleted {
                    continue;
                }

                // Skip objects without primary keys - cannot safely DELETE without WHERE clause
                if tracked.pk_columns.is_empty() || tracked.pk_values.is_empty() {
                    tracing::warn!(
                        table = tracked.table_name,
                        "Skipping DELETE for object without primary key - cannot identify row"
                    );
                    continue;
                }
                if tracked.pk_columns.len() != tracked.pk_values.len() {
                    return Outcome::Err(Error::Custom("incomplete DELETE primary key".into()));
                }

                let mut params = Vec::new();
                let predicate = tracked.write_predicate(dialect, &mut params);
                let base = tracked
                    .inheritance
                    .parent
                    .filter(|_| tracked.inheritance.strategy.requires_join());
                for table in std::iter::once(tracked.table_name).chain(base) {
                    let sql = format!(
                        "DELETE FROM {} WHERE {predicate}",
                        dialect.quote_table(table)
                    );
                    if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx)
                    {
                        return outcome;
                    }
                    if let Some(error) =
                        arm_flush_write(self.in_transaction, &mut self.rollback_required)
                    {
                        return Outcome::Err(error);
                    }
                    match self.connection.execute(cx, &sql, &params).await {
                        Outcome::Ok(0) if tracked.discriminator().is_some() => {
                            return Outcome::Err(tracked.missing_subtype());
                        }
                        Outcome::Ok(count) if count != 1 => {
                            return Outcome::Err(Error::Custom(format!(
                                "Session DELETE expected one row in {table}, affected {count}"
                            )));
                        }
                        Outcome::Ok(_) => {}
                        Outcome::Err(error) => return Outcome::Err(error),
                        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                        Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                    }
                }

                // A trigger on the last table can recreate an earlier row.
                // Check every physical identity after the whole DELETE, before
                // firing callbacks, detaching aliases or retiring dependents.
                for table in std::iter::once(tracked.table_name).chain(base) {
                    if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                        return outcome;
                    }
                    let sql = tracked.physical_identity_query(dialect, table);
                    match self.connection.query_one(cx, &sql, &tracked.pk_values).await {
                        Outcome::Ok(None) => {}
                        Outcome::Ok(Some(_)) => return Outcome::Err(Error::Custom(format!(
                            "Session DELETE left the tracked primary key in {table}"
                        ))),
                        failure => return failure.map(|_| ()),
                    }
                }
                if let Err(error) =
                    self.model_events
                        .fire(key.type_id, tracked, ModelEvent::AfterDelete)
                {
                    return Outcome::Err(error);
                }
                let mut removed = base_aliases.remove(key).unwrap_or_default();
                removed.push(*key);
                for deleted in removed {
                    // A separately queued base alias had its before-delete
                    // callback during preflight. Its physical row was removed
                    // by this joined delete, so acknowledge that instance too.
                    if deleted != *key
                        && self.pending_delete.contains(&deleted)
                        && let Some(alias) = self.identity_map.get_mut(&deleted)
                        && let Err(error) =
                            self.model_events
                                .fire(deleted.type_id, alias, ModelEvent::AfterDelete)
                    {
                        return Outcome::Err(error);
                    }
                    self.pending_delete.retain(|pending| pending != &deleted);
                    self.pending_dirty.retain(|pending| pending != &deleted);
                    self.forget_deleted_object(&deleted);
                    if let Some(groups) = passive_children.remove(&deleted) {
                        for (target, tuple) in groups {
                            match self
                                .detach_cascaded_children(
                                    cx,
                                    target.table,
                                    &target.fk_cols,
                                    std::slice::from_ref(&tuple),
                                    &locked_snapshots,
                                )
                                .await
                            {
                                Outcome::Ok(()) => {}
                                failure => return failure,
                            }
                        }
                    }
                    if let Some(groups) = passive_joined.remove(&deleted) {
                        match self.reconcile_passive_joined_cascades(cx, &groups).await {
                            Outcome::Ok(()) => {}
                            failure => return failure,
                        }
                    }
                }
            }
        }
        self.pending_delete.clear();

        // Insert remaining rows after deletions release any unique keys.
        match self.flush_inserts(cx, &inserts).await {
            Outcome::Ok(()) => {}
            failure => return failure,
        }
        let dirty = self.pending_dirty.clone();
        match self.flush_updates(cx, &dirty).await {
            Outcome::Ok(()) => {}
            failure => return failure,
        }

        // Fire after_flush event
        if let Err(e) = self.event_callbacks.fire(SessionEvent::AfterFlush) {
            return Outcome::Err(e);
        }

        self.rollback_required = false;
        Outcome::Ok(())
    }

    /// Commit the current transaction.
    ///
    /// A driver-confirmed rollback returns
    /// [`TransactionErrorKind::AlreadyRolledBack`] after reconciling the tracked
    /// objects and firing `AfterRollback`. It never fires `AfterCommit`. If the
    /// rollback notification fails, that failure is logged while the original
    /// transaction error remains the result.
    /// A dispatched COMMIT without an authoritative acknowledgement leaves
    /// durability unknown. Subsequent writes and retries are blocked even if
    /// a cleanup rollback succeeds; inspect durable state using a new Session.
    pub async fn commit(&mut self, cx: &Cx) -> Outcome<(), Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        // Flush any pending changes first
        match self.flush(cx).await {
            Outcome::Ok(()) => {}
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }

        // Fire before_commit event (can abort)
        if let Err(e) = self.event_callbacks.fire(SessionEvent::BeforeCommit) {
            return Outcome::Err(e);
        }

        if self.in_transaction {
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            self.rollback_required = true;
            self.commit_outcome_unknown = true;
            match self.connection.commit_transaction(cx).await {
                Outcome::Ok(()) => {
                    self.in_transaction = false;
                    self.rollback_required = false;
                    self.commit_outcome_unknown = false;
                    // Record durability before user callbacks can fail or panic.
                    self.commit_generation = self.commit_generation.wrapping_add(1);
                }
                Outcome::Err(error) => {
                    if matches!(
                        &error,
                        Error::Transaction(transaction)
                            if transaction.kind == TransactionErrorKind::AlreadyRolledBack
                    ) {
                        self.in_transaction = false;
                        self.rollback_required = false;
                        self.commit_outcome_unknown = false;
                        self.reconcile_after_rollback();
                        if let Err(callback_error) =
                            self.event_callbacks.fire(SessionEvent::AfterRollback)
                        {
                            tracing::warn!(
                                error = %callback_error,
                                "after_rollback callback failed after confirmed transaction rollback"
                            );
                        }
                    } else if self.transaction_command_was_rejected(&error) {
                        // For example, a deferred FK violation may leave the
                        // transaction active so the caller can fix and commit.
                        self.rollback_required = false;
                        self.commit_outcome_unknown = false;
                    } else {
                        return Outcome::Err(Self::unknown_commit_error(Some(&error)));
                    }
                    return Outcome::Err(error);
                }
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }

        // The database has acknowledged these writes.
        self.savepoints.clear();
        self.inserted_in_transaction.clear();
        self.rollback_snapshots.clear();
        self.deleted_in_transaction.clear();

        // Expire objects if configured
        if self.config.expire_on_commit {
            for tracked in self.identity_map.values_mut() {
                if tracked.state == ObjectState::Persistent {
                    tracked.state = ObjectState::Expired;
                }
            }
        }

        // Fire after_commit event
        if let Err(e) = self.event_callbacks.fire(SessionEvent::AfterCommit) {
            return Outcome::Err(e);
        }

        Outcome::Ok(())
    }

    /// Run `work` against this session and commit, retrying the whole unit of
    /// work when a flush or the commit fails with a retryable error (a
    /// serialization failure, deadlock, or busy-snapshot conflict under
    /// [`TransactionMode::Concurrent`], for example).
    ///
    /// Between attempts rollback must be acknowledged before the identity map
    /// is cleared, so `work` must re-`add` / re-`get` everything it needs. A
    /// failed or interrupted cleanup retains the transaction and tracked work;
    /// call [`Self::rollback`] with a live context before writing or retrying.
    /// Dropping this future while an attempt owns an active transaction also
    /// requires explicit rollback. Recovery failures stop before retry policy
    /// evaluation. Original cancellation and panic outcomes remain authoritative
    /// when their cleanup fails.
    /// An uncertain COMMIT acknowledgement is never retried, including after
    /// a successful cleanup rollback, because the original writes may be durable.
    ///
    /// An acknowledged commit during the attempt prevents replay, including
    /// when an `AfterCommit` callback fails or `work` commits and then begins a
    /// later transaction. Any active remainder is rolled back without forgetting
    /// earlier committed objects. Transaction-control SQL issued directly through
    /// [`Self::connection`] bypasses this Session bookkeeping; leave transaction
    /// ownership to the Session when using this retry helper.
    ///
    /// An existing clean transaction is used for the first attempt. Put all
    /// replayable work inside the closure: statements issued before it cannot
    /// be recreated by replaying it. Every attempt checks the `Cx` budget before
    /// BEGIN or work, and cancellation is never retried. On give-up the returned
    /// error is the last failure, or
    /// [`sqlmodel_core::TransactionErrorKind::RetriesExhausted`] when the
    /// attempts ran out.
    ///
    /// ```ignore
    /// let moved = session
    ///     .with_retry(cx, &RetryPolicy::default(), async |cx, session| {
    ///         let mut from: Account = session.get(cx, 1i64).await?.expect("account 1");
    ///         from.balance -= 10;
    ///         session.mark_dirty(&from);
    ///         Outcome::Ok(10)
    ///     })
    ///     .await?;
    /// ```
    pub async fn with_retry<T, F>(
        &mut self,
        cx: &Cx,
        policy: &RetryPolicy,
        mut work: F,
    ) -> Outcome<T, Error>
    where
        F: AsyncFnMut(&Cx, &mut Self) -> Outcome<T, Error>,
    {
        let mut attempt: u32 = 0;
        loop {
            attempt += 1;
            match enforce_budget(cx) {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            }
            if let Some(error) = self.rollback_required_error() {
                return Outcome::Err(error);
            }

            // Open the transaction before `work` runs, so raw statements issued
            // through `self.connection()` inside the closure are part of the
            // retried unit (auto-begin would otherwise only start it at flush).
            if !self.in_transaction {
                match self.begin(cx).await {
                    Outcome::Ok(()) => {}
                    Outcome::Err(e) => {
                        // No work has run yet, but a lost BEGIN response may
                        // still own a transaction. Recover before another try.
                        match self.rollback_transaction_state(cx).await {
                            Outcome::Ok(()) => {}
                            Outcome::Err(error) => return Outcome::Err(error),
                            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
                        }
                        match policy.after_failure(cx, attempt, e).await {
                            RetryDecision::Retry => continue,
                            RetryDecision::GiveUp(e) => return Outcome::Err(e),
                        }
                    }
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                }
            }

            let failure = {
                // Install only after the boundary checks and successful BEGIN:
                // rejecting an untouched preexisting transaction must not mark
                // it for recovery. This owner survives every attempt await.
                let mut guard = RetryAttemptGuard { session: self };
                let session = guard.session();
                let generation = session.commit_generation;
                // BEGIN may consume the remaining budget. Its acknowledged
                // transaction is now owned by the guard, but work must not run
                // after the deadline or cancellation observed during BEGIN.
                let work_outcome = match enforce_budget(cx) {
                    Outcome::Ok(()) => work(cx, session).await,
                    Outcome::Err(error) => Outcome::Err(error),
                    Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
                    Outcome::Panicked(payload) => Outcome::Panicked(payload),
                };
                let outcome = match work_outcome {
                    Outcome::Ok(value) => session.commit(cx).await.map(|()| value),
                    Outcome::Err(error) => Outcome::Err(error),
                    Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
                    Outcome::Panicked(payload) => Outcome::Panicked(payload),
                };
                let committed = session.commit_generation != generation;
                if committed && !session.in_transaction && !session.commit_outcome_unknown {
                    // Preserve committed tracking even when a notification or
                    // the body returns a cancellation/panic after committing.
                    return outcome;
                }

                match outcome {
                    Outcome::Ok(value) => return Outcome::Ok(value),
                    Outcome::Err(error) => {
                        match session.reset_after_failed_attempt(cx, committed).await {
                            Outcome::Ok(()) => {}
                            Outcome::Err(cleanup_error) => {
                                tracing::warn!(
                                    original_error = %error,
                                    error = %cleanup_error,
                                    "retry rollback failed; preserving unfinished transaction state"
                                );
                                return Outcome::Err(cleanup_error);
                            }
                            Outcome::Cancelled(reason) => {
                                tracing::warn!(
                                    original_error = %error,
                                    ?reason,
                                    "retry rollback cancelled; preserving unfinished transaction state"
                                );
                                return Outcome::Cancelled(reason);
                            }
                            Outcome::Panicked(payload) => {
                                tracing::warn!(
                                    original_error = %error,
                                    ?payload,
                                    "retry rollback panicked; preserving unfinished transaction state"
                                );
                                return Outcome::Panicked(payload);
                            }
                        }
                        if committed {
                            return Outcome::Err(error);
                        }
                        error
                    }
                    Outcome::Cancelled(reason) => {
                        let cleanup = session.reset_after_failed_attempt(cx, committed).await;
                        if !cleanup.is_ok() {
                            tracing::warn!(
                                ?cleanup,
                                "retry rollback did not complete; preserving the original cancellation"
                            );
                        }
                        return Outcome::Cancelled(reason);
                    }
                    Outcome::Panicked(payload) => {
                        let cleanup = session.reset_after_failed_attempt(cx, committed).await;
                        if !cleanup.is_ok() {
                            tracing::warn!(
                                ?cleanup,
                                "retry rollback did not complete; preserving the original panic"
                            );
                        }
                        return Outcome::Panicked(payload);
                    }
                }
            };

            match policy.after_failure(cx, attempt, failure).await {
                RetryDecision::Retry => {}
                RetryDecision::GiveUp(e) => return Outcome::Err(e),
            }
        }
    }

    /// Reset only after acknowledged cleanup. A partially committed attempt
    /// cannot replay, so preserve its durable objects using normal rollback
    /// reconciliation instead of clearing the entire identity map.
    async fn reset_after_failed_attempt(&mut self, cx: &Cx, committed: bool) -> Outcome<(), Error> {
        if committed && !self.in_transaction && !self.commit_outcome_unknown {
            return Outcome::Ok(());
        }
        let cleanup = self.rollback_transaction_state(cx).await;
        if self.commit_outcome_unknown {
            if !cleanup.is_ok() {
                tracing::warn!(
                    ?cleanup,
                    "cleanup could not establish the outcome of the earlier COMMIT"
                );
            }
            return Outcome::Err(Self::unknown_commit_error(None));
        }
        match cleanup {
            Outcome::Ok(()) => {}
            failure => return failure,
        }
        if committed {
            self.reconcile_after_rollback();
        } else {
            self.identity_map.clear();
            self.inserted_in_transaction.clear();
            self.rollback_snapshots.clear();
            self.rollback_expired_snapshots.clear();
            self.deleted_in_transaction.clear();
            self.pending_new.clear();
            self.pending_delete.clear();
            self.pending_dirty.clear();
        }
        Outcome::Ok(())
    }

    /// Acknowledge rollback before releasing transaction ownership. Arming the
    /// recovery marker before await also protects a dropped rollback future.
    async fn rollback_transaction_state(&mut self, cx: &Cx) -> Outcome<(), Error> {
        if self.in_transaction || self.rollback_required {
            self.rollback_required = true;
            match self.connection.rollback_transaction(cx).await {
                Outcome::Ok(()) => {
                    self.in_transaction = false;
                    self.rollback_required = false;
                    self.savepoints.clear();
                }
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }
        Outcome::Ok(())
    }

    /// Roll back the current transaction, including unfinished retry recovery.
    /// Tracking changes only after the database acknowledges rollback. A failed
    /// or dropped rollback keeps writes blocked until a later rollback succeeds.
    /// After an uncertain COMMIT, this can release a remaining transaction but
    /// still returns [`TransactionErrorKind::CommitOutcomeUnknown`]. It does not
    /// report the earlier writes as rolled back or make them safe to replay.
    pub async fn rollback(&mut self, cx: &Cx) -> Outcome<(), Error> {
        match self.rollback_transaction_state(cx).await {
            Outcome::Ok(()) => {}
            failure => return failure,
        }
        if self.commit_outcome_unknown {
            return Outcome::Err(Self::unknown_commit_error(None));
        }

        self.reconcile_after_rollback();

        // Fire after_rollback event after state reflects the database outcome.
        if let Err(e) = self.event_callbacks.fire(SessionEvent::AfterRollback) {
            return Outcome::Err(e);
        }

        Outcome::Ok(())
    }

    /// Reconcile tracked objects after the database has acknowledged rollback.
    /// Kept synchronous so the entire transition finishes before callbacks run.
    fn reconcile_after_rollback(&mut self) {
        self.savepoints.clear();
        // Clear pending operations
        self.pending_new.clear();
        self.pending_delete.clear();
        self.pending_dirty.clear();

        // Objects inserted inside the rolled-back transaction have no row any
        // more: they become transient again (dropped from the map), so adding
        // them again inserts again. Until 2026-09 they stayed `Persistent`
        // and a later `add` was a silent no-op. Every other persistent object
        // is expired, because its in-memory state may reflect rolled-back
        // changes; the next `get` reloads it.
        let inserted = std::mem::take(&mut self.inserted_in_transaction);
        self.identity_map
            .retain(|key, tracked| tracked.state != ObjectState::New && !inserted.contains(key));

        // Restore original rows after discarding replacement INSERTs with the
        // same keys. A flushed DELETE must not destroy insertion tokens or make
        // reattaching the rolled-back row attempt a duplicate INSERT.
        self.identity_map
            .extend(self.deleted_in_transaction.drain());

        // Restore known baselines for re-submitted edits while preserving
        // expired clones and insertion tokens. A row first observed inside
        // this transaction can still have an unknown earlier state, so delete
        // planning must refresh surviving identities before trusting them.
        for (key, snapshot) in self.rollback_snapshots.drain() {
            if let Some(tracked) = self.identity_map.get_mut(&key) {
                tracked.original_state = Some(snapshot);
            }
        }

        self.rollback_expired_snapshots.clear();
        for (key, tracked) in &mut self.identity_map {
            if tracked.original_state.is_some() {
                self.rollback_expired_snapshots.insert(*key);
            }
            if matches!(
                tracked.state,
                ObjectState::Persistent | ObjectState::Deleted | ObjectState::Expired
            ) {
                tracked.state = ObjectState::Expired;
                tracked.expired_attributes = None;
            }
        }
    }

    // ========================================================================
    // Lazy Loading
    // ========================================================================

    /// Load a single lazy relationship.
    ///
    /// Fetches the related object from the database and caches it in the Lazy wrapper.
    /// If the relationship has already been loaded, returns the cached value.
    ///
    /// # Example
    ///
    /// ```ignore
    /// session.load_lazy(&hero.team, &cx).await?;
    /// let team = hero.team.get(); // Now available
    /// ```
    #[tracing::instrument(level = "debug", skip(self, lazy, cx))]
    pub async fn load_lazy<
        T: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    >(
        &mut self,
        lazy: &Lazy<T>,
        cx: &Cx,
    ) -> Outcome<bool, Error> {
        tracing::debug!(
            model = std::any::type_name::<T>(),
            fk = ?lazy.fk(),
            already_loaded = lazy.is_loaded(),
            "Loading lazy relationship"
        );
        // One load per call: a loop of these over a result set is the N+1
        // shape the detector exists for. Keyed by the child table because a
        // `Lazy<T>` does not know its parent.
        self.record_lazy_load(T::TABLE_NAME, "lazy");

        // If already loaded, return success
        if lazy.is_loaded() {
            tracing::trace!("Already loaded");
            return Outcome::Ok(lazy.get().is_some());
        }

        // Keep the declared related columns with their values; an alternate
        // key is never an identity-map key until its database row is resolved.
        let lookup = match lazy.lookup() {
            Ok(Some(lookup)) => lookup,
            Ok(None) => {
                let _ = lazy.set_loaded(None);
                return Outcome::Ok(false);
            }
            Err(error) => return Outcome::Err(error),
        };

        let obj = match <Self as LazyLoader<T>>::get_by_lookup(self, cx, lookup).await {
            Outcome::Ok(obj) => obj,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        let found = obj.is_some();

        // Cache the result
        let _ = lazy.set_loaded(obj);

        tracing::debug!(found = found, "Lazy load complete");

        Outcome::Ok(found)
    }

    /// Batch load lazy relationships for multiple objects.
    ///
    /// This method collects distinct FK values, reads them in bounded batches, and populates
    /// each Lazy field. This prevents the N+1 query problem when iterating over
    /// a collection and accessing lazy relationships.
    /// All rows must decode successfully before relationships or the identity map
    /// are updated. A malformed row returns its error and preserves existing state.
    /// Large loads use several SELECTs. Their database visibility follows the
    /// current transaction's isolation level.
    /// Composite foreign keys match complete tuples; a partial NULL tuple is
    /// an empty relationship. Alternate-key mappings use the declared related
    /// columns and reject ambiguous matches before publishing any result.
    /// A complete primary-key miss retires a clean cached target once every
    /// batch succeeds. An alternate-key miss leaves tracked identities intact.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Load 100 heroes
    /// let mut heroes = session.exec(&cx, select!(Hero)).await?;
    ///
    /// // Without batch loading: 100 queries (N+1 problem)
    /// // With batch loading: 1 query
    /// session.load_many(&cx, &mut heroes, |h| &h.team).await?;
    ///
    /// // All teams now loaded
    /// for hero in &heroes {
    ///     if let Some(team) = hero.team.get() {
    ///         println!("{} is on {}", hero.name, team.name);
    ///     }
    /// }
    /// ```
    #[tracing::instrument(level = "debug", skip(self, cx, objects, accessor))]
    pub async fn load_many<P, T, F>(
        &mut self,
        cx: &Cx,
        objects: &[P],
        accessor: F,
    ) -> Outcome<usize, Error>
    where
        P: Model + 'static,
        T: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
        F: Fn(&P) -> &Lazy<T>,
    {
        // A batch load is one load however many objects it covers.
        self.record_lazy_load(P::TABLE_NAME, T::TABLE_NAME);
        let mut requests = Vec::new();
        let mut positions = Vec::new();
        let mut needs_database_matches = false;
        for (index, object) in objects.iter().enumerate() {
            let lazy = accessor(object);
            if lazy.is_loaded() {
                continue;
            }
            let lookup = match lazy.lookup() {
                Ok(lookup) => lookup,
                Err(error) => return Outcome::Err(error),
            };
            positions.push((index, lookup.is_some()));
            if let Some(lookup) = lookup {
                needs_database_matches |= !relationship_lookup_has_exact_integer_identity(&lookup);
                requests.push(lookup);
            }
        }
        if needs_database_matches {
            let results = match self.load_relationship_lookups::<T>(cx, &requests).await {
                Outcome::Ok(results) => results,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            };
            let mut results = results.into_iter();
            let mut loaded_count = 0;
            for (index, has_lookup) in positions {
                let result = if has_lookup {
                    results.next().expect("one result per validated lookup")
                } else {
                    None
                };
                loaded_count += usize::from(result.is_some());
                let _ = accessor(&objects[index]).set_loaded(result);
            }
            return Outcome::Ok(loaded_count);
        }
        // Collect all FK values that need loading
        let mut fk_values = CollectionBatchKeys::default();
        let mut load_keys: Vec<(usize, Option<ObjectKey>)> = Vec::new();
        let mut requests = requests.into_iter();
        for (index, has_lookup) in positions {
            let object_key = if has_lookup {
                let lookup = requests.next().expect("one value per validated lookup");
                let key = match ObjectKey::try_from_pk::<T>(lookup.values()) {
                    Ok(key) => key,
                    Err(error) => return Outcome::Err(error),
                };
                fk_values.insert(lookup.into_value());
                Some(key)
            } else {
                None
            };
            load_keys.push((index, object_key));
        }

        let fk_count = fk_values.values.len();
        tracing::info!(
            parent_model = std::any::type_name::<P>(),
            related_model = std::any::type_name::<T>(),
            parent_count = objects.len(),
            fk_count = fk_count,
            "Batch loading lazy relationships"
        );

        if fk_values.values.is_empty() {
            // Validate every mapping before publishing even empty caches.
            for (index, _) in load_keys {
                let _ = accessor(&objects[index]).set_loaded(None);
            }
            return Outcome::Ok(0);
        }

        let dialect = self.connection.dialect();
        let inherited = match InheritedRelationshipSource::for_model::<T>(dialect) {
            Ok(source) => source,
            Err(error) => return Outcome::Err(error),
        };
        let reserved = inherited.as_ref().map_or(0, |source| source.params.len());
        let rows = match self
            .query_relationship_batches(
                cx,
                T::PRIMARY_KEY.len(),
                reserved,
                usize::MAX,
                &fk_values.values,
                |keys| match &inherited {
                    Some(source) => {
                        source.batch_select(dialect, T::TABLE_NAME, T::PRIMARY_KEY, keys, &[])
                    }
                    None => build_lazy_batch_select(dialect, T::TABLE_NAME, T::PRIMARY_KEY, keys),
                },
            )
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        // Decode the entire batch before changing either the identity map or
        // caller-owned caches. A bad suffix must not publish a valid prefix.
        let mut hydrated = Vec::with_capacity(rows.len());
        for row in &rows {
            let obj = match T::from_row(row) {
                Ok(obj) => obj,
                Err(error) => return Outcome::Err(error),
            };
            let pk_values = obj.primary_key_value();
            let key = match ObjectKey::try_from_pk::<T>(&pk_values) {
                Ok(key) => key,
                Err(error) => return Outcome::Err(error),
            };
            hydrated.push((obj, key, pk_values));
        }

        // Build PK hash -> object lookup, preserving pending local writes.
        let mut lookup: HashMap<u64, T> = HashMap::new();
        // A pending INSERT or local edit must also win when the database has
        // no row to return. Only requested identities participate in this load.
        for key in load_keys.iter().filter_map(|(_, key)| key.as_ref()) {
            if let Some(tracked) = self.identity_map.get(key)
                && tracked.state != ObjectState::Deleted
                && (tracked.state == ObjectState::New || self.pending_dirty.contains(key))
                && let Some(local) = tracked.object.downcast_ref::<T>()
            {
                lookup.entry(key.pk_hash()).or_insert_with(|| local.clone());
            }
        }
        // A callback veto, like a decode failure, must not publish a prefix.
        let mut initialized = HashMap::new();
        let mut prepared = Vec::with_capacity(hydrated.len());
        for (obj, key, pk_values) in hydrated {
            let obj = match self.prepare_relationship_model(obj, Some(key), &mut initialized) {
                Ok(obj) => obj,
                Err(error) => return Outcome::Err(error),
            };
            prepared.push((obj, key, pk_values));
        }
        for (obj, key, pk_values) in prepared {
            let pk_hash = key.pk_hash();

            // Resolving a foreign key must not undo pending writes
            // when this batch reads the pre-flush database row.
            if let Some(tracked) = self.identity_map.get(&key) {
                if tracked.state == ObjectState::Deleted {
                    continue;
                }
                if (tracked.state == ObjectState::New || self.pending_dirty.contains(&key))
                    && let Some(local) = tracked.object.downcast_ref::<T>()
                {
                    lookup.insert(pk_hash, local.clone());
                    continue;
                }
            }

            self.track_loaded_model(&obj, key, pk_values);
            lookup.insert(pk_hash, obj);
        }

        // Only complete primary keys reach this path. A missing target
        // cannot remain readable as a clean cached object after this batch.
        for key in load_keys.iter().filter_map(|(_, key)| key.as_ref()) {
            if !lookup.contains_key(&key.pk_hash()) {
                self.forget_missing_clean_object(key);
            }
        }

        // Populate each Lazy field
        let mut loaded_count = 0;
        for (index, key) in load_keys {
            let lazy = accessor(&objects[index]);
            if lazy.is_loaded() {
                continue;
            }
            let related = key.and_then(|key| lookup.get(&key.pk_hash()).cloned());
            let found = related.is_some();
            let _ = lazy.set_loaded(related);
            if found {
                loaded_count += 1;
            }
        }

        tracing::debug!(loaded_count = loaded_count, "Batch load complete");

        Outcome::Ok(loaded_count)
    }

    async fn query_indexed_models<M: Model>(
        &mut self,
        cx: &Cx,
        columns: &[&str],
        values: &[Value],
        inherited: Option<&InheritedRelationshipSource>,
        result_alias: &str,
    ) -> Outcome<Vec<sqlmodel_core::Row>, Error> {
        let dialect = self.connection.dialect();
        let reserved = inherited.map_or(0, |source| source.params.len());
        let mut first = 0;
        self.query_relationship_batches(cx, columns.len(), reserved, 500, values, |chunk| {
            let statement = build_alternate_batch_select(
                dialect, M::TABLE_NAME, columns, chunk, inherited, first, result_alias,
            );
            first += chunk.len();
            statement
        }).await
    }

    /// Resolve all requested column tuples before publishing any Session
    /// identity. A returned request index preserves database equality semantics
    /// (including case-insensitive collations) without a Rust-side key guess.
    async fn load_relationship_lookups<T>(
        &mut self,
        cx: &Cx,
        lookups: &[RelationshipLookup<T>],
    ) -> Outcome<Vec<Option<T>>, Error>
    where
        T: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    {
        struct Group {
            columns: &'static [&'static str],
            keys: CollectionBatchKeys,
            requested_count: usize,
            statement_capacity: usize,
            native_pending_comparison: bool,
        }
        let mut groups: Vec<Group> = Vec::new();
        let mut requests = Vec::with_capacity(lookups.len());
        for lookup in lookups {
            let group = groups
                .iter()
                .position(|group| group.columns == lookup.columns())
                .unwrap_or_else(|| {
                    groups.push(Group {
                        columns: lookup.columns(),
                        keys: CollectionBatchKeys::default(),
                        requested_count: 0,
                        statement_capacity: 0,
                        native_pending_comparison: false,
                    });
                    groups.len() - 1
                });
            let key = groups[group]
                .keys
                .insert_relationship_lookup(lookup.clone().into_value());
            requests.push((group, key));
        }
        if groups.is_empty() {
            return Outcome::Ok(Vec::new());
        }
        for group in &mut groups {
            group.requested_count = group.keys.values.len();
        }

        let dialect = self.connection.dialect();
        let inherited = match InheritedRelationshipSource::for_model::<T>(dialect) {
            Ok(source) => source,
            Err(error) => return Outcome::Err(error),
        };
        let reserved = inherited.as_ref().map_or(0, |source| source.params.len());
        let result_alias = lookup_index_alias::<T>(dialect, inherited.as_ref());

        // Validate every source/mapping before an optional autoflush can write.
        // Capture pending identities afterwards: a generated-ID flush replaces
        // transient ObjectKeys and must never leave stale local aliases here.
        for group in &mut groups {
            group.statement_capacity =
                match relationship_batch_capacity(dialect, group.columns.len(), reserved, 500) {
                    Ok(capacity) => capacity,
                    Err(error) => return Outcome::Err(error),
                };
            if let Err(error) = build_alternate_batch_select(
                dialect,
                T::TABLE_NAME,
                group.columns,
                &group.keys.values[..1],
                inherited.as_ref(),
                0,
                &result_alias,
            ) {
                return Outcome::Err(error);
            }
        }
        match self.flush_before_query(cx).await {
            Outcome::Ok(()) => {}
            failure => return failure.map(|()| Vec::new()),
        }
        let mut pending = HashMap::new();
        for (key, tracked) in &self.identity_map {
            if tracked.state == ObjectState::Deleted
                || !(tracked.state == ObjectState::New || self.pending_dirty.contains(key))
            {
                continue;
            }
            let Some(local) = tracked.object.downcast_ref::<T>() else {
                continue;
            };
            let mut probes = Vec::with_capacity(groups.len());
            for group in &mut groups {
                let value = match model_relationship_value(local, group.columns) {
                    Ok(value) => value,
                    Err(error) => return Outcome::Err(error),
                };
                probes.push(value.map(|value| group.keys.insert_relationship_lookup(value)));
            }
            pending.insert(*key, (local.clone(), probes));
        }
        for group in &mut groups {
            group.native_pending_comparison =
                relationship_pending_comparison_supported::<T>(group.columns, &group.keys.values);
        }

        // A request and local probe can use a native equality witness only in
        // the same SQL statement and parameter domain. Across READ COMMITTED
        // statements one PK can name different row versions, while MySQL
        // changes text/numeric comparison rules with the parameter's type.
        for (_, probes) in pending.values() {
            for (group_index, group) in groups.iter().enumerate() {
                let Some(probe) = probes[group_index] else {
                    continue;
                };
                for index in 0..group.requested_count {
                    if probe == index
                        || relationship_keys_provably_distinct::<T>(
                            group.columns,
                            &group.keys.values[index],
                            &group.keys.values[probe],
                        )
                    {
                        continue;
                    }
                    let reason = if !relationship_keys_share_parameter_domains(
                        &group.keys.values[index],
                        &group.keys.values[probe],
                    ) {
                        Some("mixed parameter domains")
                    } else if index / group.statement_capacity != probe / group.statement_capacity
                        && !group.native_pending_comparison
                    {
                        Some("separate database statements")
                    } else {
                        None
                    };
                    if let Some(reason) = reason {
                        return Outcome::Err(Error::Custom(format!(
                            "cannot compare unflushed relationship keys for {} through {:?} across {reason}; flush pending changes before loading this relationship",
                            T::TABLE_NAME,
                            group.columns,
                        )));
                    }
                }
            }
        }

        let mut batches = Vec::with_capacity(groups.len());
        for group in &groups {
            let rows = match self
                .query_indexed_models::<T>(
                    cx,
                    group.columns,
                    &group.keys.values,
                    inherited.as_ref(),
                    &result_alias,
                )
                .await
            {
                Outcome::Ok(rows) => rows,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            };
            batches.push(rows);
        }

        // Probe tuples use the same typed comparisons as owner tuples. A stored
        // PK shared by two result sets witnesses native SQL equality, including
        // collations. Probe-only rows are never enrolled in the Session.
        let mut database_matches: Vec<Vec<HashSet<ObjectKey>>> = groups
            .iter()
            .map(|group| vec![HashSet::new(); group.keys.values.len()])
            .collect();
        let mut hydrated = Vec::new();
        for (group_index, (group, rows)) in groups.iter().zip(&batches).enumerate() {
            for row in rows {
                let index = match row.get_named::<i64>(&result_alias) {
                    Ok(index) => match usize::try_from(index) {
                        Ok(index) if index < group.keys.values.len() => index,
                        _ => {
                            return Outcome::Err(Error::Custom(
                                "relationship query returned an invalid request index".into(),
                            ));
                        }
                    },
                    Err(error) => return Outcome::Err(error),
                };
                let model = match T::from_row(row) {
                    Ok(model) => model,
                    Err(error) => return Outcome::Err(error),
                };
                let pk_values = model.primary_key_value();
                let key = match ObjectKey::try_from_pk::<T>(&pk_values) {
                    Ok(key) => key,
                    Err(error) => return Outcome::Err(error),
                };
                database_matches[group_index][index].insert(key);
                if index < group.requested_count {
                    hydrated.push((group_index, index, key, model, pk_values));
                }
            }
        }

        // Same-statement stored rows remain equality witnesses. Compare local
        // text/integer tuples directly only when no representative exists or
        // request/probe statements could have observed different row versions.
        let mut comparisons: Vec<PendingRelationshipComparisons> = groups
            .iter()
            .map(|_| PendingRelationshipComparisons::default())
            .collect();
        for (index, group) in groups.iter().enumerate() {
            if !group.native_pending_comparison {
                continue;
            }
            let probes: HashSet<_> = pending
                .values()
                .filter_map(|(_, probes)| probes[index])
                .collect();
            let needs_comparison = probes.iter().any(|probe| {
                (0..group.requested_count).any(|request| {
                    request != *probe
                        && !relationship_keys_provably_distinct::<T>(
                            group.columns,
                            &group.keys.values[request],
                            &group.keys.values[*probe],
                        )
                        && (request / group.statement_capacity != probe / group.statement_capacity
                            || database_matches[index][request].is_empty()
                                && database_matches[index][*probe].is_empty())
                })
            });
            if needs_comparison {
                comparisons[index].requested_count = group.requested_count;
                comparisons[index].probes = probes;
                comparisons[index] = match self
                    .compare_pending_relationship_keys(
                        cx,
                        T::TABLE_NAME,
                        group.columns,
                        &group.keys.values,
                        inherited.as_ref(),
                        std::mem::take(&mut comparisons[index]),
                    )
                    .await
                {
                    Outcome::Ok(comparison) => comparison,
                    failure => return failure.map(|_| Vec::new()),
                };
            }
        }

        let mut matches: Vec<Vec<Option<ObjectKey>>> = groups
            .iter()
            .map(|group| vec![None; group.requested_count])
            .collect();
        // The final bool marks a clean database row eligible for enrollment.
        // Pending objects keep their existing state, insertion token and journal.
        let mut staged: HashMap<ObjectKey, (T, Vec<Value>, bool)> = HashMap::new();
        for (group_index, index, key, model, pk_values) in hydrated {
            if self
                .identity_map
                .get(&key)
                .is_some_and(|tracked| tracked.state == ObjectState::Deleted)
            {
                continue;
            }
            let (candidate, refresh) = if let Some((local, probes)) = pending.get(&key) {
                // A key move leaves the old membership, except when the new
                // spelling still matches this stored row under its collation.
                let Some(probe) = probes[group_index] else {
                    continue;
                };
                let group = &groups[group_index];
                let current_matches = comparisons[group_index]
                    .matches(index, probe)
                    .unwrap_or_else(|| {
                        !(probe != index
                            && relationship_keys_provably_distinct::<T>(
                                group.columns,
                                &group.keys.values[index],
                                &group.keys.values[probe],
                            ))
                            && database_matches[group_index][probe].contains(&key)
                    });
                if !current_matches {
                    continue;
                }
                (local.clone(), false)
            } else {
                (model, true)
            };
            if let Err(error) = record_relationship_match(
                &mut matches[group_index],
                index,
                key,
                T::TABLE_NAME,
                groups[group_index].columns,
            ) {
                return Outcome::Err(error);
            }
            staged.insert(key, (candidate, pk_values, refresh));
        }

        // Include unflushed INSERTs/key moves and detect collisions against
        // survivors before publishing any validated database prefix or cache.
        for (key, (local, probes)) in &pending {
            for (group_index, group) in groups.iter().enumerate() {
                let Some(probe) = probes[group_index] else {
                    continue;
                };
                let probe_matches = &database_matches[group_index][probe];
                for index in 0..group.requested_count {
                    if probe != index
                        && relationship_keys_provably_distinct::<T>(
                            group.columns,
                            &group.keys.values[index],
                            &group.keys.values[probe],
                        )
                    {
                        continue;
                    }
                    let requested_matches = &database_matches[group_index][index];
                    let compared = comparisons[group_index].matches(index, probe);
                    if compared == Some(false) {
                        continue;
                    }
                    if compared.is_none()
                        && probe != index
                        && requested_matches.is_disjoint(probe_matches)
                    {
                        if !requested_matches.is_empty() || !probe_matches.is_empty() {
                            continue;
                        }
                        // No stored equality-class representative exists, so
                        // guessing Rust string/decimal equality could omit a
                        // pending row or hide a native-collation collision.
                        return Outcome::Err(Error::Custom(format!(
                            "cannot resolve unflushed relationship keys for {} through {:?} without database equality evidence; flush pending changes before loading this relationship",
                            T::TABLE_NAME,
                            group.columns,
                        )));
                    }
                    if let Err(error) = record_relationship_match(
                        &mut matches[group_index],
                        index,
                        *key,
                        T::TABLE_NAME,
                        group.columns,
                    ) {
                        return Outcome::Err(error);
                    }
                    staged.insert(*key, (local.clone(), local.primary_key_value(), false));
                }
            }
        }

        // Complete native matching and pending-write reconciliation before
        // invoking callbacks. This map already deduplicates stored identities.
        if self.model_events.dispatch.contains_key(&TypeId::of::<T>()) {
            for (model, _, refresh) in staged.values_mut() {
                if *refresh {
                    *model = match self.prepare_loaded_model(model.clone(), ModelEvent::Load) {
                        Ok(model) => model,
                        Err(error) => return Outcome::Err(error),
                    };
                }
            }
        }

        // Only a missing primary-key request establishes that an identity
        // has disappeared. An alternate-key miss can mean its value changed.
        // Another statement in this batch may have observed the same identity
        // under a different spelling or group; preserve that positive evidence.
        let mut missing = HashSet::new();
        for (lookup, &(group, index)) in lookups.iter().zip(&requests) {
            if lookup.is_primary_key() && database_matches[group][index].is_empty() {
                // RelationshipLookup has already validated and ordered this tuple.
                let key = ObjectKey::from_pk::<T>(lookup.values());
                if self.identity_map.contains_key(&key) {
                    missing.insert(key);
                }
            }
        }
        if !missing.is_empty() {
            for key in database_matches.iter().flatten().flatten() {
                missing.remove(key);
            }
        }

        let results = requests
            .into_iter()
            .map(|(group, index)| {
                matches[group][index]
                    .and_then(|key| staged.get(&key))
                    .map(|(model, _, _)| model.clone())
            })
            .collect();
        for (key, (model, pk_values, refresh)) in staged {
            if refresh {
                self.track_loaded_model(&model, key, pk_values);
            }
        }
        for key in missing {
            self.forget_missing_clean_object(&key);
        }
        Outcome::Ok(results)
    }

    /// Stage every native comparison before the caller publishes row refreshes.
    async fn compare_pending_relationship_keys(
        &mut self,
        cx: &Cx,
        table: &str,
        columns: &[&str],
        keys: &[Value],
        inherited: Option<&InheritedRelationshipSource>,
        mut comparisons: PendingRelationshipComparisons,
    ) -> Outcome<PendingRelationshipComparisons, Error> {
        let dialect = self.connection.dialect();
        let reserved = inherited.map_or(0, |source| source.params.len());
        let reserved = if dialect == sqlmodel_core::Dialect::Mysql {
            reserved.saturating_mul(2)
        } else {
            reserved
        };
        let capacity = match relationship_batch_capacity(
            dialect,
            columns.len().saturating_mul(2),
            reserved,
            499,
        ) {
            Ok(capacity) => capacity,
            Err(error) => return Outcome::Err(error),
        };
        let mut probe_indices: Vec<_> = comparisons.probes.iter().copied().collect();
        probe_indices.sort_unstable();
        let requests: Vec<_> = (0..comparisons.requested_count)
            .map(|index| (index, &keys[index]))
            .collect();
        let probes: Vec<_> = probe_indices
            .iter()
            .map(|index| (*index, &keys[*index]))
            .collect();
        for requests in requests.chunks(capacity) {
            for probes in probes.chunks(capacity) {
                let (sql, params) = match build_pending_relationship_comparison(
                    dialect, table, columns, requests, probes, inherited,
                ) {
                    Ok(statement) => statement,
                    Err(error) => return Outcome::Err(error),
                };
                let ready = enforce_budget(cx);
                if !matches!(ready, Outcome::Ok(())) {
                    return ready.map(|()| comparisons);
                }
                let rows = match self.connection.query(cx, &sql, &params).await {
                    Outcome::Ok(rows) => rows,
                    failure => return failure.map(|_| comparisons),
                };
                for row in rows {
                    let request = match row.get_named::<i64>("__sqlmodel_request_index") {
                        Ok(index) => match usize::try_from(index) {
                            Ok(index) if requests.iter().any(|(request, _)| *request == index) => {
                                index
                            }
                            _ => return Outcome::Err(Error::Custom(
                                "pending relationship comparison returned an invalid request index"
                                    .into(),
                            )),
                        },
                        Err(error) => return Outcome::Err(error),
                    };
                    let probe = match row.get_named::<i64>("__sqlmodel_probe_index") {
                        Ok(index) => match usize::try_from(index) {
                            Ok(index) if probes.iter().any(|(probe, _)| *probe == index) => index,
                            _ => return Outcome::Err(Error::Custom(
                                "pending relationship comparison returned an invalid probe index"
                                    .into(),
                            )),
                        },
                        Err(error) => return Outcome::Err(error),
                    };
                    let matching = comparisons.matching.entry(request).or_default();
                    if !comparisons.collection && !matching.is_empty() && !matching.contains(&probe)
                    {
                        return Outcome::Err(Error::Custom(format!(
                            "ambiguous to-one relationship to {table} through {columns:?}: multiple pending keys match the same lookup"
                        )));
                    }
                    matching.insert(probe);
                }
            }
        }
        Outcome::Ok(comparisons)
    }

    /// Publish a fully validated database model without losing its insertion
    /// token or the snapshot needed to undo a transactional refresh.
    fn track_loaded_model<Child>(
        &mut self,
        child: &Child,
        key: ObjectKey,
        pk_values: Vec<Value>,
    ) where
        Child: Model + Clone + Send + Sync + 'static,
    {
        let row = child.to_row();
        let column_names = row.iter().map(|(name, _)| *name).collect();
        let values: Vec<Value> = row.into_iter().map(|(_, value)| value).collect();
        let tracked = TrackedObject {
            object: Box::new(child.clone()),
            clone_object: clone_tracked_model::<Child>,
            insert_tracking: self
                .identity_map
                .get(&key)
                .and_then(|item| item.insert_tracking),
            original_state: Some(snapshot_values(
                &values,
                child.joined_parent_row().as_deref(),
            )),
            parent_row: tracked_parent_row::<Child>,
            snapshot_row: snapshot_model_row::<Child>,
            snapshot_query: model_lookup_query::<Child>,
            normalize_key: normalize_tracked_key::<Child>,
            inheritance: Child::inheritance(),
            shared_row_stale: false,
            state: ObjectState::Persistent,
            table_name: Child::TABLE_NAME,
            column_names,
            values,
            pk_columns: Child::PRIMARY_KEY.to_vec(),
            pk_values,
            relationships: Child::RELATIONSHIPS,
            fields: Child::fields(),
            expired_attributes: None,
        };
        self.remember_rollback_snapshot(&key);
        self.identity_map.insert(key, tracked);
        self.rollback_expired_snapshots.remove(&key);
    }

    /// Batch load many-to-many relationships for multiple parent objects.
    ///
    /// This method loads related objects via a link table in bounded batches,
    /// avoiding the N+1 problem for many-to-many relationships.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Load 100 heroes
    /// let mut heroes = session.exec(&cx, select!(Hero)).await?;
    ///
    /// // Without batch loading: 100 queries (N+1 problem)
    /// // With batch loading: 1 query via JOIN
    /// let link_info = LinkTableInfo::new("hero_powers", "hero_id", "power_id");
    /// session.load_many_to_many(&cx, &mut heroes, |h| &mut h.powers, |h| h.id.unwrap(), &link_info).await?;
    ///
    /// // All powers now loaded
    /// for hero in &heroes {
    ///     if let Some(powers) = hero.powers.get() {
    ///         println!("{} has {} powers", hero.name, powers.len());
    ///     }
    /// }
    /// ```
    #[tracing::instrument(level = "debug", skip(self, cx, objects, accessor, parent_pk))]
    pub async fn load_many_to_many<P, Child, FA, FP>(
        &mut self,
        cx: &Cx,
        objects: &mut [P],
        accessor: FA,
        parent_pk: FP,
        link_table: &sqlmodel_core::LinkTableInfo,
    ) -> Outcome<usize, Error>
    where
        P: Model + 'static,
        Child: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
        FA: Fn(&mut P) -> &mut sqlmodel_core::RelatedMany<Child>,
        FP: Fn(&P) -> Value,
    {
        self.load_many_to_many_pk(cx, objects, accessor, |p| vec![parent_pk(p)], link_table)
            .await
    }

    /// Batch load many-to-many relationships for multiple parent objects using composite keys.
    ///
    /// This is the generalized form of `load_many_to_many` that supports composite
    /// keys via `LinkTableInfo::composite(...)`. Explicit relationship mappings
    /// can reference alternate columns, including joined-parent fields. Their
    /// declared order pairs model columns with the corresponding link columns.
    /// Without an explicit local mapping, the parent callback supplies that tuple.
    /// With explicit local columns, return the parent's primary-key tuple for
    /// cached identity metadata; legacy callbacks in link-local order remain
    /// accepted. Empty tuples and widths matching neither shape are rejected.
    /// Parent lookup tuples must match the link table's local-column count. Invalid tuples,
    /// missing parent aliases, and child decoding failures return an error before
    /// any collection or parent-key metadata is updated. Loaded collections are skipped.
    /// A NULL component has no matching links and resolves to an empty collection.
    /// Children are tracked by their complete identities. Pending deletions are
    /// omitted and pending local edits override database values, while link rows
    /// continue to determine collection membership.
    /// Large loads use several SELECTs under the current transaction's isolation.
    #[tracing::instrument(level = "debug", skip(self, cx, objects, accessor, parent_pk))]
    pub async fn load_many_to_many_pk<P, Child, FA, FP>(
        &mut self,
        cx: &Cx,
        objects: &mut [P],
        accessor: FA,
        parent_pk: FP,
        link_table: &sqlmodel_core::LinkTableInfo,
    ) -> Outcome<usize, Error>
    where
        P: Model + 'static,
        Child: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
        FA: Fn(&mut P) -> &mut sqlmodel_core::RelatedMany<Child>,
        FP: Fn(&P) -> Vec<Value>,
    {
        if objects.is_empty() {
            return Outcome::Ok(0);
        }
        let dialect = self.connection.dialect();
        let local_cols = link_table.local_cols();
        let remote_cols = link_table.remote_cols();
        if local_cols.is_empty() || remote_cols.is_empty() {
            return Outcome::Err(Error::Custom(
                "link_table must specify local/remote columns".into(),
            ));
        }
        let mut keys = CollectionBatchKeys::default();
        let mut pending = Vec::new();
        let mut mapping: Option<ManyToManyMapping> = None;
        for (index, obj) in objects.iter_mut().enumerate() {
            if accessor(obj).is_loaded() {
                continue;
            }
            let current = match many_to_many_mapping::<P, Child>(accessor(obj), link_table, dialect)
            {
                Ok(mapping) => mapping,
                Err(error) => return Outcome::Err(error),
            };
            if mapping
                .as_ref()
                .is_some_and(|previous| previous != &current)
            {
                return Outcome::Err(Error::Custom(
                    "load_many_to_many requires the same ordered column mapping for every parent"
                        .into(),
                ));
            }
            let pk = parent_pk(obj);
            if !current.local.is_empty()
                && (pk.is_empty()
                    || (pk.len() != P::PRIMARY_KEY.len() && pk.len() != local_cols.len()))
            {
                return Outcome::Err(Error::Custom(format!(
                    "mapped many-to-many parent identity must contain {} primary-key values or {} legacy link-local values",
                    P::PRIMARY_KEY.len(),
                    local_cols.len(),
                )));
            }
            let mut tuple = if current.local.is_empty() {
                pk.clone()
            } else {
                match relationship_key_values(obj, &current.local, dialect) {
                    Ok(values) => values,
                    Err(error) => return Outcome::Err(error),
                }
            };
            mapping = Some(current);
            if tuple.len() != local_cols.len() {
                return Outcome::Err(Error::Custom(format!(
                    "parent_pk len ({}) must match link_table local cols len ({})",
                    tuple.len(),
                    local_cols.len()
                )));
            }
            if tuple
                .iter()
                .chain(&pk)
                .any(|value| matches!(value, Value::Default))
            {
                return Outcome::Err(Error::Custom(
                    "link-table lookup requires concrete key values".into(),
                ));
            }
            let missing = tuple.iter().any(Value::is_null) || pk.iter().any(Value::is_null);
            let key = if tuple.len() == 1 {
                tuple.remove(0)
            } else {
                Value::Array(tuple)
            };
            let group = if missing {
                None
            } else {
                Some(keys.insert_relationship_lookup(key.clone()))
            };
            let identity = if pk.len() == 1 {
                pk[0].clone()
            } else {
                Value::Array(pk)
            };
            pending.push((index, identity, group));
        }

        let result_alias = collection_parent_alias::<Child>("__sqlmodel_parent_index".into());
        let mut hydrated = Vec::new();
        if !keys.values.is_empty() {
            self.record_lazy_load(P::TABLE_NAME, Child::TABLE_NAME);
            let inherited = match InheritedRelationshipSource::for_model::<Child>(dialect) {
                Ok(source) => source,
                Err(error) => return Outcome::Err(error),
            };
            let child = dialect.quote_identifier("__sqlmodel_related");
            let (source, projection, source_params) = if let Some(source) = &inherited {
                (
                    source.from.clone(),
                    source.projection.clone(),
                    source.params.clone(),
                )
            } else {
                (
                    format!("{} AS {child}", dialect.quote_table(Child::TABLE_NAME)),
                    Child::fields()
                        .iter()
                        .filter(|field| !field.computed)
                        .map(|field| {
                            format!("{child}.{}", dialect.quote_identifier(field.column_name))
                        })
                        .collect(),
                    Vec::new(),
                )
            };
            let link = dialect.quote_identifier("__sqlmodel_link");
            let link_source = format!("{} AS {link}", dialect.quote_table(link_table.table_name));
            let link_columns: Vec<_> = local_cols
                .iter()
                .map(|name| format!("{link}.{}", dialect.quote_identifier(name)))
                .collect();
            let mut join = Vec::with_capacity(remote_cols.len());
            let remote_keys = &mapping
                .as_ref()
                .expect("requested keys have a mapping")
                .remote;
            for (link_col, key_col) in remote_cols.iter().zip(remote_keys) {
                let column = match &inherited {
                    Some(source) => match source.column(key_col) {
                        Ok(column) => column,
                        Err(error) => return Outcome::Err(error),
                    },
                    None => format!("{child}.{}", dialect.quote_identifier(key_col)),
                };
                join.push(format!(
                    "{column} = {link}.{}",
                    dialect.quote_identifier(link_col)
                ));
            }
            let from = format!("{source} JOIN {link_source} ON {}", join.join(" AND "));
            let rows = match self
                .query_relationship_batches(
                    cx,
                    link_columns.len(),
                    source_params.len(),
                    500,
                    &keys.values,
                    |chunk| {
                        let first = keys
                            .values
                            .iter()
                            .position(|key| std::ptr::eq(key, &chunk[0]))
                            .expect("batch borrows requested keys");
                        let (join, index, bindings) = indexed_relationship_requests(
                            dialect,
                            link_table.table_name,
                            &link_columns,
                            chunk,
                            source_params.len(),
                            first,
                        )?;
                        let mut params = source_params.clone();
                        params.extend(bindings);
                        Ok((
                            format!(
                                "SELECT {}, {index} AS {} FROM {from} {join}",
                                projection.join(", "),
                                dialect.quote_identifier(&result_alias),
                            ),
                            params,
                        ))
                    },
                )
                .await
            {
                Outcome::Ok(rows) => rows,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(panic) => return Outcome::Panicked(panic),
            };
            for row in &rows {
                let group = match collection_result_index(row, &result_alias, keys.values.len()) {
                    Ok(index) => index,
                    Err(error) => return Outcome::Err(error),
                };
                let child = match Child::from_row(row) {
                    Ok(child) => child,
                    Err(error) => return Outcome::Err(error),
                };
                let pk_values = child.primary_key_value();
                let key = match ObjectKey::try_from_pk::<Child>(&pk_values) {
                    Ok(key) => key,
                    Err(error) => return Outcome::Err(error),
                };
                hydrated.push((group, child, pk_values, key));
            }
        }

        // Finish all callbacks before enrolling even the first identity.
        let mut initialized = HashMap::new();
        let mut prepared = Vec::with_capacity(hydrated.len());
        for (group, child, pk_values, key) in hydrated {
            let child = match self.prepare_relationship_model(child, Some(key), &mut initialized) {
                Ok(child) => child,
                Err(error) => return Outcome::Err(error),
            };
            prepared.push((group, child, pk_values, key));
        }

        // Every row, identity and callback is valid before Session state changes.
        let mut by_parent = vec![Vec::new(); keys.values.len()];
        let mut seen = vec![std::collections::HashSet::new(); keys.values.len()];
        for (group, child, pk_values, key) in prepared {
            if !seen[group].insert(key) {
                continue;
            }
            if let Some(tracked) = self.identity_map.get(&key) {
                if tracked.state == ObjectState::Deleted {
                    continue;
                }
                if (tracked.state == ObjectState::New || self.pending_dirty.contains(&key))
                    && let Some(local) = tracked.object.downcast_ref::<Child>()
                {
                    by_parent[group].push(local.clone());
                    continue;
                }
            }
            self.track_loaded_model(&child, key, pk_values);
            by_parent[group].push(child);
        }

        // Publish caller-owned caches only after reconciling the complete batch.
        let mut loaded_count = 0;
        for (index, key, group) in pending {
            let children = group
                .map(|group| by_parent[group].clone())
                .unwrap_or_default();
            loaded_count += children.len();
            let related = accessor(&mut objects[index]);
            related.set_parent_pk(key);
            let _ = related.set_loaded(children);
        }
        Outcome::Ok(loaded_count)
    }

    /// Batch load one-to-many relationships for multiple parent objects.
    ///
    /// A multi-column child FK matches complete tuples in bounded batches. For
    /// hand-built collections, return the matching parent values in child FK
    /// order as `Value::Array`. Derived collections with explicit `local_keys`
    /// read those columns from the parent and retain the callback's primary
    /// key as collection metadata. A NULL component loads an empty collection.
    /// A scalar array-valued FK is bound as a single value.
    ///
    /// All mappings and result rows are validated before publishing any cache.
    /// Pending deletions are omitted. Pending inserts and edits use their current
    /// complete foreign-key tuple, so an unflushed move appears under the new
    /// parent and a generated-key child can appear before its INSERT.
    /// Large loads use several SELECTs under the current transaction's isolation.
    #[tracing::instrument(level = "debug", skip(self, cx, objects, accessor, parent_pk))]
    pub async fn load_one_to_many<P, Child, FA, FP>(
        &mut self,
        cx: &Cx,
        objects: &mut [P],
        accessor: FA,
        parent_pk: FP,
    ) -> Outcome<usize, Error>
    where
        P: Model + 'static,
        Child: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
        FA: Fn(&mut P) -> &mut sqlmodel_core::RelatedMany<Child>,
        FP: Fn(&P) -> Value,
    {
        // A batch load is one load however many parents it covers; calling
        // this once per parent is the N+1 shape the detector reports.
        self.record_lazy_load(P::TABLE_NAME, Child::TABLE_NAME);
        // Collect parent PKs for objects that still need loading.
        let dialect = self.connection.dialect();
        let mut keys = CollectionBatchKeys::default();
        let mut pending = Vec::new();
        let mut mapping: Option<(&[&str], Vec<&str>)> = None;
        for (index, obj) in objects.iter_mut().enumerate() {
            let pk = parent_pk(obj);
            let related = accessor(obj);
            if related.is_loaded() {
                continue;
            }
            if matches!(pk, Value::Null) {
                pending.push((index, pk, None));
                continue;
            }
            if related.is_many_to_many() {
                return Outcome::Err(Error::Custom(
                    "use load_many_to_many_pk for a link-table relationship".to_string(),
                ));
            }
            let local = related.local_columns();
            let remote = related.fk_columns();
            if let Some((previous_local, previous_remote)) = &mapping {
                if *previous_local != local || previous_remote.as_slice() != remote {
                    return Outcome::Err(Error::Custom(
                        "load_one_to_many requires the same ordered column mapping for every parent".to_string(),
                    ));
                }
            } else {
                if remote.is_empty() || (!local.is_empty() && local.len() != remote.len()) {
                    return Outcome::Err(Error::Custom(
                        "load_one_to_many requires matching local and child foreign-key columns"
                            .to_string(),
                    ));
                }
                for columns in [local, remote] {
                    for (i, column) in columns.iter().enumerate() {
                        if column.is_empty()
                            || columns[..i].iter().any(|other| {
                                if dialect == sqlmodel_core::Dialect::Postgres {
                                    other == column
                                } else {
                                    other.eq_ignore_ascii_case(column)
                                }
                            })
                        {
                            return Outcome::Err(Error::Custom(
                                "load_one_to_many requires distinct named columns in each key tuple".to_string(),
                            ));
                        }
                    }
                }
                mapping = Some((local, remote.to_vec()));
            }
            let width = remote.len();
            let key = if local.is_empty() {
                pk.clone()
            } else {
                let mut row = obj.to_row();
                if let Some(parent) = obj.joined_parent_row() {
                    row.extend(parent);
                }
                let mut values = Vec::with_capacity(width);
                for column in local {
                    let Some((_, value)) = row.iter().find(|(name, _)| name == column) else {
                        return Outcome::Err(Error::Custom(format!(
                            "load_one_to_many cannot find local column {column} on {}",
                            P::TABLE_NAME
                        )));
                    };
                    values.push(value.clone());
                }
                if width == 1 {
                    values.remove(0)
                } else {
                    Value::Array(values)
                }
            };
            let components = match &key {
                Value::Array(values) if width > 1 && values.len() == width => values.as_slice(),
                _ if width == 1 => std::slice::from_ref(&key),
                _ => {
                    return Outcome::Err(Error::Custom(format!(
                        "load_one_to_many requires a tuple of {width} parent values"
                    )));
                }
            };
            if components.iter().any(|v| matches!(v, Value::Default)) {
                return Outcome::Err(Error::Custom(
                    "load_one_to_many received a DEFAULT lookup value".to_string(),
                ));
            }
            let group = if components.iter().any(|v| matches!(v, Value::Null)) {
                None
            } else {
                Some(keys.insert_relationship_lookup(key))
            };
            pending.push((index, pk, group));
        }

        if keys.values.is_empty() {
            for (index, pk, _) in pending {
                let related = accessor(&mut objects[index]);
                related.set_parent_pk(pk);
                let _ = related.set_loaded(Vec::new());
            }
            return Outcome::Ok(0);
        }

        let (_, columns) = mapping.expect("concrete lookup keys have a validated column mapping");
        let aliases: Vec<_> = (0..columns.len())
            .map(|i| {
                collection_parent_alias::<Child>(if columns.len() == 1 {
                    "__parent_pk".to_string()
                } else {
                    format!("__parent_pk{i}")
                })
            })
            .collect();
        let inherited = match InheritedRelationshipSource::for_model::<Child>(dialect) {
            Ok(source) => source,
            Err(error) => return Outcome::Err(error),
        };
        let reserved = inherited.as_ref().map_or(0, |source| source.params.len());
        let result_alias = collection_parent_alias::<Child>("__sqlmodel_parent_index".into());
        let requested_count = keys.values.len();
        // Validate projections before an optional autoflush writes. Capture the
        // pending clones afterwards because generated IDs can rekey inserts.
        if let Err(error) = build_alternate_batch_select(
            dialect,
            Child::TABLE_NAME,
            &columns,
            &keys.values[..1],
            inherited.as_ref(),
            0,
            &result_alias,
        ) {
            return Outcome::Err(error);
        }
        match self.flush_before_query(cx).await {
            Outcome::Ok(()) => {}
            failure => return failure.map(|()| 0),
        }

        let mut local_children = Vec::new();
        let mut local_seen = std::collections::HashSet::new();
        for key in self.pending_new.iter().chain(&self.pending_dirty) {
            if !local_seen.insert(*key) {
                continue;
            }
            let Some(tracked) = self.identity_map.get(key) else {
                continue;
            };
            if tracked.state == ObjectState::Deleted
                || (tracked.state != ObjectState::New && !self.pending_dirty.contains(key))
            {
                continue;
            }
            let Some(child) = tracked.object.downcast_ref::<Child>() else {
                continue;
            };
            let mut row = child.to_row();
            if let Some(parent) = child.joined_parent_row() {
                row.extend(parent);
            }
            let mut tuple = Vec::with_capacity(columns.len());
            for column in &columns {
                let Some((_, value)) = row.iter().find(|(name, _)| name == column) else {
                    return Outcome::Err(Error::Custom(format!(
                        "pending {} child has no relationship column {column}",
                        Child::TABLE_NAME
                    )));
                };
                if matches!(value, Value::Default) {
                    return Outcome::Err(Error::Custom(
                        "pending collection children require concrete foreign-key values".into(),
                    ));
                }
                tuple.push(value.clone());
            }
            if tuple.iter().any(Value::is_null) {
                continue;
            }
            let tuple = if tuple.len() == 1 {
                tuple.remove(0)
            } else {
                Value::Array(tuple)
            };
            let probe = keys.insert_relationship_lookup(tuple);
            local_children.push((*key, child.clone(), probe));
        }

        let exact_integer =
            relationship_columns_have_exact_integer_identity::<Child>(&columns, &keys.values);
        let mut comparisons = PendingRelationshipComparisons {
            requested_count,
            probes: local_children.iter().map(|(_, _, probe)| *probe).collect(),
            collection: true,
            ..PendingRelationshipComparisons::default()
        };
        let needs_comparison = !exact_integer
            && comparisons.probes.iter().any(|probe| {
                (0..requested_count).any(|request| {
                    request != *probe
                        && !relationship_keys_provably_distinct::<Child>(
                            &columns,
                            &keys.values[request],
                            &keys.values[*probe],
                        )
                })
            });
        if needs_comparison
            && !relationship_pending_comparison_supported::<Child>(&columns, &keys.values)
        {
            return Outcome::Err(Error::Custom(format!(
                "cannot compare unflushed collection keys for {} through {:?} in their native database domain; flush pending changes before loading this relationship",
                Child::TABLE_NAME,
                columns,
            )));
        }
        let rows = match self
            .query_relationship_batches(
                cx,
                columns.len(),
                reserved,
                if exact_integer { usize::MAX } else { 500 },
                &keys.values[..requested_count],
                |chunk| {
                    if !exact_integer {
                        let first = keys
                            .values
                            .iter()
                            .position(|key| std::ptr::eq(key, &chunk[0]))
                            .expect("batch borrows requested keys");
                        build_alternate_batch_select(
                            dialect,
                            Child::TABLE_NAME,
                            &columns,
                            chunk,
                            inherited.as_ref(),
                            first,
                            &result_alias,
                        )
                    } else {
                        match &inherited {
                            Some(source) => source.batch_select(
                                dialect,
                                Child::TABLE_NAME,
                                &columns,
                                chunk,
                                &aliases,
                            ),
                            None => build_relationship_batch_select(
                                dialect,
                                Child::TABLE_NAME,
                                &columns,
                                chunk,
                                &aliases,
                            ),
                        }
                    }
                },
            )
            .await
        {
            Outcome::Ok(rows) => rows,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };

        // Validate aliases and hydrate every child before publishing any result.
        let mut hydrated = Vec::with_capacity(rows.len());
        for row in &rows {
            let group = if exact_integer {
                let mut values = Vec::with_capacity(aliases.len());
                for alias in &aliases {
                    match row.get_named::<Value>(alias) {
                        Ok(value) => values.push(value),
                        Err(error) => return Outcome::Err(error),
                    }
                }
                let key = if values.len() == 1 {
                    values.remove(0)
                } else {
                    Value::Array(values)
                };
                match keys.lookup(&key).filter(|&group| group < requested_count) {
                    Some(group) => group,
                    None => {
                        return Outcome::Err(Error::Custom(
                            "one-to-many result does not match a requested parent tuple"
                                .to_string(),
                        ));
                    }
                }
            } else {
                match collection_result_index(row, &result_alias, requested_count) {
                    Ok(index) => index,
                    Err(error) => return Outcome::Err(error),
                }
            };
            let child = match Child::from_row(row) {
                Ok(child) => child,
                Err(error) => return Outcome::Err(error),
            };
            let pk_values = child.primary_key_value();
            let key = if Child::PRIMARY_KEY.is_empty() {
                None
            } else {
                match ObjectKey::try_from_pk::<Child>(&pk_values) {
                    Ok(key) => Some(key),
                    Err(error) => return Outcome::Err(error),
                }
            };
            hydrated.push((group, child, pk_values, key));
        }

        if needs_comparison {
            comparisons = match self
                .compare_pending_relationship_keys(
                    cx,
                    Child::TABLE_NAME,
                    &columns,
                    &keys.values,
                    inherited.as_ref(),
                    comparisons,
                )
                .await
            {
                Outcome::Ok(comparisons) => comparisons,
                failure => return failure.map(|_| 0),
            };
        }

        // Initialize the complete fresh batch after all native comparisons.
        // Keyless projections get an event per row; keyed children share one
        // initialized candidate across every matching parent group.
        let mut initialized = HashMap::new();
        let mut prepared = Vec::with_capacity(hydrated.len());
        for (group, child, pk_values, key) in hydrated {
            let child = match self.prepare_relationship_model(child, key, &mut initialized) {
                Ok(child) => child,
                Err(error) => return Outcome::Err(error),
            };
            prepared.push((group, child, pk_values, key));
        }

        // Group by the current parent tuple and enroll only clean database rows.
        let mut by_parent = vec![Vec::new(); requested_count];
        let mut seen = vec![std::collections::HashSet::new(); requested_count];
        for (group, child, pk_values, key) in prepared {
            // A keyless projection can populate a collection, but cannot
            // safely share a persistent identity with another result row.
            let Some(key) = key else {
                by_parent[group].push(child);
                continue;
            };
            if self.identity_map.get(&key).is_some_and(|tracked| {
                matches!(tracked.state, ObjectState::New | ObjectState::Deleted)
                    || self.pending_dirty.contains(&key)
            }) {
                continue;
            }
            if !seen[group].insert(key) {
                continue;
            }
            self.track_loaded_model(&child, key, pk_values);
            by_parent[group].push(child);
        }
        for (key, child, probe) in local_children {
            for group in 0..requested_count {
                let matches = if needs_comparison {
                    comparisons.matches(group, probe) == Some(true)
                } else {
                    group == probe
                };
                if matches && seen[group].insert(key) {
                    by_parent[group].push(child.clone());
                }
            }
        }

        // Populate each RelatedMany only after the entire result is valid.
        let mut loaded_count = 0;
        for (idx, pk, group) in pending {
            let children = group
                .map(|group| by_parent[group].clone())
                .unwrap_or_default();
            loaded_count += children.len();

            let related = accessor(&mut objects[idx]);
            related.set_parent_pk(pk);
            let _ = related.set_loaded(children);
        }

        Outcome::Ok(loaded_count)
    }

    /// Flush pending link/unlink operations for many-to-many relationships.
    ///
    /// This method persists pending link and unlink operations that were tracked
    /// via `RelatedMany::link()` and `RelatedMany::unlink()` calls.
    /// It uses the session transaction, beginning one when `auto_begin` is set.
    /// With `auto_begin = false`, call [`Self::begin`] before flushing links.
    /// After each write the Session checks the requested membership by its full
    /// association key, before moving on to the next operation. Later operations
    /// and their triggers can change memberships verified earlier in the batch.
    /// No relationship intent is consumed until the complete batch succeeds.
    /// If this flush fails or is interrupted during execution, roll back with a
    /// live context before retrying; the collections retain the entire batch.
    /// A successful flush acknowledges the collection's queues. A later session
    /// rollback undoes the database changes but cannot restore caller-owned
    /// queues; reload or requeue those relationships explicitly if needed.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Add a power to a hero
    /// hero.powers.link(&fly_power);
    ///
    /// // Remove a power from a hero
    /// hero.powers.unlink(&x_ray_vision);
    ///
    /// // Flush the link table operations
    /// let link_info = LinkTableInfo::new("hero_powers", "hero_id", "power_id");
    /// session.flush_related_many(&cx, &mut [hero], |h| &mut h.powers, |h| h.id.unwrap(), &link_info).await?;
    /// ```
    #[tracing::instrument(level = "debug", skip(self, cx, objects, accessor, parent_pk))]
    pub async fn flush_related_many<P, Child, FA, FP>(
        &mut self,
        cx: &Cx,
        objects: &mut [P],
        accessor: FA,
        parent_pk: FP,
        link_table: &sqlmodel_core::LinkTableInfo,
    ) -> Outcome<usize, Error>
    where
        P: Model + 'static,
        Child: Model + 'static,
        FA: Fn(&mut P) -> &mut sqlmodel_core::RelatedMany<Child>,
        FP: Fn(&P) -> Value,
    {
        self.flush_related_many_pk(cx, objects, accessor, |p| vec![parent_pk(p)], link_table)
            .await
    }

    /// Flush pending link/unlink operations for many-to-many relationships (composite keys).
    ///
    /// Explicit model-side mappings use current parent values and the child
    /// values snapshotted by `link`/`unlink`. The entity primary keys remain
    /// separate from these association values. Missing generated identities,
    /// ambiguous columns and inconsistent shared link columns reject the whole
    /// batch before any write, leaving every queued operation available.
    #[tracing::instrument(level = "debug", skip(self, cx, objects, accessor, parent_pk))]
    pub async fn flush_related_many_pk<P, Child, FA, FP>(
        &mut self,
        cx: &Cx,
        objects: &mut [P],
        accessor: FA,
        parent_pk: FP,
        link_table: &sqlmodel_core::LinkTableInfo,
    ) -> Outcome<usize, Error>
    where
        P: Model + 'static,
        Child: Model + 'static,
        FA: Fn(&mut P) -> &mut sqlmodel_core::RelatedMany<Child>,
        FP: Fn(&P) -> Vec<Value>,
    {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        let mut ops = Vec::new();
        let mut collections = Vec::with_capacity(objects.len());
        let dialect = self.connection.dialect();
        let mut mapping: Option<ManyToManyMapping> = None;
        let local_cols = link_table.local_cols();
        let remote_cols = link_table.remote_cols();
        if local_cols.is_empty() || remote_cols.is_empty() {
            return Outcome::Err(Error::Custom(
                "link_table must specify local/remote columns".to_string(),
            ));
        }

        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome.map(|()| 0);
        }

        // Validate the whole batch without taking the caller's work. Keep the
        // borrowed collections until acknowledgement so cancellation, an error,
        // or dropping this future cannot lose either the prefix or the suffix.
        for obj in objects.iter_mut() {
            let parent_pk_values = parent_pk(obj);
            let (current, pending) = {
                let related = accessor(obj);
                if !related.has_pending_ops() {
                    continue;
                }
                let current = match many_to_many_mapping::<P, Child>(related, link_table, dialect) {
                    Ok(mapping) => mapping,
                    Err(error) => return Outcome::Err(error),
                };
                let pending = match related.pending_changes_for_columns(&current.remote, dialect) {
                    Ok(changes) => changes,
                    Err(error) => return Outcome::Err(error),
                };
                (current, pending)
            };
            if mapping
                .as_ref()
                .is_some_and(|previous| previous != &current)
            {
                return Outcome::Err(Error::Custom(
                    "relationship flush requires the same ordered column mapping for every parent"
                        .into(),
                ));
            }
            if parent_pk_values.is_empty()
                || parent_pk_values
                    .iter()
                    .any(|value| matches!(value, Value::Null | Value::Default))
            {
                return Outcome::Err(Error::Custom(
                    "relationship flush requires a complete parent primary key".to_string(),
                ));
            }
            let parent_values = if current.local.is_empty() {
                parent_pk_values
            } else {
                let identity = obj.primary_key_value();
                if identity.is_empty()
                    || identity.len() != P::PRIMARY_KEY.len()
                    || identity
                        .iter()
                        .any(|value| matches!(value, Value::Null | Value::Default))
                {
                    return Outcome::Err(Error::Custom(
                        "relationship flush requires a complete parent primary key".into(),
                    ));
                }
                match relationship_key_values(obj, &current.local, dialect) {
                    Ok(values) => values,
                    Err(error) => return Outcome::Err(error),
                }
            };
            if parent_values.len() != local_cols.len() {
                return Outcome::Err(Error::Custom(format!(
                    "parent lookup len ({}) must match link_table local cols len ({})",
                    parent_values.len(),
                    local_cols.len(),
                )));
            }
            if parent_values
                .iter()
                .any(|value| matches!(value, Value::Null | Value::Default))
            {
                return Outcome::Err(Error::Custom(
                    "relationship flush requires complete parent association values".into(),
                ));
            }
            mapping = Some(current);
            for (action, child_values) in pending {
                if child_values.len() != remote_cols.len() {
                    return Outcome::Err(Error::Custom(format!(
                        "child pk len ({}) must match link_table remote cols len ({})",
                        child_values.len(),
                        remote_cols.len()
                    )));
                }
                if child_values
                    .iter()
                    .any(|value| matches!(value, Value::Null | Value::Default))
                {
                    return Outcome::Err(Error::Custom(
                        "relationship flush requires complete child association values".to_string(),
                    ));
                }
                let mut remote_columns = Vec::new();
                let mut remote_values = Vec::new();
                for (column, value) in remote_cols.iter().zip(child_values) {
                    let shared = local_cols.iter().position(|local| {
                        if dialect == sqlmodel_core::Dialect::Postgres {
                            local == column
                        } else {
                            local.eq_ignore_ascii_case(column)
                        }
                    });
                    if let Some(index) = shared {
                        if !CollectionBatchKeys::equivalent(&parent_values[index], &value) {
                            return Outcome::Err(Error::Custom(format!(
                                "shared link-table column {column} has conflicting association values"
                            )));
                        }
                    } else {
                        remote_columns.push((*column).to_string());
                        remote_values.push(value);
                    }
                }
                let build_op = match action {
                    sqlmodel_core::relationship::LinkAction::Link => LinkTableOp::link_multi,
                    sqlmodel_core::relationship::LinkAction::Unlink => LinkTableOp::unlink_multi,
                };
                ops.push(build_op(
                    link_table.table_name,
                    local_cols.iter().map(|c| (*c).to_string()).collect(),
                    parent_values.clone(),
                    remote_columns,
                    remote_values,
                ));
            }
            collections.push(accessor(obj));
        }

        if ops.is_empty() {
            return Outcome::Ok(0);
        }

        // The caller must be able to roll back a partially executed batch. A
        // raw autocommit prefix cannot be recovered safely by replaying links.
        match self.ensure_transaction(cx).await {
            Outcome::Ok(()) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(payload) => return Outcome::Panicked(payload),
        }

        tracing::info!(
            parent_model = std::any::type_name::<P>(),
            related_model = std::any::type_name::<Child>(),
            link_count = ops
                .iter()
                .filter(|o| matches!(o, LinkTableOp::Link { .. }))
                .count(),
            unlink_count = ops
                .iter()
                .filter(|o| matches!(o, LinkTableOp::Unlink { .. }))
                .count(),
            link_table = link_table.table_name,
            "Flushing many-to-many relationship changes"
        );

        // An in-flight statement may have reached the server before its future
        // is dropped. Do not let the retained batch replay until rollback has
        // removed every possible effect, including acknowledged earlier links.
        self.rollback_required = true;
        for op in &ops {
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome.map(|()| 0);
            }
            match op.execute(cx, &self.connection).await {
                Outcome::Ok(()) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(payload) => return Outcome::Panicked(payload),
            }
        }
        for related in collections {
            related.clear_pending_changes();
            related.reset();
        }
        self.rollback_required = false;
        Outcome::Ok(ops.len())
    }

    // ========================================================================
    // Bidirectional Relationship Sync (back_populates)
    // ========================================================================

    /// Relate a child to a parent with bidirectional sync.
    ///
    /// The callback sets the child's scalar foreign-key fields. The helper
    /// replaces its `Related` lookup and cached object, then adds or replaces
    /// the child in an already-loaded inverse collection by its complete key.
    /// An unloaded inverse remains unloaded. No many-to-many operations are queued.
    /// Both caller-owned models remain unchanged if validation fails.
    ///
    /// The target lookup must contain concrete values. Flush a target whose
    /// relationship key is generated and retrieve it through [`Self::tracked`]
    /// first. Updating a loaded inverse also requires a complete child key.
    /// Alternate and reordered lookup columns are retained, including after clear.
    ///
    /// These helpers update caller-owned snapshots. Call [`Self::mark_dirty`]
    /// for a persistent child or [`Self::add`] for a new child to persist its FK.
    /// For a move between two separately held parents, first unrelate the old
    /// parent and then relate the new one; a parent not supplied here is not mutated.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Hero has a ManyToOne relationship to Team (hero.team)
    /// // Team has a OneToMany relationship to Hero (team.heroes) with back_populates
    ///
    /// let team_id = team.id;
    /// session.relate_to_one(
    ///     &mut hero,
    ///     |h| &mut h.team,
    ///     |h| h.team_id = team_id,  // Set FK
    ///     &mut team,
    ///     |t| &mut t.heroes,
    /// )?;
    /// // hero.team is set; an already-loaded team.heroes now includes hero.
    /// ```
    #[allow(clippy::result_large_err)]
    pub fn relate_to_one<Child, Parent, FC, FP, FK>(
        &self,
        child: &mut Child,
        child_accessor: FC,
        set_fk: FK,
        parent: &mut Parent,
        parent_accessor: FP,
    ) -> Result<(), Error>
    where
        Child: Model + Clone + 'static,
        Parent: Model + Clone + 'static,
        FC: FnOnce(&mut Child) -> &mut sqlmodel_core::Related<Parent>,
        FP: FnOnce(&mut Parent) -> &mut sqlmodel_core::RelatedMany<Child>,
        FK: FnOnce(&mut Child),
    {
        let mut staged_child = child.clone();
        let related = child_accessor(&mut staged_child);
        let columns = related.fk_columns();
        let value = model_relationship_value(parent, columns.unwrap_or(Parent::PRIMARY_KEY))?
            .ok_or_else(|| {
                Error::Custom(format!(
                    "cannot assign a relationship to {} without a complete target lookup; flush a generated-key target and retrieve its tracked clone first",
                    Parent::TABLE_NAME,
                ))
            })?;
        let replacement = match columns {
            Some(columns) => sqlmodel_core::Related::from_fk_columns(value, columns),
            None => sqlmodel_core::Related::from_fk(value),
        };
        // Validate alternate-column names and tuple arity before publishing a
        // loaded cache that would otherwise bypass lookup validation forever.
        replacement.lookup()?.ok_or_else(|| {
            Error::Custom("relationship assignment requires a complete target lookup".into())
        })?;
        let _ = replacement.set_loaded(Some(parent.clone()));
        *related = replacement;
        set_fk(&mut staged_child);

        let mut staged_parent = parent.clone();
        sync_loaded_inverse(parent_accessor(&mut staged_parent), &staged_child, true)?;
        *child = staged_child;
        *parent = staged_parent;

        tracing::debug!(
            child_model = std::any::type_name::<Child>(),
            parent_model = std::any::type_name::<Parent>(),
            "Established bidirectional ManyToOne <-> OneToMany relationship"
        );
        Ok(())
    }

    /// Unrelate a child from a parent with bidirectional sync.
    ///
    /// The callback clears the child's scalar foreign keys. The helper caches
    /// the absent target without losing its lookup-column mapping and removes
    /// the complete child identity from an already-loaded inverse collection.
    /// An unloaded inverse remains unloaded; no link-table writes are queued.
    /// Validation errors leave both caller-owned models unchanged. Persist the
    /// child's scalar change with [`Self::mark_dirty`] or [`Self::add`].
    ///
    /// # Example
    ///
    /// ```ignore
    /// session.unrelate_from_one(
    ///     &mut hero,
    ///     |h| &mut h.team,
    ///     |h| h.team_id = None,  // Clear FK
    ///     &mut team,
    ///     |t| &mut t.heroes,
    /// )?;
    /// ```
    #[allow(clippy::result_large_err)]
    pub fn unrelate_from_one<Child, Parent, FC, FP, FK>(
        &self,
        child: &mut Child,
        child_accessor: FC,
        clear_fk: FK,
        parent: &mut Parent,
        parent_accessor: FP,
    ) -> Result<(), Error>
    where
        Child: Model + Clone + 'static,
        Parent: Model + Clone + 'static,
        FC: FnOnce(&mut Child) -> &mut sqlmodel_core::Related<Parent>,
        FP: FnOnce(&mut Parent) -> &mut sqlmodel_core::RelatedMany<Child>,
        FK: FnOnce(&mut Child),
    {
        let mut staged_child = child.clone();
        let related = child_accessor(&mut staged_child);
        let cleared = match related.fk_columns() {
            Some(columns) => sqlmodel_core::Related::empty_with_columns(columns),
            None => sqlmodel_core::Related::empty(),
        };
        let _ = cleared.set_loaded(None);
        *related = cleared;
        clear_fk(&mut staged_child);

        let mut staged_parent = parent.clone();
        sync_loaded_inverse(parent_accessor(&mut staged_parent), &staged_child, false)?;
        *child = staged_child;
        *parent = staged_parent;

        tracing::debug!(
            child_model = std::any::type_name::<Child>(),
            parent_model = std::any::type_name::<Parent>(),
            "Removed bidirectional ManyToOne <-> OneToMany relationship"
        );
        Ok(())
    }

    /// Relate two objects in a many-to-many relationship with bidirectional sync.
    ///
    /// Adds each object to the other's collection.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Hero has ManyToMany to Power via hero_powers link table
    /// // Power has ManyToMany to Hero via hero_powers link table (back_populates)
    ///
    /// session.relate_many_to_many(
    ///     &mut hero,
    ///     |h| &mut h.powers,
    ///     &mut power,
    ///     |p| &mut p.heroes,
    /// );
    /// // Now hero.powers includes power AND power.heroes includes hero
    /// ```
    pub fn relate_many_to_many<Left, Right, FL, FR>(
        &self,
        left: &mut Left,
        left_accessor: FL,
        right: &mut Right,
        right_accessor: FR,
    ) where
        Left: Model + Clone + 'static,
        Right: Model + Clone + 'static,
        FL: FnOnce(&mut Left) -> &mut sqlmodel_core::RelatedMany<Right>,
        FR: FnOnce(&mut Right) -> &mut sqlmodel_core::RelatedMany<Left>,
    {
        // Add right to left's collection
        let left_coll = left_accessor(left);
        left_coll.link(right);

        // Add left to right's collection (back_populates)
        let right_coll = right_accessor(right);
        right_coll.link(left);

        tracing::debug!(
            left_model = std::any::type_name::<Left>(),
            right_model = std::any::type_name::<Right>(),
            "Established bidirectional ManyToMany relationship"
        );
    }

    /// Unrelate two objects in a many-to-many relationship with bidirectional sync.
    ///
    /// Removes each object from the other's collection.
    pub fn unrelate_many_to_many<Left, Right, FL, FR>(
        &self,
        left: &mut Left,
        left_accessor: FL,
        right: &mut Right,
        right_accessor: FR,
    ) where
        Left: Model + Clone + 'static,
        Right: Model + Clone + 'static,
        FL: FnOnce(&mut Left) -> &mut sqlmodel_core::RelatedMany<Right>,
        FR: FnOnce(&mut Right) -> &mut sqlmodel_core::RelatedMany<Left>,
    {
        // Remove right from left's collection
        let left_coll = left_accessor(left);
        left_coll.unlink(right);

        // Remove left from right's collection (back_populates)
        let right_coll = right_accessor(right);
        right_coll.unlink(left);

        tracing::debug!(
            left_model = std::any::type_name::<Left>(),
            right_model = std::any::type_name::<Right>(),
            "Removed bidirectional ManyToMany relationship"
        );
    }

    // ========================================================================
    // N+1 Query Detection
    // ========================================================================

    /// Enable N+1 query detection with the specified threshold.
    ///
    /// When the number of lazy loads for a single relationship reaches the
    /// threshold, a warning is emitted suggesting batch loading.
    ///
    /// # Example
    ///
    /// ```ignore
    /// session.enable_n1_detection(3);  // Warn after 3 lazy loads
    ///
    /// // This will trigger a warning:
    /// for hero in &mut heroes {
    ///     hero.team.load(&mut session).await?;
    /// }
    ///
    /// // Check stats
    /// if let Some(stats) = session.n1_stats() {
    ///     println!("Potential N+1 issues: {}", stats.potential_n1);
    /// }
    /// ```
    pub fn enable_n1_detection(&mut self, threshold: usize) {
        self.n1_tracker = Some(N1QueryTracker::new().with_threshold(threshold));
    }

    /// Disable N+1 query detection and clear the tracker.
    pub fn disable_n1_detection(&mut self) {
        self.n1_tracker = None;
    }

    /// Check if N+1 detection is enabled.
    #[must_use]
    pub fn n1_detection_enabled(&self) -> bool {
        self.n1_tracker.is_some()
    }

    /// Get mutable access to the N+1 tracker (for recording loads).
    pub fn n1_tracker_mut(&mut self) -> Option<&mut N1QueryTracker> {
        self.n1_tracker.as_mut()
    }

    /// Get N+1 detection statistics.
    #[must_use]
    pub fn n1_stats(&self) -> Option<N1Stats> {
        self.n1_tracker.as_ref().map(|t| t.stats())
    }

    /// Reset N+1 detection counts (call at start of new request/transaction).
    pub fn reset_n1_tracking(&mut self) {
        if let Some(tracker) = &mut self.n1_tracker {
            tracker.reset();
        }
    }

    /// Record a lazy load for N+1 detection.
    ///
    /// This is called automatically by lazy loading methods.
    #[track_caller]
    pub fn record_lazy_load(&mut self, parent_type: &'static str, relationship: &'static str) {
        if let Some(tracker) = &mut self.n1_tracker {
            tracker.record_load(parent_type, relationship);
        }
    }

    // ========================================================================
    // Merge (Detached Object Reattachment)
    // ========================================================================

    /// Merge a detached object back into the session.
    ///
    /// This method reattaches a detached or externally-created object to the session,
    /// copying its state to the session-tracked instance if one exists.
    ///
    /// # Behavior
    ///
    /// 1. A current tracked instance or pending write accepts the supplied values
    ///    against its existing baseline.
    /// 2. With `load = true`, an absent, detached, or clean expired identity with a
    ///    complete key is looked up first. A match tracks the supplied values
    ///    under the stored primary key, including database-collated aliases.
    /// 3. A confirmed miss queues an INSERT on flush. With `load = false`,
    ///    an untracked instance is queued without querying the database.
    ///
    /// Pending deletions must be rolled back or explicitly re-added before merge.
    /// Non-database fields and loaded relationships from the supplied model survive
    /// primary-key normalization. Unchanged tracked values do not queue an UPDATE.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Object from previous session or external source
    /// let mut detached_user = User { id: Some(1), name: "Updated Name".into(), .. };
    ///
    /// // Merge into current session
    /// let attached_user = session.merge(&cx, detached_user, true).await?;
    ///
    /// // attached_user is now tracked, changes will be persisted on flush
    /// session.flush(&cx).await?;
    /// ```
    ///
    /// # Parameters
    ///
    /// - `cx`: The async context for database operations.
    /// - `model`: The detached model instance to merge.
    /// - `load`: Resolve missing, detached, or clean stale identities from the database.
    ///
    /// # Returns
    ///
    /// The session-attached version of the object. If the object was already tracked,
    /// returns a clone of the updated tracked object. Otherwise, returns a clone of
    /// the newly tracked object.
    #[tracing::instrument(level = "debug", skip(self, cx, model), fields(table = M::TABLE_NAME))]
    pub async fn merge<
        M: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    >(
        &mut self,
        cx: &Cx,
        mut model: M,
        load: bool,
    ) -> Outcome<M, Error> {
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
            return outcome.map(|()| model);
        }
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        let pk_values = model.primary_key_value();
        let key = ObjectKey::from_model(&model);

        tracing::debug!(
            pk = ?pk_values,
            load = load,
            in_identity_map = self.identity_map.contains_key(&key),
            "Merging object"
        );

        // Use the same snapshot and queue rules as explicit reattachment.
        // Maintaining a second update path here used to dirty unchanged models
        // and overwrite a deleted clone without cancelling its queued DELETE.
        if let Some(tracked) = self.identity_map.get(&key) {
            if tracked.state == ObjectState::Deleted {
                return LookupPurpose::Merge.deleted::<M>().map(|_| model);
            }
            // A clean expired snapshot is no longer evidence that the row
            // exists. A checked merge must resolve it before selecting UPDATE
            // or INSERT. A queued local edit still owns its baseline.
            let needs_reload = load
                && (tracked.state == ObjectState::Expired || tracked.shared_row_stale)
                && !self.pending_dirty.contains(&key);
            if tracked.state != ObjectState::Detached && !needs_reload {
                self.add(&model);
                return Outcome::Ok(model);
            }
        }

        // 2. If load=true, try to fetch from database
        if load {
            // Check if we have a valid primary key (not null/default)
            let has_valid_pk = pk_values
                .iter()
                .all(|v| !matches!(v, Value::Null | Value::Default));

            if has_valid_pk {
                tracing::debug!("Loading from database");

                let db_result = self
                    .get_with_options_impl::<M>(
                        cx,
                        &pk_values,
                        &GetOptions::default(),
                        LookupPurpose::Merge,
                    )
                    .await;
                match db_result {
                    Outcome::Ok(Some(existing)) => {
                        let stored_pk = existing.primary_key_value();
                        if let Err(error) = ObjectKey::try_from_pk::<M>(&stored_pk) {
                            return Outcome::Err(error);
                        }
                        // get_with_options_impl enrolls the returned identity,
                        // which need not hash like the caller's alias. Change only
                        // key columns in our owned clone; from_row would discard
                        // skipped fields and already-loaded relationship caches.
                        for ((column, stored), supplied) in
                            M::PRIMARY_KEY.iter().zip(&stored_pk).zip(&pk_values)
                        {
                            if supplied != stored
                                && let Err(error) = model.set_primary_key(column, stored.clone())
                            {
                                return Outcome::Err(error);
                            }
                        }
                        if model.primary_key_value() != stored_pk {
                            return Outcome::Err(Error::Custom(
                                "merge could not retain the database primary key".into(),
                            ));
                        }
                        self.add(&model);
                        return Outcome::Ok(model);
                    }
                    Outcome::Ok(None) => {
                        tracing::debug!("Object not found in database, treating as new");
                    }
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                }
            }
        }

        // 3. Treat as new - add to session
        tracing::debug!("Adding as new object");
        self.add(&model);

        Outcome::Ok(model)
    }

    /// Merge a detached object without loading from database.
    ///
    /// This is a convenience method equivalent to `merge(cx, model, false)`.
    /// Use this when you know the object doesn't exist in the database or
    /// you don't want to query the database.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let attached = session.merge_without_load(&cx, detached_user).await?;
    /// ```
    pub async fn merge_without_load<
        M: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
    >(
        &mut self,
        cx: &Cx,
        model: M,
    ) -> Outcome<M, Error> {
        self.merge(cx, model, false).await
    }

    // ========================================================================
    // Debug Diagnostics
    // ========================================================================

    /// Get count of objects pending INSERT.
    pub fn pending_new_count(&self) -> usize {
        self.pending_new.len()
    }

    /// Get count of objects pending DELETE.
    pub fn pending_delete_count(&self) -> usize {
        self.pending_delete.len()
    }

    /// Get count of dirty objects pending UPDATE.
    pub fn pending_dirty_count(&self) -> usize {
        self.pending_dirty.len()
    }

    /// Get total tracked object count.
    pub fn tracked_count(&self) -> usize {
        self.identity_map.len()
    }

    /// Whether we're in a transaction.
    pub fn in_transaction(&self) -> bool {
        self.in_transaction
    }

    /// Dump session state for debugging.
    pub fn debug_state(&self) -> SessionDebugInfo {
        SessionDebugInfo {
            tracked: self.tracked_count(),
            pending_new: self.pending_new_count(),
            pending_delete: self.pending_delete_count(),
            pending_dirty: self.pending_dirty_count(),
            in_transaction: self.in_transaction,
        }
    }

    // ========================================================================
    // Bulk Operations
    // ========================================================================

    /// Bulk insert multiple model instances without object tracking.
    ///
    /// This generates a single multi-row INSERT statement and bypasses
    /// the identity map entirely, making it much faster for large batches.
    ///
    /// Models are inserted in chunks of `batch_size` to avoid excessively
    /// large SQL statements. The default batch size is 1000.
    /// All chunks participate in the same session transaction and remain
    /// uncommitted until [`Self::commit`]. With `auto_begin = false`, begin the
    /// transaction explicitly. After a failure or interruption, roll back
    /// before retrying the complete batch.
    ///
    /// Returns the total number of rows inserted.
    pub async fn bulk_insert<M: Model + Clone + Send + Sync + 'static>(
        &mut self,
        cx: &Cx,
        models: &[M],
    ) -> Outcome<u64, Error> {
        self.bulk_insert_with_batch_size(cx, models, 1000).await
    }

    /// Bulk insert with a custom batch size.
    ///
    /// Shares the transaction and recovery semantics of [`Self::bulk_insert`].
    pub async fn bulk_insert_with_batch_size<M: Model + Clone + Send + Sync + 'static>(
        &mut self,
        cx: &Cx,
        models: &[M],
        batch_size: usize,
    ) -> Outcome<u64, Error> {
        match self.begin_bulk_write(cx, models.is_empty()).await {
            Outcome::Ok(()) => {}
            failure => return failure.map(|()| 0),
        }

        let batch_size = batch_size.max(1);
        let mut total_inserted: u64 = 0;
        let dialect = self.connection.dialect();
        let executor = SessionWriteExecutor {
            connection: &self.connection,
        };

        for chunk in models.chunks(batch_size) {
            let builder = sqlmodel_query::InsertManyBuilder::new(chunk);
            // Include joined-inheritance parent and child statements while the
            // Session retains ownership of this transaction across every chunk.
            match builder.execute_in_transaction(cx, &executor, dialect).await {
                Outcome::Ok(count) => total_inserted += count,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }

        self.rollback_required = false;
        Outcome::Ok(total_inserted)
    }

    /// Bulk insert and hydrate the rows returned by the database, including
    /// generated primary keys, column defaults, and joined parent fields.
    /// Native RETURNING preserves the database's result order within each
    /// statement. Use a returned key or business identifier to correlate rows.
    ///
    /// Like [`Self::bulk_insert`], this bypasses identity tracking and model
    /// events. The returned values are provisional until [`Self::commit`].
    /// If any statement or model decode fails, no partial result is returned
    /// and [`Self::rollback`] is required before further database operations.
    pub async fn bulk_insert_returning<M: Model>(
        &mut self,
        cx: &Cx,
        models: &[M],
    ) -> Outcome<Vec<M>, Error> {
        self.bulk_insert_returning_with_batch_size(cx, models, 1000)
            .await
    }

    /// Bulk insert with typed results, limiting the number of input models
    /// per chunk. The dialect's bind limit can split a chunk further.
    pub async fn bulk_insert_returning_with_batch_size<M: Model>(
        &mut self,
        cx: &Cx,
        models: &[M],
        batch_size: usize,
    ) -> Outcome<Vec<M>, Error> {
        match self.begin_bulk_write(cx, models.is_empty()).await {
            Outcome::Ok(()) => {}
            failure => return failure.map(|()| Vec::new()),
        }
        let dialect = self.connection.dialect();
        let executor = SessionWriteExecutor {
            connection: &self.connection,
        };
        let mut result = Vec::with_capacity(models.len());
        for chunk in models.chunks(batch_size.max(1)) {
            let rows = match sqlmodel_query::InsertManyBuilder::new(chunk)
                .execute_returning_in_transaction(cx, &executor, dialect)
                .await
            {
                Outcome::Ok(rows) => rows,
                failure => return failure.map(|_| Vec::new()),
            };
            for row in &rows {
                match M::from_row(row) {
                    Ok(model) => result.push(model),
                    Err(error) => return Outcome::Err(error),
                }
            }
        }
        self.rollback_required = false;
        Outcome::Ok(result)
    }

    /// Arm recovery before dispatching any part of a bulk write. An empty
    /// batch still reports cancellation or a failed transaction, without BEGIN.
    async fn begin_bulk_write(&mut self, cx: &Cx, empty: bool) -> Outcome<(), Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if let Some(error) = self.rollback_required_error() {
            return Outcome::Err(error);
        }
        if !empty {
            match self.ensure_transaction(cx).await {
                Outcome::Ok(()) => self.rollback_required = true,
                failure => return failure,
            }
        }
        Outcome::Ok(())
    }

    /// A bulk UPDATE can change the row behind several tracked model types.
    /// Keep their dirty baselines for changed-column flushes, and make the next
    /// clean read reload the row (including its current subtype).
    fn expire_bulk_update_views<M: Model>(&mut self, models: &[M]) {
        if models.is_empty() || self.identity_map.is_empty() || M::PRIMARY_KEY.is_empty() {
            return;
        }
        let integer_tuple = |values: &[Value]| {
            values.len() == M::PRIMARY_KEY.len()
                && values.iter().all(|value| {
                    matches!(
                        value,
                        Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_)
                    )
                })
        };
        let mut exact_identity = relationship_columns_are_integer::<M>(M::PRIMARY_KEY);
        let mut keys = CollectionBatchKeys::default();
        for model in models {
            let values = model.primary_key_value();
            exact_identity &= integer_tuple(&values);
            keys.insert(Value::Array(values));
        }
        let inheritance = M::inheritance();
        let parent = inheritance
            .parent
            .filter(|_| inheritance.strategy.requires_join());
        for row in self.identity_map.values_mut() {
            if !matches!(row.state, ObjectState::Persistent | ObjectState::Expired)
                || row.pk_columns.len() != M::PRIMARY_KEY.len()
            {
                continue;
            }
            let row_parent = row
                .inheritance
                .parent
                .filter(|_| row.inheritance.strategy.requires_join());
            if !std::iter::once(row.table_name)
                .chain(row_parent)
                .any(|table| table == M::TABLE_NAME || Some(table) == parent)
            {
                continue;
            }
            // Map by column name. Two views of one physical row can declare a
            // composite key in different orders or decode different integer widths.
            let tuple: Option<Vec<_>> = M::PRIMARY_KEY
                .iter()
                .map(|column| {
                    let index = row.pk_columns.iter().position(|name| name == column)?;
                    row.pk_values.get(index).cloned()
                })
                .collect();
            // UPDATE resolves its predicate using native collation/coercion.
            // Rust key equality cannot exclude a text alias ("ALPHA"/"Alpha")
            // or another non-integer representation of the same stored row.
            // Invalidate all compatible views in those domains; keep the narrow
            // indexed path only when both sides have exact integer identities.
            let affected = !exact_identity
                || tuple.is_none_or(|values| {
                    !integer_tuple(&values) || keys.lookup(&Value::Array(values)).is_some()
                });
            if affected {
                row.shared_row_stale = true;
                row.state = ObjectState::Expired;
                row.expired_attributes = None;
            }
        }
    }

    /// Bulk update multiple model instances without individual tracking.
    ///
    /// Each model is updated individually using its primary key, but
    /// all updates are executed in a single transaction without going
    /// through change tracking. Matching tracked rows, including other model views
    /// sharing the same physical row, reload on their next clean read. Pending
    /// edits keep their original snapshots so flush updates only changed columns.
    /// When primary-key equality depends on native collation or coercion, all
    /// compatible tracked views are expired rather than guessing which aliases
    /// identify the updated rows. Exact integer keys retain targeted invalidation.
    /// The transaction remains open until [`Self::commit`]; an execution failure
    /// or interruption requires [`Self::rollback`] before more writes run.
    /// With `auto_begin = false`, begin the transaction explicitly.
    ///
    /// Returns the total number of rows updated.
    pub async fn bulk_update<M: Model + Clone + Send + Sync + 'static>(
        &mut self,
        cx: &Cx,
        models: &[M],
    ) -> Outcome<u64, Error> {
        match self.begin_bulk_write(cx, models.is_empty()).await {
            Outcome::Ok(()) => {}
            failure => return failure.map(|()| 0),
        }

        // An interrupted statement can already have changed the physical row.
        // Expire before issuing SQL so a lost reply never leaves a clean stale clone.
        self.expire_bulk_update_views(models);
        let mut total_updated: u64 = 0;
        let dialect = self.connection.dialect();
        let executor = SessionWriteExecutor {
            connection: &self.connection,
        };

        for model in models {
            let builder = sqlmodel_query::UpdateBuilder::new(model);
            match builder.execute_in_transaction(cx, &executor, dialect).await {
                Outcome::Ok(count) => total_updated += count,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }

        self.rollback_required = false;
        Outcome::Ok(total_updated)
    }
}

impl<C, M> LazyLoader<M> for Session<C>
where
    C: Connection,
    M: Model + Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static,
{
    async fn get(&mut self, cx: &Cx, pk: Value) -> Outcome<Option<M>, Error> {
        match pk {
            // An array is a tuple only for a multi-column primary key.
            // A single array-typed PK remains one bound SQL value.
            Value::Array(values) if M::PRIMARY_KEY.len() > 1 => {
                self.get_by_pk::<M>(cx, &values).await
            }
            value => Session::get(self, cx, value).await,
        }
    }

    async fn get_by_lookup(
        &mut self,
        cx: &Cx,
        lookup: RelationshipLookup<M>,
    ) -> Outcome<Option<M>, Error> {
        if lookup.is_primary_key() {
            return <Self as LazyLoader<M>>::get(self, cx, lookup.into_value()).await;
        }
        self.load_relationship_lookups::<M>(cx, &[lookup])
            .await
            .map(|mut results| results.pop().flatten())
    }
}

/// Debug information about session state.
#[derive(Debug, Clone)]
pub struct SessionDebugInfo {
    /// Total tracked objects.
    pub tracked: usize,
    /// Objects pending INSERT.
    pub pending_new: usize,
    /// Objects pending DELETE.
    pub pending_delete: usize,
    /// Objects pending UPDATE.
    pub pending_dirty: usize,
    /// Whether in a transaction.
    pub in_transaction: bool,
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
#[allow(clippy::manual_async_fn)] // Mock trait impls must match trait signatures
mod tests {
    use super::*;
    use asupersync::runtime::RuntimeBuilder;
    use sqlmodel_core::Row;
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    #[test]
    fn test_session_config_defaults() {
        let config = SessionConfig::default();
        assert!(config.auto_begin);
        assert!(!config.auto_flush);
        assert!(config.expire_on_commit);
    }

    #[test]
    fn test_object_key_hash_consistency() {
        let values1 = vec![Value::BigInt(42)];
        let values2 = vec![Value::BigInt(42)];
        let hash1 = hash_values(&values1);
        let hash2 = hash_values(&values2);
        assert_eq!(hash1, hash2);
    }

    #[test]
    fn test_object_key_hash_different_values() {
        let values1 = vec![Value::BigInt(42)];
        let values2 = vec![Value::BigInt(43)];
        let hash1 = hash_values(&values1);
        let hash2 = hash_values(&values2);
        assert_ne!(hash1, hash2);
    }

    #[test]
    fn test_object_key_hash_different_types() {
        let values1 = vec![Value::BigInt(42)];
        let values2 = vec![Value::Text("42".to_string())];
        let hash1 = hash_values(&values1);
        let hash2 = hash_values(&values2);
        assert_ne!(hash1, hash2);
    }

    #[test]
    fn test_session_debug_info() {
        let info = SessionDebugInfo {
            tracked: 5,
            pending_new: 2,
            pending_delete: 1,
            pending_dirty: 0,
            in_transaction: true,
        };
        assert_eq!(info.tracked, 5);
        assert_eq!(info.pending_new, 2);
        assert!(info.in_transaction);
    }

    fn unwrap_outcome<T: std::fmt::Debug>(outcome: Outcome<T, Error>) -> T {
        match outcome {
            Outcome::Ok(v) => v,
            other => std::panic::panic_any(format!("unexpected outcome: {other:?}")),
        }
    }

    /// Deliberately gives Rust fields, SQL columns and serde fields different
    /// names. Lifecycle changes must follow the complete SQL row snapshot.
    #[derive(Debug, Clone, Serialize)]
    struct EventProbe {
        id: i64,
        #[serde(rename = "serialized_label")]
        label: String,
        #[serde(skip)]
        parent_label: String,
        immutable: String,
        measurement: f64,
        #[serde(skip)]
        mode: u8,
        #[serde(skip)]
        calls: Vec<&'static str>,
        #[serde(skip)]
        observed: Vec<sqlmodel_core::AttributeChange>,
    }

    impl EventProbe {
        fn new(id: i64, mode: u8) -> Self {
            Self {
                id,
                label: "child".into(),
                parent_label: "parent".into(),
                immutable: "stable".into(),
                measurement: f64::NAN,
                mode,
                calls: Vec::new(),
                observed: Vec::new(),
            }
        }

        fn parent_fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new(
                    "parent_label",
                    "parent_name",
                    sqlmodel_core::SqlType::Text,
                ),
            ];
            FIELDS
        }
    }

    impl Model for EventProbe {
        const TABLE_NAME: &'static str = "event_probe_children";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const INHERITANCE: sqlmodel_core::InheritanceInfo = sqlmodel_core::InheritanceInfo {
            strategy: sqlmodel_core::InheritanceStrategy::Joined,
            parent: Some("event_probe_parents"),
            parent_fields_fn: Some(Self::parent_fields),
            discriminator_column: None,
            discriminator_value: None,
        };

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new(
                    "label",
                    "display_name",
                    sqlmodel_core::SqlType::Text,
                ),
                sqlmodel_core::FieldInfo::new(
                    "immutable",
                    "immutable",
                    sqlmodel_core::SqlType::Text,
                )
                .skip_update(true),
                sqlmodel_core::FieldInfo::new(
                    "measurement",
                    "measurement",
                    sqlmodel_core::SqlType::Double,
                ),
            ];
            FIELDS
        }

        fn to_row(&self) -> ModelRow {
            vec![
                ("id", self.id.into()),
                ("display_name", self.label.clone().into()),
                ("immutable", self.immutable.clone().into()),
                ("measurement", self.measurement.into()),
            ]
        }

        fn joined_parent_row(&self) -> Option<ModelRow> {
            Some(vec![
                ("id", self.id.into()),
                ("parent_name", self.parent_label.clone().into()),
            ])
        }

        fn from_row(_row: &Row) -> Result<Self, Error> {
            Err(Error::Custom(
                "EventProbe exercises only in-memory callback preparation".into(),
            ))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.into()]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    impl sqlmodel_core::ModelEvents for EventProbe {
        fn before_insert(&mut self) -> Result<(), Error> {
            self.calls.push("before_insert");
            self.label.push_str(" inserted");
            self.parent_label.push_str(" inserted");
            match self.mode {
                1 => Err(Error::Custom("rejected insert candidate".into())),
                2 => {
                    self.id += 1;
                    Ok(())
                }
                _ => Ok(()),
            }
        }

        fn on_attribute_change(
            &mut self,
            changes: &[sqlmodel_core::AttributeChange],
        ) -> Result<(), Error> {
            self.calls.push("attribute_change");
            self.observed = changes.to_vec();
            Ok(())
        }

        fn before_update(&mut self) -> Result<(), Error> {
            self.calls.push("before_update");
            self.label.push_str(" updated");
            self.parent_label.push_str(" updated");
            if self.mode == 4 {
                self.immutable.push_str(" forbidden");
            }
            Ok(())
        }

        fn after_insert(&mut self) -> Result<(), Error> {
            self.calls.push("after_insert");
            if self.mode == 3 {
                self.label.push_str(" forbidden");
            }
            Ok(())
        }

        fn after_delete(&mut self) -> Result<(), Error> {
            self.calls.push("after_delete");
            if self.mode == 6 {
                return Err(Error::Custom("rejected delete acknowledgement".into()));
            }
            Ok(())
        }

        fn on_load(&mut self) -> Result<(), Error> {
            self.calls.push("load");
            if self.mode == 5 {
                self.parent_label.push_str(" forbidden");
            }
            Ok(())
        }

        fn on_refresh(&mut self) -> Result<(), Error> {
            self.calls.push("refresh");
            Ok(())
        }
    }

    #[test]
    fn model_event_preflight_is_opt_in_and_publishes_the_whole_batch_atomically() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(state));
        let first = session.add(&EventProbe::new(1, 0));
        let second = session.add(&EventProbe::new(2, 1));
        session.prepare_flush_model_events().unwrap();
        assert_eq!(
            session.tracked::<EventProbe>(&first).unwrap().label,
            "child"
        );
        session.enable_model_events::<EventProbe>();
        session.enable_model_events::<EventProbe>();

        assert!(session.prepare_flush_model_events().is_err());
        for key in [first, second] {
            let original = session.tracked::<EventProbe>(&key).unwrap();
            assert_eq!(original.label, "child");
            assert_eq!(original.parent_label, "parent");
            assert!(original.calls.is_empty());
            assert_eq!(session.identity_map[&key].values[1], "child".into());
        }

        session.add(&EventProbe::new(2, 0));
        session.prepare_flush_model_events().unwrap();
        for key in [first, second] {
            let prepared = session.tracked::<EventProbe>(&key).unwrap();
            assert_eq!(prepared.label, "child inserted");
            assert_eq!(prepared.parent_label, "parent inserted");
            assert_eq!(prepared.calls, ["before_insert"]);
            assert_eq!(
                session.identity_map[&key].values[1],
                "child inserted".into()
            );
        }
    }

    #[test]
    fn model_event_attributes_use_mapped_names_and_include_joined_parent_rows() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(state));
        session.enable_model_events::<EventProbe>();
        let mut model = EventProbe::new(1, 0);
        let key = session.add(&model);
        let tracked = session.identity_map.get_mut(&key).unwrap();
        tracked.original_state = Some(tracked.row_snapshot());
        tracked.state = ObjectState::Persistent;
        session.pending_new.clear();
        model.label = "edited child".into();
        model.parent_label = "edited parent".into();
        session.mark_dirty(&model);
        session.prepare_flush_model_events().unwrap();

        let prepared = session.tracked::<EventProbe>(&key).unwrap();
        assert_eq!(prepared.calls, ["attribute_change", "before_update"]);
        assert_eq!(prepared.label, "edited child updated");
        assert_eq!(prepared.parent_label, "edited parent updated");
        assert_eq!(prepared.observed.len(), 2);
        for (change, name, old, new) in [
            (&prepared.observed[0], "label", "child", "edited child"),
            (
                &prepared.observed[1],
                "parent_label",
                "parent",
                "edited parent",
            ),
        ] {
            assert_eq!(change.field_name, name);
            assert_eq!(change.old_value, serde_json::json!(old));
            assert_eq!(change.new_value, serde_json::json!(new));
        }

        // An absent baseline never fabricates old values; an incomplete one
        // rejects preparation without changing even transient callback state.
        let missing = prepare_model_event::<EventProbe>(&model, None, ModelEvent::BeforeUpdate)
            .unwrap()
            .object
            .downcast::<EventProbe>()
            .unwrap();
        assert_eq!(missing.calls, ["before_update"]);
        assert!(missing.observed.is_empty());
        assert!(
            prepare_model_event::<EventProbe>(&model, Some(&[]), ModelEvent::BeforeUpdate)
                .is_err()
        );
        assert!(model.calls.is_empty());
    }

    #[test]
    fn model_events_reject_identity_and_nonpersistable_changes_atomically() {
        for (mode, event, expected) in [
            (2, ModelEvent::BeforeInsert, "primary key"),
            (3, ModelEvent::AfterInsert, "display_name"),
            (4, ModelEvent::BeforeUpdate, "immutable"),
            (5, ModelEvent::Load, "parent_name"),
        ] {
            let original = EventProbe::new(7, mode);
            let error = match prepare_model_event::<EventProbe>(&original, None, event) {
                Ok(_) => panic!("{event:?} accepted a forbidden mutation"),
                Err(error) => error,
            };
            assert!(error.to_string().contains(expected), "{error}");
            assert_eq!(original.id, 7);
            assert_eq!(original.label, "child");
            assert_eq!(original.parent_label, "parent");
            assert_eq!(original.immutable, "stable");
            assert!(original.calls.is_empty());
        }
    }

    #[test]
    fn load_and_refresh_model_events_prepare_without_publishing_identity() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(state));
        let unregistered = session
            .prepare_loaded_model(EventProbe::new(1, 0), ModelEvent::Load)
            .unwrap();
        assert!(unregistered.calls.is_empty());
        session.enable_model_events::<EventProbe>();
        let loaded = session
            .prepare_loaded_model(unregistered, ModelEvent::Load)
            .unwrap();
        let refreshed = session
            .prepare_loaded_model(loaded, ModelEvent::Refresh)
            .unwrap();
        assert_eq!(refreshed.calls, ["load", "refresh"]);
        assert_eq!(refreshed.label, "child");
        assert_eq!(refreshed.parent_label, "parent");
        assert!(
            session
                .prepare_loaded_model(EventProbe::new(2, 5), ModelEvent::Load)
                .is_err()
        );
        assert!(session.identity_map.is_empty());
    }

    #[test]
    fn model_events_compare_nonfinite_values_before_building_json_payloads() {
        let model = EventProbe::new(1, 0);
        let values: Vec<Value> = model
            .to_row()
            .into_iter()
            .map(|(_, value)| value)
            .collect();
        let snapshot = snapshot_values(&values, model.joined_parent_row().as_deref());
        assert!(
            model_event_attribute_changes(&model, Some(&snapshot))
                .unwrap()
                .is_empty()
        );
        let mut changed = model.clone();
        changed.measurement = 12.5;
        let changes = model_event_attribute_changes(&changed, Some(&snapshot)).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].field_name, "measurement");
        assert_eq!(changes[0].old_value, serde_json::Value::Null);
        assert_eq!(changes[0].new_value, serde_json::json!(12.5));

        changed.measurement = f64::INFINITY;
        let changes = model_event_attribute_changes(&changed, Some(&snapshot)).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].field_name, "measurement");
        assert_eq!(changes[0].old_value, serde_json::Value::Null);
        assert_eq!(changes[0].new_value, serde_json::Value::Null);
    }

    #[test]
    fn typed_change_tracker_reports_exact_floating_point_edits() {
        let mut model = EventProbe::new(1, 0);
        let key = ObjectKey::from_model(&model);
        let mut tracker = ChangeTracker::new();
        for (before, after) in [
            (f64::NAN, f64::from_bits(f64::NAN.to_bits() ^ 1)),
            (f64::INFINITY, f64::NEG_INFINITY),
            (0.0, -0.0),
        ] {
            model.measurement = before;
            tracker.snapshot(key, &model).unwrap();
            assert!(!tracker.is_dirty(&key, &model));
            assert!(tracker.changed_fields(&key, &model).is_empty());
            assert!(tracker.attribute_changes(&key, &model).is_empty());

            model.measurement = after;
            assert!(tracker.is_dirty(&key, &model));
            assert_eq!(tracker.changed_fields(&key, &model), ["measurement"]);
            let changes = tracker.attribute_changes(&key, &model);
            assert_eq!(changes.len(), 1);
            assert_eq!(changes[0].field_name, "measurement");
            assert_eq!(
                changes[0].old_value,
                sqlmodel_core::value_to_json(before.into())
            );
            assert_eq!(
                changes[0].new_value,
                sqlmodel_core::value_to_json(after.into())
            );
        }
    }

    #[test]
    fn nested_snapshot_arrays_preserve_nan_payloads_and_signed_zero() {
        let nested = |bits, zero| {
            snapshot_values(
                &[Value::Array(vec![
                    Value::Float(f32::from_bits(bits)),
                    Value::Array(vec![Value::Double(zero)]),
                ])],
                None,
            )
        };
        let original = nested(0x7fc0_0001, 0.0);
        assert_eq!(original, nested(0x7fc0_0001, 0.0));
        assert_ne!(original, nested(0x7fc0_0002, 0.0));
        assert_ne!(original, nested(0x7fc0_0001, -0.0));
    }

    #[test]
    fn model_events_capture_identity_and_mapped_values_before_shared_callbacks() {
        #[derive(Debug, Clone)]
        struct SharedProbe(Arc<Mutex<(i64, String)>>);

        impl Model for SharedProbe {
            const TABLE_NAME: &'static str = "shared_event_probes";
            const PRIMARY_KEY: &'static [&'static str] = &["id"];

            fn fields() -> &'static [sqlmodel_core::FieldInfo] {
                static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                    sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                        .primary_key(true),
                    sqlmodel_core::FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
                ];
                FIELDS
            }

            fn to_row(&self) -> ModelRow {
                let row = self.0.lock().unwrap();
                vec![("id", row.0.into()), ("name", row.1.clone().into())]
            }

            fn from_row(row: &Row) -> Result<Self, Error> {
                Ok(Self(Arc::new(Mutex::new((
                    row.get_named("id")?,
                    row.get_named("name")?,
                )))))
            }

            fn primary_key_value(&self) -> Vec<Value> {
                vec![self.0.lock().unwrap().0.into()]
            }

            fn is_new(&self) -> bool {
                false
            }
        }

        impl sqlmodel_core::ModelEvents for SharedProbe {
            fn before_insert(&mut self) -> Result<(), Error> {
                self.0.lock().unwrap().0 += 1;
                Ok(())
            }

            fn after_insert(&mut self) -> Result<(), Error> {
                self.0.lock().unwrap().1.push_str(" changed");
                Ok(())
            }
        }

        for (event, expected) in [
            (ModelEvent::BeforeInsert, "primary key"),
            (ModelEvent::AfterInsert, "mapped column name"),
        ] {
            let model = SharedProbe(Arc::new(Mutex::new((1, "original".into()))));
            let error = match prepare_model_event::<SharedProbe>(&model, None, event) {
                Ok(_) => panic!("{event:?} accepted a shared mapped mutation"),
                Err(error) => error,
            };
            assert!(error.to_string().contains(expected), "{error}");
            // We reject the candidate, but Clone shared this mutable state;
            // its external side effect cannot be reversed by Session staging.
            let row = model.0.lock().unwrap();
            if event == ModelEvent::BeforeInsert {
                assert_eq!(row.0, 2);
            } else {
                assert_eq!(row.1, "original changed");
            }
        }
    }

    #[test]
    fn cascaded_delete_events_acknowledge_only_queued_instances_before_retirement() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(state));
        session.enable_model_events::<EventProbe>();
        let first = session.add(&EventProbe::new(1, 0));
        let second = session.add(&EventProbe::new(2, 6));
        let unqueued = session.add(&EventProbe::new(3, 0));
        for key in [first, second, unqueued] {
            let tracked = session.identity_map.get_mut(&key).unwrap();
            tracked.original_state = Some(tracked.row_snapshot());
            tracked.state = ObjectState::Persistent;
        }
        session.pending_new.clear();
        session.delete_tracked(&first);
        session.delete_tracked(&second);
        // Exercise only synchronous acknowledgement staging. Actual cascade
        // writers enter this phase with their transaction recovery marker armed.
        session.in_transaction = true;
        session.rollback_required = true;
        assert!(
            session
                .acknowledge_cascaded_model_events([first, unqueued, second, first])
                .is_err()
        );
        assert!(session.rollback_required);
        assert_eq!(session.pending_delete, [first, second]);
        for key in [first, second, unqueued] {
            assert!(
                session.identity_map[&key]
                    .object
                    .downcast_ref::<EventProbe>()
                    .unwrap()
                    .calls
                    .is_empty()
            );
        }
        session
            .identity_map
            .get_mut(&second)
            .unwrap()
            .object
            .downcast_mut::<EventProbe>()
            .unwrap()
            .mode = 0;
        session
            .acknowledge_cascaded_model_events([first, unqueued, second, first])
            .unwrap();
        for key in [first, second] {
            assert_eq!(
                session.identity_map[&key]
                    .object
                    .downcast_ref::<EventProbe>()
                    .unwrap()
                    .calls,
                ["after_delete"]
            );
            session.forget_deleted_object(&key);
        }
        // The later explicit loop finds no retired identity to acknowledge
        // again. The deletion journal still owns the rollback state.
        session
            .acknowledge_cascaded_model_events([first, second])
            .unwrap();
        assert!(session.rollback_required);
        assert_eq!(session.deleted_in_transaction.len(), 2);
        assert!(
            session.identity_map[&unqueued]
                .object
                .downcast_ref::<EventProbe>()
                .unwrap()
                .calls
                .is_empty()
        );
        for key in [first, second] {
            assert_eq!(
                session.deleted_in_transaction[&key]
                    .object
                    .downcast_ref::<EventProbe>()
                    .unwrap()
                    .calls,
                ["after_delete"]
            );
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Team {
        id: Option<i64>,
        name: String,
    }

    impl Model for Team {
        const TABLE_NAME: &'static str = "teams";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text)
                    .unique(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("name", Value::Text(self.name.clone())),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            let id: i64 = row.get_named("id")?;
            let name: String = row.get_named("name")?;
            Ok(Self { id: Some(id), name })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            self.id
                .map_or_else(|| vec![Value::Null], |id| vec![Value::BigInt(id)])
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug, Clone)]
    struct AssignmentParent {
        id: Option<i64>,
        code: String,
        children: sqlmodel_core::RelatedMany<AssignmentChild>,
    }

    #[derive(Debug, Clone)]
    struct AssignmentChild {
        tenant: i64,
        id: Option<i64>,
        parent_id: Option<i64>,
        parent_code: Option<String>,
        label: String,
        parent: sqlmodel_core::Related<AssignmentParent>,
    }

    impl Model for AssignmentParent {
        const TABLE_NAME: &'static str = "assignment_parents";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true)
                    .auto_increment(true),
                sqlmodel_core::FieldInfo::new("code", "code", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("code", self.code.clone().into()),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id: row.get_named("id")?,
                code: row.get_named("code")?,
                children: sqlmodel_core::RelatedMany::new("parent_id"),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.map_or(Value::Null, Value::BigInt)]
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    impl Model for AssignmentChild {
        const TABLE_NAME: &'static str = "assignment_children";
        const PRIMARY_KEY: &'static [&'static str] = &["tenant", "id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("tenant", "tenant", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new(
                    "parent_id",
                    "parent_id",
                    sqlmodel_core::SqlType::BigInt,
                )
                .nullable(true),
                sqlmodel_core::FieldInfo::new(
                    "parent_code",
                    "parent_code",
                    sqlmodel_core::SqlType::Text,
                )
                .nullable(true),
                sqlmodel_core::FieldInfo::new("label", "label", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("tenant", self.tenant.into()),
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                (
                    "parent_id",
                    self.parent_id.map_or(Value::Null, Value::BigInt),
                ),
                (
                    "parent_code",
                    self.parent_code.clone().map_or(Value::Null, Value::Text),
                ),
                ("label", self.label.clone().into()),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            let parent_id: Option<i64> = row.get_named("parent_id")?;
            Ok(Self {
                tenant: row.get_named("tenant")?,
                id: row.get_named("id")?,
                parent_id,
                parent_code: row.get_named("parent_code")?,
                label: row.get_named("label")?,
                parent: parent_id.map_or_else(
                    sqlmodel_core::Related::empty,
                    sqlmodel_core::Related::from_fk,
                ),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![
                self.tenant.into(),
                self.id.map_or(Value::Null, Value::BigInt),
            ]
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    fn assignment_parent(id: Option<i64>, code: &str) -> AssignmentParent {
        AssignmentParent {
            id,
            code: code.into(),
            children: sqlmodel_core::RelatedMany::new("parent_id"),
        }
    }

    fn assignment_child(
        tenant: i64,
        id: Option<i64>,
        parent: &AssignmentParent,
    ) -> AssignmentChild {
        AssignmentChild {
            tenant,
            id,
            parent_id: parent.id,
            parent_code: None,
            label: format!("child-{tenant}"),
            parent: parent.id.map_or_else(
                sqlmodel_core::Related::empty,
                sqlmodel_core::Related::from_fk,
            ),
        }
    }

    #[test]
    fn to_one_assignment_replaces_cached_targets_and_composite_inverse_members() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let session = Session::new(MockConnection::new(Arc::clone(&state)));
        for initial_cache in ["unloaded", "missing", "loaded"] {
            let old_parent = assignment_parent(Some(1), "old");
            let mut parent = assignment_parent(Some(2), "new");
            let mut child = assignment_child(1, Some(7), &old_parent);
            match initial_cache {
                "missing" => child.parent.set_loaded(None).unwrap(),
                "loaded" => child.parent.set_loaded(Some(old_parent.clone())).unwrap(),
                _ => {}
            }
            let other_tenant = assignment_child(2, Some(7), &parent);
            let other_id = assignment_child(1, Some(8), &parent);
            let pending_other = assignment_child(3, None, &parent);
            parent
                .children
                .set_loaded(vec![other_tenant, other_id, pending_other])
                .unwrap();
            parent.children.set_parent_pk(Value::Int(2));

            session
                .relate_to_one(
                    &mut child,
                    |child| &mut child.parent,
                    |child| child.parent_id = Some(2),
                    &mut parent,
                    |parent| &mut parent.children,
                )
                .unwrap();
            assert_eq!(child.parent_id, Some(2));
            assert_eq!(child.parent.fk(), Some(&Value::BigInt(2)));
            assert_eq!(child.parent.get().unwrap().id, Some(2));
            assert_eq!(
                parent
                    .children
                    .iter()
                    .map(|child| (child.tenant, child.id))
                    .collect::<Vec<_>>(),
                [(2, Some(7)), (1, Some(8)), (3, None), (1, Some(7))],
            );
            let inverse = parent.children.get().unwrap().last().unwrap();
            assert_eq!(inverse.parent_id, Some(2));
            assert_eq!(inverse.parent.get().unwrap().id, Some(2));
            assert_eq!(parent.children.parent_pk(), Some(&Value::Int(2)));
            assert!(!parent.children.has_pending_ops());

            child.label = "updated child snapshot".into();
            session
                .relate_to_one(
                    &mut child,
                    |child| &mut child.parent,
                    |child| child.parent_id = Some(2),
                    &mut parent,
                    |parent| &mut parent.children,
                )
                .unwrap();
            assert_eq!(
                parent.children.len(),
                4,
                "repeat assignment must not duplicate a child"
            );
            assert_eq!(
                parent
                    .children
                    .iter()
                    .find(|child| child.tenant == 1 && child.id == Some(7))
                    .unwrap()
                    .label,
                "updated child snapshot",
            );

            session
                .unrelate_from_one(
                    &mut child,
                    |child| &mut child.parent,
                    |child| child.parent_id = None,
                    &mut parent,
                    |parent| &mut parent.children,
                )
                .unwrap();
            assert!(child.parent_id.is_none());
            assert!(child.parent.is_empty() && child.parent.is_loaded());
            assert!(child.parent.get().is_none());
            assert_eq!(
                parent
                    .children
                    .iter()
                    .map(|child| (child.tenant, child.id))
                    .collect::<Vec<_>>(),
                [(2, Some(7)), (1, Some(8)), (3, None)],
            );
            assert!(!parent.children.has_pending_ops());
        }
        assert_eq!(session.tracked_count(), 0);
        let guard = state.lock().unwrap();
        assert!(guard.queried.is_empty() && guard.executed.is_empty());
    }

    #[test]
    fn to_one_assignment_retains_alternate_tuple_mapping_across_clear_and_reassignment() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let session = Session::new(MockConnection::new(state));
        let mut old_parent = assignment_parent(Some(1), "old");
        let mut parent = assignment_parent(Some(2), "new");
        parent.children = sqlmodel_core::RelatedMany::with_key_columns(
            &["code", "id"],
            &["parent_code", "parent_id"],
        );
        parent.children.set_loaded(Vec::new()).unwrap();
        let mut child = assignment_child(1, Some(7), &old_parent);
        child.parent_code = Some("old".into());
        child.parent = sqlmodel_core::Related::from_fk_columns(
            Value::Array(vec!["old".into(), 1_i64.into()]),
            &["code", "id"],
        );
        child.parent.set_loaded(Some(old_parent.clone())).unwrap();
        session
            .relate_to_one(
                &mut child,
                |child| &mut child.parent,
                |child| {
                    child.parent_id = Some(2);
                    child.parent_code = Some("new".into());
                },
                &mut parent,
                |parent| &mut parent.children,
            )
            .unwrap();
        assert_eq!(
            child.parent.fk(),
            Some(&Value::Array(vec!["new".into(), 2_i64.into()])),
        );
        assert_eq!(child.parent.fk_columns(), Some(&["code", "id"][..]));
        assert_eq!(
            child.parent.lookup().unwrap().unwrap().columns(),
            &["code", "id"]
        );
        assert_eq!(parent.children.local_columns(), &["code", "id"]);
        assert_eq!(parent.children.fk_columns(), &["parent_code", "parent_id"]);
        session
            .unrelate_from_one(
                &mut child,
                |child| &mut child.parent,
                |child| {
                    child.parent_id = None;
                    child.parent_code = None;
                },
                &mut parent,
                |parent| &mut parent.children,
            )
            .unwrap();
        assert!(child.parent.lookup().unwrap().is_none());
        assert!(child.parent.is_loaded() && child.parent.is_empty());
        assert_eq!(child.parent.fk_columns(), Some(&["code", "id"][..]));
        assert!(parent.children.is_loaded() && parent.children.is_empty());
        session
            .relate_to_one(
                &mut child,
                |child| &mut child.parent,
                |child| {
                    child.parent_id = Some(1);
                    child.parent_code = Some("old".into());
                },
                &mut old_parent,
                |parent| &mut parent.children,
            )
            .unwrap();
        assert_eq!(
            child.parent.fk(),
            Some(&Value::Array(vec!["old".into(), 1_i64.into()])),
        );
        assert!(!old_parent.children.is_loaded());
        assert!(!old_parent.children.has_pending_ops());
        assert!(!parent.children.has_pending_ops());
    }

    #[test]
    fn to_one_assignment_errors_leave_both_models_unchanged() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let session = Session::new(MockConnection::new(state));
        for invalid in ["target", "mapping", "child", "inverse"] {
            let old_parent = assignment_parent(Some(1), "old");
            let mut parent = assignment_parent(Some(2), "new");
            let mut child = assignment_child(1, Some(7), &old_parent);
            child.parent.set_loaded(Some(old_parent)).unwrap();
            match invalid {
                "target" => parent.id = None,
                "mapping" => {
                    child.parent = sqlmodel_core::Related::from_fk_columns(1_i64, &["missing"]);
                }
                "child" => {
                    child.id = None;
                    parent.children.set_loaded(Vec::new()).unwrap();
                }
                "inverse" => {
                    parent.children = sqlmodel_core::RelatedMany::with_link_table(
                        sqlmodel_core::LinkTableInfo::new("wrong_inverse", "parent", "child"),
                    );
                    parent.children.set_loaded(vec![child.clone()]).unwrap();
                    parent.children.link(&child);
                }
                _ => unreachable!(),
            }
            let before = (format!("{child:?}"), format!("{parent:?}"));
            assert!(
                session
                    .relate_to_one(
                        &mut child,
                        |child| &mut child.parent,
                        |child| {
                            child.parent_id = Some(2);
                            child.label = "must not be published".into();
                        },
                        &mut parent,
                        |parent| &mut parent.children,
                    )
                    .is_err(),
                "{invalid}"
            );
            assert_eq!(
                (format!("{child:?}"), format!("{parent:?}")),
                before,
                "{invalid}"
            );
        }

        let old_parent = assignment_parent(Some(1), "old");
        let mut parent = assignment_parent(Some(2), "new");
        let mut child = assignment_child(1, None, &old_parent);
        child.parent.set_loaded(Some(old_parent)).unwrap();
        parent
            .children
            .set_loaded(vec![assignment_child(2, Some(9), &parent)])
            .unwrap();
        let before = (format!("{child:?}"), format!("{parent:?}"));
        assert!(
            session
                .unrelate_from_one(
                    &mut child,
                    |child| &mut child.parent,
                    |child| {
                        child.parent_id = None;
                        child.label = "must not be published".into();
                    },
                    &mut parent,
                    |parent| &mut parent.children,
                )
                .is_err()
        );
        assert_eq!((format!("{child:?}"), format!("{parent:?}")), before);
    }

    #[test]
    fn to_one_assignment_keeps_unloaded_inverses_unknown_for_new_children() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let session = Session::new(MockConnection::new(state));
        let old_parent = assignment_parent(Some(1), "old");
        let mut parent = assignment_parent(Some(2), "new");
        let mut child = assignment_child(1, None, &old_parent);
        session
            .relate_to_one(
                &mut child,
                |child| &mut child.parent,
                |child| child.parent_id = Some(2),
                &mut parent,
                |parent| &mut parent.children,
            )
            .unwrap();
        assert_eq!(child.parent.fk(), Some(&Value::BigInt(2)));
        assert!(!parent.children.is_loaded());
        assert!(!parent.children.has_pending_ops());
        session
            .unrelate_from_one(
                &mut child,
                |child| &mut child.parent,
                |child| child.parent_id = None,
                &mut parent,
                |parent| &mut parent.children,
            )
            .unwrap();
        assert!(child.parent.is_loaded() && child.parent.is_empty());
        assert!(!parent.children.is_loaded());

        // The referenced alternate value is already concrete even though the
        // target's independent generated primary key has not been assigned.
        let mut pending_parent = assignment_parent(None, "pending-code");
        child.parent = sqlmodel_core::Related::empty_with_columns(&["code"]);
        session
            .relate_to_one(
                &mut child,
                |child| &mut child.parent,
                |child| child.parent_code = Some("pending-code".into()),
                &mut pending_parent,
                |parent| &mut parent.children,
            )
            .unwrap();
        assert_eq!(child.parent.fk(), Some(&Value::from("pending-code")));
        assert!(child.parent.get().unwrap().id.is_none());
        assert!(!pending_parent.children.is_loaded());
        assert!(!pending_parent.children.has_pending_ops());
    }

    #[test]
    fn inverse_sync_uses_complete_keys_and_normalizes_integer_widths() {
        #[derive(Debug, Clone, PartialEq)]
        struct DynamicKey(Vec<Value>);

        impl Model for DynamicKey {
            const TABLE_NAME: &'static str = "dynamic_assignment_keys";
            const PRIMARY_KEY: &'static [&'static str] = &["tenant", "id"];

            fn fields() -> &'static [sqlmodel_core::FieldInfo] {
                &[]
            }

            fn to_row(&self) -> Vec<(&'static str, Value)> {
                Self::PRIMARY_KEY
                    .iter()
                    .copied()
                    .zip(self.0.clone())
                    .collect()
            }

            fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
                Ok(Self(vec![row.get_named("tenant")?, row.get_named("id")?]))
            }

            fn primary_key_value(&self) -> Vec<Value> {
                self.0.clone()
            }

            fn is_new(&self) -> bool {
                self.0
                    .iter()
                    .any(|value| matches!(value, Value::Null | Value::Default))
            }
        }

        let old = DynamicKey(vec![Value::SmallInt(1), Value::Int(2)]);
        let current = DynamicKey(vec![Value::BigInt(1), Value::BigInt(2)]);
        let other_tenant = DynamicKey(vec![Value::Int(3), Value::Int(2)]);
        let other_id = DynamicKey(vec![Value::Int(1), Value::Int(4)]);
        let mut inverse = sqlmodel_core::RelatedMany::new("owner_id");
        inverse
            .set_loaded(vec![
                old.clone(),
                other_tenant.clone(),
                old,
                other_id.clone(),
            ])
            .unwrap();

        sync_loaded_inverse(&mut inverse, &current, true).unwrap();
        assert_eq!(
            inverse.get().unwrap(),
            &[current.clone(), other_tenant.clone(), other_id.clone()],
            "integer widths identify one child; both other composite identities survive",
        );
        for values in [
            vec![Value::Null, Value::Int(2)],
            vec![Value::Int(1), Value::Default],
            vec![Value::Int(1)],
        ] {
            for include in [true, false] {
                let before = inverse.get().unwrap().to_vec();
                assert!(
                    sync_loaded_inverse(&mut inverse, &DynamicKey(values.clone()), include)
                        .is_err()
                );
                assert_eq!(inverse.get().unwrap(), before);
            }
        }
        sync_loaded_inverse(&mut inverse, &current, false).unwrap();
        assert_eq!(inverse.get().unwrap(), &[other_tenant, other_id]);
        assert!(!inverse.has_pending_ops());
    }

    /// The cached field is deliberately absent from to_row/from_row, so tests
    /// catch generated-key assignment that accidentally rebuilds the model.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct GeneratedTeam {
        id: Option<i32>,
        name: String,
        cached: String,
    }

    impl GeneratedTeam {
        fn new(name: &str) -> Self {
            Self {
                id: None,
                name: name.to_string(),
                cached: "loaded relationship state".to_string(),
            }
        }
    }

    impl Model for GeneratedTeam {
        const TABLE_NAME: &'static str = "generated_teams";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::Integer)
                    .primary_key(true)
                    .auto_increment(true),
                sqlmodel_core::FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::Int)),
                ("name", Value::Text(self.name.clone())),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id: row.get_named("id")?,
                name: row.get_named("name")?,
                cached: String::new(),
            })
        }

        fn set_generated_primary_key(&mut self, column: &str, value: Value) -> Result<(), Error> {
            assert_eq!(column, "id");
            self.id = value.try_into()?;
            Ok(())
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.map_or(Value::Null, Value::Int)]
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct GeneratedJoinedTeam {
        parent: GeneratedTeam,
        id: Option<i32>,
        detail: String,
    }

    impl Model for GeneratedJoinedTeam {
        const TABLE_NAME: &'static str = "generated_joined_teams";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const INHERITANCE: sqlmodel_core::InheritanceInfo = sqlmodel_core::InheritanceInfo {
            strategy: sqlmodel_core::InheritanceStrategy::Joined,
            parent: Some(GeneratedTeam::TABLE_NAME),
            parent_fields_fn: Some(GeneratedTeam::fields),
            discriminator_column: None,
            discriminator_value: None,
        };

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::Integer)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new("detail", "detail", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> ModelRow {
            vec![
                ("id", self.id.map_or(Value::Null, Value::Int)),
                ("detail", self.detail.clone().into()),
            ]
        }

        fn from_row(row: &Row) -> Result<Self, Error> {
            Ok(Self {
                parent: GeneratedTeam {
                    id: row.get_named("generated_teams__id")?,
                    name: row.get_named("generated_teams__name")?,
                    cached: String::new(),
                },
                id: row.get_named("generated_joined_teams__id")?,
                detail: row.get_named("generated_joined_teams__detail")?,
            })
        }

        fn joined_parent_row(&self) -> Option<ModelRow> {
            Some(self.parent.to_row())
        }

        fn set_generated_primary_key(&mut self, column: &str, value: Value) -> Result<(), Error> {
            self.parent
                .set_generated_primary_key(column, value.clone())?;
            self.id = value.try_into()?;
            Ok(())
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.map_or(Value::Null, Value::Int)]
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    fn generated_joined_team_row(id: i32) -> Row {
        Row::new(
            vec![
                "generated_teams__id".into(),
                "generated_teams__name".into(),
                "generated_joined_teams__id".into(),
                "generated_joined_teams__detail".into(),
            ],
            vec![id.into(), "parent".into(), id.into(), "detail".into()],
        )
    }

    #[test]
    fn joined_insert_readback_keeps_generated_identity_pending_until_acknowledged() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for dialect in [
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Sqlite,
            sqlmodel_core::Dialect::Mysql,
        ] {
            for failure in [
                "error",
                "cancelled",
                "panicked",
                "missing",
                "ambiguous",
                "dropped",
                "success",
            ] {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection {
                    state: Arc::clone(&state),
                    dialect,
                });
                let model = GeneratedJoinedTeam {
                    parent: GeneratedTeam::new("parent"),
                    id: None,
                    detail: "detail".into(),
                };
                let token = session.add(&model);
                {
                    let mut guard = state.lock().unwrap();
                    guard
                        .execute_outcomes
                        .extend([Outcome::Ok(0), Outcome::Ok(1)]);
                    if dialect == sqlmodel_core::Dialect::Mysql {
                        guard.insert_outcomes.push_back(Outcome::Ok(7));
                    } else {
                        guard.query_outcomes.push_back(Outcome::Ok(vec![Row::new(
                            vec!["id".into()],
                            vec![7_i64.into()],
                        )]));
                    }
                    if failure == "dropped" {
                        guard.stall_query = true;
                    } else {
                        guard.query_outcomes.push_back(match failure {
                            "error" => Outcome::Err(Error::Custom("joined readback failed".into())),
                            "cancelled" => {
                                Outcome::Cancelled(CancelReason::user("joined readback cancelled"))
                            }
                            "panicked" => Outcome::Panicked(asupersync::types::PanicPayload::new(
                                "joined readback panicked",
                            )),
                            "missing" => Outcome::Ok(Vec::new()),
                            "ambiguous" => Outcome::Ok(vec![generated_joined_team_row(7); 2]),
                            _ => Outcome::Ok(vec![generated_joined_team_row(7)]),
                        });
                    }
                }
                if failure == "dropped" {
                    drop_pending_flush(&mut session, &cx);
                } else {
                    let outcome = rt.block_on(session.flush(&cx));
                    assert!(
                        matches!(
                            (failure, outcome),
                            ("success", Outcome::Ok(()))
                                | ("error" | "missing" | "ambiguous", Outcome::Err(_))
                                | ("cancelled", Outcome::Cancelled(_))
                                | ("panicked", Outcome::Panicked(_))
                        ),
                        "{dialect:?}: {failure}"
                    );
                }
                let assigned = session.tracked::<GeneratedJoinedTeam>(&token).unwrap();
                assert_eq!(assigned.id, Some(7));
                assert_eq!(assigned.parent.id, Some(7));
                assert_eq!(assigned.parent.cached, model.parent.cached);
                {
                    let guard = state.lock().unwrap();
                    assert_eq!(guard.execute_calls, 2, "BEGIN and the child INSERT");
                    assert_eq!(
                        guard.insert_calls,
                        usize::from(dialect == sqlmodel_core::Dialect::Mysql)
                    );
                    assert_eq!(
                        guard.query_calls,
                        if dialect == sqlmodel_core::Dialect::Mysql {
                            1
                        } else {
                            2
                        }
                    );
                    let (sql, params) = guard.queried.last().unwrap();
                    assert!(sql.contains("JOIN"), "{sql}");
                    assert_eq!(params, &[Value::Int(7)]);
                    if dialect != sqlmodel_core::Dialect::Mysql {
                        assert_eq!(guard.queried[0].0.matches(" RETURNING ").count(), 1);
                    }
                }
                if failure != "success" {
                    assert!(session.rollback_required);
                    assert_eq!(session.pending_new_count(), 1);
                    assert_eq!(session.identity_map[&token].state, ObjectState::New);
                    assert!(session.identity_map[&token].original_state.is_none());
                    assert!(session.inserted_in_transaction.contains(&token));
                    assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
                    assert_retry_recovery_error(&rt.block_on(session.commit(&cx)));
                } else {
                    assert_eq!(session.pending_new_count(), 0);
                    assert_eq!(
                        session.object_state(&assigned),
                        Some(ObjectState::Persistent)
                    );
                }
                state.lock().unwrap().stall_query = false;
                unwrap_outcome(rt.block_on(session.rollback(&cx)));
                assert!(session.tracked::<GeneratedJoinedTeam>(&token).is_none());
                assert_eq!(session.pending_new_count(), 0);
            }
        }
    }

    #[test]
    fn generated_inserts_require_a_current_complete_acknowledgement() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for joined in [false, true] {
            for dialect in [
                sqlmodel_core::Dialect::Postgres,
                sqlmodel_core::Dialect::Sqlite,
                sqlmodel_core::Dialect::Mysql,
            ] {
                let cases: &[&str] = if dialect == sqlmodel_core::Dialect::Mysql {
                    &["zero"]
                } else {
                    &["empty", "duplicate", "null", "text", "overflow"]
                };
                for case in cases {
                    let state = Arc::new(Mutex::new(MockState::default()));
                    let mut session = Session::new(MockConnection {
                        state: Arc::clone(&state),
                        dialect,
                    });
                    let token = if joined {
                        session.add(&GeneratedJoinedTeam {
                            parent: GeneratedTeam::new("parent"),
                            id: None,
                            detail: "detail".into(),
                        })
                    } else {
                        session.add(&GeneratedTeam::new("plain"))
                    };
                    {
                        let mut guard = state.lock().unwrap();
                        if *case == "zero" {
                            guard.insert_outcomes.push_back(Outcome::Ok(0));
                        } else {
                            let row = |value| Row::new(vec!["id".into()], vec![value]);
                            guard.query_outcomes.push_back(Outcome::Ok(match *case {
                                "empty" => Vec::new(),
                                "duplicate" => vec![row(7_i64.into()), row(8_i64.into())],
                                "null" => vec![row(Value::Null)],
                                "text" => vec![row("not an integer key".into())],
                                _ => vec![row(i64::MAX.into())],
                            }));
                        }
                    }
                    assert!(
                        matches!(rt.block_on(session.flush(&cx)), Outcome::Err(_)),
                        "{dialect:?}: {case}, joined={joined}"
                    );
                    assert_eq!(
                        state.lock().unwrap().execute_calls,
                        1,
                        "only BEGIN executes when no generated key is acknowledged"
                    );
                    assert_eq!(session.pending_new_count(), 1);
                    assert!(session.rollback_required);
                    let assigned_id = if joined {
                        session.tracked::<GeneratedJoinedTeam>(&token).unwrap().id
                    } else {
                        session.tracked::<GeneratedTeam>(&token).unwrap().id
                    };
                    assert_eq!(assigned_id, None);
                    assert_eq!(session.identity_map[&token].state, ObjectState::New);
                    assert!(session.inserted_in_transaction.contains(&token));
                    assert_retry_recovery_error(&rt.block_on(session.commit(&cx)));
                    unwrap_outcome(rt.block_on(session.rollback(&cx)));
                    assert_eq!(session.tracked_count(), 0);
                }
            }
        }
    }

    #[test]
    fn explicit_insert_requires_one_affected_row_before_publishing_identity() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for dialect in [
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Sqlite,
            sqlmodel_core::Dialect::Mysql,
        ] {
            for affected in [0, 2] {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection {
                    state: Arc::clone(&state),
                    dialect,
                });
                let mut model = GeneratedTeam::new("explicit");
                model.id = Some(7);
                let token = session.add(&model);
                unwrap_outcome(rt.block_on(session.begin(&cx)));
                state
                    .lock()
                    .unwrap()
                    .execute_outcomes
                    .push_back(Outcome::Ok(affected));
                assert!(
                    matches!(rt.block_on(session.flush(&cx)), Outcome::Err(_)),
                    "{dialect:?}: affected={affected}"
                );
                assert_eq!(session.pending_new_count(), 1);
                assert_eq!(session.identity_map[&token].state, ObjectState::New);
                assert!(session.identity_map[&token].original_state.is_none());
                assert_eq!(
                    state.lock().unwrap().query_calls,
                    0,
                    "a rejected affected-row acknowledgement must not attempt readback"
                );
                assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
                assert_retry_recovery_error(&rt.block_on(session.commit(&cx)));
                unwrap_outcome(rt.block_on(session.rollback(&cx)));
                assert!(session.tracked::<GeneratedTeam>(&token).is_none());
            }
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct DependencyRow<const LEVEL: u8> {
        id: i64,
        parent_id: Option<i32>,
    }

    impl<const LEVEL: u8> Model for DependencyRow<LEVEL> {
        const TABLE_NAME: &'static str = match LEVEL {
            0 => "dependency_roots",
            1 => "dependency_branches",
            2 => "dependency_leaves",
            _ => "dependency_nodes",
        };
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            use sqlmodel_core::{FieldInfo, SqlType};
            match LEVEL {
                0 => &[
                    FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                    FieldInfo::new("parent_id", "parent_id", SqlType::Integer).nullable(true),
                ],
                1 => &[
                    FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                    FieldInfo::new("parent_id", "parent_id", SqlType::Integer)
                        .nullable(true)
                        .foreign_key("dependency_roots.id"),
                ],
                2 => &[
                    FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                    FieldInfo::new("parent_id", "parent_id", SqlType::Integer)
                        .nullable(true)
                        .foreign_key("dependency_branches.id"),
                ],
                3 => &[
                    FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                    FieldInfo::new("parent_id", "parent_id", SqlType::Integer)
                        .nullable(true)
                        .foreign_key("dependency_nodes.id"),
                ],
                4 => &[
                    FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                    FieldInfo::new("parent_id", "parent_id", SqlType::Integer)
                        .nullable(true)
                        .foreign_key("dependency_nodes.id")
                        .on_delete(sqlmodel_core::ReferentialAction::Cascade),
                ],
                _ => &[
                    FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                    FieldInfo::new("parent_id", "parent_id", SqlType::Integer)
                        .nullable(true)
                        .foreign_key("dependency_nodes.id")
                        .on_delete(sqlmodel_core::ReferentialAction::SetNull),
                ],
            }
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", Value::BigInt(self.id)),
                ("parent_id", self.parent_id.map_or(Value::Null, Value::Int)),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id: row.get_named("id")?,
                parent_id: row.get_named("parent_id")?,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::BigInt(self.id)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }
    #[test]
    fn flush_foreign_keys_resolve_owned_namespaces_without_borrowing_temp_or_other_schemas() {
        use sqlmodel_core::Dialect;
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            assert_eq!(
                resolve_flush_foreign_table(
                    dialect,
                    "tenant.children",
                    "parents",
                    [
                        "parents",
                        "other.parents",
                        "tenant.parents",
                        "tenant.parents"
                    ],
                )
                .unwrap(),
                Some("tenant.parents")
            );
            assert_eq!(
                resolve_flush_foreign_table(
                    dialect,
                    "tenant.children",
                    "parents",
                    ["parents", "other.parents"],
                )
                .unwrap(),
                None
            );
            assert_eq!(
                resolve_flush_foreign_table(
                    dialect,
                    "children",
                    "parents",
                    ["main.parents", "temp.parents"],
                )
                .unwrap(),
                None
            );
            assert_eq!(
                resolve_flush_foreign_table(
                    dialect,
                    "children",
                    "parents",
                    ["parents", "main.parents", "temp.parents"],
                )
                .unwrap(),
                Some("parents")
            );
        }
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            assert_eq!(
                resolve_flush_foreign_table(
                    dialect,
                    "tenant.children",
                    "shared.parents",
                    ["tenant.parents", "shared.parents"],
                )
                .unwrap(),
                Some("shared.parents")
            );
        }
    }

    #[test]
    fn flush_foreign_keys_reject_ambiguous_physical_spellings() {
        use sqlmodel_core::Dialect;
        assert!(matches!(
            resolve_flush_foreign_table(
                Dialect::Sqlite,
                "main.children",
                "parents",
                ["main.parents", "MAIN.PARENTS"],
            ),
            Err(Error::Custom(message)) if message.contains("multiple tracked table spellings")
        ));
        assert_eq!(
            resolve_flush_foreign_table(
                Dialect::Sqlite,
                "MAIN.children",
                "parents",
                ["main.parents"],
            )
            .unwrap(),
            Some("main.parents")
        );
        assert_eq!(
            resolve_flush_foreign_table(
                Dialect::Postgres,
                "main.children",
                "parents",
                ["MAIN.PARENTS", "main.parents"],
            )
            .unwrap(),
            Some("main.parents")
        );
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct GroupedDependencyRow<const MALFORMED: u8 = 0> {
        tenant: i64,
        id: i64,
        parent_tenant: Option<i32>,
        parent_id: Option<i32>,
    }

    impl<const MALFORMED: u8> Model for GroupedDependencyRow<MALFORMED> {
        const TABLE_NAME: &'static str = "group_dependency_nodes";
        const PRIMARY_KEY: &'static [&'static str] = &["tenant", "id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            use sqlmodel_core::{FieldInfo, SqlType};
            &[
                FieldInfo::new("tenant", "tenant", SqlType::BigInt).primary_key(true),
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("parent_tenant", "parent_tenant", SqlType::Integer)
                    .nullable(true)
                    .foreign_key(if MALFORMED == 2 {
                        "\"group_dependency_nodes\".tenant"
                    } else {
                        "group_dependency_nodes.tenant"
                    })
                    .foreign_key_group("fk_group_dependency_parent"),
                FieldInfo::new("parent_id", "parent_id", SqlType::Integer)
                    .nullable(true)
                    .foreign_key(match MALFORMED {
                        1 => "other_nodes.id",
                        2 => "\"group_dependency_nodes\".id",
                        _ => "group_dependency_nodes.id",
                    })
                    .foreign_key_group("fk_group_dependency_parent"),
            ]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("tenant", Value::BigInt(self.tenant)),
                ("id", Value::BigInt(self.id)),
                (
                    "parent_tenant",
                    self.parent_tenant.map_or(Value::Null, Value::Int),
                ),
                ("parent_id", self.parent_id.map_or(Value::Null, Value::Int)),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                tenant: row.get_named("tenant")?,
                id: row.get_named("id")?,
                parent_tenant: row.get_named("parent_tenant")?,
                parent_id: row.get_named("parent_id")?,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::BigInt(self.tenant), Value::BigInt(self.id)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn composite_foreign_key_ordering_uses_complete_tuples_and_ignores_partial_nulls() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(state));
        let partial: GroupedDependencyRow = GroupedDependencyRow {
            tenant: 9,
            id: 9,
            parent_tenant: Some(1),
            parent_id: None,
        };
        let leaf: GroupedDependencyRow = GroupedDependencyRow {
            tenant: 2,
            id: 1,
            parent_tenant: Some(1),
            parent_id: Some(2),
        };
        let middle: GroupedDependencyRow = GroupedDependencyRow {
            tenant: 1,
            id: 2,
            parent_tenant: Some(1),
            parent_id: Some(1),
        };
        let root: GroupedDependencyRow = GroupedDependencyRow {
            tenant: 1,
            id: 1,
            parent_tenant: None,
            parent_id: None,
        };
        let partial = session.add(&partial);
        let leaf = session.add(&leaf);
        let middle = session.add(&middle);
        let root = session.add(&root);
        let inserted = session
            .ordered_pending(&session.pending_new, ObjectState::New, &HashMap::new())
            .unwrap();
        assert_eq!(inserted, [partial, root, middle, leaf]);
        assert_eq!(session.pending_new, [partial, leaf, middle, root]);

        // Per-column matching incorrectly introduces a middle/leaf cycle:
        // their tenant and ID components match different parent rows.
        let deleted = [root, middle, leaf, partial];
        for key in deleted {
            session.identity_map.get_mut(&key).unwrap().state = ObjectState::Deleted;
        }
        assert_eq!(
            session
                .ordered_pending(&deleted, ObjectState::Deleted, &HashMap::new())
                .unwrap(),
            [leaf, middle, root, partial]
        );
    }

    #[test]
    fn malformed_manual_foreign_key_group_refuses_flush_before_begin_or_writes() {
        fn check<const MALFORMED: u8>(expected: &str) {
            let runtime = RuntimeBuilder::current_thread().build().unwrap();
            let cx = Cx::for_testing();
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            session.add(&GroupedDependencyRow::<MALFORMED> {
                tenant: 1,
                id: 1,
                parent_tenant: None,
                parent_id: None,
            });
            assert!(matches!(
                runtime.block_on(session.flush(&cx)),
                Outcome::Err(Error::Custom(message)) if message.contains(expected)
            ));
            assert_eq!(session.pending_new_count(), 1);
            assert!(!session.in_transaction());
            let recorded = state.lock().unwrap();
            assert_eq!(recorded.execute_calls, 0);
            assert_eq!(recorded.query_calls, 0);
            assert!(recorded.executed.is_empty());
        }
        check::<1>("different tables");
        check::<2>("unquoted");
    }

    /// Two non-key columns, so a test can tell "the changed column" from
    /// "every column".
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Widget {
        id: Option<i64>,
        name: String,
        color: String,
    }

    impl Model for Widget {
        const TABLE_NAME: &'static str = "widgets";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("name", Value::Text(self.name.clone())),
                ("color", Value::Text(self.color.clone())),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id: Some(row.get_named("id")?),
                name: row.get_named("name")?,
                color: row.get_named("color")?,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            self.id
                .map_or_else(|| vec![Value::Null], |id| vec![Value::BigInt(id)])
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct Hero {
        id: Option<i64>,
        team: Lazy<Team>,
    }

    impl Model for Hero {
        const TABLE_NAME: &'static str = "heroes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id: None,
                team: Lazy::empty(),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            self.id
                .map_or_else(|| vec![Value::Null], |id| vec![Value::BigInt(id)])
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug, Default)]
    struct MockState {
        query_calls: usize,
        queried: Vec<(String, Vec<Value>)>,
        last_sql: Option<String>,
        execute_calls: usize,
        executed: Vec<(String, Vec<Value>)>,
        execute_outcomes: std::collections::VecDeque<Outcome<u64, Error>>,
        insert_calls: usize,
        inserted: Vec<(String, Vec<Value>)>,
        insert_outcomes: std::collections::VecDeque<Outcome<i64, Error>>,
        stall_insert_at: Option<usize>,
        returning_insert_calls: usize,
        /// Rows acknowledged by the INSERT recording fixture. Presence probes
        /// must match these recorded values instead of inventing a row.
        inserted_rows: Vec<(String, Vec<(String, Value)>)>,
        /// Ordinary lookup fixtures also establish stored identities. UPDATE
        /// acknowledgements alone never create a row for verification.
        observed_rows: Vec<(String, Vec<(String, Value)>)>,
        update_probe_outcomes: std::collections::VecDeque<Outcome<Vec<Row>, Error>>,
        stall_update_probe: bool,
        query_outcome: Option<Outcome<Vec<Row>, Error>>,
        query_outcomes: std::collections::VecDeque<Outcome<Vec<Row>, Error>>,
        stall_query: bool,
        /// Suspend this call before recording any database effect.
        stall_execute_at: Option<usize>,
        /// Suspend after recording the command, simulating a lost acknowledgement.
        stall_after_execute_at: Option<usize>,
        /// Return this outcome once after recording the next BEGIN attempt.
        begin_outcome: Option<Outcome<u64, Error>>,
        /// Return this outcome once after recording the next COMMIT attempt.
        commit_outcome: Option<Outcome<u64, Error>>,
        /// Return this error once, after recording the next COMMIT attempt.
        commit_error: Option<Error>,
        /// Return this outcome once, after recording the next ROLLBACK attempt.
        rollback_outcome: Option<Outcome<u64, Error>>,
        /// Advance the shared clock once when BEGIN is acknowledged.
        advance_on_begin: Option<(Arc<asupersync::time::VirtualClock>, asupersync::Time)>,
    }

    impl MockState {
        fn record_insert(&mut self, sql: &str, params: &[Value], generated: Option<i64>) {
            let table = sql.split_whitespace().nth(2).unwrap().to_string();
            let mut values: Vec<_> = sql
                .split_once('(')
                .and_then(|(_, suffix)| suffix.split_once(')'))
                .map(|(columns, _)| {
                    columns
                        .split(',')
                        .zip(params)
                        .map(|(column, value)| (column.trim().to_string(), value.clone()))
                        .collect()
                })
                .unwrap_or_default();
            if let Some(id) = generated {
                let column = sql.rsplit_once(" RETURNING ").map_or_else(
                    || {
                        if table.starts_with('`') {
                            "`id`"
                        } else {
                            "\"id\""
                        }
                    },
                    |(_, column)| column,
                );
                values.push((column.to_string(), Value::BigInt(id)));
            }
            self.inserted_rows.push((table, values));
        }

        fn inserted_probe_rows(&self, sql: &str, params: &[Value]) -> Vec<Row> {
            let (_, source) = sql.split_once(" FROM ").unwrap();
            let (table, predicate) = source.split_once(" WHERE ").unwrap();
            let columns: Vec<_> = predicate
                .split(" AND ")
                .map(|part| part.split_once(" = ").unwrap().0)
                .collect();
            self.inserted_rows
                .iter()
                .find(|(stored_table, values)| {
                    stored_table == table
                        && columns.len() == params.len()
                        && columns.iter().zip(params).all(|(column, key)| {
                            values.iter().any(|(name, value)| {
                                name.as_str() == *column
                                    && (value == key
                                        || value
                                            .as_i64()
                                            .zip(key.as_i64())
                                            .is_some_and(|(a, b)| a == b))
                            })
                        })
                })
                .map(|_| Row::new(vec!["__sqlmodel_inserted".into()], vec![1_i64.into()]))
                .into_iter()
                .collect()
        }

        fn record_lookup(&mut self, sql: &str, rows: &[Row]) {
            if !sql.starts_with("SELECT ")
                || sql.contains(" JOIN ")
                || sql.contains("__sqlmodel_inserted")
                || sql.contains("__sqlmodel_updated")
            {
                return;
            }
            let Some((_, source)) = sql.split_once(" FROM ") else {
                return;
            };
            let Some(table) = source.split_whitespace().next() else {
                return;
            };
            for row in rows {
                self.observed_rows.push((
                    table.to_string(),
                    row.iter()
                        .map(|(column, value)| (column.to_string(), value.clone()))
                        .collect(),
                ));
            }
        }

        fn updated_probe_rows(&self, sql: &str, params: &[Value]) -> Vec<Row> {
            let (_, source) = sql.split_once(" FROM ").unwrap();
            let (table, predicate) = source.split_once(" WHERE ").unwrap();
            let columns: Vec<_> = predicate
                .split(" AND ")
                .map(|part| part.split_once(" = ").unwrap().0.trim_matches(['"', '`']))
                .collect();
            self.inserted_rows
                .iter()
                .chain(&self.observed_rows)
                .find(|(stored_table, values)| {
                    stored_table == table
                        && columns.len() == params.len()
                        && columns.iter().zip(params).all(|(column, key)| {
                            values.iter().any(|(name, value)| {
                                name.trim_matches(['"', '`']) == *column
                                    && CollectionBatchKeys::equivalent(value, key)
                            })
                        })
                })
                .map(|_| Row::new(vec!["__sqlmodel_updated".into()], vec![1_i64.into()]))
                .into_iter()
                .collect()
        }
    }

    #[derive(Debug, Clone)]
    struct MockConnection {
        state: Arc<Mutex<MockState>>,
        dialect: sqlmodel_core::Dialect,
    }

    impl MockConnection {
        fn new(state: Arc<Mutex<MockState>>) -> Self {
            Self {
                state,
                dialect: sqlmodel_core::Dialect::Postgres,
            }
        }
    }

    impl sqlmodel_core::Connection for MockConnection {
        type Tx<'conn>
            = MockTransaction
        where
            Self: 'conn;

        fn dialect(&self) -> sqlmodel_core::Dialect {
            self.dialect
        }

        fn query(
            &self,
            _cx: &Cx,
            sql: &str,
            params: &[Value],
        ) -> impl Future<Output = Outcome<Vec<Row>, Error>> + Send {
            let params = params.to_vec();
            let state = Arc::clone(&self.state);
            let sql = sql.to_string();
            async move {
                let update_probe =
                    sql.starts_with("SELECT 1 AS ") && sql.contains("__sqlmodel_updated");
                let returning_id = {
                    let mut guard = state.lock().expect("lock poisoned");
                    guard.query_calls += 1;
                    guard.last_sql = Some(sql.clone());
                    guard.queried.push((sql.clone(), params.clone()));
                    let returning_id =
                        if sql.starts_with("INSERT INTO ") && sql.contains(" RETURNING ") {
                            guard.returning_insert_calls += 1;
                            Some(
                                i64::try_from(guard.returning_insert_calls)
                                    .expect("mock insert count fits i64"),
                            )
                        } else {
                            None
                        };
                    let scripted = if update_probe {
                        guard.update_probe_outcomes.pop_front()
                    } else {
                        guard
                            .query_outcome
                            .take()
                            .or_else(|| guard.query_outcomes.pop_front())
                    };
                    if let Some(outcome) = scripted {
                        if returning_id.is_some()
                            && let Outcome::Ok(rows) = &outcome
                            && rows.len() == 1
                            && let Some(id) = rows[0].get(0).and_then(Value::as_i64)
                        {
                            guard.record_insert(&sql, &params, Some(id));
                        }
                        if let Outcome::Ok(rows) = &outcome {
                            guard.record_lookup(&sql, rows);
                        }
                        return outcome;
                    }
                    returning_id
                };
                let stall = {
                    let guard = state.lock().expect("lock poisoned");
                    guard.stall_query || (update_probe && guard.stall_update_probe)
                };
                if stall {
                    std::future::pending::<()>().await;
                }
                if let Some(id) = returning_id {
                    state
                        .lock()
                        .expect("lock poisoned")
                        .record_insert(&sql, &params, Some(id));
                    return Outcome::Ok(vec![Row::new(vec!["id".into()], vec![id.into()])]);
                }
                if sql.starts_with("SELECT 1 AS ") && sql.contains("__sqlmodel_inserted") {
                    let guard = state.lock().expect("lock poisoned");
                    return Outcome::Ok(guard.inserted_probe_rows(&sql, &params));
                }
                if update_probe {
                    let guard = state.lock().expect("lock poisoned");
                    return Outcome::Ok(guard.updated_probe_rows(&sql, &params));
                }

                let mut rows = Vec::new();
                let is_teams = sql.contains("teams");
                let is_heroes = sql.contains("heroes");

                for v in params {
                    if is_teams {
                        match v {
                            Value::TinyInt(1)
                            | Value::SmallInt(1)
                            | Value::Int(1)
                            | Value::BigInt(1) => rows.push(Row::new(
                                vec!["id".into(), "name".into()],
                                vec![Value::BigInt(1), Value::Text("Avengers".into())],
                            )),
                            Value::TinyInt(2)
                            | Value::SmallInt(2)
                            | Value::Int(2)
                            | Value::BigInt(2) => rows.push(Row::new(
                                vec!["id".into(), "name".into()],
                                vec![Value::BigInt(2), Value::Text("X-Men".into())],
                            )),
                            _ => {}
                        }
                    } else if is_heroes {
                        // One-to-many child rows keyed by team_id (the query parameter).
                        match v {
                            Value::BigInt(1) => {
                                rows.push(Row::new(
                                    vec!["id".into(), "team_id".into(), "__parent_pk".into()],
                                    vec![Value::BigInt(101), Value::BigInt(1), Value::BigInt(1)],
                                ));
                                rows.push(Row::new(
                                    vec!["id".into(), "team_id".into(), "__parent_pk".into()],
                                    vec![Value::BigInt(102), Value::BigInt(1), Value::BigInt(1)],
                                ));
                            }
                            Value::BigInt(2) => rows.push(Row::new(
                                vec!["id".into(), "team_id".into(), "__parent_pk".into()],
                                vec![Value::BigInt(201), Value::BigInt(2), Value::BigInt(2)],
                            )),
                            _ => {}
                        }
                    }
                }

                state
                    .lock()
                    .expect("lock poisoned")
                    .record_lookup(&sql, &rows);
                Outcome::Ok(rows)
            }
        }

        fn query_one(
            &self,
            _cx: &Cx,
            sql: &str,
            params: &[Value],
        ) -> impl Future<Output = Outcome<Option<Row>, Error>> + Send {
            let row = sql.strip_prefix("SELECT 1 AS __sqlmodel_association FROM ")
                .and_then(|source| source.split_once(" WHERE "))
                .and_then(|(table, _)| {
                    // Association readbacks see the last write for this full
                    // tuple. Other owners and other link tables stay distinct.
                    let insert = format!("INSERT INTO {table} (");
                    let delete = format!("DELETE FROM {table} WHERE ");
                    let state = self.state.lock().expect("lock poisoned");
                    let (statement, _) = state.executed.iter().rev().find(|(statement, values)| {
                        values.as_slice() == params
                            && (statement.starts_with(&insert) || statement.starts_with(&delete))
                    })?;
                    statement.starts_with(&insert).then(|| Row::new(vec!["membership".into()], vec![1_i64.into()]))
                });
            async move { Outcome::Ok(row) }
        }

        fn execute(
            &self,
            _cx: &Cx,
            sql: &str,
            params: &[Value],
        ) -> impl Future<Output = Outcome<u64, Error>> + Send {
            let state = Arc::clone(&self.state);
            let sql = sql.to_string();
            let params = params.to_vec();
            async move {
                // Unscripted DML represents a successful write to one row.
                // Explicit outcomes exercise zero-row and failed writes.
                let default_affected = u64::from(
                    sql.starts_with("UPDATE ")
                        || sql.starts_with("INSERT ")
                        || sql.starts_with("DELETE "),
                );
                let stall = {
                    let mut guard = state.lock().expect("lock poisoned");
                    guard.execute_calls += 1;
                    guard.stall_execute_at == Some(guard.execute_calls)
                };
                if stall {
                    std::future::pending::<()>().await;
                }
                let (scripted_outcome, advance_on_begin, stall_after) = {
                    let mut guard = state.lock().expect("lock poisoned");
                    let outcome = match sql.as_str() {
                        "BEGIN" => guard
                            .begin_outcome
                            .take()
                            .or_else(|| guard.execute_outcomes.pop_front()),
                        "COMMIT" => guard
                            .commit_outcome
                            .take()
                            .or_else(|| guard.commit_error.take().map(Outcome::Err)),
                        "ROLLBACK" => guard.rollback_outcome.take(),
                        _ => guard.execute_outcomes.pop_front(),
                    };
                    let advance_on_begin = if sql == "BEGIN" {
                        guard.advance_on_begin.take()
                    } else {
                        None
                    };
                    if sql.starts_with("INSERT ")
                        && outcome.as_ref().map_or(default_affected == 1, |outcome| {
                            matches!(outcome, Outcome::Ok(1))
                        })
                    {
                        guard.record_insert(&sql, &params, None);
                    }
                    guard.executed.push((sql, params));
                    let stall_after = guard.stall_after_execute_at == Some(guard.execute_calls);
                    (outcome, advance_on_begin, stall_after)
                };
                if let Some((clock, deadline)) = advance_on_begin {
                    clock.advance_to(deadline);
                }
                if stall_after {
                    std::future::pending::<()>().await;
                }
                scripted_outcome.unwrap_or(Outcome::Ok(default_affected))
            }
        }

        fn insert(
            &self,
            _cx: &Cx,
            sql: &str,
            params: &[Value],
        ) -> impl Future<Output = Outcome<i64, Error>> + Send {
            let state = Arc::clone(&self.state);
            let sql = sql.to_string();
            let params = params.to_vec();
            async move {
                let stall = {
                    let mut guard = state.lock().expect("lock poisoned");
                    guard.insert_calls += 1;
                    guard.stall_insert_at == Some(guard.insert_calls)
                };
                if stall {
                    std::future::pending::<()>().await;
                }
                let mut guard = state.lock().expect("lock poisoned");
                let id = i64::try_from(guard.insert_calls).expect("mock insert count fits i64");
                let outcome = guard.insert_outcomes.pop_front().unwrap_or(Outcome::Ok(id));
                if let Outcome::Ok(id) = &outcome {
                    guard.record_insert(&sql, &params, Some(*id));
                }
                guard.inserted.push((sql, params));
                outcome
            }
        }

        fn batch(
            &self,
            _cx: &Cx,
            _statements: &[(String, Vec<Value>)],
        ) -> impl Future<Output = Outcome<Vec<u64>, Error>> + Send {
            async { Outcome::Ok(vec![]) }
        }

        fn begin(&self, _cx: &Cx) -> impl Future<Output = Outcome<Self::Tx<'_>, Error>> + Send {
            async { Outcome::Ok(MockTransaction) }
        }

        fn begin_with(
            &self,
            _cx: &Cx,
            _isolation: sqlmodel_core::connection::IsolationLevel,
        ) -> impl Future<Output = Outcome<Self::Tx<'_>, Error>> + Send {
            async { Outcome::Ok(MockTransaction) }
        }

        fn prepare(
            &self,
            _cx: &Cx,
            _sql: &str,
        ) -> impl Future<Output = Outcome<sqlmodel_core::connection::PreparedStatement, Error>> + Send
        {
            async {
                Outcome::Ok(sqlmodel_core::connection::PreparedStatement::new(
                    0,
                    String::new(),
                    0,
                ))
            }
        }

        fn query_prepared(
            &self,
            _cx: &Cx,
            _stmt: &sqlmodel_core::connection::PreparedStatement,
            _params: &[Value],
        ) -> impl Future<Output = Outcome<Vec<Row>, Error>> + Send {
            async { Outcome::Ok(vec![]) }
        }

        fn execute_prepared(
            &self,
            _cx: &Cx,
            _stmt: &sqlmodel_core::connection::PreparedStatement,
            _params: &[Value],
        ) -> impl Future<Output = Outcome<u64, Error>> + Send {
            async { Outcome::Ok(0) }
        }

        fn ping(&self, _cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
            async { Outcome::Ok(()) }
        }

        fn close(self, _cx: &Cx) -> impl Future<Output = sqlmodel_core::Result<()>> + Send {
            async { Ok(()) }
        }
    }

    struct MockTransaction;

    impl sqlmodel_core::connection::TransactionOps for MockTransaction {
        fn query(
            &self,
            _cx: &Cx,
            _sql: &str,
            _params: &[Value],
        ) -> impl Future<Output = Outcome<Vec<Row>, Error>> + Send {
            async { Outcome::Ok(vec![]) }
        }

        fn query_one(
            &self,
            _cx: &Cx,
            _sql: &str,
            _params: &[Value],
        ) -> impl Future<Output = Outcome<Option<Row>, Error>> + Send {
            async { Outcome::Ok(None) }
        }

        fn execute(
            &self,
            _cx: &Cx,
            _sql: &str,
            _params: &[Value],
        ) -> impl Future<Output = Outcome<u64, Error>> + Send {
            async { Outcome::Ok(0) }
        }

        fn savepoint(
            &self,
            _cx: &Cx,
            _name: &str,
        ) -> impl Future<Output = Outcome<(), Error>> + Send {
            async { Outcome::Ok(()) }
        }

        fn rollback_to(
            &self,
            _cx: &Cx,
            _name: &str,
        ) -> impl Future<Output = Outcome<(), Error>> + Send {
            async { Outcome::Ok(()) }
        }

        fn release(
            &self,
            _cx: &Cx,
            _name: &str,
        ) -> impl Future<Output = Outcome<(), Error>> + Send {
            async { Outcome::Ok(()) }
        }

        fn commit(self, _cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
            async { Outcome::Ok(()) }
        }

        fn rollback(self, _cx: &Cx) -> impl Future<Output = Outcome<(), Error>> + Send {
            async { Outcome::Ok(()) }
        }
    }

    #[test]
    fn session_savepoints_validate_names_and_use_portable_nested_sql() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for dialect in [
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Mysql,
            sqlmodel_core::Dialect::Sqlite,
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection {
                state: Arc::clone(&state),
                dialect,
            });
            rt.block_on(async {
                for name in [
                    "",
                    "1bad",
                    "bad-name",
                    "bad; COMMIT",
                    "nonascii_é",
                    &"x".repeat(64),
                ] {
                    assert!(matches!(
                        session.savepoint(&cx, name).await,
                        Outcome::Err(_)
                    ));
                }
                assert!(state.lock().unwrap().executed.is_empty());
                session.config.auto_begin = false;
                assert!(matches!(
                    session.savepoint(&cx, "outer").await,
                    Outcome::Err(_)
                ));
                assert!(state.lock().unwrap().executed.is_empty());
                unwrap_outcome(session.begin(&cx).await);
                unwrap_outcome(session.savepoint(&cx, "outer").await);
                let before = state.lock().unwrap().execute_calls;
                assert!(matches!(
                    session.savepoint(&cx, "OUTER").await,
                    Outcome::Err(_)
                ));
                assert_eq!(state.lock().unwrap().execute_calls, before);
                unwrap_outcome(session.savepoint(&cx, "inner").await);
                let before = state.lock().unwrap().execute_calls;
                assert!(matches!(
                    session.release(&cx, "outer").await,
                    Outcome::Err(_)
                ));
                assert_eq!(state.lock().unwrap().execute_calls, before);
                unwrap_outcome(session.rollback_to(&cx, "OUTER").await);
                assert_eq!(session.savepoints.len(), 1);
                unwrap_outcome(session.release(&cx, "outer").await);
                assert!(session.savepoints.is_empty());
                assert!(session.in_transaction());
                unwrap_outcome(session.rollback(&cx).await);
            });
            let quoted = dialect.quote_identifier("outer");
            assert_eq!(
                state
                    .lock()
                    .unwrap()
                    .executed
                    .iter()
                    .map(|(sql, _)| sql.clone())
                    .collect::<Vec<_>>(),
                [
                    "BEGIN".to_string(),
                    format!("SAVEPOINT {quoted}"),
                    format!("SAVEPOINT {}", dialect.quote_identifier("inner")),
                    format!("ROLLBACK TO SAVEPOINT {quoted}"),
                    format!("RELEASE SAVEPOINT {quoted}"),
                    "ROLLBACK".to_string(),
                ]
            );
        }
    }

    #[test]
    fn failed_or_dropped_savepoint_commands_keep_tracking_until_acknowledged_recovery() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for command in ["savepoint", "rollback", "release"] {
            for checkpoint in 0..5 {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
                let earlier = session.add(&retry_team(3));
                unwrap_outcome(rt.block_on(session.savepoint(&cx, "outer")));
                let later = session.add(&retry_team(4));
                {
                    let mut mock = state.lock().unwrap();
                    match checkpoint {
                        0..=2 => mock.execute_outcomes.push_back(retry_terminal(
                            [
                                RetryTerminal::Error,
                                RetryTerminal::Cancelled,
                                RetryTerminal::Panicked,
                            ][checkpoint],
                            "interrupted savepoint command",
                        )),
                        3 => mock.stall_execute_at = Some(mock.execute_calls + 1),
                        4 => mock.stall_after_execute_at = Some(mock.execute_calls + 1),
                        _ => unreachable!(),
                    }
                }
                {
                    let mut operation: std::pin::Pin<
                        Box<dyn Future<Output = Outcome<(), Error>> + '_>,
                    > = match command {
                        "savepoint" => Box::pin(session.savepoint(&cx, "inner")),
                        "rollback" => Box::pin(session.rollback_to(&cx, "outer")),
                        _ => Box::pin(session.release(&cx, "outer")),
                    };
                    if checkpoint >= 3 {
                        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                        assert!(operation.as_mut().poll(&mut context).is_pending());
                    } else {
                        assert_retry_terminal(
                            rt.block_on(operation),
                            [
                                RetryTerminal::Error,
                                RetryTerminal::Cancelled,
                                RetryTerminal::Panicked,
                            ][checkpoint],
                            "interrupted savepoint command",
                        );
                    }
                }
                assert!(
                    session.rollback_required,
                    "{command}, checkpoint {checkpoint}"
                );
                assert_eq!(session.savepoints.len(), 1);
                assert_eq!(session.pending_new_count(), 2);
                assert!(session.tracked::<Team>(&earlier).is_some());
                assert!(session.tracked::<Team>(&later).is_some());
                let calls = state.lock().unwrap().execute_calls;
                rt.block_on(async {
                    assert_retry_recovery_error(&session.commit(&cx).await);
                    assert_retry_recovery_error(&session.savepoint(&cx, "blocked").await);
                    assert_retry_recovery_error(&session.release(&cx, "outer").await);
                });
                assert_eq!(state.lock().unwrap().execute_calls, calls);
                {
                    let mut mock = state.lock().unwrap();
                    mock.stall_execute_at = None;
                    mock.stall_after_execute_at = None;
                }
                rt.block_on(async {
                    unwrap_outcome(session.rollback_to(&cx, "outer").await);
                    assert!(!session.rollback_required);
                    assert!(session.in_transaction());
                    assert_eq!(session.pending_new_count(), 1);
                    assert!(session.tracked::<Team>(&earlier).is_some());
                    assert!(session.tracked::<Team>(&later).is_none());
                    unwrap_outcome(session.release(&cx, "outer").await);
                    unwrap_outcome(session.rollback(&cx).await);
                });
            }
        }
    }

    #[test]
    fn savepoint_recovery_never_relabels_an_unknown_commit_as_rolled_back() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            unwrap_outcome(session.savepoint(&cx, "outer").await);
            state.lock().unwrap().commit_outcome = Some(Outcome::Cancelled(CancelReason::user(
                "lost commit acknowledgement",
            )));
            assert!(matches!(session.commit(&cx).await, Outcome::Cancelled(_)));
            let calls = state.lock().unwrap().execute_calls;
            assert_commit_outcome_unknown(session.rollback_to(&cx, "outer").await);
            assert_commit_outcome_unknown(session.release(&cx, "outer").await);
            assert_commit_outcome_unknown(session.savepoint(&cx, "later").await);
            assert_eq!(state.lock().unwrap().execute_calls, calls);
            assert_eq!(session.savepoints.len(), 1);
            assert_commit_outcome_unknown(session.rollback(&cx).await);
            assert!(session.savepoints.is_empty());
            assert_commit_outcome_unknown(session.savepoint(&cx, "later").await);
        });
    }

    #[test]
    fn transient_tokens_keep_identical_models_distinct_and_withdraw_individually() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(state));
        let team = GeneratedTeam::new("Same values");
        let first = session.add(&team);
        let second = session.add(&team);
        let third = session.add(&team);
        assert_ne!(first, second);
        assert_ne!(second, third);
        assert_eq!(session.pending_new_count(), 3);

        session.delete_tracked(&first);
        session.expunge_tracked(&second);
        assert!(session.tracked::<GeneratedTeam>(&first).is_none());
        assert!(session.tracked::<GeneratedTeam>(&second).is_none());
        assert_eq!(session.tracked::<GeneratedTeam>(&third), Some(team.clone()));
        assert_eq!(session.pending_new_count(), 1);

        let bulk = session.add_all([&team, &team]);
        assert_eq!(bulk.len(), 2);
        assert_ne!(bulk[0], bulk[1]);
        assert_eq!(
            session.tracked::<GeneratedTeam>(&bulk[0]),
            Some(team.clone())
        );
        assert_eq!(session.tracked::<GeneratedTeam>(&bulk[1]), Some(team));
        assert_eq!(session.pending_new_count(), 3);
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct CollatedIdentity {
        id: String,
        name: String,
    }

    impl Model for CollatedIdentity {
        const TABLE_NAME: &'static str = "collated_identities";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::Text)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.clone().into()),
                ("name", self.name.clone().into()),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id: row.get_named("id")?,
                name: row.get_named("name")?,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.clone().into()]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    fn collated_identity_row(name: &str) -> Row {
        Row::new(
            vec!["id".into(), "name".into()],
            vec!["Alpha".into(), name.into()],
        )
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct NativeFlushRow {
        id: String,
        parent_id: Option<String>,
    }

    impl Model for NativeFlushRow {
        const TABLE_NAME: &'static str = "native_flush_rows";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [sqlmodel_core::RelationshipInfo] =
            &[sqlmodel_core::RelationshipInfo::new(
                "children",
                "native_flush_rows",
                sqlmodel_core::RelationshipKind::OneToMany,
            )
            .remote_key("parent_id")
            .cascade_delete(true)
            .passive_deletes(sqlmodel_core::PassiveDeletes::Passive)];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::Text)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new(
                    "parent_id",
                    "parent_id",
                    sqlmodel_core::SqlType::Text,
                )
                .nullable(true)
                .foreign_key("native_flush_rows.id"),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.clone().into()),
                (
                    "parent_id",
                    self.parent_id.clone().map_or(Value::Null, Value::Text),
                ),
            ]
        }

        fn from_row(row: &Row) -> Result<Self, Error> {
            Ok(Self {
                id: row.get_named("id")?,
                parent_id: row.get_named("parent_id")?,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.clone().into()]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn interrupted_native_dependency_planning_retains_the_entire_unit_of_work() {
        fn require_send<T: Send>(future: T) -> T {
            future
        }
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for case in [
            "error",
            "cancelled",
            "panicked",
            "invalid_index",
            "duplicate",
            "dropped",
            "success",
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let parent = NativeFlushRow {
                id: "Alpha".into(),
                parent_id: None,
            };
            let mut child = NativeFlushRow {
                id: "Child".into(),
                parent_id: Some("ALPHA".into()),
            };
            let parent_key = session.add(&parent);
            let child_key = session.add(&child);
            unwrap_outcome(rt.block_on(session.commit(&cx)));
            child.parent_id = Some("Beta".into());
            session.mark_dirty(&child);
            session.delete(&parent);
            let matched = || {
                Row::new(
                    vec!["__sqlmodel_request_index".into()],
                    vec![Value::BigInt(0)],
                )
            };
            {
                let mut recorded = state.lock().unwrap();
                recorded.executed.clear();
                recorded.queried.clear();
                recorded.query_outcome = match case {
                    "error" => Some(Outcome::Err(Error::Custom("native query failed".into()))),
                    "cancelled" => Some(Outcome::Cancelled(CancelReason::user(
                        "native query cancelled",
                    ))),
                    "panicked" => Some(Outcome::Panicked(asupersync::types::PanicPayload::new(
                        "native query panicked",
                    ))),
                    "invalid_index" => Some(Outcome::Ok(vec![Row::new(
                        vec!["__sqlmodel_request_index".into()],
                        vec![Value::BigInt(99)],
                    )])),
                    "duplicate" => Some(Outcome::Ok(vec![matched(), matched()])),
                    "success" => Some(Outcome::Ok(vec![matched()])),
                    _ => None,
                };
                recorded.stall_query = case == "dropped";
            }
            if case == "dropped" {
                drop_pending_flush(&mut session, &cx);
            } else {
                let result = rt.block_on(require_send(session.flush(&cx)));
                match case {
                    "success" => assert!(matches!(result, Outcome::Ok(()))),
                    "cancelled" => assert!(matches!(result, Outcome::Cancelled(_))),
                    "panicked" => assert!(matches!(result, Outcome::Panicked(_))),
                    _ => assert!(matches!(result, Outcome::Err(_))),
                }
            }
            {
                let recorded = state.lock().unwrap();
                let statements: Vec<_> = recorded
                    .executed
                    .iter()
                    .map(|(sql, _)| sql.split_whitespace().next().unwrap())
                    .collect();
                assert_eq!(recorded.queried.len(), 1, "{case}");
                let (sql, parameters) = &recorded.queried[0];
                assert!(
                    sql.contains("FOR UPDATE) AS"),
                    "lock the actual parent source: {sql}"
                );
                assert_eq!(
                    parameters,
                    &[
                        Value::from("Alpha"),
                        Value::from("ALPHA"),
                        Value::from("Beta")
                    ]
                );
                if case == "success" {
                    assert_eq!(statements, ["BEGIN", "UPDATE", "DELETE"]);
                } else {
                    assert_eq!(
                        statements,
                        ["BEGIN"],
                        "no write may precede a valid dependency plan"
                    );
                }
            }
            if case != "success" {
                assert!(session.rollback_required);
                assert_eq!(session.pending_dirty_count(), 1);
                assert_eq!(session.pending_delete_count(), 1);
                assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
                assert_retry_recovery_error(&rt.block_on(session.commit(&cx)));
            }
            state.lock().unwrap().stall_query = false;
            unwrap_outcome(rt.block_on(session.rollback(&cx)));
            assert!(session.tracked::<NativeFlushRow>(&parent_key).is_some());
            assert!(session.tracked::<NativeFlushRow>(&child_key).is_some());
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(session.pending_delete_count(), 0);
        }
    }

    #[test]
    fn interrupted_post_cascade_readback_preserves_pending_aliases_until_rollback() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for failure in [
            "error",
            "cancelled",
            "panicked",
            "ambiguous",
            "dropped",
            "success",
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let parent = NativeFlushRow {
                id: "Alpha".into(),
                parent_id: None,
            };
            let children = ["First", "Second"].map(|id| NativeFlushRow {
                id: id.into(),
                parent_id: Some("ALPHA".into()),
            });
            let parent_key = session.add(&parent);
            let child_keys = children.each_ref().map(|child| session.add(child));
            unwrap_outcome(rt.block_on(session.commit(&cx)));
            let baselines = child_keys.map(|key| session.identity_map[&key].original_state.clone());
            for child in &children {
                let mut edited = child.clone();
                // Native equality proves this still references the deleted
                // parent, so no early UPDATE should try to rescue the row.
                edited.parent_id = Some("alpha".into());
                session.mark_dirty(&edited);
            }
            session.delete(&parent);
            {
                let mut guard = state.lock().unwrap();
                guard.executed.clear();
                guard.queried.clear();
                guard.query_outcomes.push_back(Outcome::Ok(
                    [0_i64, 1]
                        .map(|index| {
                            Row::new(vec!["__sqlmodel_request_index".into()], vec![index.into()])
                        })
                        .into(),
                ));
                // The first alias is absent. Do not retire it until the second
                // readback has also succeeded: the future may stop here.
                guard.query_outcomes.push_back(Outcome::Ok(Vec::new()));
                if failure == "dropped" {
                    guard.stall_query = true;
                } else {
                    guard.query_outcomes.push_back(match failure {
                        "error" => Outcome::Err(Error::Custom("cascade readback failed".into())),
                        "cancelled" => {
                            Outcome::Cancelled(CancelReason::user("cascade readback cancelled"))
                        }
                        "panicked" => Outcome::Panicked(asupersync::types::PanicPayload::new(
                            "cascade readback panicked",
                        )),
                        "ambiguous" => {
                            Outcome::Ok(vec![Row::new(vec!["one".into()], vec![1_i64.into()]); 2])
                        }
                        _ => Outcome::Ok(Vec::new()),
                    });
                }
            }
            if failure == "dropped" {
                drop_pending_flush(&mut session, &cx);
            } else {
                let result = rt.block_on(session.flush(&cx));
                assert!(
                    matches!(
                        (failure, result),
                        ("success", Outcome::Ok(()))
                            | ("error" | "ambiguous", Outcome::Err(_))
                            | ("cancelled", Outcome::Cancelled(_))
                            | ("panicked", Outcome::Panicked(_))
                    ),
                    "{failure}"
                );
            }
            {
                let guard = state.lock().unwrap();
                assert_eq!(
                    guard
                        .executed
                        .iter()
                        .map(|(sql, _)| sql.split_whitespace().next().unwrap())
                        .collect::<Vec<_>>(),
                    ["BEGIN", "DELETE"],
                    "{failure}"
                );
                assert_eq!(guard.queried.len(), 3, "{failure}");
                for (index, id) in ["First", "Second"].iter().enumerate() {
                    assert_eq!(
                        guard.queried[index + 1],
                        (
                            "SELECT 1 FROM \"native_flush_rows\" WHERE \"id\" = $1 FOR UPDATE"
                                .into(),
                            vec![Value::from(*id)],
                        )
                    );
                }
            }
            if failure != "success" {
                assert!(session.rollback_required);
                assert_eq!(session.pending_dirty_count(), 2);
                for (key, baseline) in child_keys.iter().zip(&baselines) {
                    assert_eq!(&session.identity_map[key].original_state, baseline);
                }
                assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
                assert_retry_recovery_error(&rt.block_on(session.commit(&cx)));
            } else {
                assert_eq!(session.pending_dirty_count(), 0);
                for key in &child_keys {
                    assert!(!session.identity_map.contains_key(key));
                }
            }
            state.lock().unwrap().stall_query = false;
            unwrap_outcome(rt.block_on(session.rollback(&cx)));
            assert!(session.tracked::<NativeFlushRow>(&parent_key).is_some());
            for (key, baseline) in child_keys.iter().zip(&baselines) {
                assert_eq!(&session.identity_map[key].original_state, baseline);
                assert_eq!(session.identity_map[key].state, ObjectState::Expired);
                assert!(session.tracked::<NativeFlushRow>(key).is_some());
            }
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(session.pending_delete_count(), 0);
        }
    }

    #[test]
    fn primary_key_aliases_share_actual_identity_and_preserve_pending_state() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![collated_identity_row("stored")]));
            let mut model = unwrap_outcome(session.get::<CollatedIdentity>(&cx, "ALPHA").await).unwrap();
            assert_eq!(model.id, "Alpha");
            assert!(session.contains(&model));
            assert_eq!(session.tracked_count(), 1);
            assert!(!session.identity_map.contains_key(&ObjectKey::from_pk::<CollatedIdentity>(&["ALPHA".into()])));

            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![collated_identity_row("external change")]));
            assert_eq!(unwrap_outcome(session.get::<CollatedIdentity>(&cx, "alpha").await), Some(model.clone()));
            assert_eq!(unwrap_outcome(session.get::<CollatedIdentity>(&cx, "Alpha").await), Some(model.clone()));
            assert_eq!(state.lock().unwrap().query_calls, 2, "stored-key cache is reused");

            model.name = "pending edit".into();
            session.mark_dirty(&model);
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![collated_identity_row("stored")]));
            assert_eq!(unwrap_outcome(session.get_with_options::<CollatedIdentity>(
                &cx, &["aLpHa".into()], &GetOptions::new().with_for_update(true),
            ).await), Some(model.clone()));
            assert!(session.in_transaction());
            assert_eq!(session.pending_dirty_count(), 1);
            assert_eq!(session.tracked_count(), 1);
            assert!(state.lock().unwrap().last_sql.as_ref().unwrap().ends_with("FOR UPDATE"));

            session.delete(&model);
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![collated_identity_row("stored")]));
            assert!(unwrap_outcome(session.get::<CollatedIdentity>(&cx, "ALPHA").await).is_none());
            let alias = CollatedIdentity { id: "ALPHA".into(), name: String::new() };
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![collated_identity_row("stored")]));
            assert!(matches!(session.refresh(&cx, &alias).await, Outcome::Err(Error::Custom(message)) if message.contains("pending deletion")));
            assert_eq!(session.pending_delete_count(), 1);
            assert_eq!(session.tracked_count(), 1);
        });
    }

    #[test]
    fn primary_key_alias_refresh_uses_actual_journal_and_clears_only_successful_edits() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            state.lock().unwrap().query_outcome =
                Some(Outcome::Ok(vec![collated_identity_row("before")]));
            let before =
                unwrap_outcome(session.get::<CollatedIdentity>(&cx, "Alpha").await).unwrap();
            unwrap_outcome(session.begin(&cx).await);
            session.expire(&before, None);
            state.lock().unwrap().query_outcome =
                Some(Outcome::Ok(vec![collated_identity_row("expired reload")]));
            let mut model =
                unwrap_outcome(session.get::<CollatedIdentity>(&cx, "ALPHA").await).unwrap();
            assert_eq!(model.name, "expired reload");
            assert!(!session.is_expired(&model));
            assert_eq!(session.rollback_snapshots.len(), 1);
            model.name = "pending".into();
            session.mark_dirty(&model);
            let alias = CollatedIdentity {
                id: "alpha".into(),
                name: String::new(),
            };

            for outcome in [
                Outcome::Err(Error::Custom("query failed".into())),
                Outcome::Cancelled(CancelReason::user("cancelled alias refresh")),
                Outcome::Panicked(asupersync::types::PanicPayload::new("alias query panicked")),
                Outcome::Ok(vec![Row::new(
                    vec!["id".into(), "name".into()],
                    vec![Value::Null, "invalid".into()],
                )]),
            ] {
                state.lock().unwrap().query_outcome = Some(outcome);
                assert!(!session.refresh(&cx, &alias).await.is_ok());
                assert_eq!(
                    session.tracked::<CollatedIdentity>(&ObjectKey::from_model(&model)),
                    Some(model.clone())
                );
                assert_eq!(session.pending_dirty_count(), 1);
                assert_eq!(session.tracked_count(), 1);
            }
            state.lock().unwrap().stall_query = true;
            {
                let mut refresh = Box::pin(session.refresh(&cx, &alias));
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(refresh.as_mut().poll(&mut context).is_pending());
            }
            state.lock().unwrap().stall_query = false;
            assert_eq!(session.pending_dirty_count(), 1);
            assert_eq!(
                session.tracked::<CollatedIdentity>(&ObjectKey::from_model(&model)),
                Some(model)
            );

            state.lock().unwrap().query_outcome =
                Some(Outcome::Ok(vec![collated_identity_row("explicit refresh")]));
            let refreshed = unwrap_outcome(session.refresh(&cx, &alias).await).unwrap();
            assert_eq!(refreshed.id, "Alpha");
            assert_eq!(refreshed.name, "explicit refresh");
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(session.tracked_count(), 1);
            assert_eq!(session.rollback_snapshots.len(), 1);
            unwrap_outcome(session.rollback(&cx).await);
            session.add(&before);
            assert_eq!(
                session.pending_dirty_count(),
                0,
                "rollback retained the original stored-key snapshot"
            );
            session.add(&refreshed);
            assert_eq!(session.pending_dirty_count(), 1);
        });
    }

    #[test]
    fn primary_key_aliases_preserve_new_objects_and_reject_incomplete_returned_keys() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            let new = CollatedIdentity { id: "Alpha".into(), name: "unflushed".into() };
            let token = session.add(&new);
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![collated_identity_row("stored")]));
            assert_eq!(unwrap_outcome(session.get::<CollatedIdentity>(&cx, "ALPHA").await), Some(new.clone()));
            assert_eq!(session.tracked::<CollatedIdentity>(&token), Some(new.clone()));
            assert_eq!(session.pending_new_count(), 1);

            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![collated_identity_row("stored")]));
            assert!(matches!(session.get_with_options::<CollatedIdentity>(
                &cx, &["ALPHA".into()], &GetOptions::new().with_for_update(true),
            ).await, Outcome::Err(Error::Custom(message)) if message.contains("pending INSERT")));
            let alias = CollatedIdentity { id: "ALPHA".into(), name: String::new() };
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![collated_identity_row("stored")]));
            assert!(matches!(session.refresh(&cx, &alias).await, Outcome::Err(Error::Custom(message)) if message.contains("pending INSERT")));
            assert_eq!(session.tracked::<CollatedIdentity>(&token), Some(new));
            assert_eq!(session.pending_new_count(), 1);

            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                vec!["id".into(), "name".into()], vec![Value::Null, "missing key".into()],
            )]));
            assert!(matches!(session.get::<Team>(&cx, 1_i64).await, Outcome::Err(Error::Custom(message)) if message.contains("complete primary key")));
            assert_eq!(session.tracked_count(), 1, "a malformed returned identity is never enrolled");
        });
    }

    #[test]
    fn locking_reads_preserve_edits_and_invalid_keys_never_query() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let lock = GetOptions::new().with_for_update(true);
        let pk = [Value::BigInt(1)];
        rt.block_on(async {
            for invalid in [
                vec![],
                vec![Value::Null],
                vec![Value::Default],
                vec![pk[0].clone(); 2],
            ] {
                assert!(matches!(
                    session.get_by_pk::<Team>(&cx, &invalid).await,
                    Outcome::Err(_)
                ));
            }
            assert_eq!(state.lock().unwrap().query_calls, 0);
            let mut team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            team.name = "Pending".into();
            session.add(&team);
            assert_eq!(
                unwrap_outcome(session.get_with_options::<Team>(&cx, &pk, &lock).await),
                Some(team.clone())
            );
            {
                let guard = state.lock().unwrap();
                assert_eq!(guard.query_calls, 2);
                assert!(guard.last_sql.as_ref().unwrap().ends_with("FOR UPDATE"));
            }
            assert_eq!(session.pending_dirty_count(), 1);
            unwrap_outcome(session.flush(&cx).await);
            let guard = state.lock().unwrap();
            let (_, params) = guard
                .executed
                .iter()
                .find(|(sql, _)| sql.starts_with("UPDATE"))
                .unwrap();
            assert_eq!(params, &[Value::Text("Pending".into()), Value::BigInt(1)]);
        });
    }

    #[test]
    fn later_batch_alias_match_preserves_the_identity_missing_from_an_earlier_statement() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection {
            state: Arc::clone(&state),
            dialect: sqlmodel_core::Dialect::Sqlite,
        });
        rt.block_on(async {
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            session.expire(&team, None);
            let mut keys: Vec<_> = (1_i64..=500).map(|id| vec![Value::BigInt(id)]).collect();
            keys.push(vec![Value::from("01")]);
            {
                let mut state = state.lock().unwrap();
                state.query_outcomes.push_back(Outcome::Ok(Vec::new()));
                state.query_outcomes.push_back(Outcome::Ok(vec![Row::new(
                    vec!["id".into(), "name".into(), "__sqlmodel_lookup_index".into()],
                    vec![Value::BigInt(1), Value::from("returned through alias"), Value::BigInt(500)],
                )]));
            }
            let rows = unwrap_outcome(session.get_many_by_pk::<Team>(&cx, &keys).await);
            assert!(rows[..500].iter().all(Option::is_none));
            assert_eq!(rows[500].as_ref().unwrap().name, "returned through alias");
            assert_eq!(session.object_state(&team), Some(ObjectState::Persistent));
            let cached = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            assert_eq!(cached.name, "returned through alias");
            assert_eq!(state.lock().unwrap().query_calls, 3);
        });
    }

    #[test]
    fn definitive_locking_miss_retires_a_clean_baseline_and_preserves_pending_edits() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for dirty in [false, true] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                let mut team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
                if dirty {
                    team.name = "pending".into();
                    session.mark_dirty(&team);
                }
                let lock = GetOptions::new().with_for_update(true);
                let pk = [Value::BigInt(1)];
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(Vec::new()));
                let found = unwrap_outcome(session.get_with_options::<Team>(&cx, &pk, &lock).await);
                assert!(found.is_none());
                assert_eq!(session.contains(&team), dirty);
                assert_eq!(session.pending_dirty_count(), usize::from(dirty));
                if !dirty {
                    state.lock().unwrap().query_outcome = Some(Outcome::Ok(Vec::new()));
                    assert!(unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).is_none());
                }
                unwrap_outcome(session.rollback(&cx).await);
                assert_eq!(session.object_state(&team), Some(ObjectState::Expired));
            });
        }
    }

    #[test]
    fn locking_reads_hold_a_session_transaction_and_reject_unavailable_locks() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let pk = [Value::BigInt(1)];
        let lock = GetOptions::new().with_for_update(true);
        for dialect in [
            sqlmodel_core::Dialect::Mysql,
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Sqlite,
        ] {
            for auto_begin in [false, true] {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::with_config(
                    MockConnection {
                        state: Arc::clone(&state),
                        dialect,
                    },
                    SessionConfig {
                        auto_begin,
                        ..SessionConfig::default()
                    },
                );
                rt.block_on(async {
                    for bad in [
                        GetOptions::new().skip_locked(true),
                        GetOptions::new().nowait(true),
                        lock.clone().skip_locked(true).nowait(true),
                    ] {
                        assert!(matches!(session.get_with_options::<Team>(&cx, &pk, &bad).await, Outcome::Err(_)));
                    }
                    if dialect == sqlmodel_core::Dialect::Sqlite || !auto_begin {
                        assert!(matches!(session.get_with_options::<Team>(&cx, &pk, &lock).await, Outcome::Err(_)));
                        assert_eq!(state.lock().unwrap().execute_calls, 0);
                        assert_eq!(state.lock().unwrap().query_calls, 0);
                        if dialect == sqlmodel_core::Dialect::Sqlite {
                            return;
                        }
                        unwrap_outcome(session.begin(&cx).await);
                    }
                    for options in [lock.clone().nowait(true), lock.clone().skip_locked(true)] {
                        let team = unwrap_outcome(session.get_with_options::<Team>(&cx, &pk, &options).await);
                        assert!(team.is_some());
                        assert!(session.in_transaction());
                        let guard = state.lock().unwrap();
                        assert_eq!(guard.execute_calls, 1);
                        assert_eq!(guard.executed[0].0, "BEGIN");
                        assert!(guard.last_sql.as_deref().unwrap().ends_with(if options.nowait {
                            "FOR UPDATE NOWAIT"
                        } else {
                            "FOR UPDATE SKIP LOCKED"
                        }));
                    }

                    let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
                    session.expire_bulk_update_views(std::slice::from_ref(&team));
                    let key = ObjectKey::from_model(&team);
                    state.lock().unwrap().query_outcome = Some(Outcome::Ok(Vec::new()));
                    let skipped = unwrap_outcome(
                        session
                            .get_with_options::<Team>(&cx, &pk, &lock.clone().skip_locked(true))
                            .await,
                    );
                    assert!(skipped.is_none());
                    assert!(session.identity_map[&key].shared_row_stale);
                    assert!(!session.deleted_in_transaction.contains_key(&key));

                    state.lock().unwrap().stall_query = true;
                    {
                        let mut get = Box::pin(session.get_with_options::<Team>(&cx, &pk, &lock));
                        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                        assert!(get.as_mut().poll(&mut context).is_pending());
                    }
                    assert!(matches!(session.commit(&cx).await, Outcome::Err(Error::Transaction(error)) if error.kind == TransactionErrorKind::RollbackRequired));
                    unwrap_outcome(session.rollback(&cx).await);
                    assert!(!session.in_transaction());
                });
            }
        }
    }

    #[test]
    fn autoflush_runs_before_database_reads_and_preserves_explicit_refresh() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::with_config(
            MockConnection::new(Arc::clone(&state)),
            SessionConfig {
                auto_flush: true,
                ..SessionConfig::default()
            },
        );
        rt.block_on(async {
            let team = retry_team(3);
            session.add(&team);
            let cached = unwrap_outcome(session.get::<Team>(&cx, 3_i64).await);
            assert_eq!(cached, Some(team));
            assert_eq!(state.lock().unwrap().execute_calls, 0);

            let mut existing = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            assert_eq!(session.pending_new_count(), 0);
            assert!(session.in_transaction());
            assert_eq!(state.lock().unwrap().execute_calls, 2);

            existing.name = "unflushed edit".into();
            session.mark_dirty(&existing);
            let refreshed = unwrap_outcome(session.refresh(&cx, &existing).await).unwrap();
            assert_eq!(refreshed.name, "Avengers");
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(state.lock().unwrap().execute_calls, 2);

            session.delete(&refreshed);
            let heroes = [Hero {
                id: Some(1),
                team: Lazy::from_fk(2_i64),
            }];
            assert_eq!(
                unwrap_outcome(session.load_many(&cx, &heroes, |hero| &hero.team).await),
                1
            );
            assert_eq!(session.pending_delete_count(), 0);
            assert_eq!(state.lock().unwrap().execute_calls, 3);
            unwrap_outcome(session.rollback(&cx).await);
        });
    }

    #[test]
    fn failed_autoflush_suppresses_lookup_until_recovery() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::with_config(
            MockConnection::new(Arc::clone(&state)),
            SessionConfig {
                auto_flush: true,
                ..SessionConfig::default()
            },
        );
        rt.block_on(async {
            session.add(&retry_team(3));
            session.on_after_flush(|| Err(Error::Custom("reject flush".into())));
            assert!(matches!(session.get::<Team>(&cx, 1_i64).await, Outcome::Err(Error::Custom(_))));
            assert_eq!(state.lock().unwrap().query_calls, 1, "INSERT verification only");
            // The INSERT was acknowledged, so the pending queue is now empty.
            // The failed callback still prevents reads from observing that write.
            assert_eq!(session.pending_new_count(), 0);
            assert!(matches!(session.get::<Team>(&cx, 1_i64).await, Outcome::Err(Error::Transaction(error)) if error.kind == TransactionErrorKind::RollbackRequired));
            assert_eq!(state.lock().unwrap().query_calls, 1, "blocked lookup must not query");
            unwrap_outcome(session.rollback(&cx).await);
            assert!(unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).is_some());
        });
    }

    #[test]
    fn adding_a_loaded_clone_tracks_net_edits_and_restores_withdrawn_writes() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            let mut edited = team.clone();
            edited.name = "Changed".into();
            let key = session.add(&edited);
            assert_eq!(session.pending_dirty_count(), 1);
            assert_eq!(session.add(&edited), key);
            assert_eq!(session.pending_dirty_count(), 1);
            session.add(&team);
            assert_eq!(session.pending_dirty_count(), 0);
            assert!(!session.is_modified(&team));

            session.delete(&team);
            assert_eq!(session.add(&edited), key);
            assert_eq!(session.pending_delete_count(), 0);
            unwrap_outcome(session.commit(&cx).await);
            assert!(session.is_expired(&edited));
            session.add(&edited);
            assert!(session.is_expired(&edited));

            session.expunge(&edited);
            session.add(&team);
            unwrap_outcome(session.commit(&cx).await);

            let queued = Team {
                id: Some(44),
                name: "Reattached new row".into(),
            };
            session.add(&queued);
            session.expunge(&queued);
            session.add(&queued);
            unwrap_outcome(session.commit(&cx).await);
        });
        let guard = state.lock().unwrap();
        let writes: Vec<_> = guard
            .executed
            .iter()
            .filter(|(sql, _)| sql.starts_with("UPDATE") || sql.starts_with("INSERT"))
            .collect();
        assert_eq!(writes.len(), 3);
        assert!(writes[0].0.starts_with("UPDATE"));
        assert_eq!(writes[0].1[0], Value::Text("Changed".into()));
        assert!(writes[1].0.starts_with("UPDATE"));
        assert_eq!(writes[1].1[0], Value::Text("Avengers".into()));
        assert!(writes[2].0.starts_with("INSERT"));
    }

    #[test]
    fn generated_inserts_rekey_preserve_fields_and_support_later_crud() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for (dialect, expected_sql) in [
            (
                sqlmodel_core::Dialect::Postgres,
                "INSERT INTO \"generated_teams\" (\"name\") VALUES ($1) RETURNING \"id\"",
            ),
            (
                sqlmodel_core::Dialect::Sqlite,
                "INSERT INTO \"generated_teams\" (\"name\") VALUES (?1) RETURNING \"id\"",
            ),
            (
                sqlmodel_core::Dialect::Mysql,
                "INSERT INTO \x60generated_teams\x60 (\x60name\x60) VALUES (?)",
            ),
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut connection = MockConnection::new(Arc::clone(&state));
            connection.dialect = dialect;
            let mut session = Session::new(connection);
            let original = GeneratedTeam::new("Original");
            let tokens = session.add_all([&original, &original]);
            let first = tokens[0];
            let second = tokens[1];

            rt.block_on(async {
                unwrap_outcome(session.flush(&cx).await);
                let saved = session
                    .tracked::<GeneratedTeam>(&first)
                    .expect("first model");
                let other = session
                    .tracked::<GeneratedTeam>(&second)
                    .expect("second model");
                assert_eq!(saved.id, Some(1));
                assert_eq!(other.id, Some(2));
                assert_eq!(saved.cached, original.cached);
                assert_eq!(original.id, None);
                assert_eq!(session.pending_new_count(), 0);
                assert_eq!(session.tracked_count(), 2);
                let cached = unwrap_outcome(session.get::<GeneratedTeam>(&cx, 1_i64).await);
                assert_eq!(cached, Some(saved.clone()));
                assert_eq!(
                    state.lock().unwrap().query_calls,
                    if dialect == sqlmodel_core::Dialect::Mysql {
                        2
                    } else {
                        4
                    },
                    "two INSERT verifications, plus two RETURNING reads outside MySQL; get uses cache"
                );

                let mut edited = saved.clone();
                edited.name = "Changed".to_string();
                session.mark_dirty(&edited);
                unwrap_outcome(session.flush(&cx).await);
                assert_eq!(session.tracked::<GeneratedTeam>(&first), Some(edited));

                session.delete_tracked(&second);
                unwrap_outcome(session.flush(&cx).await);
                assert!(session.tracked::<GeneratedTeam>(&second).is_none());

                session.expire(&saved, None);
                let reloaded = unwrap_outcome(session.get::<GeneratedTeam>(&cx, 1_i64).await)
                    .expect("reloaded model");
                assert_eq!(reloaded.name, "Avengers");
                assert_eq!(session.tracked::<GeneratedTeam>(&first), Some(reloaded));
            });

            let guard = state.lock().unwrap();
            let inserts: Vec<_> = if dialect == sqlmodel_core::Dialect::Mysql {
                guard.inserted.iter().collect()
            } else {
                guard
                    .queried
                    .iter()
                    .filter(|(sql, _)| sql.starts_with("INSERT INTO "))
                    .collect()
            };
            assert_eq!(inserts.len(), 2);
            for (sql, params) in inserts {
                assert_eq!(sql, expected_sql);
                assert_eq!(params, &[Value::Text("Original".to_string())]);
            }
            let update = guard
                .executed
                .iter()
                .find(|(sql, _)| sql.starts_with("UPDATE"))
                .expect("generated model UPDATE");
            assert_eq!(
                update.1,
                vec![Value::Text("Changed".to_string()), Value::Int(1)]
            );
            let delete = guard
                .executed
                .iter()
                .find(|(sql, _)| sql.starts_with("DELETE"))
                .expect("generated model DELETE");
            assert_eq!(delete.1, vec![Value::Int(2)]);
        }
    }

    #[test]
    fn ordinary_insert_verification_retains_tokens_and_recovery_until_acknowledged() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for dialect in [
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Sqlite,
            sqlmodel_core::Dialect::Mysql,
        ] {
            for failure in [
                "error",
                "cancelled",
                "panicked",
                "missing",
                "ambiguous",
                "dropped",
                "success",
            ] {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection {
                    state: Arc::clone(&state),
                    dialect,
                });
                let original = GeneratedTeam::new("inserted");
                let token = session.add(&original);
                {
                    let mut guard = state.lock().unwrap();
                    if dialect == sqlmodel_core::Dialect::Mysql {
                        guard.insert_outcomes.push_back(Outcome::Ok(7));
                    } else {
                        guard.query_outcomes.push_back(Outcome::Ok(vec![Row::new(
                            vec!["id".into()],
                            vec![7_i64.into()],
                        )]));
                    }
                    let row = || Row::new(vec!["__sqlmodel_inserted".into()], vec![1_i64.into()]);
                    if failure == "dropped" {
                        guard.stall_query = true;
                    } else {
                        guard.query_outcomes.push_back(match failure {
                            "error" => {
                                Outcome::Err(Error::Custom("insert verification failed".into()))
                            }
                            "cancelled" => Outcome::Cancelled(CancelReason::user(
                                "insert verification cancelled",
                            )),
                            "panicked" => Outcome::Panicked(asupersync::types::PanicPayload::new(
                                "insert verification panicked",
                            )),
                            "missing" => Outcome::Ok(Vec::new()),
                            "ambiguous" => Outcome::Ok(vec![row(), row()]),
                            _ => Outcome::Ok(vec![row()]),
                        });
                    }
                }
                if failure == "dropped" {
                    drop_pending_flush(&mut session, &cx);
                } else {
                    let outcome = rt.block_on(session.flush(&cx));
                    assert!(
                        matches!(
                            (failure, outcome),
                            ("success", Outcome::Ok(()))
                                | ("error" | "missing" | "ambiguous", Outcome::Err(_))
                                | ("cancelled", Outcome::Cancelled(_))
                                | ("panicked", Outcome::Panicked(_))
                        ),
                        "{dialect:?}: {failure}"
                    );
                }
                let assigned = session.tracked::<GeneratedTeam>(&token).unwrap();
                assert_eq!(assigned.id, Some(7));
                assert_eq!(assigned.cached, original.cached);
                let guard = state.lock().unwrap();
                let (sql, params) = guard.queried.last().unwrap();
                assert!(sql.starts_with("SELECT 1 AS ") && sql.contains("__sqlmodel_inserted"));
                assert_eq!(
                    sql.ends_with(" FOR UPDATE"),
                    dialect != sqlmodel_core::Dialect::Sqlite
                );
                assert_eq!(params, &[Value::Int(7)]);
                assert_eq!(
                    guard.query_calls,
                    if dialect == sqlmodel_core::Dialect::Mysql {
                        1
                    } else {
                        2
                    }
                );
                drop(guard);
                if failure != "success" {
                    assert_eq!(session.pending_new_count(), 1);
                    assert_eq!(session.identity_map[&token].state, ObjectState::New);
                    assert!(session.identity_map[&token].original_state.is_none());
                    assert!(session.inserted_in_transaction.contains(&token));
                    assert_retry_recovery_error(&rt.block_on(session.commit(&cx)));
                    assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
                } else {
                    assert_eq!(session.pending_new_count(), 0);
                    assert_eq!(
                        session.object_state(&assigned),
                        Some(ObjectState::Persistent)
                    );
                }
                state.lock().unwrap().stall_query = false;
                unwrap_outcome(rt.block_on(session.rollback(&cx)));
                assert!(session.tracked::<GeneratedTeam>(&token).is_none());
            }
        }
    }

    #[test]
    fn generated_inserts_require_transaction_before_any_flush_statement() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::with_config(
            MockConnection::new(Arc::clone(&state)),
            SessionConfig {
                auto_begin: false,
                ..SessionConfig::default()
            },
        );
        let mut explicit = GeneratedTeam::new("Explicit ID");
        explicit.id = Some(77);
        session.add(&explicit);
        let generated = session.add(&GeneratedTeam::new("Generated ID"));
        rt.block_on(async {
            let outcome = session.flush(&cx).await;
            assert!(matches!(
                outcome,
                Outcome::Err(Error::Custom(message)) if message.contains("active transaction")
            ));
            assert_eq!(session.pending_new_count(), 2);
            {
                let guard = state.lock().unwrap();
                assert_eq!(guard.execute_calls, 0);
                assert_eq!(guard.insert_calls, 0);
                assert_eq!(guard.query_calls, 0);
            }
            unwrap_outcome(session.begin(&cx).await);
            unwrap_outcome(session.flush(&cx).await);
            assert_eq!(
                session.tracked::<GeneratedTeam>(&generated).unwrap().id,
                Some(1)
            );
        });
    }

    #[test]
    fn known_key_flush_writes_require_transaction_but_noops_do_not() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for operation in ["insert", "update", "delete"] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::with_config(
                MockConnection::new(Arc::clone(&state)),
                SessionConfig {
                    auto_begin: false,
                    ..SessionConfig::default()
                },
            );
            rt.block_on(async {
                unwrap_outcome(session.flush(&cx).await);
                let durable = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
                session.mark_dirty(&durable);
                unwrap_outcome(session.flush(&cx).await);
                assert_eq!(session.pending_dirty_count(), 0);
                assert!(!session.in_transaction());
                assert!(!session.rollback_required);
                assert_eq!(state.lock().unwrap().execute_calls, 0);

                match operation {
                    "insert" => {
                        session.add(&retry_team(3));
                    }
                    "update" => {
                        let mut changed = durable.clone();
                        changed.name = "Changed".into();
                        session.mark_dirty(&changed);
                    }
                    _ => session.delete(&durable),
                }
                assert!(matches!(
                    session.flush(&cx).await,
                    Outcome::Err(Error::Custom(message)) if message.contains("active transaction")
                ));
                assert_eq!(state.lock().unwrap().execute_calls, 0);
                assert!(!session.rollback_required, "no write was dispatched");
                unwrap_outcome(session.begin(&cx).await);
                unwrap_outcome(session.flush(&cx).await);
                assert!(!session.rollback_required);
                unwrap_outcome(session.commit(&cx).await);
            });
            let statements = state.lock().unwrap().executed.clone();
            assert_eq!(statements.len(), 3, "{operation}");
            assert_eq!(statements[0].0, "BEGIN");
            assert!(statements[1].0.starts_with(&operation.to_uppercase()));
            assert_eq!(statements[2].0, "COMMIT");
        }
    }

    #[test]
    fn dropped_flush_after_applied_write_blocks_commit_and_replay() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for operation in [
            "insert",
            "update",
            "delete",
            "child_cascade",
            "composite_child_cascade",
            "composite_link_cascade",
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                match operation {
                    "insert" => {
                        session.add(&retry_team(3));
                    }
                    "update" => {
                        let mut row =
                            unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
                        row.name = "Changed".into();
                        session.mark_dirty(&row);
                    }
                    "delete" => {
                        let row = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
                        session.delete(&row);
                    }
                    "child_cascade" => {
                        let row = unwrap_outcome(session.get::<TeamWithHeroes>(&cx, 1_i64).await)
                            .unwrap();
                        session.delete(&row);
                    }
                    "composite_child_cascade" => {
                        let row = TeamComposite {
                            id1: Some(1),
                            id2: Some(2),
                        };
                        session.add(&row);
                        unwrap_outcome(session.commit(&cx).await);
                        session.delete(&row);
                    }
                    _ => {
                        let row = MmParentComposite {
                            id1: 1,
                            id2: 2,
                            children: sqlmodel_core::RelatedMany::with_link_table(
                                sqlmodel_core::LinkTableInfo::composite(
                                    "mm_link",
                                    &["parent_id1", "parent_id2"],
                                    &["child_id1", "child_id2"],
                                ),
                            ),
                        };
                        session.add(&row);
                        unwrap_outcome(session.commit(&cx).await);
                        session.delete(&row);
                    }
                }
                unwrap_outcome(session.begin(&cx).await);
            });
            {
                let mut guard = state.lock().unwrap();
                guard.execute_calls = 0;
                guard.executed.clear();
                // The command has taken effect, but the caller never receives
                // its result. This differs from a pre-dispatch suspension.
                guard.stall_after_execute_at = Some(1);
            }
            drop_pending_flush(&mut session, &cx);
            assert!(session.rollback_required, "{operation}");
            let attempted = state.lock().unwrap().executed.clone();
            assert_eq!(attempted.len(), 1, "{operation}");
            let expected = match operation {
                "insert" => "INSERT INTO \"teams\"",
                "update" => "UPDATE \"teams\"",
                "delete" => "DELETE FROM \"teams\"",
                "child_cascade" => "DELETE FROM \"heroes\"",
                "composite_child_cascade" => "DELETE FROM \"heroes_composite\"",
                _ => "DELETE FROM \"mm_link\"",
            };
            assert!(
                attempted[0].0.starts_with(expected),
                "{operation}: {attempted:?}"
            );
            state.lock().unwrap().stall_after_execute_at = None;
            rt.block_on(async {
                assert_retry_recovery_error(&session.flush(&cx).await);
                assert_retry_recovery_error(&session.commit(&cx).await);
                assert_eq!(state.lock().unwrap().execute_calls, 1, "{operation}");
                unwrap_outcome(session.rollback(&cx).await);
                assert!(!session.rollback_required);
                session.add(&retry_team(99));
                unwrap_outcome(session.commit(&cx).await);
            });
            let statements = state.lock().unwrap().executed.clone();
            assert_eq!(statements.len(), 5, "{operation}");
            assert_eq!(statements[1].0, "ROLLBACK");
            assert_eq!(statements[2].0, "BEGIN");
            assert!(statements[3].0.starts_with("INSERT INTO \"teams\""));
            assert_eq!(statements[4].0, "COMMIT");
        }
    }

    #[test]
    #[allow(clippy::result_large_err)] // Event callbacks use the public unboxed Error type.
    fn after_flush_failure_keeps_acknowledged_writes_blocked_until_rollback() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let callbacks = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&callbacks);
        session.on_after_flush(move || {
            if observed.fetch_add(1, Ordering::Relaxed) == 0 {
                Err(Error::Timeout)
            } else {
                Ok(())
            }
        });
        session.add(&retry_team(3));
        rt.block_on(async {
            assert!(matches!(
                session.flush(&cx).await,
                Outcome::Err(Error::Timeout)
            ));
            assert_eq!(
                session.pending_new_count(),
                0,
                "the INSERT was acknowledged"
            );
            assert_retry_recovery_error(&session.flush(&cx).await);
            assert_retry_recovery_error(&session.commit(&cx).await);
            assert_eq!(callbacks.load(Ordering::Relaxed), 1);
            assert_eq!(state.lock().unwrap().execute_calls, 2);
            unwrap_outcome(session.rollback(&cx).await);
            assert_eq!(session.tracked_count(), 0);
            session.add(&retry_team(3));
            unwrap_outcome(session.commit(&cx).await);
        });
        let statements: Vec<_> = state
            .lock()
            .unwrap()
            .executed
            .iter()
            .map(|(sql, _)| sql.split_whitespace().next().unwrap().to_string())
            .collect();
        assert_eq!(
            statements,
            ["BEGIN", "INSERT", "ROLLBACK", "BEGIN", "INSERT", "COMMIT"]
        );
        assert_eq!(callbacks.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn dropped_flush_recovers_reference_moves_and_their_new_parent_chain() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for checkpoint in 1..=4 {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let parent = DependencyRow::<3> {
                id: 1,
                parent_id: None,
            };
            let mut child = DependencyRow::<3> {
                id: 2,
                parent_id: Some(1),
            };
            let parent_key = session.add(&parent);
            let child_key = session.add(&child);
            runtime.block_on(async {
                unwrap_outcome(session.commit(&cx).await);
                unwrap_outcome(session.begin(&cx).await);
            });
            child.parent_id = Some(3);
            session.mark_dirty(&child);
            session.delete(&parent);
            let destination = session.add(&DependencyRow::<3> {
                id: 3,
                parent_id: Some(4),
            });
            let ancestor = session.add(&DependencyRow::<3> {
                id: 4,
                parent_id: None,
            });
            {
                let mut recorded = state.lock().unwrap();
                recorded.execute_calls = 0;
                recorded.executed.clear();
                recorded.stall_after_execute_at = Some(checkpoint);
            }
            drop_pending_flush(&mut session, &cx);
            assert!(session.rollback_required);
            let statements = state.lock().unwrap().executed.clone();
            assert_eq!(statements.len(), checkpoint);
            let operations: Vec<_> = statements
                .iter()
                .map(|(sql, _)| sql.split_whitespace().next().unwrap())
                .collect();
            assert_eq!(
                operations,
                ["INSERT", "INSERT", "UPDATE", "DELETE"][..checkpoint]
            );
            assert_eq!(statements[0].1[0], Value::BigInt(4));
            if checkpoint > 1 {
                assert_eq!(statements[1].1[0], Value::BigInt(3));
            }
            state.lock().unwrap().stall_after_execute_at = None;
            runtime.block_on(async {
                assert_retry_recovery_error(&session.flush(&cx).await);
                assert_retry_recovery_error(&session.commit(&cx).await);
                unwrap_outcome(session.rollback(&cx).await);
            });
            assert!(session.tracked::<DependencyRow<3>>(&parent_key).is_some());
            assert!(session.tracked::<DependencyRow<3>>(&child_key).is_some());
            assert!(session.tracked::<DependencyRow<3>>(&destination).is_none());
            assert!(session.tracked::<DependencyRow<3>>(&ancestor).is_none());
            assert_eq!(session.pending_new_count(), 0);
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(session.pending_delete_count(), 0);
        }
    }

    #[test]
    fn session_flush_orders_foreign_key_rows_and_delete_snapshots() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let root = DependencyRow::<0> {
            id: 1,
            parent_id: None,
        };
        let mut branch = DependencyRow::<1> {
            id: 2,
            parent_id: Some(1),
        };
        let leaf = DependencyRow::<2> {
            id: 3,
            parent_id: Some(2),
        };
        session.add(&leaf);
        session.add(&branch);
        session.add(&root);

        rt.block_on(async {
            unwrap_outcome(session.flush(&cx).await);
            let inserts: Vec<_> = state
                .lock()
                .unwrap()
                .executed
                .iter()
                .filter(|(sql, _)| sql.starts_with("INSERT"))
                .map(|(_, params)| params[0].as_i64().unwrap())
                .collect();
            assert_eq!(inserts, [1, 2, 3]);

            // The database still refers to root 1. The pending edit is withdrawn
            // by delete(), so ordering must use the previous stored snapshot.
            branch.parent_id = None;
            session.mark_dirty(&branch);
            session.delete(&root);
            session.delete(&branch);
            session.delete(&leaf);
            unwrap_outcome(session.flush(&cx).await);
            let deletes: Vec<_> = state
                .lock()
                .unwrap()
                .executed
                .iter()
                .filter(|(sql, _)| sql.starts_with("DELETE"))
                .map(|(_, params)| params[0].as_i64().unwrap())
                .collect();
            assert_eq!(deletes, [3, 2, 1]);
            assert_eq!(session.tracked_count(), 0);
        });
    }

    #[test]
    fn session_flush_orders_self_references_without_rejecting_null_or_same_row_links() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        for row in [
            DependencyRow::<3> {
                id: 3,
                parent_id: Some(2),
            },
            DependencyRow::<3> {
                id: 1,
                parent_id: None,
            },
            DependencyRow::<3> {
                id: 2,
                parent_id: Some(1),
            },
            DependencyRow::<3> {
                id: 4,
                parent_id: Some(4),
            },
        ] {
            session.add(&row);
        }
        rt.block_on(async { unwrap_outcome(session.flush(&cx).await) });
        let inserts: Vec<_> = state
            .lock()
            .unwrap()
            .executed
            .iter()
            .filter(|(sql, _)| sql.starts_with("INSERT"))
            .map(|(_, params)| params[0].as_i64().unwrap())
            .collect();
        assert_eq!(inserts, [1, 2, 3, 4]);
    }

    #[test]
    fn session_flush_preserves_the_entire_caller_order_for_deferred_cycles() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let first = DependencyRow::<3> {
            id: 2,
            parent_id: Some(3),
        };
        let independent = DependencyRow::<0> {
            id: 10,
            parent_id: None,
        };
        let second = DependencyRow::<3> {
            id: 3,
            parent_id: Some(2),
        };
        let keys = vec![
            session.add(&first),
            session.add(&independent),
            session.add(&second),
        ];

        rt.block_on(async {
            assert_eq!(
                session
                    .ordered_pending(&session.pending_new, ObjectState::New, &HashMap::new())
                    .unwrap(),
                keys
            );
            assert_eq!(session.pending_new, keys);
            unwrap_outcome(session.commit(&cx).await);
            let inserts: Vec<_> = state
                .lock()
                .unwrap()
                .executed
                .iter()
                .filter(|(sql, _)| sql.starts_with("INSERT"))
                .map(|(_, params)| params[0].as_i64().unwrap())
                .collect();
            assert_eq!(inserts, [2, 10, 3]);

            session.delete(&first);
            session.delete(&independent);
            session.delete(&second);
            assert_eq!(
                session
                    .ordered_pending(
                        &session.pending_delete,
                        ObjectState::Deleted,
                        &HashMap::new()
                    )
                    .unwrap(),
                keys
            );
            assert_eq!(session.pending_delete, keys);
            unwrap_outcome(session.commit(&cx).await);
            let deletes: Vec<_> = state
                .lock()
                .unwrap()
                .executed
                .iter()
                .filter(|(sql, _)| sql.starts_with("DELETE"))
                .map(|(_, params)| params[0].as_i64().unwrap())
                .collect();
            assert_eq!(deletes, [2, 10, 3]);
        });
        assert_eq!(session.pending_new_count(), 0);
        assert_eq!(session.pending_delete_count(), 0);
    }

    #[test]
    fn session_flush_allows_database_managed_delete_cycles() {
        fn exercise<const LEVEL: u8>() {
            let rt = RuntimeBuilder::current_thread().build().expect("runtime");
            let cx = Cx::for_testing();
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                for (id, parent) in [(1_i64, 2_i32), (2_i64, 1_i32)] {
                    state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                        vec!["id".to_string(), "parent_id".to_string()],
                        vec![Value::BigInt(id), Value::Int(parent)],
                    )]));
                    let row = unwrap_outcome(session.get::<DependencyRow<LEVEL>>(&cx, id).await)
                        .expect("existing cyclic row");
                    session.delete(&row);
                }
                unwrap_outcome(session.flush(&cx).await);
            });
            assert_eq!(session.pending_delete_count(), 0);
            assert_eq!(session.tracked_count(), 0);
            assert_eq!(
                state
                    .lock()
                    .unwrap()
                    .executed
                    .iter()
                    .filter(|(sql, _)| sql.starts_with("DELETE"))
                    .count(),
                2
            );
        }
        exercise::<4>(); // ON DELETE CASCADE
        exercise::<5>(); // ON DELETE SET NULL
    }

    #[test]
    fn dropped_ordered_flush_retains_only_unacknowledged_dependency_rows() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState {
            // BEGIN and root INSERT succeed; branch INSERT suspends.
            stall_execute_at: Some(3),
            ..MockState::default()
        }));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let leaf = DependencyRow::<2> {
            id: 3,
            parent_id: Some(2),
        };
        let branch = DependencyRow::<1> {
            id: 2,
            parent_id: Some(1),
        };
        let root = DependencyRow::<0> {
            id: 1,
            parent_id: None,
        };
        session.add(&leaf);
        session.add(&branch);
        session.add(&root);
        drop_pending_flush(&mut session, &cx);
        assert_eq!(session.pending_new_count(), 2);
        state.lock().unwrap().stall_execute_at = None;
        assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
        rt.block_on(async { unwrap_outcome(session.rollback(&cx).await) });
        assert_eq!(session.tracked_count(), 0);
        state.lock().unwrap().executed.clear();
        session.add(&leaf);
        session.add(&branch);
        session.add(&root);
        rt.block_on(async { unwrap_outcome(session.flush(&cx).await) });
        let inserts: Vec<_> = state
            .lock()
            .unwrap()
            .executed
            .iter()
            .filter(|(sql, _)| sql.starts_with("INSERT"))
            .map(|(_, params)| params[0].as_i64().unwrap())
            .collect();
        assert_eq!(inserts, [1, 2, 3]);
        assert_eq!(session.pending_new_count(), 0);
    }
    #[test]
    fn failed_generated_insert_keeps_prefix_and_blocks_replay_until_rollback() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState {
            query_outcomes: [
                Outcome::Ok(vec![Row::new(vec!["id".into()], vec![1_i64.into()])]),
                Outcome::Ok(vec![Row::new(
                    vec!["__sqlmodel_inserted".into()],
                    vec![1_i64.into()],
                )]),
                Outcome::Err(Error::Custom("second INSERT failed".to_string())),
            ]
            .into(),
            ..MockState::default()
        }));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let first = session.add(&GeneratedTeam::new("First"));
        let second = session.add(&GeneratedTeam::new("Second"));
        rt.block_on(async {
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
            assert_eq!(
                session.tracked::<GeneratedTeam>(&first).unwrap().id,
                Some(1)
            );
            assert_eq!(session.tracked::<GeneratedTeam>(&second).unwrap().id, None);
            assert_eq!(session.pending_new_count(), 1);
            assert!(session.rollback_required);
            assert!(matches!(
                session.flush(&cx).await,
                Outcome::Err(Error::Transaction(error))
                    if error.kind == TransactionErrorKind::RollbackRequired
            ));
            assert_eq!(state.lock().unwrap().query_calls, 3);
            unwrap_outcome(session.rollback(&cx).await);
            assert!(session.tracked::<GeneratedTeam>(&first).is_none());
            assert!(session.tracked::<GeneratedTeam>(&second).is_none());
            assert_eq!(session.tracked_count(), 0);
        });
    }

    #[test]
    fn generated_key_overflow_requires_rollback_without_mutating_model() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState {
            query_outcome: Some(Outcome::Ok(vec![Row::new(
                vec!["id".into()],
                vec![(i64::from(i32::MAX) + 1).into()],
            )])),
            ..MockState::default()
        }));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let original = GeneratedTeam::new("Overflow");
        let key = session.add(&original);
        rt.block_on(async {
            assert!(matches!(
                session.flush(&cx).await,
                Outcome::Err(Error::Type(_))
            ));
            assert_eq!(session.tracked::<GeneratedTeam>(&key), Some(original));
            assert!(session.rollback_required);
            assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
            assert_eq!(state.lock().unwrap().query_calls, 1);
            unwrap_outcome(session.rollback(&cx).await);
            assert!(session.tracked::<GeneratedTeam>(&key).is_none());
        });
    }

    #[test]
    fn dropped_generated_insert_retains_tokens_and_requires_rollback() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState {
            query_outcomes: [
                Outcome::Ok(vec![Row::new(vec!["id".into()], vec![1_i64.into()])]),
                Outcome::Ok(vec![Row::new(
                    vec!["__sqlmodel_inserted".into()],
                    vec![1_i64.into()],
                )]),
            ]
            .into(),
            stall_query: true,
            ..MockState::default()
        }));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let first = session.add(&GeneratedTeam::new("First"));
        let second = session.add(&GeneratedTeam::new("Second"));
        drop_pending_flush(&mut session, &cx);
        assert_eq!(
            session.tracked::<GeneratedTeam>(&first).unwrap().id,
            Some(1)
        );
        assert_eq!(session.tracked::<GeneratedTeam>(&second).unwrap().id, None);
        assert!(session.rollback_required);
        assert_eq!(session.pending_new_count(), 1);
        state.lock().unwrap().stall_query = false;
        rt.block_on(async {
            assert!(matches!(session.flush(&cx).await, Outcome::Err(_)));
            assert_eq!(state.lock().unwrap().query_calls, 3);
            unwrap_outcome(session.rollback(&cx).await);
        });
        assert!(session.tracked::<GeneratedTeam>(&first).is_none());
        assert!(session.tracked::<GeneratedTeam>(&second).is_none());
    }

    #[test]
    fn interrupted_refresh_preserves_insertion_token_and_pending_edits() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let key = session.add(&GeneratedTeam::new("Original"));
        let mut edited = rt.block_on(async {
            unwrap_outcome(session.flush(&cx).await);
            session.tracked::<GeneratedTeam>(&key).unwrap()
        });
        edited.name = "Pending change".to_string();
        session.mark_dirty(&edited);

        for failure in [
            Outcome::Err(Error::Custom("refresh failed".to_string())),
            Outcome::Cancelled(CancelReason::user("refresh cancelled")),
        ] {
            state.lock().unwrap().query_outcome = Some(failure);
            rt.block_on(async {
                assert!(!session.refresh(&cx, &edited).await.is_ok());
            });
            assert_eq!(session.tracked::<GeneratedTeam>(&key), Some(edited.clone()));
            assert_eq!(session.pending_dirty_count(), 1);
        }

        state.lock().unwrap().stall_query = true;
        let mut refresh = Box::pin(session.refresh(&cx, &edited));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(refresh.as_mut().poll(&mut context).is_pending());
        drop(refresh);
        assert_eq!(session.tracked::<GeneratedTeam>(&key), Some(edited.clone()));
        assert_eq!(session.pending_dirty_count(), 1);

        state.lock().unwrap().stall_query = false;
        let refreshed = rt.block_on(async {
            unwrap_outcome(session.refresh(&cx, &edited).await).expect("refreshed model")
        });
        assert_eq!(refreshed.name, "Avengers");
        assert_eq!(
            session.tracked::<GeneratedTeam>(&key),
            Some(refreshed.clone())
        );
        assert_eq!(session.pending_dirty_count(), 0);

        state.lock().unwrap().query_outcome = Some(Outcome::Ok(Vec::new()));
        rt.block_on(async {
            assert!(unwrap_outcome(session.refresh(&cx, &refreshed).await).is_none());
        });
        assert!(session.tracked::<GeneratedTeam>(&key).is_none());
    }

    fn suspend_execute_after(state: &Mutex<MockState>, completed: usize) {
        let mut guard = state.lock().expect("lock poisoned");
        guard.executed.clear();
        guard.execute_calls = 0;
        guard.stall_execute_at = Some(completed + 1);
    }

    fn drop_pending_flush(session: &mut Session<MockConnection>, cx: &Cx) {
        let mut flush = Box::pin(session.flush(cx));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(flush.as_mut().poll(&mut context).is_pending());
        // This drops the actual future, not just a Pin reference to it.
        drop(flush);
    }

    #[allow(clippy::result_large_err)] // Event callbacks use the public unboxed Error type.
    fn count_completed_flushes(session: &mut Session<MockConnection>) -> Arc<Mutex<usize>> {
        let count = Arc::new(Mutex::new(0));
        let observed = Arc::clone(&count);
        session.on_after_flush(move || {
            *observed.lock().expect("lock poisoned") += 1;
            Ok(())
        });
        count
    }

    #[test]
    fn dropped_flush_keeps_insert_progress_until_rollback_before_replay() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);

        for completed in [1, 0, 2] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let teams: Vec<_> = (1..=3)
                .map(|id| Team {
                    id: Some(id),
                    name: format!("Team {id}"),
                })
                .collect();
            session.add_all(&teams);
            rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
            let flushes = count_completed_flushes(&mut session);
            suspend_execute_after(&state, completed);

            drop_pending_flush(&mut session, &cx);

            assert_eq!(*flushes.lock().unwrap(), 0);
            assert_eq!(state.lock().unwrap().executed.len(), completed);
            for team in &teams[completed..] {
                assert_eq!(session.object_state(team), Some(ObjectState::New));
                assert!(
                    session.pending_new.contains(&ObjectKey::from_model(team)),
                    "dropping a flush lost an unfinished INSERT after {completed} acknowledgements"
                );
            }
            for team in &teams[..completed] {
                assert_eq!(session.object_state(team), Some(ObjectState::Persistent));
            }

            state.lock().unwrap().stall_execute_at = None;
            assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
            rt.block_on(async { unwrap_outcome(session.rollback(&cx).await) });
            assert_eq!(session.tracked_count(), 0);
            session.add_all(&teams);
            rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
            state.lock().unwrap().executed.clear();
            rt.block_on(async { unwrap_outcome(session.flush(&cx).await) });
            assert_eq!(session.pending_new_count(), 0);
            assert_eq!(*flushes.lock().unwrap(), 1);
            let recorded = state.lock().unwrap().executed.clone();
            assert_eq!(
                recorded.len(),
                teams.len(),
                "replay after rollback inserts the complete original batch once"
            );
            for (index, (sql, params)) in recorded.iter().enumerate() {
                assert!(sql.starts_with("INSERT INTO"));
                assert_eq!(
                    params,
                    &teams[index]
                        .to_row()
                        .into_iter()
                        .map(|(_, v)| v)
                        .collect::<Vec<_>>()
                );
            }

            // The completed prefix remains part of this transaction: a later
            // rollback must forget every inserted object, including that prefix.
            rt.block_on(async { unwrap_outcome(session.rollback(&cx).await) });
            assert_eq!(session.tracked_count(), 0);
        }
    }

    #[test]
    fn dropped_flush_keeps_update_progress_until_rollback_restores_snapshots() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);

        for completed in [1, 0, 2] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let mut teams: Vec<_> = (1..=3)
                .map(|id| Team {
                    id: Some(id),
                    name: format!("Team {id}"),
                })
                .collect();
            session.add_all(&teams);
            rt.block_on(async { unwrap_outcome(session.commit(&cx).await) });
            for team in &mut teams {
                team.name.push_str(" renamed");
                session.mark_dirty(team);
            }
            rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
            let flushes = count_completed_flushes(&mut session);
            suspend_execute_after(&state, completed);

            drop_pending_flush(&mut session, &cx);

            assert_eq!(*flushes.lock().unwrap(), 0);
            assert_eq!(state.lock().unwrap().executed.len(), completed);
            for team in &teams[completed..] {
                assert!(session.is_modified(team));
                assert!(
                    session.pending_dirty.contains(&ObjectKey::from_model(team)),
                    "dropping a flush lost an unfinished UPDATE after {completed} acknowledgements"
                );
            }
            for team in &teams[..completed] {
                assert!(session.modified_attributes(team).is_empty());
            }

            state.lock().unwrap().stall_execute_at = None;
            assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
            rt.block_on(async { unwrap_outcome(session.rollback(&cx).await) });
            for team in &teams {
                assert_eq!(session.object_state(team), Some(ObjectState::Expired));
                session.mark_dirty(team);
            }
            rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
            state.lock().unwrap().executed.clear();
            rt.block_on(async { unwrap_outcome(session.flush(&cx).await) });
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(*flushes.lock().unwrap(), 1);
            let recorded = state.lock().unwrap().executed.clone();
            assert_eq!(
                recorded.len(),
                teams.len(),
                "rollback restores every snapshot so each requested UPDATE can run once"
            );
            for (index, (sql, params)) in recorded.iter().enumerate() {
                assert!(sql.starts_with("UPDATE"));
                assert_eq!(
                    params,
                    &vec![
                        Value::Text(teams[index].name.clone()),
                        Value::BigInt(teams[index].id.unwrap())
                    ]
                );
                assert!(!session.is_modified(&teams[index]));
            }
        }
    }

    #[test]
    fn dropped_flush_keeps_delete_progress_until_rollback_restores_identities() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);

        for completed in [1, 0, 2] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let teams: Vec<_> = (1..=3)
                .map(|id| Team {
                    id: Some(id),
                    name: format!("Team {id}"),
                })
                .collect();
            session.add_all(&teams);
            rt.block_on(async { unwrap_outcome(session.commit(&cx).await) });
            for team in &teams {
                session.delete(team);
            }
            rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
            let flushes = count_completed_flushes(&mut session);
            suspend_execute_after(&state, completed);

            drop_pending_flush(&mut session, &cx);

            assert_eq!(*flushes.lock().unwrap(), 0);
            assert_eq!(state.lock().unwrap().executed.len(), completed);
            for team in &teams[completed..] {
                assert_eq!(session.object_state(team), Some(ObjectState::Deleted));
                assert!(
                    session
                        .pending_delete
                        .contains(&ObjectKey::from_model(team)),
                    "dropping a flush lost an unfinished DELETE after {completed} acknowledgements"
                );
            }

            state.lock().unwrap().stall_execute_at = None;
            assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
            rt.block_on(async { unwrap_outcome(session.rollback(&cx).await) });
            for team in &teams {
                assert_eq!(session.object_state(team), Some(ObjectState::Expired));
                session.delete(team);
            }
            rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
            {
                let mut guard = state.lock().unwrap();
                guard.executed.clear();
                guard.query_outcomes = teams
                    .iter()
                    .map(|team| {
                        Outcome::Ok(vec![Row::new(
                            vec!["id".into(), "name".into()],
                            vec![
                                Value::BigInt(team.id.unwrap()),
                                Value::Text(team.name.clone()),
                            ],
                        )])
                    })
                    .collect();
            }
            rt.block_on(async { unwrap_outcome(session.flush(&cx).await) });
            assert_eq!(session.pending_delete_count(), 0);
            assert_eq!(session.tracked_count(), 0);
            assert_eq!(*flushes.lock().unwrap(), 1);
            let recorded = state.lock().unwrap().executed.clone();
            assert_eq!(
                recorded.len(),
                teams.len(),
                "rollback restores deleted identities before replaying the complete batch"
            );
            for (index, (sql, params)) in recorded.iter().enumerate() {
                assert!(sql.starts_with("DELETE FROM"));
                assert_eq!(params, &teams[index].primary_key_value());
            }
        }
    }

    #[test]
    fn dropped_flush_keeps_parent_after_acknowledged_cascade() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let parent = rt.block_on(async {
            let parent = unwrap_outcome(session.get::<TeamWithHeroes>(&cx, 1_i64).await)
                .expect("tracked parent");
            let mut parents = vec![parent.clone()];
            let loaded = unwrap_outcome(
                session
                    .load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
                        &cx,
                        &mut parents,
                        |team| &mut team.heroes,
                        |team| team.id.map_or(Value::Null, Value::BigInt),
                    )
                    .await,
            );
            assert_eq!(loaded, 2);
            unwrap_outcome(session.begin(&cx).await);
            parent
        });
        let children = [101, 102, 103].map(|id| HeroChild {
            id: Some(id),
            team_id: 1,
        });
        session.mark_dirty(&children[0]);
        session.delete(&children[1]);
        session.add(&children[2]);
        session.delete(&parent);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.pending_new_count(), 1);
        assert_eq!(session.pending_delete_count(), 2);
        let flushes = count_completed_flushes(&mut session);
        // The child DELETE completes; the parent DELETE suspends before any
        // effect. No clock or scheduler race chooses this boundary.
        suspend_execute_after(&state, 1);

        drop_pending_flush(&mut session, &cx);

        assert_eq!(*flushes.lock().unwrap(), 0);
        assert_eq!(session.object_state(&parent), Some(ObjectState::Deleted));
        assert!(
            session
                .pending_delete
                .contains(&ObjectKey::from_model(&parent)),
            "an acknowledged child cascade must not lose the unfinished parent DELETE"
        );
        for child in &children {
            assert_eq!(session.object_state(child), None);
        }
        assert_eq!(session.pending_new_count(), 0);
        assert_eq!(session.pending_dirty_count(), 0);

        state.lock().unwrap().stall_execute_at = None;
        assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
        rt.block_on(async { unwrap_outcome(session.rollback(&cx).await) });
        assert_eq!(session.object_state(&parent), Some(ObjectState::Expired));
        for child in &children[..2] {
            assert_eq!(session.object_state(child), Some(ObjectState::Expired));
        }
        assert_eq!(session.object_state(&children[2]), None);
        session.delete(&parent);
        rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
        state.lock().unwrap().executed.clear();
        rt.block_on(async { unwrap_outcome(session.flush(&cx).await) });
        assert_eq!(session.pending_delete_count(), 0);
        assert_eq!(session.tracked_count(), 0);
        assert_eq!(*flushes.lock().unwrap(), 1);
        let recorded = state.lock().unwrap().executed.clone();
        // After acknowledged rollback, replan the parent's cascade from its
        // restored identity. The previously pending child must not be inserted.
        assert!(recorded[0].0.starts_with("DELETE FROM \"heroes\""));
        assert!(
            recorded
                .last()
                .unwrap()
                .0
                .starts_with("DELETE FROM \"teams\"")
        );
        assert!(
            recorded[..recorded.len() - 1]
                .iter()
                .all(|(sql, _)| sql.starts_with("DELETE FROM \"heroes\""))
        );
    }

    #[test]
    fn failed_ordinary_flush_writes_require_recovery_for_every_outcome() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for operation in ["insert", "update", "delete"] {
            for terminal in [
                RetryTerminal::Error,
                RetryTerminal::Cancelled,
                RetryTerminal::Panicked,
            ] {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
                rt.block_on(async {
                    let durable = Team {
                        id: Some(1),
                        name: "Durable".into(),
                    };
                    session.add(&durable);
                    unwrap_outcome(session.commit(&cx).await);
                    let changed = Team {
                        id: Some(1),
                        name: "Updated".into(),
                    };
                    match operation {
                        "insert" => {
                            session.add(&Team {
                                id: Some(2),
                                name: "New".into(),
                            });
                        }
                        "update" => session.mark_dirty(&changed),
                        _ => session.delete(&durable),
                    }
                    unwrap_outcome(session.begin(&cx).await);
                    state
                        .lock()
                        .unwrap()
                        .execute_outcomes
                        .push_back(retry_terminal(terminal, "flush write interrupted"));
                    assert_retry_terminal(
                        session.flush(&cx).await,
                        terminal,
                        "flush write interrupted",
                    );
                    let calls = state.lock().unwrap().execute_calls;
                    assert_retry_recovery_error(&session.flush(&cx).await);
                    assert_retry_recovery_error(&session.commit(&cx).await);
                    assert_eq!(state.lock().unwrap().execute_calls, calls);
                    unwrap_outcome(session.rollback(&cx).await);
                    session.add(&durable);
                    assert_eq!(session.pending_new_count(), 0, "{operation}: {terminal:?}");
                    assert_eq!(
                        session.pending_dirty_count(),
                        0,
                        "{operation}: {terminal:?}"
                    );
                });
            }
        }
    }

    #[test]
    fn lazy_batch_select_preserves_tuples_and_ordered_bindings_in_every_dialect() {
        let keys = [
            Value::Array(vec![Value::BigInt(7), Value::Int(11)]),
            Value::Array(vec![Value::SmallInt(8), Value::BigInt(11)]),
        ];
        for (dialect, expected) in [
            (
                sqlmodel_core::Dialect::Postgres,
                "SELECT * FROM \"tenant\".\"order\" WHERE (\"tenant_id\" = $1 AND \"select\" = $2) OR (\"tenant_id\" = $3 AND \"select\" = $4)",
            ),
            (
                sqlmodel_core::Dialect::Sqlite,
                "SELECT * FROM \"tenant\".\"order\" WHERE (\"tenant_id\" = ?1 AND \"select\" = ?2) OR (\"tenant_id\" = ?3 AND \"select\" = ?4)",
            ),
            (
                sqlmodel_core::Dialect::Mysql,
                "SELECT * FROM `tenant`.`order` WHERE (`tenant_id` = ? AND `select` = ?) OR (`tenant_id` = ? AND `select` = ?)",
            ),
        ] {
            let (sql, params) =
                build_lazy_batch_select(dialect, "tenant.order", &["tenant_id", "select"], &keys)
                    .expect("complete tuple query");
            assert_eq!(sql, expected);
            assert_eq!(
                params,
                [
                    Value::BigInt(7),
                    Value::Int(11),
                    Value::SmallInt(8),
                    Value::BigInt(11)
                ]
            );

            let arrays = [keys[0].clone(), keys[1].clone()];
            let (sql, params) = build_lazy_batch_select(dialect, "arrays", &["id"], &arrays)
                .expect("a single array-typed key");
            assert_eq!(params, arrays);
            assert!(sql.contains(" IN ("));
            assert!(!sql.contains(" OR ") && !sql.contains(" AND "));
            assert_eq!(
                sql,
                format!(
                    "SELECT * FROM {} WHERE {} IN ({}, {})",
                    dialect.quote_table("arrays"),
                    dialect.quote_identifier("id"),
                    dialect.placeholder(1),
                    dialect.placeholder(2)
                )
            );
        }
    }

    #[test]
    fn lazy_batch_select_rejects_incomplete_composite_keys() {
        let dialect = sqlmodel_core::Dialect::Postgres;
        let good = Value::Array(vec![Value::BigInt(7), Value::BigInt(11)]);
        for invalid in [
            Value::BigInt(7),
            Value::Array(Vec::new()),
            Value::Array(vec![Value::BigInt(7)]),
            Value::Array(vec![Value::BigInt(7), Value::BigInt(11), Value::BigInt(19)]),
            Value::Array(vec![Value::BigInt(7), Value::Null]),
            Value::Array(vec![Value::Default, Value::BigInt(11)]),
        ] {
            assert!(
                build_lazy_batch_select(
                    dialect,
                    "targets",
                    &["tenant", "id"],
                    &[good.clone(), invalid]
                )
                .is_err(),
                "a valid prefix must not hide an invalid tuple"
            );
        }
        assert!(build_lazy_batch_select(dialect, "targets", &[], &[good]).is_err());
        assert!(build_lazy_batch_select(dialect, "targets", &["tenant", "id"], &[]).is_err());
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct InheritedBatchTarget<const JOINED: bool> {
        id: i64,
        team_id: i64,
        detail: String,
    }

    fn inherited_batch_parent_fields() -> &'static [sqlmodel_core::FieldInfo] {
        use sqlmodel_core::{FieldInfo, SqlType};
        static FIELDS: &[FieldInfo] = &[
            FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
            FieldInfo::new("team_id", "team_id", SqlType::BigInt),
        ];
        FIELDS
    }

    impl<const JOINED: bool> Model for InheritedBatchTarget<JOINED> {
        const TABLE_NAME: &'static str = "inherited_children";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const INHERITANCE: sqlmodel_core::InheritanceInfo = if JOINED {
            sqlmodel_core::InheritanceInfo {
                strategy: sqlmodel_core::InheritanceStrategy::Joined,
                parent: Some("inherited_parents"),
                parent_fields_fn: Some(inherited_batch_parent_fields),
                discriminator_column: None,
                discriminator_value: None,
            }
        } else {
            sqlmodel_core::InheritanceInfo::single_table()
                .with_discriminator_column("kind")
                .with_discriminator_value("wanted")
        };

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            use sqlmodel_core::{FieldInfo, SqlType};
            if JOINED {
                static FIELDS: &[FieldInfo] = &[
                    FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                    FieldInfo::new("detail", "detail", SqlType::Text),
                ];
                FIELDS
            } else {
                static FIELDS: &[FieldInfo] = &[
                    FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                    FieldInfo::new("team_id", "team_id", SqlType::BigInt),
                    FieldInfo::new("detail", "detail", SqlType::Text),
                ];
                FIELDS
            }
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            let mut row = vec![
                ("id", Value::BigInt(self.id)),
                ("detail", Value::Text(self.detail.clone())),
            ];
            if !JOINED {
                row.push(("team_id", Value::BigInt(self.team_id)));
                row.push(("kind", Value::Text("wanted".into())));
            }
            row
        }

        fn from_row(row: &Row) -> Result<Self, Error> {
            Ok(if JOINED {
                Self {
                    id: row.get_named("inherited_children__id")?,
                    team_id: row.get_named("inherited_parents__team_id")?,
                    detail: row.get_named("inherited_children__detail")?,
                }
            } else {
                Self {
                    id: row.get_named("id")?,
                    team_id: row.get_named("team_id")?,
                    detail: row.get_named("detail")?,
                }
            })
        }

        fn joined_parent_row(&self) -> Option<ModelRow> {
            JOINED.then(|| {
                vec![
                    ("id", Value::BigInt(self.id)),
                    ("team_id", Value::BigInt(self.team_id)),
                ]
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::BigInt(self.id)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn inherited_relationship_queries_keep_base_fields_and_subtype_bindings() {
        for dialect in [
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Mysql,
            sqlmodel_core::Dialect::Sqlite,
        ] {
            let joined =
                InheritedRelationshipSource::for_model::<InheritedBatchTarget<true>>(dialect)
                    .unwrap()
                    .unwrap();
            let keys = [Value::BigInt(7), Value::BigInt(8)];
            let (sql, params) = joined
                .batch_select(
                    dialect,
                    "inherited_children",
                    &["team_id"],
                    &keys,
                    &["__parent_pk".into()],
                )
                .unwrap();
            assert_eq!(params, keys);
            assert!(
                sql.contains(&format!(
                    "INNER JOIN {}",
                    dialect.quote_table("inherited_parents")
                )),
                "{sql}"
            );
            assert!(
                sql.contains(&format!(
                    "{}.{} IN ({}, {})",
                    dialect.quote_identifier("__sqlmodel_related"),
                    dialect.quote_identifier("inherited_parents__team_id"),
                    dialect.placeholder(1),
                    dialect.placeholder(2)
                )),
                "{sql}"
            );
            for name in [
                "inherited_children__id",
                "inherited_children__detail",
                "inherited_parents__id",
                "inherited_parents__team_id",
            ] {
                assert!(sql.contains(&dialect.quote_identifier(name)), "{sql}");
            }
            assert!(joined.column("missing").is_err());

            let single =
                InheritedRelationshipSource::for_model::<InheritedBatchTarget<false>>(dialect)
                    .unwrap()
                    .unwrap();
            let (sql, params) = single
                .batch_select(dialect, "inherited_children", &["id"], &keys, &[])
                .unwrap();
            assert_eq!(
                params,
                [
                    Value::Text("wanted".into()),
                    Value::BigInt(7),
                    Value::BigInt(8)
                ]
            );
            assert!(
                sql.contains(&format!(
                    "{}.{} = {}",
                    dialect.quote_table("inherited_children"),
                    dialect.quote_identifier("kind"),
                    dialect.placeholder(1)
                )),
                "{sql}"
            );
            assert!(
                sql.ends_with(&format!(
                    "{}.{} IN ({}, {})",
                    dialect.quote_identifier("__sqlmodel_related"),
                    dialect.quote_identifier("id"),
                    dialect.placeholder(2),
                    dialect.placeholder(3)
                )),
                "{sql}"
            );
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct CompositeBatchTarget {
        tenant: i64,
        id: Option<i64>,
        name: String,
    }

    impl Model for CompositeBatchTarget {
        const TABLE_NAME: &'static str = "batch_targets";
        const PRIMARY_KEY: &'static [&'static str] = &["tenant", "id"];
        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] = &[
                sqlmodel_core::FieldInfo::new("tenant", "tenant", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true),
                sqlmodel_core::FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }
        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("tenant", Value::BigInt(self.tenant)),
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("name", Value::Text(self.name.clone())),
            ]
        }
        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                tenant: row.get_named("tenant")?,
                id: row.get_named("id")?,
                name: row.get_named("name")?,
            })
        }
        fn primary_key_value(&self) -> Vec<Value> {
            vec![
                Value::BigInt(self.tenant),
                self.id.map_or(Value::Null, Value::BigInt),
            ]
        }
        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug)]
    struct LazyBatchOwner<T: Model> {
        id: i64,
        target: Lazy<T>,
    }

    impl<T: Model> Model for LazyBatchOwner<T> {
        const TABLE_NAME: &'static str = "batch_owners";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            &[]
        }
        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("id", Value::BigInt(self.id))]
        }
        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id: row.get_named("id")?,
                target: Lazy::empty(),
            })
        }
        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::BigInt(self.id)]
        }
        fn is_new(&self) -> bool {
            false
        }
    }

    fn composite_batch_row(tenant: i64, id: Option<i64>, name: &str) -> Row {
        Row::new(
            vec!["tenant".into(), "id".into(), "name".into()],
            vec![
                Value::BigInt(tenant),
                id.map_or(Value::Null, Value::BigInt),
                Value::Text(name.into()),
            ],
        )
    }

    #[test]
    fn load_many_composite_keys_populates_duplicate_missing_and_nullable_caches() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for dialect in [
            sqlmodel_core::Dialect::Sqlite,
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Mysql,
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection {
                state: Arc::clone(&state),
                dialect,
            });
            let owners = [
                LazyBatchOwner {
                    id: 1,
                    target: Lazy::<CompositeBatchTarget>::from_fk_columns(
                        Value::Array(vec![Value::Int(11), Value::SmallInt(7)]),
                        &["id", "tenant"],
                    ),
                },
                LazyBatchOwner {
                    id: 2,
                    target: Lazy::from_fk_columns(
                        Value::Array(vec![Value::BigInt(11), Value::BigInt(8)]),
                        &["id", "tenant"],
                    ),
                },
                LazyBatchOwner {
                    id: 3,
                    target: Lazy::from_fk(Value::Array(vec![Value::BigInt(7), Value::BigInt(11)])),
                },
                LazyBatchOwner {
                    id: 4,
                    target: Lazy::from_fk(Value::Array(vec![Value::BigInt(9), Value::BigInt(11)])),
                },
                LazyBatchOwner {
                    id: 5,
                    target: Lazy::empty(),
                },
                LazyBatchOwner {
                    id: 6,
                    target: Lazy::from_fk(Value::Array(vec![Value::Null, Value::BigInt(11)])),
                },
                LazyBatchOwner {
                    id: 7,
                    target: Lazy::from_fk_columns(
                        Value::Array(vec![Value::BigInt(99), Value::Text("cached".into())]),
                        &["tenant", "name"],
                    ),
                },
            ];
            let eager = CompositeBatchTarget {
                tenant: 99,
                id: Some(99),
                name: "Eager cache".into(),
            };
            owners[6]
                .target
                .set_loaded(Some(eager.clone()))
                .expect("eager target");
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                composite_batch_row(8, Some(11), "Other tenant"),
                composite_batch_row(7, Some(11), "First tenant"),
            ]));
            rt.block_on(async {
                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_many::<_, CompositeBatchTarget, _>(&cx, &owners, |owner| &owner
                                .target)
                            .await
                    ),
                    3
                );
                assert!(owners.iter().all(|owner| owner.target.is_loaded()));
                assert_eq!(owners[0].target.get().unwrap().name, "First tenant");
                assert_eq!(owners[1].target.get().unwrap().name, "Other tenant");
                assert_eq!(owners[2].target.get(), owners[0].target.get());
                assert!(
                    owners[3..6]
                        .iter()
                        .all(|owner| owner.target.get().is_none())
                );
                assert_eq!(owners[6].target.get(), Some(&eager));
                assert_eq!(session.tracked_count(), 2);
                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_many::<_, CompositeBatchTarget, _>(&cx, &owners, |owner| &owner
                                .target)
                            .await
                    ),
                    0
                );
            });
            let guard = state.lock().unwrap();
            assert_eq!(guard.query_calls, 1, "{dialect:?}");
            assert_eq!(
                guard.queried[0].1,
                [
                    Value::SmallInt(7),
                    Value::Int(11),
                    Value::BigInt(8),
                    Value::BigInt(11),
                    Value::BigInt(9),
                    Value::BigInt(11)
                ]
            );
        }
    }

    #[test]
    fn oversized_composite_lazy_load_retries_without_publishing_a_partial_batch() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection {
            state: Arc::clone(&state),
            dialect: sqlmodel_core::Dialect::Sqlite,
        });
        let owners: Vec<_> = (0..1100)
            .map(|id| LazyBatchOwner {
                id,
                target: Lazy::<CompositeBatchTarget>::from_fk(Value::Array(vec![
                    Value::BigInt(id % 2),
                    Value::BigInt(id),
                ])),
            })
            .collect();
        let first = composite_batch_row(0, Some(0), "First");
        let last = composite_batch_row(1, Some(1099), "Last");
        state.lock().unwrap().query_outcomes.extend([
            Outcome::Ok(vec![first.clone()]),
            Outcome::Err(Error::Custom("interrupted second SELECT".into())),
        ]);
        assert!(matches!(
            rt.block_on(session.load_many(&cx, &owners, |owner| &owner.target)),
            Outcome::Err(Error::Custom(message)) if message == "interrupted second SELECT"
        ));
        assert_eq!(session.tracked_count(), 0);
        assert!(owners.iter().all(|owner| !owner.target.is_loaded()));
        state.lock().unwrap().query_outcomes.extend([
            Outcome::Ok(vec![first]),
            Outcome::Ok(Vec::new()),
            Outcome::Ok(vec![last]),
        ]);
        assert_eq!(
            unwrap_outcome(rt.block_on(session.load_many(&cx, &owners, |owner| &owner.target))),
            2
        );
        assert_eq!(owners[0].target.get().unwrap().name, "First");
        assert_eq!(owners[1099].target.get().unwrap().name, "Last");
        assert!(
            owners[1..1099]
                .iter()
                .all(|owner| owner.target.is_loaded() && owner.target.get().is_none())
        );
        let guard = state.lock().unwrap();
        assert_eq!(guard.query_calls, 5);
        let all_params: Vec<_> = guard.queried[2..]
            .iter()
            .flat_map(|(sql, params)| {
                assert!(sql.contains("?1 ") && !sql.contains("?1001"));
                assert!(params.len() <= 1000);
                params.iter().cloned()
            })
            .collect();
        let expected: Vec<_> = (0..1100)
            .flat_map(|id| [Value::BigInt(id % 2), Value::BigInt(id)])
            .collect();
        assert_eq!(all_params, expected);
    }

    #[test]
    fn composite_batch_decode_and_rollback_preserve_pre_transaction_snapshots() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for malformed in [
            Row::new(
                vec!["tenant".into(), "name".into()],
                vec![Value::BigInt(9), Value::Text("Missing key".into())],
            ),
            Row::new(
                vec!["tenant".into(), "id".into(), "name".into()],
                vec![Value::BigInt(9), Value::BigInt(11), Value::BigInt(42)],
            ),
            composite_batch_row(9, None, "Incomplete persistent identity"),
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let owners: Vec<_> = [Some(7), Some(8), Some(9), None]
                .into_iter()
                .enumerate()
                .map(|(index, tenant)| LazyBatchOwner {
                    id: index as i64,
                    target: Lazy::<CompositeBatchTarget>::from_fk(Value::Array(vec![
                        tenant.map_or(Value::Null, Value::BigInt),
                        Value::BigInt(11),
                    ])),
                })
                .collect();
            rt.block_on(async {
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![composite_batch_row(
                    7,
                    Some(11),
                    "Before transaction",
                )]));
                let original = unwrap_outcome(
                    session
                        .get_by_pk::<CompositeBatchTarget>(
                            &cx,
                            &[Value::BigInt(7), Value::BigInt(11)],
                        )
                        .await,
                )
                .expect("tracked target");
                let key = ObjectKey::from_model(&original);
                unwrap_outcome(session.begin(&cx).await);
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                    composite_batch_row(7, Some(11), "Uncommitted refresh"),
                    composite_batch_row(8, Some(11), "Valid new prefix"),
                    malformed,
                ]));
                assert!(
                    !session
                        .load_many::<_, CompositeBatchTarget, _>(&cx, &owners, |owner| &owner
                            .target)
                        .await
                        .is_ok()
                );
                assert!(owners.iter().all(|owner| !owner.target.is_loaded()));
                assert_eq!(session.tracked_count(), 1, "no valid prefix was enrolled");
                assert_eq!(
                    session.tracked::<CompositeBatchTarget>(&key),
                    Some(original.clone())
                );
                assert!(
                    session.rollback_snapshots.is_empty(),
                    "no journal prefix was published"
                );

                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                    composite_batch_row(7, Some(11), "Uncommitted refresh"),
                    composite_batch_row(8, Some(11), "Valid new prefix"),
                ]));
                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_many::<_, CompositeBatchTarget, _>(&cx, &owners, |owner| &owner
                                .target)
                            .await
                    ),
                    2
                );
                assert!(owners.iter().all(|owner| owner.target.is_loaded()));
                assert!(owners[2].target.get().is_none());
                assert!(owners[3].target.get().is_none());
                assert_eq!(session.rollback_snapshots.len(), 1);
                let changed = owners[0].target.get().unwrap().clone();
                unwrap_outcome(session.rollback(&cx).await);
                session.add(&original);
                assert_eq!(
                    session.pending_dirty_count(),
                    0,
                    "the pre-transaction baseline was restored"
                );
                session.add(&changed);
                assert_eq!(
                    session.pending_dirty_count(),
                    1,
                    "rolled-back refresh values remain a real edit"
                );
            });
        }
    }

    #[test]
    fn composite_batches_preserve_new_dirty_and_deleted_targets_even_without_database_rows() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for returned_rows in [false, true] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                state.lock().unwrap().query_outcomes = [
                    Outcome::Ok(vec![composite_batch_row(
                        7,
                        Some(11),
                        "Original dirty target",
                    )]),
                    Outcome::Ok(vec![composite_batch_row(
                        8,
                        Some(11),
                        "Original deleted target",
                    )]),
                ]
                .into();
                let mut dirty = unwrap_outcome(
                    session
                        .get_by_pk::<CompositeBatchTarget>(
                            &cx,
                            &[Value::BigInt(7), Value::BigInt(11)],
                        )
                        .await,
                )
                .unwrap();
                let deleted = unwrap_outcome(
                    session
                        .get_by_pk::<CompositeBatchTarget>(
                            &cx,
                            &[Value::BigInt(8), Value::BigInt(11)],
                        )
                        .await,
                )
                .unwrap();
                dirty.name = "Pending local edit".into();
                session.mark_dirty(&dirty);
                session.delete(&deleted);
                let inserted = CompositeBatchTarget {
                    tenant: 9,
                    id: Some(11),
                    name: "Pending INSERT".into(),
                };
                session.add(&inserted);
                session.add(&CompositeBatchTarget {
                    tenant: 99,
                    id: Some(99),
                    name: "Unrequested INSERT".into(),
                });
                let owners: Vec<_> = [Some(7), Some(8), Some(9), Some(10), None, Some(9)]
                    .into_iter()
                    .enumerate()
                    .map(|(index, tenant)| LazyBatchOwner {
                        id: index as i64,
                        target: Lazy::<CompositeBatchTarget>::from_fk(Value::Array(vec![
                            tenant.map_or(Value::Null, Value::BigInt),
                            Value::BigInt(11),
                        ])),
                    })
                    .collect();
                let rows = if returned_rows {
                    [7, 8, 9]
                        .map(|tenant| composite_batch_row(tenant, Some(11), "Database version"))
                        .into()
                } else {
                    Vec::new()
                };
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(rows));
                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_many::<_, CompositeBatchTarget, _>(&cx, &owners, |owner| &owner
                                .target)
                            .await
                    ),
                    3,
                    "returned_rows={returned_rows}"
                );
                assert!(owners.iter().all(|owner| owner.target.is_loaded()));
                assert_eq!(owners[0].target.get(), Some(&dirty));
                assert!(owners[1].target.get().is_none(), "pending DELETE must win");
                assert_eq!(owners[2].target.get(), Some(&inserted));
                assert!(owners[3].target.get().is_none());
                assert!(owners[4].target.get().is_none());
                assert_eq!(owners[5].target.get(), Some(&inserted));
                assert_eq!(session.pending_dirty_count(), 1);
                assert_eq!(session.pending_delete_count(), 1);
                assert_eq!(session.pending_new_count(), 2);
                assert_eq!(session.object_state(&deleted), Some(ObjectState::Deleted));
                assert_eq!(session.object_state(&inserted), Some(ObjectState::New));
                assert_eq!(session.tracked_count(), 4);
                assert!(session.rollback_snapshots.is_empty());
            });
        }
    }

    #[test]
    fn lazy_loaders_resolve_composite_foreign_keys_in_primary_key_order() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for loader in ["session", "lazy"] {
            for reversed in [false, true] {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
                let (values, columns): (Vec<Value>, &'static [&'static str]) = if reversed {
                    (vec![Value::BigInt(9), Value::BigInt(7)], &["id2", "id1"])
                } else {
                    (vec![Value::BigInt(7), Value::BigInt(9)], &["id1", "id2"])
                };
                let stored_fk = Value::Array(values);
                let mut lazy = Lazy::<TeamComposite>::from_fk_columns(stored_fk.clone(), columns);
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                    vec!["id1".into(), "id2".into()],
                    vec![Value::Int(7), Value::Int(9)],
                )]));
                rt.block_on(async {
                    if loader == "session" {
                        assert!(unwrap_outcome(session.load_lazy(&lazy, &cx).await));
                    } else {
                        assert!(unwrap_outcome(lazy.load(&cx, &mut session).await).is_some());
                    }
                    let target = lazy.get().expect("composite target");
                    assert_eq!((target.id1, target.id2), (Some(7), Some(9)));
                    assert_eq!(lazy.fk(), Some(&stored_fk), "original relationship order");
                    let cached = unwrap_outcome(
                        session
                            .get_by_pk::<TeamComposite>(&cx, &[Value::Int(7), Value::BigInt(9)])
                            .await,
                    )
                    .expect("identity-map target");
                    assert_eq!((cached.id1, cached.id2), (Some(7), Some(9)));
                    assert!(unwrap_outcome(session.load_lazy(&lazy, &cx).await));
                });
                let guard = state.lock().unwrap();
                assert_eq!(guard.query_calls, 1, "{loader}: reversed={reversed}");
                assert_eq!(guard.queried[0].1, [Value::BigInt(7), Value::BigInt(9)]);
                assert!(guard.queried[0].0.contains("\"id1\" = $1 AND \"id2\" = $2"));
            }
        }
    }

    #[test]
    fn lazy_loaders_resolve_alternate_keys_using_database_matches_and_actual_identities() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for loader in ["session", "lazy"] {
            for dialect in [
                sqlmodel_core::Dialect::Sqlite,
                sqlmodel_core::Dialect::Postgres,
                sqlmodel_core::Dialect::Mysql,
            ] {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection {
                    state: Arc::clone(&state),
                    dialect,
                });
                let mut lazy = Lazy::<Team>::from_fk_columns("AVENGERS", &["name"]);
                // A database collation can match a differently spelled value.
                // The returned request index, not Rust string equality, owns it.
                state.lock().unwrap().query_outcome =
                    Some(Outcome::Ok(vec![alternate_team_row(23, "Avengers", 0)]));
                rt.block_on(async {
                    if loader == "session" {
                        assert!(unwrap_outcome(session.load_lazy(&lazy, &cx).await));
                    } else {
                        assert!(unwrap_outcome(lazy.load(&cx, &mut session).await).is_some());
                    }
                    let target = lazy.get().unwrap();
                    assert_eq!(target.id, Some(23));
                    assert_eq!(target.name, "Avengers");
                    assert_eq!(session.tracked_count(), 1);
                    assert_eq!(
                        unwrap_outcome(session.get::<Team>(&cx, 23_i64).await).as_ref(),
                        Some(target)
                    );
                    assert!(unwrap_outcome(session.load_lazy(&lazy, &cx).await));
                });
                let guard = state.lock().unwrap();
                assert_eq!(guard.query_calls, 1, "{loader}: {dialect:?}");
                assert_eq!(guard.queried[0].1, [Value::from("AVENGERS")]);
                assert!(guard.queried[0].0.contains(&format!(
                    "{}.{} IN ({})",
                    dialect.quote_identifier("__sqlmodel_related"),
                    dialect.quote_identifier("name"),
                    dialect.placeholder(1),
                )));
            }
        }
    }

    fn alternate_team_row(id: i64, name: &str, index: i64) -> Row {
        Row::new(
            vec!["id".into(), "name".into(), "__sqlmodel_lookup_index".into()],
            vec![Value::BigInt(id), Value::from(name), Value::BigInt(index)],
        )
    }

    fn pending_relationship_comparison_row(request: i64, probe: i64) -> Row {
        Row::new(
            vec![
                "__sqlmodel_request_index".into(),
                "__sqlmodel_probe_index".into(),
            ],
            vec![Value::BigInt(request), Value::BigInt(probe)],
        )
    }

    fn alternate_composite_row(tenant: i64, id: i64, name: &str, index: i64) -> Row {
        Row::new(
            vec![
                "tenant".into(),
                "id".into(),
                "name".into(),
                "__sqlmodel_lookup_index".into(),
            ],
            vec![
                Value::BigInt(tenant),
                Value::BigInt(id),
                Value::from(name),
                Value::BigInt(index),
            ],
        )
    }

    #[test]
    fn primary_key_batches_preserve_native_aliases_and_pending_identity_state() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for case in ["persistent", "expired", "dirty", "deleted", "new"] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                let mut local = CollatedIdentity {
                    id: "Alpha".into(),
                    name: "baseline".into(),
                };
                if case == "new" {
                    local.name = "local".into();
                    session.add(&local);
                } else {
                    state.lock().unwrap().query_outcome =
                        Some(Outcome::Ok(vec![collated_identity_row("baseline")]));
                    local = unwrap_outcome(session.get::<CollatedIdentity>(&cx, "Alpha").await)
                        .unwrap();
                    match case {
                        "dirty" => {
                            local.name = "local".into();
                            session.mark_dirty(&local);
                        }
                        "deleted" => session.delete(&local),
                        "expired" => session.expire(&local, None),
                        _ => {}
                    }
                }
                let owners: Vec<_> = ["ALPHA", "alpha", "ALPHA", "missing"]
                    .into_iter()
                    .enumerate()
                    .map(|(index, key)| LazyBatchOwner {
                        id: index as i64,
                        target: Lazy::<CollatedIdentity>::from_fk(key),
                    })
                    .collect();
                let tagged = |index| {
                    Row::new(
                        vec!["id".into(), "name".into(), "__sqlmodel_lookup_index".into()],
                        vec![
                            Value::from("Alpha"),
                            Value::from("database"),
                            Value::BigInt(index),
                        ],
                    )
                };
                let mut rows = vec![tagged(0), tagged(1)];
                if matches!(case, "dirty" | "new") {
                    rows.push(tagged(3)); // The local spelling is a probe tuple.
                }
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(rows));
                let loaded =
                    unwrap_outcome(session.load_many(&cx, &owners, |owner| &owner.target).await);
                assert_eq!(loaded, if case == "deleted" { 0 } else { 3 }, "{case}");
                assert!(owners.iter().all(|owner| owner.target.is_loaded()));
                for owner in &owners[..3] {
                    if case == "deleted" {
                        assert!(owner.target.get().is_none());
                    } else {
                        let found = owner.target.get().unwrap();
                        assert_eq!(found.id, "Alpha");
                        assert_eq!(
                            found.name,
                            if matches!(case, "dirty" | "new") {
                                "local"
                            } else {
                                "database"
                            }
                        );
                        assert!(session.contains(found));
                    }
                }
                assert!(owners[3].target.get().is_none());
                assert_eq!(
                    session.tracked_count(),
                    1,
                    "{case}: aliases share the stored PK"
                );
                assert_eq!(session.pending_dirty_count(), usize::from(case == "dirty"));
                assert_eq!(session.pending_new_count(), usize::from(case == "new"));
                assert_eq!(
                    session.pending_delete_count(),
                    usize::from(case == "deleted")
                );
            });
        }
    }

    #[test]
    fn primary_key_batch_sql_overrides_require_database_identity_matching() {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct RoundedKey {
            id: i64,
        }

        impl Model for RoundedKey {
            const TABLE_NAME: &'static str = "rounded_keys";
            const PRIMARY_KEY: &'static [&'static str] = &["id"];
            fn fields() -> &'static [sqlmodel_core::FieldInfo] {
                &[
                    sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                        .primary_key(true)
                        .sql_type_override("NUMERIC(2, -1)"),
                ]
            }
            fn to_row(&self) -> Vec<(&'static str, Value)> {
                vec![("id", self.id.into())]
            }
            fn from_row(row: &Row) -> Result<Self, Error> {
                Ok(Self {
                    id: row.get_named("id")?,
                })
            }
            fn primary_key_value(&self) -> Vec<Value> {
                vec![self.id.into()]
            }
            fn is_new(&self) -> bool {
                false
            }
        }

        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let owners = [LazyBatchOwner {
            id: 1,
            target: Lazy::<RoundedKey>::from_fk(10_i64),
        }];
        state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
            vec!["id".into(), "__sqlmodel_lookup_index".into()],
            vec![10_i64.into(), 0_i64.into()],
        )]));
        assert_eq!(
            unwrap_outcome(rt.block_on(session.load_many(&cx, &owners, |owner| &owner.target))),
            1
        );
        assert_eq!(owners[0].target.get().unwrap().id, 10);
        let guard = state.lock().unwrap();
        assert!(
            guard.queried[0].0.contains("__sqlmodel_requests"),
            "SQL override must not use Rust integer hashing"
        );
        assert_eq!(guard.queried[0].1, [Value::BigInt(10)]);
    }

    #[test]
    fn indexed_relationship_dedup_keeps_native_parameter_domains_and_pending_guards() {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct BooleanKey {
            id: bool,
        }
        impl Model for BooleanKey {
            const TABLE_NAME: &'static str = "boolean_keys";
            const PRIMARY_KEY: &'static [&'static str] = &["id"];
            fn fields() -> &'static [sqlmodel_core::FieldInfo] {
                &[
                    sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::Boolean)
                        .primary_key(true),
                ]
            }
            fn to_row(&self) -> Vec<(&'static str, Value)> {
                vec![("id", Value::Bool(self.id))]
            }
            fn from_row(row: &Row) -> Result<Self, Error> {
                Ok(Self {
                    id: row.get_named("id")?,
                })
            }
            fn primary_key_value(&self) -> Vec<Value> {
                vec![Value::Bool(self.id)]
            }
            fn is_new(&self) -> bool {
                false
            }
        }

        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for values in [
            [Value::Bool(true), Value::BigInt(1)],
            [Value::Float(1.0), Value::Double(1.0)],
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let owners: Vec<_> = values
                .iter()
                .enumerate()
                .map(|(index, value)| LazyBatchOwner {
                    id: index as i64,
                    target: Lazy::<BooleanKey>::from_fk(value.clone()),
                })
                .collect();
            // An incompatible binding must reach the driver unchanged, where
            // its comparison can fail instead of borrowing another key's hit.
            state.lock().unwrap().query_outcome = Some(Outcome::Err(Error::Custom(
                "native comparison failure".into(),
            )));
            assert!(
                matches!(rt.block_on(session.load_many(&cx, &owners, |owner| &owner.target)),
                Outcome::Err(Error::Custom(message)) if message == "native comparison failure")
            );
            assert!(owners.iter().all(|owner| !owner.target.is_loaded()));
            assert_eq!(session.tracked_count(), 0);
            let guard = state.lock().unwrap();
            assert_eq!(guard.queried[0].1, values);
            assert!(
                guard.queried[0].0.contains("SELECT 1 AS"),
                "both request indices must survive deduplication"
            );
        }

        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        session.add(&BooleanKey { id: true });
        let owners = [LazyBatchOwner {
            id: 1,
            target: Lazy::<BooleanKey>::from_fk(1_i64),
        }];
        assert!(
            matches!(rt.block_on(session.load_many(&cx, &owners, |owner| &owner.target)),
            Outcome::Err(Error::Custom(message)) if message.contains("mixed parameter domains"))
        );
        assert!(!owners[0].target.is_loaded());
        assert_eq!(
            state.lock().unwrap().query_calls,
            0,
            "a BOOL probe must not merge into an integer request before preflight"
        );
        assert_eq!(session.tracked_count(), 1);
        assert_eq!(session.pending_new_count(), 1);
    }

    #[test]
    fn pending_relationship_keys_refuse_mixed_comparison_domains_before_query() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection {
            state: Arc::clone(&state),
            dialect: sqlmodel_core::Dialect::Mysql,
        });
        let local = CollatedIdentity {
            id: "03".into(),
            name: "pending".into(),
        };
        let token = session.add(&local);
        let owners = [
            LazyBatchOwner {
                id: 1,
                target: Lazy::<CollatedIdentity>::from_fk("prefix"),
            },
            LazyBatchOwner {
                id: 2,
                target: Lazy::from_fk(3_i64),
            },
        ];
        // MySQL's numeric 3 matches stored text "3" and pending text "03",
        // but a text "03" probe need not match stored text "3". Disjoint
        // witness sets therefore cannot prove that this pending row is absent.
        state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
            vec!["id".into(), "name".into(), "__sqlmodel_lookup_index".into()],
            vec!["3".into(), "stored".into(), 1_i64.into()],
        )]));
        assert!(
            matches!(rt.block_on(session.load_many(&cx, &owners, |owner| &owner.target)),
            Outcome::Err(Error::Custom(message)) if message.contains("mixed parameter domains")
                && message.contains("flush pending changes before loading"))
        );
        assert!(owners.iter().all(|owner| !owner.target.is_loaded()));
        assert_eq!(state.lock().unwrap().query_calls, 0);
        assert_eq!(session.tracked_count(), 1);
        assert_eq!(session.tracked::<CollatedIdentity>(&token), Some(local));
        assert_eq!(session.pending_new_count(), 1);
    }

    #[test]
    fn pending_relationship_aliases_compare_values_across_batch_statements() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            state.lock().unwrap().query_outcome =
                Some(Outcome::Ok(vec![alternate_team_row(1, "before", 0)]));
            let mut local = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            local.name = "after".into();
            session.mark_dirty(&local);
            let owners: Vec<_> = (0..500)
                .map(|index| LazyBatchOwner {
                    id: index,
                    target: Lazy::<Team>::from_fk_columns(
                        if index == 0 {
                            "before".into()
                        } else {
                            format!("missing-{index}")
                        },
                        &["name"],
                    ),
                })
                .collect();
            // The appended local probe is key 501, in a second statement.
            // A concurrent rename could return the same stored PK at "before"
            // in the first SELECT and "after" in the second. That must never
            // make the pending edit a member of the old relationship.
            state.lock().unwrap().query_outcomes.extend([
                Outcome::Ok(vec![alternate_team_row(1, "before", 0)]),
                Outcome::Ok(vec![alternate_team_row(1, "after", 500)]),
                Outcome::Ok(Vec::new()),
                Outcome::Ok(Vec::new()),
            ]);
            assert_eq!(
                unwrap_outcome(session.load_many(&cx, &owners, |owner| &owner.target).await),
                0
            );
            assert!(
                owners
                    .iter()
                    .all(|owner| owner.target.is_loaded() && owner.target.get().is_none())
            );
            assert_eq!(
                state.lock().unwrap().query_calls,
                5,
                "compare the current tuple rather than correlate row versions"
            );
            assert_eq!(
                session.tracked::<Team>(&ObjectKey::from_model(&local)),
                Some(local)
            );
            assert_eq!(session.tracked_count(), 1);
            assert_eq!(session.pending_dirty_count(), 1);
            assert!(session.rollback_snapshots.is_empty());
        });
    }

    #[test]
    fn alternate_batches_preserve_pending_key_moves_new_objects_and_deletions() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            state.lock().unwrap().query_outcomes.extend([
                Outcome::Ok(vec![composite_batch_row(1, Some(11), "before")]),
                Outcome::Ok(vec![composite_batch_row(2, Some(22), "deleted")]),
            ]);
            let mut dirty = unwrap_outcome(
                session
                    .get_by_pk::<CompositeBatchTarget>(&cx, &[1_i64.into(), 11_i64.into()])
                    .await,
            )
            .unwrap();
            let deleted = unwrap_outcome(
                session
                    .get_by_pk::<CompositeBatchTarget>(&cx, &[2_i64.into(), 22_i64.into()])
                    .await,
            )
            .unwrap();
            dirty.name = "after".into();
            session.mark_dirty(&dirty);
            session.delete(&deleted);
            let new = CompositeBatchTarget {
                tenant: 3,
                id: None,
                name: "new".into(),
            };
            let token = session.add(&new);
            let mut owners: Vec<_> = [
                (1, "before"),
                (1, "after"),
                (2, "deleted"),
                (3, "new"),
                (4, "new"),
                (3, "new"),
            ]
            .into_iter()
            .enumerate()
            .map(|(id, (tenant, name))| LazyBatchOwner {
                id: id as i64,
                target: Lazy::<CompositeBatchTarget>::from_fk_columns(
                    Value::Array(vec![Value::Int(tenant), Value::from(name)]),
                    &["tenant", "name"],
                ),
            })
            .collect();
            owners.push(LazyBatchOwner {
                id: 7,
                target: Lazy::empty(),
            });
            owners.push(LazyBatchOwner {
                id: 8,
                target: Lazy::from_fk(Value::Array(vec![1_i64.into(), 11_i64.into()])),
            });
            state.lock().unwrap().query_outcomes.extend([
                Outcome::Ok(vec![
                    alternate_composite_row(1, 11, "before", 0),
                    alternate_composite_row(2, 22, "deleted", 2),
                ]),
                Outcome::Ok(vec![alternate_composite_row(1, 11, "before", 0)]),
            ]);
            assert_eq!(
                unwrap_outcome(session.load_many(&cx, &owners, |owner| &owner.target).await),
                4
            );
            assert!(
                owners[0].target.get().is_none(),
                "pending key move leaves old relationship"
            );
            assert_eq!(owners[1].target.get(), Some(&dirty));
            assert!(owners[2].target.get().is_none());
            assert_eq!(owners[3].target.get(), Some(&new));
            assert!(
                owners[4].target.get().is_none(),
                "complete tenant/name tuple"
            );
            assert_eq!(owners[5].target.get(), Some(&new));
            assert!(owners[6].target.get().is_none());
            assert_eq!(
                owners[7].target.get(),
                Some(&dirty),
                "mixed primary-key request"
            );
            assert_eq!(session.tracked::<CompositeBatchTarget>(&token), Some(new));
            assert_eq!(session.pending_new_count(), 1);
            assert_eq!(session.pending_dirty_count(), 1);
            assert_eq!(session.pending_delete_count(), 1);
            assert_eq!(session.tracked_count(), 3);
            assert!(session.rollback_snapshots.is_empty());
        });
    }

    #[test]
    fn alternate_batch_ambiguity_never_publishes_database_or_pending_prefixes() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for conflict in ["database", "pending", "two_transient"] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![alternate_team_row(70, "baseline", 0)]));
                let baseline = unwrap_outcome(session.get::<Team>(&cx, 70_i64).await).unwrap();
                unwrap_outcome(session.begin(&cx).await);
                if conflict != "database" {
                    session.add(&Team { id: None, name: "duplicate".into() });
                }
                if conflict == "two_transient" {
                    session.add(&Team { id: None, name: "duplicate".into() });
                }
                let before = session.tracked_count();
                let owners = [
                    LazyBatchOwner { id: 1, target: Lazy::<Team>::from_fk_columns("changed", &["name"]) },
                    LazyBatchOwner { id: 2, target: Lazy::from_fk_columns("duplicate", &["name"]) },
                    LazyBatchOwner { id: 3, target: Lazy::empty() },
                ];
                let mut rows = vec![alternate_team_row(70, "changed", 0)];
                if conflict != "two_transient" {
                    rows.push(alternate_team_row(23, "duplicate", 1));
                }
                if conflict == "database" {
                    rows.push(alternate_team_row(24, "duplicate", 1));
                }
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(rows));
                assert!(matches!(
                    session.load_many(&cx, &owners, |owner| &owner.target).await,
                    Outcome::Err(Error::Custom(message)) if message.contains("ambiguous to-one relationship")
                ), "{conflict}");
                assert!(owners.iter().all(|owner| !owner.target.is_loaded()));
                assert_eq!(session.tracked_count(), before);
                assert_eq!(session.tracked::<Team>(&ObjectKey::from_model(&baseline)), Some(baseline));
                assert!(session.rollback_snapshots.is_empty());
            });
        }
    }

    #[test]
    fn alternate_pending_keys_require_native_equality_evidence_before_publication() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for case in [
            "case_edit",
            "new_collision",
            "moved_collision",
            "new_native_match",
            "exact_new",
            "probe_only",
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                state.lock().unwrap().query_outcome =
                    Some(Outcome::Ok(vec![alternate_team_row(70, "baseline", 0)]));
                let baseline = unwrap_outcome(session.get::<Team>(&cx, 70_i64).await).unwrap();
                let local = if matches!(case, "case_edit" | "moved_collision") {
                    let id = if case == "case_edit" { 23 } else { 24 };
                    let name = if case == "case_edit" { "alpha" } else { "old" };
                    state.lock().unwrap().query_outcome =
                        Some(Outcome::Ok(vec![alternate_team_row(id, name, 0)]));
                    let mut local = unwrap_outcome(session.get::<Team>(&cx, id).await).unwrap();
                    local.name = "ALPHA".into();
                    session.mark_dirty(&local);
                    local
                } else {
                    let local = Team { id: None, name: "ALPHA".into() };
                    session.add(&local);
                    local
                };
                let requested = match case {
                    "exact_new" => "ALPHA",
                    "probe_only" => "missing",
                    _ => "alpha",
                };
                let owners = [
                    LazyBatchOwner { id: 1, target: Lazy::<Team>::from_fk_columns("changed", &["name"]) },
                    LazyBatchOwner { id: 2, target: Lazy::from_fk_columns(requested, &["name"]) },
                ];
                let mut rows = vec![alternate_team_row(70, "changed", 0)];
                if matches!(case, "case_edit" | "new_collision" | "moved_collision") {
                    rows.push(alternate_team_row(23, "alpha", 1));
                    rows.push(alternate_team_row(23, "alpha", 2));
                } else if case == "probe_only" {
                    rows.push(alternate_team_row(23, "alpha", 2));
                }
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(rows));
                if case == "new_native_match" {
                    state.lock().unwrap().query_outcomes.push_back(Outcome::Ok(vec![
                        pending_relationship_comparison_row(1, 2),
                    ]));
                }
                let before = session.tracked_count();
                let outcome = session.load_many(&cx, &owners, |owner| &owner.target).await;
                if matches!(case, "new_collision" | "moved_collision") {
                    let expected = "ambiguous to-one relationship";
                    assert!(matches!(outcome, Outcome::Err(Error::Custom(message)) if message.contains(expected)), "{case}");
                    assert!(owners.iter().all(|owner| !owner.target.is_loaded()));
                    assert_eq!(session.tracked::<Team>(&ObjectKey::from_model(&baseline)), Some(baseline));
                } else {
                    let loaded = unwrap_outcome(outcome);
                    assert_eq!(loaded, if case == "probe_only" { 1 } else { 2 }, "{case}");
                    assert_eq!(owners[1].target.get(), (case != "probe_only").then_some(&local), "{case}");
                }
                assert_eq!(session.tracked_count(), before, "{case}: probes must not enroll unrelated identities");
                assert_eq!(session.pending_dirty_count(), usize::from(matches!(case, "case_edit" | "moved_collision")), "{case}");
                assert_eq!(session.pending_new_count(), usize::from(!matches!(case, "case_edit" | "moved_collision")), "{case}");
                assert!(session.rollback_snapshots.is_empty());
            });
        }
    }

    #[test]
    fn alternate_pending_tuple_inequality_does_not_guess_sql_coercions() {
        let key = |tenant: Value, name: &str| Value::Array(vec![tenant, Value::from(name)]);
        assert!(relationship_keys_provably_distinct::<CompositeBatchTarget>(
            &["tenant", "name"],
            &key(Value::Int(1), "alpha"),
            &key(Value::BigInt(2), "ALPHA"),
        ));
        for other in [
            Value::BigInt(1),
            Value::Double(1.0),
            Value::Decimal("1.00".into()),
        ] {
            assert!(
                !relationship_keys_provably_distinct::<CompositeBatchTarget>(
                    &["tenant", "name"],
                    &key(Value::Int(1), "alpha"),
                    &key(other, "ALPHA"),
                )
            );
        }
        assert!(!relationship_keys_provably_distinct::<Team>(
            &["name"],
            &Value::from("alpha"),
            &Value::from("ALPHA"),
        ));
    }

    #[derive(Debug, Clone)]
    struct PendingComparisonMetadata;

    impl Model for PendingComparisonMetadata {
        const TABLE_NAME: &'static str = "pending_comparison_metadata";
        const PRIMARY_KEY: &'static [&'static str] = &["tenant"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            use sqlmodel_core::{FieldInfo, SqlType};
            static FIELDS: std::sync::OnceLock<Vec<FieldInfo>> = std::sync::OnceLock::new();
            FIELDS.get_or_init(|| {
                vec![
                    FieldInfo::new("tenant", "tenant", SqlType::BigInt).primary_key(true),
                    FieldInfo::new("code", "code", SqlType::VarChar(64)),
                    FieldInfo::new("text", "text", SqlType::Text),
                    FieldInfo::new("padded", "padded", SqlType::Char(64)),
                    FieldInfo::new("floating", "floating", SqlType::Double),
                    FieldInfo::new(
                        "decimal",
                        "decimal",
                        SqlType::Decimal {
                            precision: 20,
                            scale: 2,
                        },
                    ),
                    FieldInfo::new("array", "array", SqlType::Array(Box::new(SqlType::Text))),
                    FieldInfo::new("custom", "custom", SqlType::Custom("CITEXT")),
                    FieldInfo::new("override", "override", SqlType::Text)
                        .sql_type_override("VARCHAR(64)"),
                ]
            })
        }

        fn to_row(&self) -> ModelRow {
            Vec::new()
        }
        fn from_row(_row: &Row) -> Result<Self, Error> {
            Ok(Self)
        }
        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::BigInt(1)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn pending_native_comparison_accepts_only_text_and_exact_integer_domains() {
        assert!(relationship_pending_comparison_supported::<
            PendingComparisonMetadata,
        >(
            &["text"], &[Value::from("alpha"), Value::from("ALPHA")],
        ));
        assert!(relationship_pending_comparison_supported::<
            PendingComparisonMetadata,
        >(
            &["tenant", "code"],
            &[
                Value::Array(vec![Value::Int(7), Value::from("alpha")]),
                Value::Array(vec![Value::BigInt(7), Value::from("ALPHA")]),
            ],
        ));
        for column in [
            "padded", "floating", "decimal", "array", "custom", "override", "missing",
        ] {
            assert!(
                !relationship_pending_comparison_supported::<PendingComparisonMetadata>(
                    &[column],
                    &[Value::from("alpha")],
                ),
                "{column}"
            );
        }
        for invalid in [
            Value::from("7"),
            Value::Double(7.0),
            Value::Bool(true),
            Value::Null,
            Value::Default,
        ] {
            assert!(!relationship_pending_comparison_supported::<
                PendingComparisonMetadata,
            >(
                &["tenant", "code"],
                &[Value::Array(vec![invalid, Value::from("alpha")])],
            ));
        }
        for invalid in [
            Value::BigInt(7),
            Value::Array(vec![Value::from("alpha")]),
            Value::Null,
        ] {
            assert!(!relationship_pending_comparison_supported::<
                PendingComparisonMetadata,
            >(&["code"], &[invalid],));
        }
        assert!(!relationship_pending_comparison_supported::<
            PendingComparisonMetadata,
        >(&["code"], &[]));
    }

    #[test]
    fn pending_native_comparison_sql_retains_typed_seeds_and_inherited_binding_order() {
        let requested = Value::from("alpha");
        let probe = Value::from("ALPHA");
        for dialect in [
            sqlmodel_core::Dialect::Sqlite,
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Mysql,
        ] {
            let source =
                InheritedRelationshipSource::for_model::<InheritedBatchTarget<false>>(dialect)
                    .unwrap()
                    .unwrap();
            let (sql, params) = build_pending_relationship_comparison(
                dialect,
                "inherited_children",
                &["detail"],
                &[(3, &requested)],
                &[(8, &probe)],
                Some(&source),
            )
            .unwrap();
            let expected = if dialect == sqlmodel_core::Dialect::Mysql {
                vec![
                    Value::from("wanted"),
                    probe.clone(),
                    Value::from("wanted"),
                    requested.clone(),
                ]
            } else {
                vec![Value::from("wanted"), probe.clone(), requested.clone()]
            };
            assert_eq!(params, expected, "{dialect:?}: {sql}");
            assert_eq!(sql.matches("WHERE 1 = 0").count(), 2, "{sql}");
            assert!(
                sql.contains("SELECT 8 AS") && sql.contains("SELECT 3 AS"),
                "{sql}"
            );
            assert!(
                sql.contains(&format!(
                    "{}.{} = {}.{}",
                    dialect.quote_identifier("__sqlmodel_pending"),
                    dialect.quote_identifier("lookup_key_0"),
                    dialect.quote_identifier("__sqlmodel_requested"),
                    dialect.quote_identifier("lookup_key_0"),
                )),
                "{sql}"
            );
            let source =
                InheritedRelationshipSource::for_model::<InheritedBatchTarget<true>>(dialect)
                    .unwrap()
                    .unwrap();
            let requested = Value::Array(vec![Value::Int(7), requested.clone()]);
            let probe = Value::Array(vec![Value::BigInt(7), probe.clone()]);
            let (sql, params) = build_pending_relationship_comparison(
                dialect,
                "inherited_children",
                &["team_id", "detail"],
                &[(3, &requested)],
                &[(8, &probe)],
                Some(&source),
            )
            .unwrap();
            assert_eq!(
                params,
                [
                    Value::BigInt(7),
                    Value::from("ALPHA"),
                    Value::Int(7),
                    Value::from("alpha")
                ]
            );
            assert!(
                sql.contains(&dialect.quote_identifier("inherited_parents__team_id")),
                "{sql}"
            );
            assert_eq!(sql.matches("INNER JOIN").count(), 2, "{sql}");
        }
        let dialect = sqlmodel_core::Dialect::Sqlite;
        assert!(
            build_pending_relationship_comparison(
                dialect,
                "teams",
                &["name"],
                &[],
                &[(8, &probe)],
                None
            )
            .is_err()
        );
        let too_many: Vec<_> = (0..500).map(|index| (index, &requested)).collect();
        assert!(
            build_pending_relationship_comparison(
                dialect,
                "teams",
                &["name"],
                &too_many,
                &[(8, &probe)],
                None
            )
            .is_err()
        );
    }

    #[test]
    fn pending_native_comparison_failures_preserve_every_cache_and_refresh_snapshot() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for terminal in [
            RetryTerminal::Error,
            RetryTerminal::Cancelled,
            RetryTerminal::Panicked,
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                state.lock().unwrap().query_outcome =
                    Some(Outcome::Ok(vec![alternate_team_row(70, "baseline", 0)]));
                let baseline = unwrap_outcome(session.get::<Team>(&cx, 70_i64).await).unwrap();
                unwrap_outcome(session.begin(&cx).await);
                let local = Team {
                    id: None,
                    name: "ALPHA".into(),
                };
                session.add(&local);
                let owners: Vec<_> = (0..1001_i64)
                    .map(|index| LazyBatchOwner {
                        id: index,
                        target: Lazy::<Team>::from_fk_columns(
                            if index == 0 {
                                "prefix".into()
                            } else if index == 1000 {
                                "alpha".into()
                            } else {
                                format!("missing-{index}")
                            },
                            &["name"],
                        ),
                    })
                    .collect();
                state.lock().unwrap().query_outcomes.extend([
                    Outcome::Ok(vec![alternate_team_row(70, "prefix", 0)]),
                    Outcome::Ok(Vec::new()),
                    Outcome::Ok(Vec::new()),
                    Outcome::Ok(Vec::new()),
                    retry_terminal(terminal, "pending comparison interrupted"),
                ]);
                assert_retry_terminal(
                    session.load_many(&cx, &owners, |owner| &owner.target).await,
                    terminal,
                    "pending comparison interrupted",
                );
                assert!(owners.iter().all(|owner| !owner.target.is_loaded()));
                assert_eq!(
                    session.tracked::<Team>(&ObjectKey::from_model(&baseline)),
                    Some(baseline.clone())
                );
                assert_eq!(session.tracked_count(), 2);
                assert_eq!(session.pending_new_count(), 1);
                assert!(session.rollback_snapshots.is_empty());
                state.lock().unwrap().query_outcomes.extend([
                    Outcome::Ok(vec![alternate_team_row(70, "prefix", 0)]),
                    Outcome::Ok(Vec::new()),
                    Outcome::Ok(Vec::new()),
                    Outcome::Ok(Vec::new()),
                    Outcome::Ok(Vec::new()),
                    Outcome::Ok(vec![pending_relationship_comparison_row(1000, 1001)]),
                ]);
                assert_eq!(
                    unwrap_outcome(session.load_many(&cx, &owners, |owner| &owner.target).await),
                    2
                );
                assert_eq!(owners[1000].target.get(), Some(&local));
                assert_eq!(session.pending_new_count(), 1);
                assert_eq!(session.rollback_snapshots.len(), 1);
                let guard = state.lock().unwrap();
                let comparisons: Vec<_> = guard
                    .queried
                    .iter()
                    .filter(|(sql, _)| sql.contains("__sqlmodel_probe_index"))
                    .collect();
                assert_eq!(comparisons.len(), 5);
                assert!(
                    comparisons.iter().all(|(sql, params)| params.len() <= 500
                        && sql.matches("UNION ALL").count() <= 500)
                );
            });
        }
    }

    #[test]
    fn pending_native_comparisons_reject_invalid_or_ambiguous_result_indices() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for rows in [
            vec![pending_relationship_comparison_row(-1, 2)],
            vec![pending_relationship_comparison_row(2, 2)],
            vec![pending_relationship_comparison_row(0, -1)],
            vec![pending_relationship_comparison_row(0, 4)],
            vec![Row::new(
                vec!["__sqlmodel_request_index".into()],
                vec![Value::BigInt(0)],
            )],
            vec![
                pending_relationship_comparison_row(1, 2),
                pending_relationship_comparison_row(1, 3),
            ],
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            session.add(&Team {
                id: Some(8),
                name: "Alpha".into(),
            });
            session.add(&Team {
                id: Some(9),
                name: "ALPHA".into(),
            });
            let owners = ["prefix", "alpha"].map(|name| LazyBatchOwner {
                id: 1,
                target: Lazy::<Team>::from_fk_columns(name, &["name"]),
            });
            state.lock().unwrap().query_outcomes.extend([
                Outcome::Ok(vec![alternate_team_row(70, "prefix", 0)]),
                Outcome::Ok(rows),
            ]);
            assert!(
                !rt.block_on(session.load_many(&cx, &owners, |owner| &owner.target))
                    .is_ok()
            );
            assert!(owners.iter().all(|owner| !owner.target.is_loaded()));
            assert_eq!(session.tracked_count(), 2);
            assert_eq!(session.pending_new_count(), 2);
            assert!(session.rollback_snapshots.is_empty());
        }
    }

    #[test]
    fn alternate_autoflush_collects_pending_aliases_after_generated_id_assignment() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::with_config(
            MockConnection::new(Arc::clone(&state)),
            SessionConfig {
                auto_flush: true,
                ..SessionConfig::default()
            },
        );
        rt.block_on(async {
            let token = session.add(&GeneratedTeam::new("alpha"));
            let invalid = Lazy::<GeneratedTeam>::from_fk_columns("alpha", &["missing"]);
            assert!(matches!(
                session.load_lazy(&invalid, &cx).await,
                Outcome::Err(_)
            ));
            assert_eq!(
                state.lock().unwrap().insert_calls,
                0,
                "mapping preflight precedes writes"
            );
            state.lock().unwrap().query_outcomes.extend([
                Outcome::Ok(vec![Row::new(vec!["id".into()], vec![1_i64.into()])]),
                Outcome::Ok(vec![Row::new(
                    vec!["__sqlmodel_inserted".into()],
                    vec![1_i64.into()],
                )]),
                Outcome::Ok(vec![alternate_team_row(1, "alpha", 0)]),
            ]);
            let related = Lazy::<GeneratedTeam>::from_fk_columns("ALPHA", &["name"]);
            assert!(unwrap_outcome(session.load_lazy(&related, &cx).await));
            assert_eq!(related.get().unwrap().id, Some(1));
            assert_eq!(
                session.tracked_count(),
                1,
                "no stale transient identity survives autoflush"
            );
            assert_eq!(session.pending_new_count(), 0);
            assert_eq!(
                session.tracked::<GeneratedTeam>(&token).unwrap().id,
                Some(1)
            );
            assert_eq!(state.lock().unwrap().returning_insert_calls, 1);
            assert_eq!(state.lock().unwrap().query_calls, 3);
            unwrap_outcome(session.rollback(&cx).await);
        });
    }

    #[test]
    fn alternate_nonreflexive_values_reach_the_driver_without_panicking() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for value in [Value::Float(f32::NAN), Value::Double(f64::NAN)] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            state.lock().unwrap().query_outcome = Some(Outcome::Err(Error::Custom(
                "database rejects incompatible numeric lookup".into(),
            )));
            let related = Lazy::<Team>::from_fk_columns(value, &["name"]);
            assert!(matches!(
                rt.block_on(session.load_lazy(&related, &cx)),
                Outcome::Err(Error::Custom(message)) if message == "database rejects incompatible numeric lookup"
            ));
            assert!(!related.is_loaded());
            assert_eq!(session.tracked_count(), 0);
            assert_eq!(state.lock().unwrap().query_calls, 1);
        }
    }

    #[test]
    fn alternate_batches_share_collated_results_and_preserve_refresh_rollback_snapshots() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            state.lock().unwrap().query_outcome =
                Some(Outcome::Ok(vec![alternate_team_row(23, "before", 0)]));
            let before = unwrap_outcome(session.get::<Team>(&cx, 23_i64).await).unwrap();
            unwrap_outcome(session.begin(&cx).await);
            let owners = [
                LazyBatchOwner {
                    id: 1,
                    target: Lazy::<Team>::from_fk_columns("AFTER", &["name"]),
                },
                LazyBatchOwner {
                    id: 2,
                    target: Lazy::from_fk_columns("after", &["name"]),
                },
            ];
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                alternate_team_row(23, "after", 0),
                alternate_team_row(23, "after", 1),
            ]));
            assert_eq!(
                unwrap_outcome(session.load_many(&cx, &owners, |owner| &owner.target).await),
                2
            );
            assert_eq!(owners[0].target.get(), owners[1].target.get());
            assert_eq!(session.tracked_count(), 1);
            assert_eq!(session.rollback_snapshots.len(), 1);
            let changed = owners[0].target.get().unwrap().clone();
            unwrap_outcome(session.rollback(&cx).await);
            session.add(&before);
            assert_eq!(session.pending_dirty_count(), 0);
            session.add(&changed);
            assert_eq!(session.pending_dirty_count(), 1);
        });
    }

    #[test]
    fn alternate_batch_failures_and_invalid_request_tags_leave_every_cache_unloaded() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for failure in [
            "error",
            "cancelled",
            "panicked",
            "missing_tag",
            "bad_tag",
            "bad_model",
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let owners: Vec<_> = (0..501)
                .map(|id| LazyBatchOwner {
                    id,
                    target: Lazy::<Team>::from_fk_columns(format!("name-{id}"), &["name"]),
                })
                .collect();
            let outcome = match failure {
                "error" => Outcome::Err(Error::Custom("second batch failed".into())),
                "cancelled" => Outcome::Cancelled(CancelReason::user("second batch cancelled")),
                "panicked" => Outcome::Panicked(asupersync::types::PanicPayload::new(
                    "second batch panicked",
                )),
                "missing_tag" => Outcome::Ok(vec![Row::new(
                    vec!["id".into(), "name".into()],
                    vec![2_i64.into(), "name-500".into()],
                )]),
                "bad_tag" => Outcome::Ok(vec![alternate_team_row(2, "name-500", -1)]),
                _ => Outcome::Ok(vec![Row::new(
                    vec!["id".into(), "name".into(), "__sqlmodel_lookup_index".into()],
                    vec![2_i64.into(), Value::Null, 500_i64.into()],
                )]),
            };
            state.lock().unwrap().query_outcomes.extend([
                Outcome::Ok(vec![alternate_team_row(1, "name-0", 0)]),
                outcome,
            ]);
            assert!(
                !rt.block_on(session.load_many(&cx, &owners, |owner| &owner.target))
                    .is_ok(),
                "{failure}"
            );
            assert_eq!(session.tracked_count(), 0, "{failure}");
            assert!(owners.iter().all(|owner| !owner.target.is_loaded()));
            state.lock().unwrap().query_outcomes.extend([
                Outcome::Ok(vec![alternate_team_row(1, "name-499", 499)]),
                Outcome::Ok(vec![alternate_team_row(2, "name-500", 500)]),
            ]);
            assert_eq!(
                unwrap_outcome(rt.block_on(session.load_many(&cx, &owners, |owner| &owner.target))),
                2
            );
            assert_eq!(owners[499].target.get().unwrap().id, Some(1));
            assert_eq!(owners[500].target.get().unwrap().id, Some(2));
            assert!(owners.iter().all(|owner| owner.target.is_loaded()));
            let guard = state.lock().unwrap();
            assert_eq!(guard.query_calls, 4);
            assert!(guard.queried.iter().all(|(_, params)| params.len() <= 500));
        }
    }

    #[test]
    fn alternate_lookup_sql_keeps_parameter_types_and_inherited_projection_bindings() {
        for dialect in [
            sqlmodel_core::Dialect::Sqlite,
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Mysql,
        ] {
            let keys = [Value::Array(vec![
                Value::Uuid([7; 16]),
                Value::Decimal("123.450".into()),
            ])];
            let (sql, params) = build_alternate_batch_select(
                dialect,
                "targets",
                &["external_uuid", "amount"],
                &keys,
                None,
                7,
                "request",
            )
            .unwrap();
            assert_eq!(
                params,
                [Value::Uuid([7; 16]), Value::Decimal("123.450".into())]
            );
            assert!(
                sql.contains(&format!(
                    "SELECT 7 AS {}",
                    dialect.quote_identifier("lookup_index")
                )),
                "{sql}"
            );
            for (index, column) in ["external_uuid", "amount"].iter().enumerate() {
                assert!(
                    sql.contains(&format!(
                        "{}.{} = {}",
                        dialect.quote_identifier("__sqlmodel_related"),
                        dialect.quote_identifier(column),
                        dialect.placeholder(index + 1)
                    )),
                    "{sql}"
                );
            }
            let joined =
                InheritedRelationshipSource::for_model::<InheritedBatchTarget<true>>(dialect)
                    .unwrap()
                    .unwrap();
            let (sql, params) = build_alternate_batch_select(
                dialect,
                "inherited_children",
                &["team_id"],
                &[7_i64.into()],
                Some(&joined),
                0,
                "request",
            )
            .unwrap();
            assert_eq!(params, [7_i64.into()]);
            assert!(
                sql.contains(&dialect.quote_identifier("inherited_parents__team_id")),
                "{sql}"
            );
            let single =
                InheritedRelationshipSource::for_model::<InheritedBatchTarget<false>>(dialect)
                    .unwrap()
                    .unwrap();
            let (sql, params) = build_alternate_batch_select(
                dialect,
                "inherited_children",
                &["team_id"],
                &[7_i64.into()],
                Some(&single),
                0,
                "request",
            )
            .unwrap();
            assert_eq!(params, ["wanted".into(), 7_i64.into()]);
            assert!(
                sql.contains(&format!(
                    "{}.{} IN ({})",
                    dialect.quote_identifier("__sqlmodel_related"),
                    dialect.quote_identifier("team_id"),
                    dialect.placeholder(2)
                )),
                "{sql}"
            );
        }
    }

    #[test]
    fn load_many_validates_all_lookup_mappings_before_publishing_any_cache() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let heroes = [
            Hero {
                id: Some(1),
                team: Lazy::empty(),
            },
            Hero {
                id: Some(2),
                team: Lazy::from_fk_columns(1_i64, &["id"]),
            },
            Hero {
                id: Some(3),
                team: Lazy::from_fk_columns(1_i64, &["missing"]),
            },
        ];
        rt.block_on(async {
            assert!(matches!(
                session.load_many::<Hero, Team, _>(&cx, &heroes, |hero| &hero.team).await,
                Outcome::Err(Error::Custom(message)) if message.contains("unknown mapped lookup column")
            ));
            assert!(heroes.iter().all(|hero| !hero.team.is_loaded()));
            assert_eq!(session.tracked_count(), 0);
            assert_eq!(state.lock().unwrap().query_calls, 0);

            let eager = Team {
                id: Some(23),
                name: "1".into(),
            };
            heroes[2]
                .team
                .set_loaded(Some(eager.clone()))
                .expect("eager target");
            assert_eq!(
                unwrap_outcome(
                    session
                        .load_many::<Hero, Team, _>(&cx, &heroes, |hero| &hero.team)
                        .await
                ),
                1
            );
            assert!(heroes[0].team.is_loaded());
            assert!(heroes[0].team.get().is_none());
            assert_eq!(heroes[1].team.get().unwrap().id, Some(1));
            assert_eq!(heroes[2].team.get(), Some(&eager));
        });
        assert_eq!(state.lock().unwrap().query_calls, 1);
    }

    #[test]
    fn lazy_loader_keeps_a_single_array_primary_key_as_one_parameter() {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        struct ArrayKey {
            id: Value,
        }

        impl Model for ArrayKey {
            const TABLE_NAME: &'static str = "array_keys";
            const PRIMARY_KEY: &'static [&'static str] = &["id"];
            fn fields() -> &'static [sqlmodel_core::FieldInfo] {
                &[]
            }
            fn to_row(&self) -> Vec<(&'static str, Value)> {
                vec![("id", self.id.clone())]
            }
            fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
                Ok(Self {
                    id: row.get_named("id")?,
                })
            }
            fn primary_key_value(&self) -> Vec<Value> {
                vec![self.id.clone()]
            }
            fn is_new(&self) -> bool {
                false
            }
        }

        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for loader in ["session", "lazy"] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let key = Value::Array(vec![Value::BigInt(7), Value::BigInt(9)]);
            let mut lazy = Lazy::<ArrayKey>::from_fk_columns(key.clone(), &["id"]);
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                vec!["id".into()],
                vec![key.clone()],
            )]));
            rt.block_on(async {
                if loader == "session" {
                    assert!(unwrap_outcome(session.load_lazy(&lazy, &cx).await));
                } else {
                    assert!(unwrap_outcome(lazy.load(&cx, &mut session).await).is_some());
                }
                let missing = Value::Array(vec![Value::BigInt(8), Value::BigInt(9)]);
                let owners = [
                    LazyBatchOwner {
                        id: 1,
                        target: Lazy::<ArrayKey>::from_fk(key.clone()),
                    },
                    LazyBatchOwner {
                        id: 2,
                        target: Lazy::from_fk(key.clone()),
                    },
                    LazyBatchOwner {
                        id: 3,
                        target: Lazy::from_fk(missing.clone()),
                    },
                    LazyBatchOwner {
                        id: 4,
                        target: Lazy::empty(),
                    },
                ];
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                    vec!["id".into(), "__sqlmodel_lookup_index".into()],
                    vec![key.clone(), Value::BigInt(0)],
                )]));
                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_many::<_, ArrayKey, _>(&cx, &owners, |owner| &owner.target)
                            .await
                    ),
                    2
                );
                assert!(owners.iter().all(|owner| owner.target.is_loaded()));
                assert_eq!(owners[0].target.get().unwrap().id, key);
                assert_eq!(owners[1].target.get().unwrap().id, key);
                assert!(owners[2].target.get().is_none());
                assert!(owners[3].target.get().is_none());
                let guard = state.lock().unwrap();
                assert_eq!(guard.query_calls, 2);
                assert_eq!(guard.queried[1].1, [key.clone(), missing]);
                assert!(guard.queried[1].0.contains("\"id\" IN ($1)"));
                assert!(guard.queried[1].0.contains("\"id\" IN ($2)"));
                assert!(!guard.queried[1].0.contains("$3"));
            });
            assert_eq!(lazy.get().unwrap().id, key);
            let guard = state.lock().unwrap();
            assert_eq!(guard.queried[0].1, [key]);
            assert!(guard.queried[0].0.contains("\"id\" = $1"));
            assert!(!guard.queried[0].0.contains("$2"));
        }
    }

    #[test]
    fn load_many_rejects_malformed_rows_without_publishing_a_valid_prefix() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();

        for malformed in [
            Row::new(vec!["id".into()], vec![Value::BigInt(2)]),
            Row::new(
                vec!["id".into(), "name".into()],
                vec![Value::BigInt(2), Value::BigInt(99)],
            ),
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                let original =
                    unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).expect("existing team");
                let key = ObjectKey::from_model(&original);
                let heroes = [
                    Hero {
                        id: Some(1),
                        team: Lazy::from_fk(1_i64),
                    },
                    Hero {
                        id: Some(2),
                        team: Lazy::from_fk(3_i64),
                    },
                    Hero {
                        id: Some(3),
                        team: Lazy::from_fk(2_i64),
                    },
                    Hero {
                        id: Some(4),
                        team: Lazy::empty(),
                    },
                ];
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                    Row::new(
                        vec!["id".into(), "name".into()],
                        vec![Value::BigInt(1), Value::Text("Changed on server".into())],
                    ),
                    Row::new(
                        vec!["id".into(), "name".into()],
                        vec![Value::BigInt(3), Value::Text("Third team".into())],
                    ),
                    malformed,
                ]));

                assert!(matches!(
                    session.load_many::<Hero, Team, _>(&cx, &heroes, |hero| &hero.team).await,
                    Outcome::Err(Error::Type(error)) if error.column.as_deref() == Some("name")
                ));
                assert!(heroes.iter().all(|hero| !hero.team.is_loaded()));
                assert_eq!(session.tracked_count(), 1, "valid prefix was not enrolled");
                assert_eq!(session.tracked::<Team>(&key), Some(original));
                assert!(
                    !session
                        .identity_map
                        .contains_key(&ObjectKey::from_pk::<Team>(&[Value::BigInt(3)]))
                );

                // A corrected result can still populate every cache, including
                // a genuinely missing foreign key and an empty relationship.
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                    Row::new(
                        vec!["id".into(), "name".into()],
                        vec![Value::Int(1), Value::Text("Changed on server".into())],
                    ),
                    Row::new(
                        vec!["id".into(), "name".into()],
                        vec![Value::SmallInt(3), Value::Text("Third team".into())],
                    ),
                ]));
                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_many::<Hero, Team, _>(&cx, &heroes, |hero| &hero.team)
                            .await
                    ),
                    2
                );
                assert_eq!(heroes[0].team.get().unwrap().name, "Changed on server");
                assert_eq!(heroes[1].team.get().unwrap().name, "Third team");
                assert!(heroes[2].team.get().is_none());
                assert!(heroes[3].team.get().is_none());
                assert!(heroes.iter().all(|hero| hero.team.is_loaded()));
                assert_eq!(session.tracked_count(), 2);
                assert_eq!(state.lock().unwrap().query_calls, 3);

                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_many::<Hero, Team, _>(&cx, &heroes, |hero| &hero.team)
                            .await
                    ),
                    0
                );
                assert_eq!(
                    state.lock().unwrap().query_calls,
                    3,
                    "successful caches are reused"
                );
            });
        }
    }

    #[test]
    fn test_load_many_single_query_and_populates_lazy() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        let heroes = vec![
            Hero {
                id: Some(1),
                team: Lazy::from_fk(1_i64),
            },
            Hero {
                id: Some(2),
                team: Lazy::from_fk(2_i64),
            },
            Hero {
                id: Some(3),
                team: Lazy::from_fk(1_i64),
            },
            Hero {
                id: Some(4),
                team: Lazy::empty(),
            },
            Hero {
                id: Some(5),
                team: Lazy::from_fk(999_i64),
            },
        ];

        rt.block_on(async {
            let loaded = unwrap_outcome(
                session
                    .load_many::<Hero, Team, _>(&cx, &heroes, |h| &h.team)
                    .await,
            );
            assert_eq!(loaded, 3);

            // Populated / cached
            assert!(heroes[0].team.is_loaded());
            assert_eq!(heroes[0].team.get().unwrap().name, "Avengers");
            assert_eq!(heroes[1].team.get().unwrap().name, "X-Men");
            assert_eq!(heroes[2].team.get().unwrap().name, "Avengers");

            // Empty FK gets cached as loaded-none
            assert!(heroes[3].team.is_loaded());
            assert!(heroes[3].team.get().is_none());

            // Missing object gets cached as loaded-none
            assert!(heroes[4].team.is_loaded());
            assert!(heroes[4].team.get().is_none());

            // Identity map populated: get() should not hit the connection again
            let team1 = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await);
            assert_eq!(
                team1,
                Some(Team {
                    id: Some(1),
                    name: "Avengers".to_string()
                })
            );
        });

        assert_eq!(state.lock().expect("lock poisoned").query_calls, 1);
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct HeroChild {
        id: Option<i64>,
        team_id: i64,
    }

    impl Model for HeroChild {
        const TABLE_NAME: &'static str = "heroes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("team_id", Value::BigInt(self.team_id)),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            let id: i64 = row.get_named("id")?;
            let team_id: i64 = row.get_named("team_id")?;
            Ok(Self {
                id: Some(id),
                team_id,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            self.id
                .map_or_else(|| vec![Value::Null], |id| vec![Value::BigInt(id)])
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TeamWithHeroes {
        id: Option<i64>,
        heroes: sqlmodel_core::RelatedMany<HeroChild>,
    }

    impl Model for TeamWithHeroes {
        const TABLE_NAME: &'static str = "teams";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [sqlmodel_core::RelationshipInfo] =
            &[sqlmodel_core::RelationshipInfo::new(
                "heroes",
                "heroes",
                sqlmodel_core::RelationshipKind::OneToMany,
            )
            .remote_key("team_id")
            .cascade_delete(true)];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] =
                &[
                    sqlmodel_core::FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                        .primary_key(true),
                ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("id", self.id.map_or(Value::Null, Value::BigInt))]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            let id: i64 = row.get_named("id")?;
            Ok(Self {
                id: Some(id),
                heroes: sqlmodel_core::RelatedMany::new("team_id"),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            self.id
                .map_or_else(|| vec![Value::Null], |id| vec![Value::BigInt(id)])
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TeamWithHeroesPassive {
        id: Option<i64>,
        heroes: sqlmodel_core::RelatedMany<HeroChild>,
    }

    impl Model for TeamWithHeroesPassive {
        const TABLE_NAME: &'static str = "teams_passive";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [sqlmodel_core::RelationshipInfo] =
            &[sqlmodel_core::RelationshipInfo::new(
                "heroes",
                "heroes",
                sqlmodel_core::RelationshipKind::OneToMany,
            )
            .remote_key("team_id")
            .cascade_delete(true)
            .passive_deletes(sqlmodel_core::PassiveDeletes::Passive)];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("id", self.id.map_or(Value::Null, Value::BigInt))]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            let id: i64 = row.get_named("id")?;
            Ok(Self {
                id: Some(id),
                heroes: sqlmodel_core::RelatedMany::new("team_id"),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            self.id
                .map_or_else(|| vec![Value::Null], |id| vec![Value::BigInt(id)])
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct HeroCompositeChild {
        id: Option<i64>,
        team_id1: i64,
        team_id2: i64,
    }

    impl Model for HeroCompositeChild {
        const TABLE_NAME: &'static str = "heroes_composite";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("team_id1", Value::BigInt(self.team_id1)),
                ("team_id2", Value::BigInt(self.team_id2)),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            let id: i64 = row.get_named("id")?;
            let team_id1: i64 = row.get_named("team_id1")?;
            let team_id2: i64 = row.get_named("team_id2")?;
            Ok(Self {
                id: Some(id),
                team_id1,
                team_id2,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            self.id
                .map_or_else(|| vec![Value::Null], |id| vec![Value::BigInt(id)])
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TeamComposite {
        id1: Option<i64>,
        id2: Option<i64>,
    }

    impl Model for TeamComposite {
        const TABLE_NAME: &'static str = "teams_composite";
        const PRIMARY_KEY: &'static [&'static str] = &["id1", "id2"];
        const RELATIONSHIPS: &'static [sqlmodel_core::RelationshipInfo] =
            &[sqlmodel_core::RelationshipInfo::new(
                "heroes",
                "heroes_composite",
                sqlmodel_core::RelationshipKind::OneToMany,
            )
            .remote_keys(&["team_id1", "team_id2"])
            .cascade_delete(true)];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id1", self.id1.map_or(Value::Null, Value::BigInt)),
                ("id2", self.id2.map_or(Value::Null, Value::BigInt)),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            let id1: i64 = row.get_named("id1")?;
            let id2: i64 = row.get_named("id2")?;
            Ok(Self {
                id1: Some(id1),
                id2: Some(id2),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            match (self.id1, self.id2) {
                (Some(a), Some(b)) => vec![Value::BigInt(a), Value::BigInt(b)],
                _ => vec![Value::Null, Value::Null],
            }
        }

        fn is_new(&self) -> bool {
            self.id1.is_none() || self.id2.is_none()
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct TeamCompositePassive {
        id1: Option<i64>,
        id2: Option<i64>,
    }

    impl Model for TeamCompositePassive {
        const TABLE_NAME: &'static str = "teams_composite_passive";
        const PRIMARY_KEY: &'static [&'static str] = &["id1", "id2"];
        const RELATIONSHIPS: &'static [sqlmodel_core::RelationshipInfo] =
            &[sqlmodel_core::RelationshipInfo::new(
                "heroes",
                "heroes_composite",
                sqlmodel_core::RelationshipKind::OneToMany,
            )
            .remote_keys(&["team_id1", "team_id2"])
            .cascade_delete(true)
            .passive_deletes(sqlmodel_core::PassiveDeletes::Passive)];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id1", self.id1.map_or(Value::Null, Value::BigInt)),
                ("id2", self.id2.map_or(Value::Null, Value::BigInt)),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            let id1: i64 = row.get_named("id1")?;
            let id2: i64 = row.get_named("id2")?;
            Ok(Self {
                id1: Some(id1),
                id2: Some(id2),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            match (self.id1, self.id2) {
                (Some(a), Some(b)) => vec![Value::BigInt(a), Value::BigInt(b)],
                _ => vec![Value::Null, Value::Null],
            }
        }

        fn is_new(&self) -> bool {
            self.id1.is_none() || self.id2.is_none()
        }
    }

    #[test]
    fn one_to_many_rejects_bad_rows_without_changing_relationships_or_identity_map() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();

        for (malformed, column) in [
            (
                Row::new(
                    vec!["id".into(), "team_id".into(), "__parent_pk".into()],
                    vec![
                        Value::BigInt(102),
                        Value::Text("invalid".into()),
                        Value::BigInt(1),
                    ],
                ),
                "team_id",
            ),
            (
                Row::new(
                    vec!["team_id".into(), "__parent_pk".into()],
                    vec![Value::BigInt(1), Value::BigInt(1)],
                ),
                "id",
            ),
            (
                Row::new(
                    vec!["id".into(), "team_id".into()],
                    vec![Value::BigInt(102), Value::BigInt(1)],
                ),
                "__parent_pk",
            ),
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let mut teams = [
                TeamWithHeroes {
                    id: Some(1),
                    heroes: sqlmodel_core::RelatedMany::with_parent_pk("team_id", 77_i64),
                },
                TeamWithHeroes {
                    id: Some(2),
                    heroes: sqlmodel_core::RelatedMany::new("team_id"),
                },
                TeamWithHeroes {
                    id: None,
                    heroes: sqlmodel_core::RelatedMany::new("team_id"),
                },
                TeamWithHeroes {
                    id: Some(1),
                    heroes: sqlmodel_core::RelatedMany::new("team_id"),
                },
            ];
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                Row::new(
                    vec!["id".into(), "team_id".into(), "__parent_pk".into()],
                    vec![Value::BigInt(101), Value::BigInt(1), Value::BigInt(1)],
                ),
                malformed,
            ]));

            rt.block_on(async {
                assert!(matches!(
                    session.load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
                        &cx,
                        &mut teams,
                        |team| &mut team.heroes,
                        |team| team.id.map_or(Value::Null, Value::BigInt),
                    ).await,
                    Outcome::Err(Error::Type(error)) if error.column.as_deref() == Some(column)
                ));
                assert!(teams.iter().all(|team| !team.heroes.is_loaded()));
                assert_eq!(teams[0].heroes.parent_pk(), Some(&Value::BigInt(77)));
                assert!(
                    teams[1..]
                        .iter()
                        .all(|team| team.heroes.parent_pk().is_none())
                );
                assert_eq!(session.tracked_count(), 0, "valid prefix was not enrolled");

                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                    Row::new(
                        vec!["id".into(), "team_id".into(), "__parent_pk".into()],
                        vec![Value::BigInt(101), Value::BigInt(1), Value::Int(1)],
                    ),
                    Row::new(
                        vec!["id".into(), "team_id".into(), "__parent_pk".into()],
                        vec![Value::BigInt(102), Value::BigInt(1), Value::SmallInt(1)],
                    ),
                ]));
                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
                                &cx,
                                &mut teams,
                                |team| &mut team.heroes,
                                |team| team.id.map_or(Value::Null, Value::BigInt),
                            )
                            .await
                    ),
                    4,
                    "both instances of the same parent receive their children"
                );
                for index in [0, 3] {
                    assert_eq!(
                        teams[index]
                            .heroes
                            .iter()
                            .map(|child| child.id)
                            .collect::<Vec<_>>(),
                        vec![Some(101), Some(102)]
                    );
                    assert_eq!(teams[index].heroes.parent_pk(), Some(&Value::BigInt(1)));
                }
                assert!(teams[1].heroes.get().unwrap().is_empty());
                assert_eq!(teams[1].heroes.parent_pk(), Some(&Value::BigInt(2)));
                assert!(teams[2].heroes.get().unwrap().is_empty());
                assert_eq!(teams[2].heroes.parent_pk(), Some(&Value::Null));
                assert_eq!(session.tracked_count(), 2);
                let child = unwrap_outcome(session.get::<HeroChild>(&cx, 101_i64).await).unwrap();
                assert_eq!(child.team_id, 1);
                assert_eq!(
                    state.lock().unwrap().query_calls,
                    2,
                    "children use the identity map"
                );

                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
                                &cx,
                                &mut teams,
                                |team| &mut team.heroes,
                                |team| team.id.map_or(Value::Null, Value::BigInt),
                            )
                            .await
                    ),
                    0
                );
                assert_eq!(state.lock().unwrap().query_calls, 2);
            });
        }
    }

    #[test]
    fn one_to_many_query_interruptions_leave_unsaved_parents_unloaded() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let mut teams = [
            TeamWithHeroes {
                id: Some(1),
                heroes: sqlmodel_core::RelatedMany::new("team_id"),
            },
            TeamWithHeroes {
                id: None,
                heroes: sqlmodel_core::RelatedMany::new("team_id"),
            },
        ];

        for terminal in [
            RetryTerminal::Error,
            RetryTerminal::Cancelled,
            RetryTerminal::Panicked,
        ] {
            state.lock().unwrap().query_outcome =
                Some(retry_terminal(terminal, "relationship query interrupted"));
            assert_retry_terminal(
                rt.block_on(session.load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
                    &cx,
                    &mut teams,
                    |team| &mut team.heroes,
                    |team| team.id.map_or(Value::Null, Value::BigInt),
                )),
                terminal,
                "relationship query interrupted",
            );
            assert!(teams.iter().all(|team| !team.heroes.is_loaded()));
            assert!(teams.iter().all(|team| team.heroes.parent_pk().is_none()));
            assert_eq!(session.tracked_count(), 0);
        }

        state.lock().unwrap().stall_query = true;
        let mut load = Box::pin(session.load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
            &cx,
            &mut teams,
            |team| &mut team.heroes,
            |team| team.id.map_or(Value::Null, Value::BigInt),
        ));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(load.as_mut().poll(&mut context).is_pending());
        drop(load);
        assert!(teams.iter().all(|team| !team.heroes.is_loaded()));
        assert!(teams.iter().all(|team| team.heroes.parent_pk().is_none()));
        assert_eq!(session.tracked_count(), 0);

        // An all-unsaved batch succeeds without dispatching a query, even when
        // the connection would otherwise suspend.
        assert_eq!(
            unwrap_outcome(rt.block_on(
                session.load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
                    &cx,
                    &mut teams[1..],
                    |team| &mut team.heroes,
                    |team| team.id.map_or(Value::Null, Value::BigInt),
                )
            )),
            0
        );
        assert_eq!(state.lock().unwrap().query_calls, 4);
        assert!(teams[1].heroes.get().unwrap().is_empty());
        assert_eq!(teams[1].heroes.parent_pk(), Some(&Value::Null));
        assert!(!teams[0].heroes.is_loaded());
    }

    #[test]
    fn collection_key_lookup_keeps_binding_types_while_matching_driver_values() {
        let mut groups = CollectionBatchKeys::default();
        let original = Value::Array(vec![Value::Bool(true), Value::Float(-0.0)]);
        let stored = Value::Array(vec![Value::Int(1), Value::Double(0.0)]);
        assert_eq!(groups.insert(original.clone()), 0);
        assert_eq!(groups.lookup(&stored), Some(0));
        assert_eq!(groups.insert(stored), 0);
        assert_eq!(groups.values, vec![original]);
    }

    #[derive(Debug, Clone)]
    struct NamedCollectionOwner {
        key: String,
        children: sqlmodel_core::RelatedMany<Team>,
    }

    impl NamedCollectionOwner {
        fn new(key: impl Into<String>) -> Self {
            Self {
                key: key.into(),
                children: sqlmodel_core::RelatedMany::new("name"),
            }
        }
    }

    impl Model for NamedCollectionOwner {
        const TABLE_NAME: &'static str = "collection_owners";
        const PRIMARY_KEY: &'static [&'static str] = &["key"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            static FIELDS: &[sqlmodel_core::FieldInfo] =
                &[
                    sqlmodel_core::FieldInfo::new("key", "key", sqlmodel_core::SqlType::Text)
                        .primary_key(true),
                ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("key", Value::from(self.key.clone()))]
        }

        fn from_row(row: &Row) -> Result<Self, Error> {
            Ok(Self::new(row.get_named::<String>("key")?))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::from(self.key.clone())]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    fn collection_team_row(id: i64, name: &str, index: i64) -> Row {
        Row::new(
            vec!["id".into(), "name".into(), "__sqlmodel_parent_index".into()],
            vec![Value::BigInt(id), Value::from(name), Value::BigInt(index)],
        )
    }

    #[test]
    fn collection_indices_keep_native_membership_and_all_pending_children() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let mut owners = ["ALPHA", "alpha", "BETA", "missing"].map(NamedCollectionOwner::new);
        runtime.block_on(async {
            for (id, name) in [(1, "Alpha"), (2, "Beta"), (3, "Alpha")] {
                state.lock().unwrap().query_outcome =
                    Some(Outcome::Ok(vec![collection_team_row(id, name, 0)]));
                unwrap_outcome(session.get::<Team>(&cx, id).await).unwrap();
            }
            unwrap_outcome(session.begin(&cx).await);
            session.mark_dirty(&Team {
                id: Some(1),
                name: "bEtA".into(),
            });
            session.delete(&Team {
                id: Some(2),
                name: "Beta".into(),
            });
            let first = session.add(&Team {
                id: None,
                name: "alpha".into(),
            });
            let second = session.add(&Team {
                id: None,
                name: "AlPhA".into(),
            });
            assert_ne!(first, second);
            state.lock().unwrap().query_outcomes = [
                Outcome::Ok(vec![
                    collection_team_row(1, "Alpha", 0),
                    collection_team_row(1, "Alpha", 1),
                    collection_team_row(2, "Beta", 2),
                    collection_team_row(3, "Alpha", 0),
                    collection_team_row(3, "Alpha", 1),
                ]),
                Outcome::Ok(vec![
                    pending_relationship_comparison_row(0, 1),
                    pending_relationship_comparison_row(0, 4),
                    pending_relationship_comparison_row(1, 1),
                    pending_relationship_comparison_row(1, 4),
                    pending_relationship_comparison_row(2, 5),
                ]),
            ]
            .into_iter()
            .collect();
            assert_eq!(
                unwrap_outcome(
                    session
                        .load_one_to_many(
                            &cx,
                            &mut owners,
                            |owner| &mut owner.children,
                            |owner| Value::from(owner.key.clone()),
                        )
                        .await
                ),
                7
            );
            for owner in &owners[..2] {
                let children = owner.children.get().unwrap();
                assert_eq!(children.len(), 3);
                assert!(children.iter().any(|child| child.id == Some(3)));
                assert_eq!(
                    children.iter().filter(|child| child.id.is_none()).count(),
                    2
                );
            }
            assert_eq!(
                owners[2].children.get().unwrap(),
                &[Team {
                    id: Some(1),
                    name: "bEtA".into(),
                }]
            );
            assert!(owners[3].children.get().unwrap().is_empty());
            assert_eq!(session.pending_new_count(), 2);
            assert_eq!(session.pending_dirty_count(), 1);
            assert_eq!(session.pending_delete_count(), 1);
            assert!(session.tracked::<Team>(&first).is_some());
            assert!(session.tracked::<Team>(&second).is_some());
            unwrap_outcome(session.rollback(&cx).await);
        });
    }

    #[test]
    fn collection_pending_comparison_failure_does_not_publish_database_prefix() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for failure in [
            RetryTerminal::Error,
            RetryTerminal::Cancelled,
            RetryTerminal::Panicked,
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let token = session.add(&Team {
                id: None,
                name: "alpha".into(),
            });
            let mut owners = [NamedCollectionOwner::new("ALPHA")];
            state.lock().unwrap().query_outcomes = [
                Outcome::Ok(vec![collection_team_row(23, "Alpha", 0)]),
                retry_terminal(failure, "pending collection comparison interrupted"),
            ]
            .into_iter()
            .collect();
            let result = runtime.block_on(session.load_one_to_many(
                &cx,
                &mut owners,
                |owner| &mut owner.children,
                |owner| Value::from(owner.key.clone()),
            ));
            assert_retry_terminal(result, failure, "pending collection comparison interrupted");
            assert!(!owners[0].children.is_loaded());
            assert!(owners[0].children.parent_pk().is_none());
            assert_eq!(session.tracked_count(), 1);
            assert_eq!(session.pending_new_count(), 1);
            assert!(session.tracked::<Team>(&token).is_some());
            assert_eq!(state.lock().unwrap().execute_calls, 0);
        }
    }

    #[test]
    fn dropped_collection_comparison_retains_pending_state_and_can_retry() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let token = session.add(&Team {
            id: None,
            name: "alpha".into(),
        });
        let mut owners = [NamedCollectionOwner::new("ALPHA")];
        state.lock().unwrap().query_outcomes =
            [Outcome::Ok(vec![collection_team_row(23, "Alpha", 0)])]
                .into_iter()
                .collect();
        state.lock().unwrap().stall_query = true;
        let mut future = Box::pin(session.load_one_to_many(
            &cx,
            &mut owners,
            |owner| &mut owner.children,
            |owner| Value::from(owner.key.clone()),
        ));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(future.as_mut().poll(&mut context).is_pending());
        drop(future);
        assert_eq!(state.lock().unwrap().query_calls, 2);
        assert!(!owners[0].children.is_loaded());
        assert_eq!(session.tracked_count(), 1);
        assert_eq!(session.pending_new_count(), 1);
        assert!(session.tracked::<Team>(&token).is_some());
        state.lock().unwrap().stall_query = false;
        state.lock().unwrap().query_outcomes = [
            Outcome::Ok(vec![collection_team_row(23, "Alpha", 0)]),
            Outcome::Ok(vec![pending_relationship_comparison_row(0, 1)]),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            unwrap_outcome(runtime.block_on(session.load_one_to_many(
                &cx,
                &mut owners,
                |owner| &mut owner.children,
                |owner| Value::from(owner.key.clone()),
            ))),
            2
        );
        assert_eq!(session.tracked_count(), 2);
        assert_eq!(session.pending_new_count(), 1);
    }

    #[test]
    fn collection_native_batches_validate_global_request_indices_before_publication() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for last_index in [-1, 500, 501] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let mut owners: Vec<_> = (0..501)
                .map(|index| NamedCollectionOwner::new(format!("key-{index}")))
                .collect();
            state.lock().unwrap().query_outcomes = [
                Outcome::Ok(vec![collection_team_row(23, "key-0", 0)]),
                Outcome::Ok(vec![collection_team_row(24, "key-500", last_index)]),
            ]
            .into_iter()
            .collect();
            let result = runtime.block_on(session.load_one_to_many(
                &cx,
                &mut owners,
                |owner| &mut owner.children,
                |owner| Value::from(owner.key.clone()),
            ));
            if last_index == 500 {
                assert_eq!(unwrap_outcome(result), 2);
                assert_eq!(owners[0].children.get().unwrap()[0].id, Some(23));
                assert_eq!(owners[500].children.get().unwrap()[0].id, Some(24));
                assert_eq!(session.tracked_count(), 2);
            } else {
                assert!(matches!(result, Outcome::Err(Error::Custom(message))
                    if message.contains("invalid request index")));
                assert!(owners.iter().all(|owner| !owner.children.is_loaded()));
                assert_eq!(session.tracked_count(), 0);
            }
            let state = state.lock().unwrap();
            assert_eq!(state.queried.len(), 2);
            assert_eq!(state.queried[0].1.len(), 500);
            assert_eq!(state.queried[1].1, [Value::from("key-500")]);
            assert!(state.queried[1].0.contains("SELECT 500 AS"));
        }
    }

    #[test]
    fn one_to_many_composite_batches_validate_all_rows_and_bind_unique_tuples() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let mut teams: Vec<_> = [Some(1), Some(2), Some(1), None]
            .into_iter()
            .map(|id| TeamWithHeroes {
                id,
                heroes: sqlmodel_core::RelatedMany::with_key_columns(&[], &["team_id", "id"]),
            })
            .collect();
        let key = |t: &TeamWithHeroes| {
            Value::Array(vec![
                t.id.map_or(Value::Null, Value::BigInt),
                Value::Int(11),
            ])
        };
        let good = Row::new(
            vec![
                "id".into(),
                "team_id".into(),
                "__parent_pk0".into(),
                "__parent_pk1".into(),
            ],
            vec![
                Value::Int(11),
                Value::Int(1),
                Value::Int(1),
                Value::BigInt(11),
            ],
        );
        for bad in [
            Row::new(vec!["__parent_pk0".into()], vec![Value::Int(1)]),
            Row::new(
                vec!["__parent_pk0".into(), "__parent_pk1".into()],
                vec![Value::Int(11), Value::Int(1)],
            ),
        ] {
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![good.clone(), bad]));
            let result =
                runtime.block_on(session.load_one_to_many(&cx, &mut teams, |t| &mut t.heroes, key));
            assert!(matches!(result, Outcome::Err(_)));
            assert_eq!(session.tracked_count(), 0);
            assert!(
                teams
                    .iter()
                    .all(|t| !t.heroes.is_loaded() && t.heroes.parent_pk().is_none())
            );
        }
        state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![good]));
        assert_eq!(
            unwrap_outcome(runtime.block_on(session.load_one_to_many(
                &cx,
                &mut teams,
                |t| &mut t.heroes,
                key
            ))),
            2
        );
        assert_eq!(
            teams.iter().map(|t| t.heroes.len()).collect::<Vec<_>>(),
            [1, 0, 1, 0]
        );
        assert_eq!(teams[3].heroes.parent_pk(), Some(&key(&teams[3])));
        let state = state.lock().unwrap();
        let (sql, bindings) = state.queried.last().unwrap();
        assert!(sql.contains(" OR ") && sql.contains(" AND "));
        assert_eq!(
            bindings,
            &[
                Value::BigInt(1),
                Value::Int(11),
                Value::BigInt(2),
                Value::Int(11)
            ]
        );
    }

    #[test]
    fn one_to_many_preserves_pending_membership_and_rollback_snapshots() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let row = |id, team_id| {
            Row::new(
                vec!["id".into(), "team_id".into(), "__parent_pk".into()],
                vec![
                    Value::BigInt(id),
                    Value::BigInt(team_id),
                    Value::BigInt(team_id),
                ],
            )
        };
        let parent = |id| TeamWithHeroes {
            id: Some(id),
            heroes: sqlmodel_core::RelatedMany::new("team_id"),
        };
        let child = |id, team_id| HeroChild { id, team_id };
        let mut baseline = [parent(1), parent(2), parent(9)];
        state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
            row(101, 1),
            row(102, 1),
            row(103, 2),
            row(104, 9),
        ]));
        runtime.block_on(async {
            assert_eq!(
                unwrap_outcome(
                    session
                        .load_one_to_many(
                            &cx,
                            &mut baseline,
                            |team| &mut team.heroes,
                            |team| Value::BigInt(team.id.unwrap()),
                        )
                        .await
                ),
                4
            );
            unwrap_outcome(session.begin(&cx).await);
            session.mark_dirty(&child(Some(101), 2));
            session.mark_dirty(&child(Some(104), 1));
            session.delete(&child(Some(102), 1));
            let first = session.add(&child(None, 1));
            let second = session.add(&child(None, 1));
            assert_ne!(
                first, second,
                "distinct generated-key children must survive"
            );
            session.add(&child(Some(105), 2));
            let clean_key = ObjectKey::from_model(&child(Some(103), 2));
            session
                .identity_map
                .get_mut(&clean_key)
                .unwrap()
                .shared_row_stale = true;
            let original = session.identity_map[&clean_key].original_state.clone();
            let tracked_count = session.tracked_count();
            let mut parents = [parent(1), parent(2)];

            // A valid refreshed prefix followed by a malformed row must not
            // publish either the database prefix or any pending local child.
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                row(103, 1),
                Row::new(
                    vec!["team_id".into(), "__parent_pk".into()],
                    vec![Value::BigInt(1), Value::BigInt(1)],
                ),
            ]));
            assert!(matches!(
                session
                    .load_one_to_many(
                        &cx,
                        &mut parents,
                        |team| &mut team.heroes,
                        |team| Value::BigInt(team.id.unwrap()),
                    )
                    .await,
                Outcome::Err(_)
            ));
            assert!(parents.iter().all(|team| !team.heroes.is_loaded()));
            assert_eq!(session.tracked_count(), tracked_count);
            assert_eq!(session.identity_map[&clean_key].original_state, original);
            assert!(!session.rollback_snapshots.contains_key(&clean_key));
            assert!(session.identity_map[&clean_key].shared_row_stale);

            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                row(101, 1),
                row(102, 1),
                row(103, 1),
                row(103, 1),
            ]));
            assert_eq!(
                unwrap_outcome(
                    session
                        .load_one_to_many(
                            &cx,
                            &mut parents,
                            |team| &mut team.heroes,
                            |team| Value::BigInt(team.id.unwrap()),
                        )
                        .await
                ),
                6
            );
            let ids = |team: &TeamWithHeroes| {
                let mut values = team.heroes.iter().map(|hero| hero.id).collect::<Vec<_>>();
                values.sort();
                values
            };
            assert_eq!(ids(&parents[0]), [None, None, Some(103), Some(104)]);
            assert_eq!(ids(&parents[1]), [Some(101), Some(105)]);
            assert!(parents.iter().all(|team| {
                team.heroes
                    .iter()
                    .all(|hero| hero.team_id == team.id.unwrap())
            }));
            assert_eq!(session.pending_new_count(), 3);
            assert_eq!(session.pending_dirty_count(), 2);
            assert_eq!(session.pending_delete_count(), 1);
            assert_eq!(session.tracked_count(), tracked_count);
            assert!(!session.identity_map[&clean_key].shared_row_stale);
            assert_eq!(
                unwrap_outcome(session.get::<HeroChild>(&cx, 103_i64).await)
                    .unwrap()
                    .team_id,
                1,
                "a clean tracked child is refreshed from the collection query"
            );
            assert_eq!(
                session.rollback_snapshots.get(&clean_key),
                original.as_ref()
            );

            unwrap_outcome(session.rollback(&cx).await);
            assert_eq!(session.identity_map[&clean_key].original_state, original);
            assert_eq!(
                session.object_state(&child(Some(102), 1)),
                Some(ObjectState::Expired)
            );
            assert!(!session.identity_map.contains_key(&first));
            assert!(!session.identity_map.contains_key(&second));
        });
    }

    #[test]
    fn pending_collection_membership_uses_the_complete_foreign_key_tuple() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let mut parents = [1, 2].map(|id| TeamWithHeroes {
            id: Some(id),
            heroes: sqlmodel_core::RelatedMany::with_key_columns(&[], &["team_id", "id"]),
        });
        runtime.block_on(async {
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                vec!["id".into(), "team_id".into()],
                vec![Value::BigInt(11), Value::BigInt(1)],
            )]));
            let mut moved = unwrap_outcome(session.get::<HeroChild>(&cx, 11_i64).await).unwrap();
            moved.team_id = 2;
            session.mark_dirty(&moved);
            session.add(&HeroChild {
                id: Some(12),
                team_id: 1,
            });
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                vec![
                    "id".into(),
                    "team_id".into(),
                    "__parent_pk0".into(),
                    "__parent_pk1".into(),
                ],
                vec![
                    Value::BigInt(11),
                    Value::BigInt(1),
                    Value::Int(1),
                    Value::SmallInt(11),
                ],
            )]));
            assert_eq!(
                unwrap_outcome(
                    session
                        .load_one_to_many(
                            &cx,
                            &mut parents,
                            |team| &mut team.heroes,
                            |team| Value::Array(vec![
                                Value::BigInt(team.id.unwrap()),
                                Value::Int(11)
                            ]),
                        )
                        .await
                ),
                1
            );
            assert!(parents[0].heroes.get().unwrap().is_empty());
            assert_eq!(
                parents[1]
                    .heroes
                    .iter()
                    .map(|hero| hero.id)
                    .collect::<Vec<_>>(),
                [Some(11)]
            );
            assert_eq!(parents[1].heroes.get().unwrap()[0].team_id, 2);
            assert_eq!(
                session.pending_new_count(),
                1,
                "the crossed tuple is not enrolled in a collection"
            );
            assert_eq!(session.pending_dirty_count(), 1);
        });
    }

    #[test]
    fn one_to_many_rejects_incompatible_mappings_before_cache_or_query() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let link = sqlmodel_core::LinkTableInfo::new("links", "parent", "child");
        let parent = |id, heroes| TeamWithHeroes { id, heroes };
        for invalid in [
            sqlmodel_core::RelatedMany::default(),
            sqlmodel_core::RelatedMany::new("other_id"),
            sqlmodel_core::RelatedMany::with_link_table(link),
        ] {
            let mut parents = vec![
                parent(None, sqlmodel_core::RelatedMany::new("team_id")),
                parent(Some(1), sqlmodel_core::RelatedMany::new("team_id")),
                parent(Some(2), invalid),
            ];
            let result = rt.block_on(session.load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
                &cx,
                &mut parents,
                |team| &mut team.heroes,
                |team| team.id.map_or(Value::Null, Value::BigInt),
            ));
            assert!(matches!(result, Outcome::Err(Error::Custom(_))));
            for team in &parents {
                assert!(!team.heroes.is_loaded());
                assert!(team.heroes.parent_pk().is_none());
            }
        }
        assert_eq!(state.lock().unwrap().query_calls, 0);
    }

    #[test]
    fn test_load_one_to_many_single_query_and_populates_related_many() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        let mut teams = vec![
            TeamWithHeroes {
                id: Some(1),
                heroes: sqlmodel_core::RelatedMany::new("team_id"),
            },
            TeamWithHeroes {
                id: Some(2),
                heroes: sqlmodel_core::RelatedMany::new("team_id"),
            },
            TeamWithHeroes {
                id: None,
                heroes: sqlmodel_core::RelatedMany::new("team_id"),
            },
        ];

        rt.block_on(async {
            let loaded = unwrap_outcome(
                session
                    .load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
                        &cx,
                        &mut teams,
                        |t| &mut t.heroes,
                        |t| t.id.map_or(Value::Null, Value::BigInt),
                    )
                    .await,
            );
            assert_eq!(loaded, 3);

            assert!(teams[0].heroes.is_loaded());
            assert_eq!(teams[0].heroes.len(), 2);
            assert_eq!(teams[0].heroes.parent_pk(), Some(&Value::BigInt(1)));

            assert!(teams[1].heroes.is_loaded());
            assert_eq!(teams[1].heroes.len(), 1);
            assert_eq!(teams[1].heroes.parent_pk(), Some(&Value::BigInt(2)));

            // Unsaved parent gets an empty, loaded collection without querying.
            assert!(teams[2].heroes.is_loaded());
            assert_eq!(teams[2].heroes.len(), 0);
            assert_eq!(teams[2].heroes.parent_pk(), Some(&Value::Null));
        });

        assert_eq!(state.lock().expect("lock poisoned").query_calls, 1);
        let sql = state
            .lock()
            .expect("lock poisoned")
            .last_sql
            .clone()
            .expect("sql captured");
        assert!(sql.contains("FROM"), "expected SQL to contain FROM");
        assert!(
            sql.contains("heroes"),
            "expected SQL to target heroes table"
        );
        assert!(
            sql.contains("$1"),
            "expected Postgres-style placeholders ($1, $2, ...)"
        );
        assert!(
            sql.contains("$2"),
            "expected Postgres-style placeholders ($1, $2, ...)"
        );
    }

    #[test]
    fn test_flush_cascade_delete_one_to_many_deletes_children_first() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::with_config(
            conn,
            SessionConfig {
                auto_begin: false,
                auto_flush: false,
                expire_on_commit: true,
                transaction_mode: TransactionMode::Default,
            },
        );

        rt.block_on(async {
            unwrap_outcome(session.begin(&cx).await);
            // Load a parent so it's tracked as Persistent (MockConnection returns a row for id=1).
            let team = unwrap_outcome(session.get::<TeamWithHeroes>(&cx, 1_i64).await).unwrap();

            // Load children into identity map via one-to-many batch loader.
            let mut teams = vec![team.clone()];
            let loaded = unwrap_outcome(
                session
                    .load_one_to_many::<TeamWithHeroes, HeroChild, _, _>(
                        &cx,
                        &mut teams,
                        |t| &mut t.heroes,
                        |t| t.id.map_or(Value::Null, Value::BigInt),
                    )
                    .await,
            );
            assert_eq!(loaded, 2);

            // Mark parent for deletion and flush.
            session.delete(&team);
            unwrap_outcome(session.flush(&cx).await);

            // Parent + children should be gone from the identity map after flush.
            assert_eq!(session.tracked_count(), 0);
        });

        let guard = state.lock().expect("lock poisoned");
        assert!(
            guard.execute_calls >= 3,
            "expected BEGIN, cascade and parent delete"
        );
        assert_eq!(guard.executed[0].0, "BEGIN");
        let (sql0, _params0) = &guard.executed[1];
        let (sql1, _params1) = &guard.executed[2];
        assert!(
            sql0.contains("DELETE") && sql0.contains("heroes"),
            "expected first delete to target child table"
        );
        assert!(
            sql1.contains("DELETE") && sql1.contains("teams"),
            "expected second delete to target parent table"
        );
    }

    #[test]
    fn test_flush_passive_deletes_does_not_emit_child_delete_but_detaches_children() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::with_config(
            conn,
            SessionConfig {
                auto_begin: false,
                auto_flush: false,
                expire_on_commit: true,
                transaction_mode: TransactionMode::Default,
            },
        );

        rt.block_on(async {
            unwrap_outcome(session.begin(&cx).await);
            let team =
                unwrap_outcome(session.get::<TeamWithHeroesPassive>(&cx, 1_i64).await).unwrap();

            // Load children into identity map.
            let mut teams = vec![team.clone()];
            let loaded = unwrap_outcome(
                session
                    .load_one_to_many::<TeamWithHeroesPassive, HeroChild, _, _>(
                        &cx,
                        &mut teams,
                        |t| &mut t.heroes,
                        |t| t.id.map_or(Value::Null, Value::BigInt),
                    )
                    .await,
            );
            assert_eq!(loaded, 2);

            session.delete(&team);
            unwrap_outcome(session.flush(&cx).await);

            assert_eq!(session.tracked_count(), 0);
        });

        let guard = state.lock().expect("lock poisoned");
        assert_eq!(
            guard.execute_calls, 2,
            "expected BEGIN and the parent delete"
        );
        assert_eq!(guard.executed[0].0, "BEGIN");
        let (sql0, _params0) = &guard.executed[1];
        assert!(
            sql0.contains("teams_passive"),
            "expected delete to target parent table"
        );
        assert!(
            !sql0.contains("heroes"),
            "did not expect a child-table delete for passive_deletes"
        );
    }

    #[test]
    fn test_flush_cascade_delete_composite_keys_deletes_children_first() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::with_config(
            conn,
            SessionConfig {
                auto_begin: false,
                auto_flush: false,
                expire_on_commit: true,
                transaction_mode: TransactionMode::Default,
            },
        );

        let team = TeamComposite {
            id1: Some(1),
            id2: Some(2),
        };
        let team_key = ObjectKey::from_model(&team);

        // Track parent as persistent.
        session.identity_map.insert(
            team_key,
            TrackedObject {
                object: Box::new(team.clone()),
                clone_object: clone_tracked_model::<TeamComposite>,
                insert_tracking: None,
                original_state: None,
                state: ObjectState::Persistent,
                table_name: TeamComposite::TABLE_NAME,
                parent_row: tracked_parent_row::<TeamComposite>,
                snapshot_row: snapshot_model_row::<TeamComposite>,
                snapshot_query: model_lookup_query::<TeamComposite>,
                normalize_key: normalize_tracked_key::<TeamComposite>,
                inheritance: TeamComposite::inheritance(),
                shared_row_stale: false,
                column_names: vec!["id1", "id2"],
                values: vec![Value::BigInt(1), Value::BigInt(2)],
                pk_columns: vec!["id1", "id2"],
                pk_values: vec![Value::BigInt(1), Value::BigInt(2)],
                relationships: TeamComposite::RELATIONSHIPS,
                fields: TeamComposite::fields(),
                expired_attributes: None,
            },
        );

        // Track two children that reference the parent via a composite FK.
        let child1 = HeroCompositeChild {
            id: Some(10),
            team_id1: 1,
            team_id2: 2,
        };
        let child2 = HeroCompositeChild {
            id: Some(11),
            team_id1: 1,
            team_id2: 2,
        };
        for child in [child1, child2] {
            let child_id = child.id.expect("child id");
            let key = ObjectKey::from_model(&child);
            session.identity_map.insert(
                key,
                TrackedObject {
                    object: Box::new(child),
                    clone_object: clone_tracked_model::<HeroCompositeChild>,
                    insert_tracking: None,
                    original_state: None,
                    state: ObjectState::Persistent,
                    table_name: HeroCompositeChild::TABLE_NAME,
                    parent_row: tracked_parent_row::<HeroCompositeChild>,
                    snapshot_row: snapshot_model_row::<HeroCompositeChild>,
                    snapshot_query: model_lookup_query::<HeroCompositeChild>,
                    normalize_key: normalize_tracked_key::<HeroCompositeChild>,
                    inheritance: HeroCompositeChild::inheritance(),
                    shared_row_stale: false,
                    column_names: vec!["id", "team_id1", "team_id2"],
                    values: vec![Value::BigInt(child_id), Value::BigInt(1), Value::BigInt(2)],
                    pk_columns: vec!["id"],
                    pk_values: vec![Value::BigInt(child_id)],
                    relationships: HeroCompositeChild::RELATIONSHIPS,
                    fields: HeroCompositeChild::fields(),
                    expired_attributes: None,
                },
            );
        }

        rt.block_on(async {
            unwrap_outcome(session.begin(&cx).await);
            session.delete(&team);
            unwrap_outcome(session.flush(&cx).await);
            assert_eq!(session.tracked_count(), 0);
        });

        let guard = state.lock().expect("lock poisoned");
        assert!(
            guard.execute_calls >= 3,
            "expected BEGIN, composite cascade and parent delete"
        );
        assert_eq!(guard.executed[0].0, "BEGIN");
        let (sql0, _params0) = &guard.executed[1];
        assert!(sql0.contains("DELETE"), "expected DELETE SQL");
        assert!(
            sql0.contains("heroes_composite"),
            "expected composite cascade to target child table"
        );
        assert!(sql0.contains("team_id1"), "expected fk col team_id1");
        assert!(sql0.contains("team_id2"), "expected fk col team_id2");
        assert!(
            sql0.contains("$1") && sql0.contains("$2"),
            "expected Postgres-style placeholders for composite tuple"
        );
    }

    #[test]
    fn test_flush_passive_deletes_composite_keys_detaches_children_no_child_delete_sql() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::with_config(
            conn,
            SessionConfig {
                auto_begin: false,
                auto_flush: false,
                expire_on_commit: true,
                transaction_mode: TransactionMode::Default,
            },
        );

        let team = TeamCompositePassive {
            id1: Some(1),
            id2: Some(2),
        };
        let team_key = ObjectKey::from_model(&team);

        session.identity_map.insert(
            team_key,
            TrackedObject {
                object: Box::new(team.clone()),
                clone_object: clone_tracked_model::<TeamCompositePassive>,
                insert_tracking: None,
                original_state: None,
                state: ObjectState::Persistent,
                table_name: TeamCompositePassive::TABLE_NAME,
                parent_row: tracked_parent_row::<TeamCompositePassive>,
                snapshot_row: snapshot_model_row::<TeamCompositePassive>,
                snapshot_query: model_lookup_query::<TeamCompositePassive>,
                normalize_key: normalize_tracked_key::<TeamCompositePassive>,
                inheritance: TeamCompositePassive::inheritance(),
                shared_row_stale: false,
                column_names: vec!["id1", "id2"],
                values: vec![Value::BigInt(1), Value::BigInt(2)],
                pk_columns: vec!["id1", "id2"],
                pk_values: vec![Value::BigInt(1), Value::BigInt(2)],
                relationships: TeamCompositePassive::RELATIONSHIPS,
                fields: TeamCompositePassive::fields(),
                expired_attributes: None,
            },
        );

        let child = HeroCompositeChild {
            id: Some(10),
            team_id1: 1,
            team_id2: 2,
        };
        session.identity_map.insert(
            ObjectKey::from_model(&child),
            TrackedObject {
                object: Box::new(child),
                clone_object: clone_tracked_model::<HeroCompositeChild>,
                insert_tracking: None,
                original_state: None,
                state: ObjectState::Persistent,
                table_name: HeroCompositeChild::TABLE_NAME,
                parent_row: tracked_parent_row::<HeroCompositeChild>,
                snapshot_row: snapshot_model_row::<HeroCompositeChild>,
                snapshot_query: model_lookup_query::<HeroCompositeChild>,
                normalize_key: normalize_tracked_key::<HeroCompositeChild>,
                inheritance: HeroCompositeChild::inheritance(),
                shared_row_stale: false,
                column_names: vec!["id", "team_id1", "team_id2"],
                values: vec![Value::BigInt(10), Value::BigInt(1), Value::BigInt(2)],
                pk_columns: vec!["id"],
                pk_values: vec![Value::BigInt(10)],
                relationships: HeroCompositeChild::RELATIONSHIPS,
                fields: HeroCompositeChild::fields(),
                expired_attributes: None,
            },
        );

        rt.block_on(async {
            unwrap_outcome(session.begin(&cx).await);
            session.delete(&team);
            unwrap_outcome(session.flush(&cx).await);
            assert_eq!(session.tracked_count(), 0);
        });

        let guard = state.lock().expect("lock poisoned");
        assert_eq!(
            guard.execute_calls, 2,
            "expected BEGIN and the parent delete"
        );
        assert_eq!(guard.executed[0].0, "BEGIN");
        let (sql0, _params0) = &guard.executed[1];
        assert!(
            sql0.contains("teams_composite_passive"),
            "expected delete to target composite parent table"
        );
        assert!(
            !sql0.contains("heroes_composite"),
            "did not expect a child-table delete for passive_deletes"
        );
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct MmChildComposite {
        id1: i64,
        id2: i64,
    }

    impl Model for MmChildComposite {
        const TABLE_NAME: &'static str = "mm_children";
        const PRIMARY_KEY: &'static [&'static str] = &["id1", "id2"];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            use sqlmodel_core::{FieldInfo, SqlType};
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id1", "id1", SqlType::BigInt).primary_key(true),
                FieldInfo::new("id2", "id2", SqlType::BigInt).primary_key(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id1", Value::BigInt(self.id1)),
                ("id2", Value::BigInt(self.id2)),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id1: row.get_named("id1")?,
                id2: row.get_named("id2")?,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::BigInt(self.id1), Value::BigInt(self.id2)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct MmParentComposite {
        id1: i64,
        id2: i64,
        children: sqlmodel_core::RelatedMany<MmChildComposite>,
    }

    impl Model for MmParentComposite {
        const TABLE_NAME: &'static str = "mm_parents";
        const PRIMARY_KEY: &'static [&'static str] = &["id1", "id2"];
        const RELATIONSHIPS: &'static [sqlmodel_core::RelationshipInfo] =
            &[sqlmodel_core::RelationshipInfo::new(
                "children",
                MmChildComposite::TABLE_NAME,
                sqlmodel_core::RelationshipKind::ManyToMany,
            )
            .link_table(sqlmodel_core::LinkTableInfo::composite(
                "mm_link",
                &["parent_id1", "parent_id2"],
                &["child_id1", "child_id2"],
            ))
            .cascade_delete(true)];

        fn fields() -> &'static [sqlmodel_core::FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id1", Value::BigInt(self.id1)),
                ("id2", Value::BigInt(self.id2)),
            ]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id1: 0,
                id2: 0,
                children: sqlmodel_core::RelatedMany::with_link_table(
                    sqlmodel_core::LinkTableInfo::composite(
                        "mm_link",
                        &["parent_id1", "parent_id2"],
                        &["child_id1", "child_id2"],
                    ),
                ),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::BigInt(self.id1), Value::BigInt(self.id2)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn test_flush_cascade_delete_many_to_many_composite_parent_keys_deletes_link_rows_first() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::with_config(
            conn,
            SessionConfig {
                auto_begin: false,
                auto_flush: false,
                expire_on_commit: true,
                transaction_mode: TransactionMode::Default,
            },
        );

        let parent = MmParentComposite {
            id1: 1,
            id2: 2,
            children: sqlmodel_core::RelatedMany::with_link_table(
                sqlmodel_core::LinkTableInfo::composite(
                    "mm_link",
                    &["parent_id1", "parent_id2"],
                    &["child_id1", "child_id2"],
                ),
            ),
        };
        let key = ObjectKey::from_model(&parent);

        session.identity_map.insert(
            key,
            TrackedObject {
                object: Box::new(parent.clone()),
                clone_object: clone_tracked_model::<MmParentComposite>,
                insert_tracking: None,
                original_state: None,
                state: ObjectState::Persistent,
                table_name: MmParentComposite::TABLE_NAME,
                parent_row: tracked_parent_row::<MmParentComposite>,
                snapshot_row: snapshot_model_row::<MmParentComposite>,
                snapshot_query: model_lookup_query::<MmParentComposite>,
                normalize_key: normalize_tracked_key::<MmParentComposite>,
                inheritance: MmParentComposite::inheritance(),
                shared_row_stale: false,
                column_names: vec!["id1", "id2"],
                values: vec![Value::BigInt(1), Value::BigInt(2)],
                pk_columns: vec!["id1", "id2"],
                pk_values: vec![Value::BigInt(1), Value::BigInt(2)],
                relationships: MmParentComposite::RELATIONSHIPS,
                fields: MmParentComposite::fields(),
                expired_attributes: None,
            },
        );

        rt.block_on(async {
            unwrap_outcome(session.begin(&cx).await);
            session.delete(&parent);
            unwrap_outcome(session.flush(&cx).await);
            assert_eq!(session.tracked_count(), 0);
        });

        let guard = state.lock().expect("lock poisoned");
        assert!(
            guard.execute_calls >= 3,
            "expected BEGIN, link-table cascade and parent delete"
        );
        assert_eq!(guard.executed[0].0, "BEGIN");
        let (sql0, _params0) = &guard.executed[1];
        let (sql1, _params1) = &guard.executed[2];
        assert!(
            sql0.contains("DELETE") && sql0.contains("mm_link"),
            "expected first delete to target link table"
        );
        assert!(
            sql0.contains("parent_id1") && sql0.contains("parent_id2"),
            "expected composite local cols in link delete"
        );
        assert!(
            sql1.contains("DELETE") && sql1.contains("mm_parents"),
            "expected second delete to target parent table"
        );
    }

    #[test]
    fn test_flush_related_many_composite_link_and_unlink() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::with_config(
            conn,
            SessionConfig {
                auto_begin: false,
                auto_flush: false,
                expire_on_commit: true,
                transaction_mode: TransactionMode::Default,
            },
        );

        let link = sqlmodel_core::LinkTableInfo::composite(
            "mm_link",
            &["parent_id1", "parent_id2"],
            &["child_id1", "child_id2"],
        );

        let mut parents = vec![MmParentComposite {
            id1: 1,
            id2: 2,
            children: sqlmodel_core::RelatedMany::with_link_table(link),
        }];

        let child = MmChildComposite { id1: 7, id2: 9 };

        parents[0].children.link(&child);
        parents[0].children.unlink(&child);

        rt.block_on(async {
            unwrap_outcome(session.begin(&cx).await);
            let n = unwrap_outcome(
                session
                    .flush_related_many_pk::<MmParentComposite, MmChildComposite, _, _>(
                        &cx,
                        &mut parents,
                        |p| &mut p.children,
                        |p| vec![Value::BigInt(p.id1), Value::BigInt(p.id2)],
                        &link,
                    )
                    .await,
            );
            assert_eq!(n, 2);
        });

        let guard = state.lock().expect("lock poisoned");
        assert_eq!(guard.execute_calls, 3);
        assert_eq!(guard.executed[0].0, "BEGIN");
        let (sql0, _params0) = &guard.executed[1];
        let (sql1, _params1) = &guard.executed[2];

        assert!(sql0.contains("INSERT INTO"));
        assert!(sql0.contains("mm_link"));
        assert!(sql0.contains("parent_id1"));
        assert!(sql0.contains("parent_id2"));
        assert!(sql0.contains("child_id1"));
        assert!(sql0.contains("child_id2"));
        assert!(sql0.contains("$1") && sql0.contains("$4"));

        assert!(sql1.contains("DELETE FROM"));
        assert!(sql1.contains("mm_link"));
        assert!(sql1.contains("parent_id1"));
        assert!(sql1.contains("child_id2"));
        assert!(sql1.contains("$1") && sql1.contains("$4"));
    }

    fn pending_relationship_batch() -> (sqlmodel_core::LinkTableInfo, Vec<MmParentComposite>) {
        pending_relationship_batch_with_mapping(false)
    }

    fn pending_relationship_batch_with_mapping(
        mapped: bool,
    ) -> (sqlmodel_core::LinkTableInfo, Vec<MmParentComposite>) {
        let link = sqlmodel_core::LinkTableInfo::composite(
            "mm_link",
            &["parent_id1", "parent_id2"],
            &["child_id1", "child_id2"],
        );
        let parents: Vec<_> = [(1, 2), (3, 4)]
            .into_iter()
            .map(|(id1, id2)| MmParentComposite {
                id1,
                id2,
                children: if mapped {
                    sqlmodel_core::RelatedMany::with_link_table_keys(
                        link,
                        &["id2", "id1"],
                        &["id2", "id1"],
                    )
                } else {
                    sqlmodel_core::RelatedMany::with_link_table(link)
                },
            })
            .collect();
        for parent in &parents {
            parent.children.link(&MmChildComposite { id1: 7, id2: 9 });
            parent
                .children
                .unlink(&MmChildComposite { id1: 8, id2: 10 });
        }
        (link, parents)
    }

    async fn flush_composite_links(
        session: &mut Session<MockConnection>,
        cx: &Cx,
        parents: &mut [MmParentComposite],
        link: &sqlmodel_core::LinkTableInfo,
    ) -> Outcome<usize, Error> {
        session
            .flush_related_many_pk(
                cx,
                parents,
                |parent| &mut parent.children,
                |parent| vec![Value::BigInt(parent.id1), Value::BigInt(parent.id2)],
                link,
            )
            .await
    }

    fn assert_relationship_batch_pending(parents: &[MmParentComposite]) {
        for parent in parents {
            assert_eq!(
                parent.children.pending_links(),
                vec![vec![Value::BigInt(7), Value::BigInt(9)]]
            );
            assert_eq!(
                parent.children.pending_unlinks(),
                vec![vec![Value::BigInt(8), Value::BigInt(10)]]
            );
        }
    }

    #[test]
    fn relationship_flush_validates_every_parent_before_consuming_or_writing() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for invalid in [Vec::new(), vec![Value::BigInt(3), Value::Null]] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let (link, mut parents) = pending_relationship_batch();
            rt.block_on(async {
                let outcome = session
                    .flush_related_many_pk(
                        &cx,
                        &mut parents,
                        |parent| &mut parent.children,
                        |parent| {
                            if parent.id1 == 3 {
                                invalid.clone()
                            } else {
                                vec![Value::BigInt(parent.id1), Value::BigInt(parent.id2)]
                            }
                        },
                        &link,
                    )
                    .await;
                assert!(matches!(outcome, Outcome::Err(_)));
            });
            assert_relationship_batch_pending(&parents);
            assert_eq!(state.lock().unwrap().execute_calls, 0);
            assert!(!session.in_transaction());
            assert!(!session.rollback_required);
        }
    }

    #[test]
    fn relationship_flush_keeps_work_when_child_shape_or_transaction_is_invalid() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::with_config(
            MockConnection::new(Arc::clone(&state)),
            SessionConfig {
                auto_begin: false,
                ..SessionConfig::default()
            },
        );
        let (link, mut parents) = pending_relationship_batch();
        rt.block_on(async {
            let wrong_shape = sqlmodel_core::LinkTableInfo::composite(
                "mm_link",
                &["parent_id1", "parent_id2"],
                &["child_id"],
            );
            assert!(matches!(
                flush_composite_links(&mut session, &cx, &mut parents, &wrong_shape).await,
                Outcome::Err(_)
            ));
            assert_relationship_batch_pending(&parents);
            assert!(matches!(
                flush_composite_links(&mut session, &cx, &mut parents, &link).await,
                Outcome::Err(_)
            ));
            assert_relationship_batch_pending(&parents);
            assert_eq!(state.lock().unwrap().execute_calls, 0);
            unwrap_outcome(session.begin(&cx).await);
            assert_eq!(
                unwrap_outcome(flush_composite_links(&mut session, &cx, &mut parents, &link).await),
                4
            );
            assert!(
                parents
                    .iter()
                    .all(|parent| !parent.children.has_pending_ops())
            );
            assert!(session.in_transaction());
            unwrap_outcome(session.rollback(&cx).await);
        });
    }

    #[test]
    fn interrupted_relationship_flush_keeps_the_whole_batch_until_rollback() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for (mapped, completed) in [false, true]
            .into_iter()
            .flat_map(|mapped| (0..4).map(move |completed| (mapped, completed)))
        {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let (link, mut parents) = pending_relationship_batch_with_mapping(mapped);
            rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
            suspend_execute_after(&state, completed);
            let mut flush = Box::pin(flush_composite_links(
                &mut session,
                &cx,
                &mut parents,
                &link,
            ));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(flush.as_mut().poll(&mut context).is_pending());
            drop(flush);

            assert_relationship_batch_pending(&parents);
            assert!(session.rollback_required);
            assert_eq!(state.lock().unwrap().executed.len(), completed);
            if mapped && completed > 0 {
                assert_eq!(
                    state.lock().unwrap().executed[0].1,
                    [
                        Value::BigInt(2),
                        Value::BigInt(1),
                        Value::BigInt(9),
                        Value::BigInt(7)
                    ]
                );
            }
            state.lock().unwrap().stall_execute_at = None;
            rt.block_on(async {
                assert_retry_recovery_error(
                    &flush_composite_links(&mut session, &cx, &mut parents, &link).await,
                );
                assert_eq!(state.lock().unwrap().executed.len(), completed);
                unwrap_outcome(session.rollback(&cx).await);
                assert_relationship_batch_pending(&parents);
                assert_eq!(
                    unwrap_outcome(
                        flush_composite_links(&mut session, &cx, &mut parents, &link).await
                    ),
                    4
                );
                assert!(
                    parents
                        .iter()
                        .all(|parent| !parent.children.has_pending_ops())
                );
            });
        }
    }

    #[test]
    fn relationship_flush_retains_links_and_unlinks_on_every_failure_outcome() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for (mapped, failure) in [false, true].into_iter().flat_map(|mapped| {
            [
                RetryTerminal::Error,
                RetryTerminal::Cancelled,
                RetryTerminal::Panicked,
            ]
            .into_iter()
            .map(move |failure| (mapped, failure))
        }) {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let (link, mut parents) = pending_relationship_batch_with_mapping(mapped);
            rt.block_on(async {
                unwrap_outcome(session.begin(&cx).await);
                state.lock().unwrap().execute_outcomes = [
                    Outcome::Ok(1),
                    retry_terminal(failure, "relationship write interrupted"),
                ]
                .into_iter()
                .collect();
                assert_retry_terminal(
                    flush_composite_links(&mut session, &cx, &mut parents, &link).await,
                    failure,
                    "relationship write interrupted",
                );
                assert_relationship_batch_pending(&parents);
                assert!(session.rollback_required);
                assert_retry_recovery_error(&session.commit(&cx).await);
                unwrap_outcome(session.rollback(&cx).await);
                assert_eq!(
                    unwrap_outcome(
                        flush_composite_links(&mut session, &cx, &mut parents, &link).await
                    ),
                    4
                );
            });
            assert!(
                parents
                    .iter()
                    .all(|parent| !parent.children.has_pending_ops())
            );
        }
    }

    async fn run_bulk_write(
        session: &mut Session<MockConnection>,
        cx: &Cx,
        models: &[Team],
        update: bool,
    ) -> Outcome<u64, Error> {
        if update {
            session.bulk_update(cx, models).await
        } else {
            session.bulk_insert_with_batch_size(cx, models, 1).await
        }
    }

    #[test]
    fn bulk_update_invalidation_keeps_exact_composite_integer_keys_targeted() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let first = CompositeBatchTarget {
            tenant: 1,
            id: Some(7),
            name: "first tenant".into(),
        };
        let second = CompositeBatchTarget {
            tenant: 2,
            id: Some(7),
            name: "second tenant".into(),
        };
        for model in [&first, &second] {
            session.track_loaded_model(
                model,
                ObjectKey::from_model(model),
                model.primary_key_value(),
            );
        }
        let first_key = ObjectKey::from_model(&first);
        // Another typed view can report the same composite identity in a
        // different column order and with narrower native integer values.
        let tracked = session.identity_map.get_mut(&first_key).unwrap();
        tracked.pk_columns = vec!["id", "tenant"];
        tracked.pk_values = vec![Value::SmallInt(7), Value::Int(1)];

        session.expire_bulk_update_views::<CompositeBatchTarget>(&[]);
        assert_eq!(session.object_state(&first), Some(ObjectState::Persistent));
        session.expire_bulk_update_views(std::slice::from_ref(&first));
        assert_eq!(session.object_state(&first), Some(ObjectState::Expired));
        assert!(session.identity_map[&first_key].shared_row_stale);
        assert_eq!(session.object_state(&second), Some(ObjectState::Persistent));
        assert!(!session.identity_map[&ObjectKey::from_model(&second)].shared_row_stale);
        assert_eq!(state.lock().unwrap().query_calls, 0);
    }

    #[test]
    fn bulk_writes_begin_once_and_leave_commit_to_the_session() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for update in [false, true] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let models = [retry_team(1), retry_team(2), retry_team(3)];
            rt.block_on(async {
                unwrap_outcome(run_bulk_write(&mut session, &cx, &models, update).await);
                assert!(session.in_transaction());
                assert!(!session.rollback_required);
                let calls = state.lock().unwrap().executed.clone();
                assert_eq!(calls.len(), 4);
                assert_eq!(calls[0].0, "BEGIN");
                assert!(calls[1..].iter().all(|(sql, _)| {
                    sql.starts_with(if update { "UPDATE " } else { "INSERT INTO " })
                }));
                unwrap_outcome(run_bulk_write(&mut session, &cx, &[retry_team(4)], update).await);
                assert_eq!(
                    state
                        .lock()
                        .unwrap()
                        .executed
                        .iter()
                        .filter(|(sql, _)| sql == "BEGIN")
                        .count(),
                    1,
                    "an active Session transaction must be reused"
                );
                unwrap_outcome(session.rollback(&cx).await);
            });
        }
    }

    #[test]
    fn bulk_writes_require_explicit_transaction_when_auto_begin_is_disabled() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for update in [false, true] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::with_config(
                MockConnection::new(Arc::clone(&state)),
                SessionConfig {
                    auto_begin: false,
                    ..SessionConfig::default()
                },
            );
            rt.block_on(async {
                assert!(matches!(
                    run_bulk_write(&mut session, &cx, &[retry_team(1)], update).await,
                    Outcome::Err(_)
                ));
                assert_eq!(state.lock().unwrap().execute_calls, 0);
                assert_eq!(
                    unwrap_outcome(run_bulk_write(&mut session, &cx, &[], update).await),
                    0
                );
                assert_eq!(state.lock().unwrap().execute_calls, 0);
                unwrap_outcome(session.begin(&cx).await);
                unwrap_outcome(run_bulk_write(&mut session, &cx, &[retry_team(1)], update).await);
                unwrap_outcome(session.rollback(&cx).await);
            });
        }
    }

    #[test]
    fn dropped_bulk_write_requires_rollback_before_replay() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for update in [false, true] {
            for completed in 0..3 {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
                let models = [retry_team(1), retry_team(2), retry_team(3)];
                rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
                suspend_execute_after(&state, completed);
                let mut write = Box::pin(run_bulk_write(&mut session, &cx, &models, update));
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(write.as_mut().poll(&mut context).is_pending());
                drop(write);
                assert!(session.rollback_required);
                assert_eq!(state.lock().unwrap().executed.len(), completed);
                state.lock().unwrap().stall_execute_at = None;
                rt.block_on(async {
                    assert_retry_recovery_error(
                        &run_bulk_write(&mut session, &cx, &models, update).await,
                    );
                    assert_eq!(state.lock().unwrap().executed.len(), completed);
                    unwrap_outcome(session.rollback(&cx).await);
                    unwrap_outcome(run_bulk_write(&mut session, &cx, &models, update).await);
                    assert!(!session.rollback_required);
                });
            }
        }
    }

    #[test]
    fn failed_bulk_write_requires_rollback_for_every_outcome() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for update in [false, true] {
            for failure in [
                RetryTerminal::Error,
                RetryTerminal::Cancelled,
                RetryTerminal::Panicked,
            ] {
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
                let models = [retry_team(1), retry_team(2), retry_team(3)];
                rt.block_on(async {
                    unwrap_outcome(session.begin(&cx).await);
                    state.lock().unwrap().execute_outcomes = [
                        Outcome::Ok(1),
                        retry_terminal(failure, "bulk write interrupted"),
                    ]
                    .into_iter()
                    .collect();
                    assert_retry_terminal(
                        run_bulk_write(&mut session, &cx, &models, update).await,
                        failure,
                        "bulk write interrupted",
                    );
                    assert!(session.rollback_required);
                    assert_retry_recovery_error(&session.commit(&cx).await);
                    unwrap_outcome(session.rollback(&cx).await);
                    unwrap_outcome(run_bulk_write(&mut session, &cx, &models, update).await);
                });
            }
        }
    }

    #[test]
    fn many_to_many_reconciles_children_without_inventing_link_membership() {
        let runtime = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let link = sqlmodel_core::LinkTableInfo::new("child_links", "parent_id", "child_id");
        let row = |id, team_id, parent_id| {
            Row::new(
                vec!["id".into(), "team_id".into(), "__parent_pk0".into()],
                vec![
                    Value::BigInt(id),
                    Value::BigInt(team_id),
                    Value::BigInt(parent_id),
                ],
            )
        };
        let child = |id, team_id| HeroChild {
            id: Some(id),
            team_id,
        };
        let mut parents = [1, 2].map(|id| TeamWithHeroes {
            id: Some(id),
            heroes: sqlmodel_core::RelatedMany::with_link_table(link),
        });
        runtime.block_on(async {
            for id in [101, 102, 103] {
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![row(id, 1, 1)]));
                unwrap_outcome(session.get::<HeroChild>(&cx, id).await).unwrap();
            }
            unwrap_outcome(session.begin(&cx).await);
            session.mark_dirty(&child(101, 7));
            session.delete(&child(102, 1));
            session.add(&child(104, 8));
            let clean_key = ObjectKey::from_model(&child(103, 1));
            let original = session.identity_map[&clean_key].original_state.clone();
            let untracked = child(105, 9);
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                row(103, 8, 1),
                row(105, 9, 1),
                Row::new(
                    vec!["team_id".into(), "__parent_pk0".into()],
                    vec![Value::BigInt(1), Value::BigInt(1)],
                ),
            ]));
            assert!(matches!(
                session
                    .load_many_to_many(
                        &cx,
                        &mut parents,
                        |parent| &mut parent.heroes,
                        |parent| Value::BigInt(parent.id.unwrap()),
                        &link,
                    )
                    .await,
                Outcome::Err(_)
            ));
            assert!(!session.contains(&untracked));
            assert!(parents.iter().all(|parent| !parent.heroes.is_loaded()));
            assert_eq!(session.identity_map[&clean_key].original_state, original);
            assert!(!session.rollback_snapshots.contains_key(&clean_key));
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                row(101, 1, 1),
                row(102, 1, 1),
                row(103, 8, 1),
                row(103, 8, 2),
                row(103, 8, 1),
                row(105, 9, 1),
            ]));
            assert_eq!(
                unwrap_outcome(
                    session
                        .load_many_to_many(
                            &cx,
                            &mut parents,
                            |parent| &mut parent.heroes,
                            |parent| Value::BigInt(parent.id.unwrap()),
                            &link,
                        )
                        .await
                ),
                4
            );
            let values = |parent: &TeamWithHeroes| {
                let mut values = parent
                    .heroes
                    .iter()
                    .map(|hero| (hero.id, hero.team_id))
                    .collect::<Vec<_>>();
                values.sort();
                values
            };
            assert_eq!(
                values(&parents[0]),
                [(Some(101), 7), (Some(103), 8), (Some(105), 9)]
            );
            assert_eq!(values(&parents[1]), [(Some(103), 8)]);
            assert!(
                session.contains(&untracked),
                "a linked child joins the Session identity map"
            );
            assert_eq!(
                session.object_state(&child(102, 1)),
                Some(ObjectState::Deleted)
            );
            assert_eq!(session.object_state(&child(104, 8)), Some(ObjectState::New));
            assert_eq!(session.pending_new_count(), 1);
            assert_eq!(session.pending_dirty_count(), 1);
            let mut edited = untracked.clone();
            edited.team_id = 10;
            session.mark_dirty(&edited);
            assert_eq!(
                session.pending_dirty_count(),
                2,
                "loaded link targets can be updated"
            );
            assert_eq!(
                unwrap_outcome(session.get::<HeroChild>(&cx, 105_i64).await)
                    .unwrap()
                    .team_id,
                10
            );
            assert_eq!(
                session.rollback_snapshots.get(&clean_key),
                original.as_ref()
            );
            unwrap_outcome(session.rollback(&cx).await);
            assert_eq!(session.identity_map[&clean_key].original_state, original);
        });
    }

    #[test]
    fn many_to_many_rejects_invalid_parent_tuple_lengths_before_querying() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let scalar_link = sqlmodel_core::LinkTableInfo::composite(
            "mm_link",
            &["parent_id1"],
            &["child_id1", "child_id2"],
        );
        let composite_link = sqlmodel_core::LinkTableInfo::composite(
            "mm_link",
            &["parent_id1", "parent_id2"],
            &["child_id1", "child_id2"],
        );

        for (link, valid_pk, invalid_pk) in [
            (scalar_link, vec![Value::BigInt(1)], vec![]),
            (
                scalar_link,
                vec![Value::BigInt(1)],
                vec![Value::BigInt(3), Value::BigInt(4)],
            ),
            (
                composite_link,
                vec![Value::BigInt(1), Value::BigInt(2)],
                vec![Value::BigInt(3)],
            ),
            (
                composite_link,
                vec![Value::BigInt(1), Value::BigInt(2)],
                vec![Value::BigInt(3), Value::BigInt(4), Value::BigInt(5)],
            ),
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let mut parents: Vec<_> = [(1, 2), (3, 4)]
                .into_iter()
                .map(|(id1, id2)| MmParentComposite {
                    id1,
                    id2,
                    children: sqlmodel_core::RelatedMany::with_link_table(link),
                })
                .collect();
            let original_pk = Value::Array(vec![Value::BigInt(77)]);
            parents[0].children.set_parent_pk(original_pk.clone());

            let result = rt.block_on(
                session.load_many_to_many_pk::<MmParentComposite, MmChildComposite, _, _>(
                    &cx,
                    &mut parents,
                    |parent| &mut parent.children,
                    |parent| {
                        if parent.id1 == 1 {
                            valid_pk.clone()
                        } else {
                            invalid_pk.clone()
                        }
                    },
                    &link,
                ),
            );
            assert!(matches!(
                result,
                Outcome::Err(Error::Custom(message))
                    if message.contains("parent_pk len") && message.contains("local cols len")
            ));
            assert_eq!(state.lock().unwrap().query_calls, 0);
            assert!(parents.iter().all(|parent| !parent.children.is_loaded()));
            assert_eq!(parents[0].children.parent_pk(), Some(&original_pk));
            assert!(parents[1].children.parent_pk().is_none());
            assert_eq!(session.tracked_count(), 0);
        }
    }

    #[test]
    fn many_to_many_rejects_bad_children_and_missing_request_indices() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let link = sqlmodel_core::LinkTableInfo::composite(
            "mm_link",
            &["parent_id1", "parent_id2"],
            &["child_id1", "child_id2"],
        );

        for (malformed, column) in [
            (
                Row::new(
                    vec!["id1".into(), "id2".into(), "__sqlmodel_parent_index".into()],
                    vec![
                        Value::BigInt(8),
                        Value::Text("invalid".into()),
                        Value::BigInt(0),
                    ],
                ),
                "id2",
            ),
            (
                Row::new(
                    vec!["id1".into(), "__sqlmodel_parent_index".into()],
                    vec![Value::BigInt(8), Value::BigInt(0)],
                ),
                "id2",
            ),
            (
                Row::new(
                    vec!["id1".into(), "id2".into()],
                    vec![Value::BigInt(8), Value::BigInt(10)],
                ),
                "__sqlmodel_parent_index",
            ),
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let mut parents: Vec<_> = [(1, 2), (3, 4), (1, 2)]
                .into_iter()
                .map(|(id1, id2)| MmParentComposite {
                    id1,
                    id2,
                    children: sqlmodel_core::RelatedMany::with_link_table(link),
                })
                .collect();
            let original_pk = Value::Array(vec![Value::BigInt(99), Value::BigInt(100)]);
            parents[0].children.set_parent_pk(original_pk.clone());
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                Row::new(
                    vec!["id1".into(), "id2".into(), "__sqlmodel_parent_index".into()],
                    vec![Value::BigInt(7), Value::BigInt(9), Value::BigInt(0)],
                ),
                malformed,
            ]));

            rt.block_on(async {
                assert!(matches!(
                    session.load_many_to_many_pk::<MmParentComposite, MmChildComposite, _, _>(
                        &cx,
                        &mut parents,
                        |parent| &mut parent.children,
                        |parent| vec![Value::BigInt(parent.id1), Value::BigInt(parent.id2)],
                        &link,
                    ).await,
                    Outcome::Err(Error::Type(error)) if error.column.as_deref() == Some(column)
                ));
                assert!(parents.iter().all(|parent| !parent.children.is_loaded()));
                assert_eq!(parents[0].children.parent_pk(), Some(&original_pk));
                assert!(
                    parents[1..]
                        .iter()
                        .all(|parent| parent.children.parent_pk().is_none())
                );
                assert_eq!(session.tracked_count(), 0);

                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![
                    Row::new(
                        vec!["id1".into(), "id2".into(), "__sqlmodel_parent_index".into()],
                        vec![Value::BigInt(7), Value::BigInt(9), Value::Int(0)],
                    ),
                    Row::new(
                        vec!["id1".into(), "id2".into(), "__sqlmodel_parent_index".into()],
                        vec![Value::BigInt(8), Value::BigInt(10), Value::SmallInt(0)],
                    ),
                ]));
                assert_eq!(
                    unwrap_outcome(
                        session
                            .load_many_to_many_pk::<MmParentComposite, MmChildComposite, _, _>(
                                &cx,
                                &mut parents,
                                |parent| &mut parent.children,
                                |parent| vec![Value::BigInt(parent.id1), Value::BigInt(parent.id2)],
                                &link,
                            )
                            .await
                    ),
                    4
                );
                for index in [0, 2] {
                    assert_eq!(
                        parents[index]
                            .children
                            .iter()
                            .map(|child| (child.id1, child.id2))
                            .collect::<Vec<_>>(),
                        vec![(7, 9), (8, 10)]
                    );
                    assert_eq!(
                        parents[index].children.parent_pk(),
                        Some(&Value::Array(vec![Value::BigInt(1), Value::BigInt(2)]))
                    );
                }
                assert!(parents[1].children.get().unwrap().is_empty());
                assert_eq!(
                    parents[1].children.parent_pk(),
                    Some(&Value::Array(vec![Value::BigInt(3), Value::BigInt(4)]))
                );
                let guard = state.lock().unwrap();
                assert_eq!(guard.query_calls, 2);
                let sql = guard.last_sql.as_deref().unwrap();
                assert!(sql.contains("\"__sqlmodel_related\".\"id1\""));
                assert!(sql.contains("\"__sqlmodel_related\".\"id2\""));
            });
        }
    }

    #[test]
    fn many_to_many_matches_requested_tuples_and_leaves_cached_parents_alone() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let link = sqlmodel_core::LinkTableInfo::composite(
            "mm_link",
            &["parent_id1", "parent_id2"],
            &["child_id1", "child_id2"],
        );
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let mut parents: Vec<_> = [1, 1, 0, -1, 9]
            .into_iter()
            .map(|id1| MmParentComposite {
                id1,
                id2: 2,
                children: sqlmodel_core::RelatedMany::with_link_table(link),
            })
            .collect();
        parents[4].children.set_loaded(Vec::new()).unwrap();
        let parent_key = |parent: &MmParentComposite| {
            vec![
                if parent.id1 < 0 {
                    Value::Null
                } else {
                    Value::Bool(parent.id1 != 0)
                },
                Value::Float(2.5),
            ]
        };
        let row = |request| {
            Row::new(
                vec!["id1".into(), "id2".into(), "__sqlmodel_parent_index".into()],
                vec![Value::Int(7), Value::Int(8), Value::Int(request)],
            )
        };

        state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![row(0), row(2)]));
        let outcome = rt.block_on(session.load_many_to_many_pk(
            &cx,
            &mut parents,
            |parent| &mut parent.children,
            parent_key,
            &link,
        ));
        assert!(
            matches!(outcome, Outcome::Err(Error::Custom(message)) if message.contains("invalid request index"))
        );
        assert!(
            parents[..4]
                .iter()
                .all(|p| !p.children.is_loaded() && p.children.parent_pk().is_none())
        );

        state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![row(0)]));
        assert_eq!(
            unwrap_outcome(rt.block_on(session.load_many_to_many_pk(
                &cx,
                &mut parents,
                |parent| &mut parent.children,
                parent_key,
                &link
            ))),
            2
        );
        assert_eq!(
            parents.iter().map(|p| p.children.len()).collect::<Vec<_>>(),
            [1, 1, 0, 0, 0]
        );
        assert_eq!(parents[4].children.parent_pk(), None);
        assert_eq!(
            unwrap_outcome(rt.block_on(session.load_many_to_many_pk(
                &cx,
                &mut parents,
                |parent| &mut parent.children,
                parent_key,
                &link
            ))),
            0
        );
        let state = state.lock().unwrap();
        assert_eq!(state.query_calls, 2);
        assert_eq!(
            state.queried[1].1,
            [
                Value::Bool(true),
                Value::Float(2.5),
                Value::Bool(false),
                Value::Float(2.5)
            ]
        );
    }

    #[test]
    fn test_load_many_to_many_pk_composite_builds_indexed_tuple_join() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        let link = sqlmodel_core::LinkTableInfo::composite(
            "mm_link",
            &["parent_id1", "parent_id2"],
            &["child_id1", "child_id2"],
        );

        let mut parents = vec![MmParentComposite {
            id1: 1,
            id2: 2,
            children: sqlmodel_core::RelatedMany::with_link_table(link),
        }];

        rt.block_on(async {
            let loaded = unwrap_outcome(
                session
                    .load_many_to_many_pk::<MmParentComposite, MmChildComposite, _, _>(
                        &cx,
                        &mut parents,
                        |p| &mut p.children,
                        |p| vec![Value::BigInt(p.id1), Value::BigInt(p.id2)],
                        &link,
                    )
                    .await,
            );
            assert_eq!(loaded, 0);
        });

        let guard = state.lock().expect("lock poisoned");
        assert_eq!(guard.query_calls, 1);
        let sql = guard.last_sql.clone().expect("sql captured");
        assert!(sql.contains("JOIN"));
        assert!(sql.contains("mm_link"));
        assert!(sql.contains("\"__sqlmodel_requests\".\"lookup_index\" = 0"));
        assert!(sql.contains("parent_id1") && sql.contains("parent_id2"));
        assert!(sql.contains(
            "\"__sqlmodel_link\".\"parent_id1\" = $1 AND \"__sqlmodel_link\".\"parent_id2\" = $2"
        ));
    }

    #[test]
    fn test_add_all_with_vec() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        // Each object needs a unique PK for identity tracking
        // (objects without PKs get the same ObjectKey)
        let teams = vec![
            Team {
                id: Some(100),
                name: "Team A".to_string(),
            },
            Team {
                id: Some(101),
                name: "Team B".to_string(),
            },
            Team {
                id: Some(102),
                name: "Team C".to_string(),
            },
        ];

        session.add_all(&teams);

        let info = session.debug_state();
        assert_eq!(info.pending_new, 3);
        assert_eq!(info.tracked, 3);
    }

    #[test]
    fn test_add_all_with_empty_collection() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        let teams: Vec<Team> = vec![];
        session.add_all(&teams);

        let info = session.debug_state();
        assert_eq!(info.pending_new, 0);
        assert_eq!(info.tracked, 0);
    }

    #[test]
    fn test_add_all_with_iterator() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        let teams = [
            Team {
                id: Some(200),
                name: "Team X".to_string(),
            },
            Team {
                id: Some(201),
                name: "Team Y".to_string(),
            },
        ];

        // Use iter() explicitly
        session.add_all(teams.iter());

        let info = session.debug_state();
        assert_eq!(info.pending_new, 2);
        assert_eq!(info.tracked, 2);
    }

    #[test]
    fn test_add_all_with_slice() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        let teams = [
            Team {
                id: Some(300),
                name: "Team 1".to_string(),
            },
            Team {
                id: Some(301),
                name: "Team 2".to_string(),
            },
        ];

        session.add_all(&teams);

        let info = session.debug_state();
        assert_eq!(info.pending_new, 2);
        assert_eq!(info.tracked, 2);
    }

    // ==================== Merge Tests ====================

    #[test]
    fn test_merge_new_object_without_load() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Merge a new object without loading from DB
            let team = Team {
                id: Some(100),
                name: "New Team".to_string(),
            };

            let merged = unwrap_outcome(session.merge(&cx, team.clone(), false).await);

            // Should be the same object
            assert_eq!(merged.id, Some(100));
            assert_eq!(merged.name, "New Team");

            // Should be tracked as new
            let info = session.debug_state();
            assert_eq!(info.pending_new, 1);
            assert_eq!(info.tracked, 1);
        });

        // Should not have queried DB (load=false)
        assert_eq!(state.lock().expect("lock poisoned").query_calls, 0);
    }

    #[test]
    fn test_merge_updates_existing_tracked_object() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // First add an object
            let original = Team {
                id: Some(1),
                name: "Original".to_string(),
            };
            session.add(&original);

            // Now merge an updated version
            let updated = Team {
                id: Some(1),
                name: "Updated".to_string(),
            };

            let merged = unwrap_outcome(session.merge(&cx, updated, false).await);

            // Should have the updated name
            assert_eq!(merged.id, Some(1));
            assert_eq!(merged.name, "Updated");

            // Should still be tracked (not duplicated)
            let info = session.debug_state();
            assert_eq!(info.tracked, 1);
        });
    }

    /// After `commit` every object is expired. Merging a detached copy onto an
    /// expired object must still produce an UPDATE; until 2026-09 it silently
    /// did nothing (found by the e2e Session scenario on a real database).
    #[test]
    fn test_merge_onto_expired_object_updates_database() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            session.add(&Team {
                id: Some(1),
                name: "Original".to_string(),
            });
            unwrap_outcome(session.flush(&cx).await);
            session.expire_all();

            let merged = unwrap_outcome(
                session
                    .merge(
                        &cx,
                        Team {
                            id: Some(1),
                            name: "Updated".to_string(),
                        },
                        false,
                    )
                    .await,
            );
            assert_eq!(merged.name, "Updated");
            unwrap_outcome(session.flush(&cx).await);
        });

        let guard = state.lock().unwrap();
        let updates: Vec<&(String, Vec<Value>)> = guard
            .executed
            .iter()
            .filter(|(sql, _)| sql.starts_with("UPDATE"))
            .collect();
        assert_eq!(updates.len(), 1, "executed: {:?}", guard.executed);
        assert!(
            updates[0].1.contains(&Value::Text("Updated".into())),
            "{:?}",
            updates[0]
        );
    }

    #[test]
    fn merge_unchanged_and_deleted_objects_preserves_pending_queues() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));

        rt.block_on(async {
            let original = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            let merged = unwrap_outcome(session.merge(&cx, original.clone(), true).await);
            assert_eq!(merged, original);
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(session.pending_new_count(), 0);

            session.delete(&original);
            let mut edited = original.clone();
            edited.name = "must not replace the deleted snapshot".into();
            for load in [false, true] {
                assert!(matches!(
                    session.merge(&cx, edited.clone(), load).await,
                    Outcome::Err(Error::Custom(message)) if message.contains("pending deletion")
                ));
            }
            assert_eq!(session.pending_delete_count(), 1);
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(session.pending_new_count(), 0);
            let tracked = &session.identity_map[&ObjectKey::from_model(&original)];
            assert_eq!(tracked.object.downcast_ref::<Team>(), Some(&original));
            assert_eq!(state.lock().unwrap().query_calls, 1);
        });
    }

    #[test]
    fn merge_cancelled_before_cached_update_does_not_change_the_object() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let original = Team {
            id: Some(1),
            name: "pending insert".into(),
        };
        let token = session.add(&original);
        cx.set_cancel_requested(true);

        rt.block_on(async {
            assert!(matches!(
                session
                    .merge(
                        &cx,
                        Team {
                            id: Some(1),
                            name: "cancelled edit".into()
                        },
                        true,
                    )
                    .await,
                Outcome::Cancelled(_)
            ));
        });
        assert_eq!(session.tracked::<Team>(&token), Some(original));
        assert_eq!(session.pending_new_count(), 1);
        assert_eq!(session.pending_dirty_count(), 0);
        assert_eq!(state.lock().unwrap().query_calls, 0);
    }

    /// An UPDATE names only the columns that changed since the snapshot;
    /// until 2026-09 every non-key column was set, which resent unchanged
    /// values and turned concurrent edits of different columns into lost
    /// updates.
    #[test]
    fn flush_updates_only_the_changed_columns() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            let widget = Widget {
                id: Some(7),
                name: "gear".to_string(),
                color: "red".to_string(),
            };
            session.add(&widget);
            unwrap_outcome(session.flush(&cx).await);

            let mut recolored = widget.clone();
            recolored.color = "blue".to_string();
            session.mark_dirty(&recolored);
            unwrap_outcome(session.flush(&cx).await);

            // Nothing changed: no statement at all.
            session.mark_dirty(&recolored);
            unwrap_outcome(session.flush(&cx).await);
        });

        let guard = state.lock().unwrap();
        let updates: Vec<&(String, Vec<Value>)> = guard
            .executed
            .iter()
            .filter(|(sql, _)| sql.starts_with("UPDATE"))
            .collect();
        assert_eq!(updates.len(), 1, "executed: {:?}", guard.executed);
        assert_eq!(
            updates[0].0,
            "UPDATE \"widgets\" SET \"color\" = $1 WHERE \"id\" = $2"
        );
        assert_eq!(
            updates[0].1,
            vec![Value::Text("blue".into()), Value::BigInt(7)]
        );
    }

    #[test]
    fn final_update_verification_preserves_the_failed_suffix_and_prefix_rollback() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        for dialect in [
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Sqlite,
            sqlmodel_core::Dialect::Mysql,
        ] {
            for failure in [
                "success",
                "missing",
                "ambiguous",
                "error",
                "cancelled",
                "panicked",
                "dropped",
            ] {
                let cx = Cx::for_testing();
                let state = Arc::new(Mutex::new(MockState::default()));
                let mut session = Session::new(MockConnection {
                    state: Arc::clone(&state),
                    dialect,
                });
                let (original_first, original_second) = rt.block_on(async {
                    (
                        unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap(),
                        unwrap_outcome(session.get::<Team>(&cx, 2_i64).await).unwrap(),
                    )
                });
                let first_key = ObjectKey::from_model(&original_first);
                let second_key = ObjectKey::from_model(&original_second);
                let first_baseline = session.identity_map[&first_key].original_state.clone();
                let second_baseline = session.identity_map[&second_key].original_state.clone();
                let mut first = original_first.clone();
                let mut second = original_second.clone();
                first.name = "acknowledged prefix".into();
                second.name = "unverified suffix".into();
                session.mark_dirty(&first);
                session.mark_dirty(&second);
                rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
                {
                    let mut guard = state.lock().unwrap();
                    let row = || Row::new(vec!["__sqlmodel_updated".into()], vec![1_i64.into()]);
                    // Both rows were loaded above. The first write and its
                    // existence acknowledgement complete before the suffix.
                    guard
                        .update_probe_outcomes
                        .push_back(Outcome::Ok(vec![row()]));
                    if failure == "dropped" {
                        guard.stall_update_probe = true;
                    } else if failure != "success" {
                        guard.update_probe_outcomes.push_back(match failure {
                            "missing" => Outcome::Ok(Vec::new()),
                            "ambiguous" => Outcome::Ok(vec![row(), row()]),
                            "error" => {
                                Outcome::Err(Error::Custom("final update read failed".into()))
                            }
                            "cancelled" => Outcome::Cancelled(CancelReason::user(
                                "final update read cancelled",
                            )),
                            _ => Outcome::Panicked(asupersync::types::PanicPayload::new(
                                "final update read panicked",
                            )),
                        });
                    }
                }
                if failure == "dropped" {
                    drop_pending_flush(&mut session, &cx);
                } else {
                    let result = rt.block_on(session.flush(&cx));
                    assert!(
                        matches!(
                            (failure, result),
                            ("success", Outcome::Ok(()))
                                | ("missing" | "ambiguous" | "error", Outcome::Err(_))
                                | ("cancelled", Outcome::Cancelled(_))
                                | ("panicked", Outcome::Panicked(_))
                        ),
                        "{dialect:?}: {failure}"
                    );
                }
                {
                    let guard = state.lock().unwrap();
                    assert_eq!(
                        guard.query_calls, 4,
                        "two initial loads and two final probes"
                    );
                    let (sql, params) = guard.queried.last().unwrap();
                    assert!(sql.starts_with("SELECT 1 AS ") && sql.contains("__sqlmodel_updated"));
                    assert_eq!(
                        sql.ends_with(" FOR UPDATE"),
                        dialect != sqlmodel_core::Dialect::Sqlite
                    );
                    assert_eq!(params, &[Value::BigInt(2)]);
                    assert_eq!(
                        guard
                            .executed
                            .iter()
                            .filter(|(sql, _)| sql.starts_with("UPDATE "))
                            .count(),
                        2
                    );
                }
                assert!(!session.is_modified(&first));
                assert_eq!(
                    session.rollback_snapshots.get(&first_key),
                    first_baseline.as_ref()
                );
                if failure == "success" {
                    assert!(!session.is_modified(&second));
                    assert_eq!(session.pending_dirty_count(), 0);
                    assert!(!session.rollback_required);
                } else {
                    assert_eq!(session.pending_dirty_count(), 2);
                    assert!(session.is_modified(&second));
                    assert_eq!(
                        session.identity_map[&second_key].original_state,
                        second_baseline
                    );
                    assert!(session.rollback_required);
                    let calls = state.lock().unwrap().query_calls;
                    assert_retry_recovery_error(&rt.block_on(session.commit(&cx)));
                    assert_retry_recovery_error(&rt.block_on(session.flush(&cx)));
                    assert_eq!(state.lock().unwrap().query_calls, calls);
                }
                state.lock().unwrap().stall_update_probe = false;
                let recovery = Cx::for_testing();
                rt.block_on(async { unwrap_outcome(session.rollback(&recovery).await) });
                assert_eq!(session.pending_dirty_count(), 0);
                assert_eq!(
                    session.identity_map[&first_key].original_state,
                    first_baseline
                );
                assert_eq!(
                    session.identity_map[&second_key].original_state,
                    second_baseline
                );
                assert_eq!(session.object_state(&first), Some(ObjectState::Expired));
                assert_eq!(session.object_state(&second), Some(ObjectState::Expired));
                rt.block_on(async {
                    assert_eq!(
                        unwrap_outcome(session.get::<Team>(&recovery, 1_i64).await),
                        Some(original_first)
                    );
                    assert_eq!(
                        unwrap_outcome(session.get::<Team>(&recovery, 2_i64).await),
                        Some(original_second)
                    );
                });
            }
        }
    }

    #[test]
    fn zero_row_updates_preserve_dirty_state_unless_mysql_confirms_the_complete_identity() {
        use sqlmodel_core::Dialect;

        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for (dialect, present) in [
            (Dialect::Sqlite, false),
            (Dialect::Postgres, false),
            (Dialect::Mysql, false),
            (Dialect::Mysql, true),
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection {
                state: Arc::clone(&state),
                dialect,
            });
            state.lock().unwrap().query_outcome =
                Some(Outcome::Ok(vec![composite_batch_row(7, Some(1), "stored")]));
            rt.block_on(async {
                let mut model = unwrap_outcome(
                    session.get_by_pk::<CompositeBatchTarget>(&cx, &[7_i64.into(), 1_i64.into()]).await,
                ).unwrap();
                let key = ObjectKey::from_model(&model);
                let baseline = session.identity_map[&key].original_state.clone();
                unwrap_outcome(session.begin(&cx).await);
                model.name = "requested".into();
                session.mark_dirty(&model);
                {
                    let mut guard = state.lock().unwrap();
                    guard.execute_outcomes.push_back(Outcome::Ok(0));
                    guard.update_probe_outcomes.push_back(Outcome::Ok(if present {
                        vec![Row::new(vec!["1".into()], vec![Value::Int(1)])]
                    } else {
                        Vec::new()
                    }));
                }
                let outcome = session.flush(&cx).await;
                if present {
                    unwrap_outcome(outcome);
                    assert_eq!(session.pending_dirty_count(), 0);
                    assert!(!session.is_modified(&model));
                    assert!(!session.rollback_required);
                    unwrap_outcome(session.commit(&cx).await);
                } else {
                    let expected = if dialect == Dialect::Mysql {
                        "expected one surviving typed row"
                    } else {
                        "did not affect the tracked row"
                    };
                    assert!(matches!(outcome, Outcome::Err(Error::Custom(message))
                        if message.contains(expected)), "{dialect:?}");
                    assert_eq!(session.pending_dirty_count(), 1);
                    assert!(session.is_modified(&model));
                    assert_eq!(session.identity_map[&key].original_state, baseline);
                    let calls = state.lock().unwrap().execute_calls;
                    assert_retry_recovery_error(&session.commit(&cx).await);
                    assert_retry_recovery_error(&session.flush(&cx).await);
                    assert_eq!(state.lock().unwrap().execute_calls, calls);
                    unwrap_outcome(session.rollback(&cx).await);
                    assert_eq!(session.pending_dirty_count(), 0);
                    assert_eq!(session.identity_map[&key].original_state, baseline);
                }
                let guard = state.lock().unwrap();
                if dialect == Dialect::Mysql {
                    assert_eq!(guard.query_calls, 2);
                    assert_eq!(guard.queried[1], (
                        "SELECT 1 AS `__sqlmodel_updated` FROM `batch_targets` WHERE `tenant` = ? AND `id` = ? FOR UPDATE".into(),
                        vec![Value::BigInt(7), Value::BigInt(1)],
                    ));
                } else {
                    assert_eq!(guard.query_calls, 1, "zero matched rows are authoritative");
                }
            });
        }
    }

    #[test]
    fn interrupted_mysql_zero_row_verification_keeps_recovery_and_original_snapshot() {
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        for failure in ["error", "cancelled", "panicked", "dropped"] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection {
                state: Arc::clone(&state),
                dialect: sqlmodel_core::Dialect::Mysql,
            });
            let mut model = rt
                .block_on(async { unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap() });
            let key = ObjectKey::from_model(&model);
            let baseline = session.identity_map[&key].original_state.clone();
            rt.block_on(async { unwrap_outcome(session.begin(&cx).await) });
            model.name = "requested".into();
            session.mark_dirty(&model);
            {
                let mut guard = state.lock().unwrap();
                guard.execute_outcomes.push_back(Outcome::Ok(0));
                let outcome = match failure {
                    "error" => Some(Outcome::Err(Error::Custom("identity read failed".into()))),
                    "cancelled" => Some(Outcome::Cancelled(CancelReason::user(
                        "identity read cancelled",
                    ))),
                    "panicked" => Some(Outcome::Panicked(asupersync::types::PanicPayload::new(
                        "identity read panicked",
                    ))),
                    _ => {
                        guard.stall_query = true;
                        None
                    }
                };
                guard.update_probe_outcomes.extend(outcome);
            }
            if failure == "dropped" {
                drop_pending_flush(&mut session, &cx);
            } else {
                let outcome = rt.block_on(session.flush(&cx));
                assert!(
                    match (failure, outcome) {
                        ("error", Outcome::Err(Error::Custom(message))) =>
                            message == "identity read failed",
                        ("cancelled", Outcome::Cancelled(_))
                        | ("panicked", Outcome::Panicked(_)) => true,
                        _ => false,
                    },
                    "{failure}"
                );
            }
            assert_eq!(state.lock().unwrap().query_calls, 2);
            assert_eq!(session.pending_dirty_count(), 1);
            assert_eq!(session.identity_map[&key].original_state, baseline);
            assert!(session.is_modified(&model));
            let calls = state.lock().unwrap().execute_calls;
            assert_retry_recovery_error(&rt.block_on(session.commit(&cx)));
            assert_eq!(state.lock().unwrap().execute_calls, calls);
            state.lock().unwrap().stall_query = false;
            rt.block_on(async { unwrap_outcome(session.rollback(&cx).await) });
            assert_eq!(session.pending_dirty_count(), 0);
            assert_eq!(session.identity_map[&key].original_state, baseline);
        }
    }

    #[test]
    fn rollback_restores_the_first_update_snapshot_for_reattachment() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for rollback_on_commit in [false, true] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                let mut durable = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
                durable.name = "Committed".into();
                session.add(&durable);
                unwrap_outcome(session.commit(&cx).await);
                let mut edited = durable.clone();
                for name in ["First flush", "Last flush"] {
                    edited.name = name.into();
                    session.add(&edited);
                    unwrap_outcome(session.flush(&cx).await);
                }

                if rollback_on_commit {
                    state.lock().unwrap().commit_error =
                        Some(Error::Transaction(sqlmodel_core::error::TransactionError {
                            kind: TransactionErrorKind::AlreadyRolledBack,
                            message: "transaction rolled back".into(),
                        }));
                    assert!(matches!(session.commit(&cx).await, Outcome::Err(_)));
                } else {
                    state.lock().unwrap().rollback_outcome =
                        Some(Outcome::Err(Error::Custom("rollback failed".into())));
                    assert!(matches!(session.rollback(&cx).await, Outcome::Err(_)));
                    unwrap_outcome(session.rollback(&cx).await);
                }

                session.add(&durable);
                assert_eq!(session.pending_dirty_count(), 0);
                session.add(&edited);
                assert_eq!(session.pending_dirty_count(), 1);
                unwrap_outcome(session.commit(&cx).await);
            });
            let guard = state.lock().unwrap();
            let updates: Vec<_> = guard
                .executed
                .iter()
                .filter(|(sql, _)| sql.starts_with("UPDATE"))
                .map(|(_, params)| params[0].clone())
                .collect();
            assert_eq!(
                updates,
                ["Committed", "First flush", "Last flush", "Last flush"].map(Value::from)
            );
        }
    }

    #[test]
    fn rollback_first_observation_refreshes_delete_dependencies_after_reattachment() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for reattach in ["delete", "add", "mark_dirty", "merge", "get"] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                unwrap_outcome(session.begin(&cx).await);
                // First observation follows an untracked UPDATE that removed
                // the child's FK. Neither identity has a pre-transaction row.
                state.lock().unwrap().query_outcomes = [1, 2]
                    .map(|id| {
                        Outcome::Ok(vec![Row::new(
                            vec!["id".into(), "parent_id".into()],
                            vec![Value::BigInt(id), Value::Null],
                        )])
                    })
                    .into();
                let root = unwrap_outcome(session.get::<DependencyRow<3>>(&cx, 1_i64).await)
                    .expect("root");
                let mut child = unwrap_outcome(session.get::<DependencyRow<3>>(&cx, 2_i64).await)
                    .expect("child");
                assert!(session.rollback_snapshots.is_empty());
                unwrap_outcome(session.rollback(&cx).await);

                // The database again contains child -> root. Drivers may
                // decode an INTEGER as BigInt while the model uses i32.
                state.lock().unwrap().query_outcomes = [None, Some(1)]
                    .into_iter()
                    .enumerate()
                    .map(|(index, parent)| {
                        Outcome::Ok(vec![Row::new(
                            vec!["id".into(), "parent_id".into()],
                            vec![
                                Value::BigInt(index as i64 + 1),
                                parent.map_or(Value::Null, Value::BigInt),
                            ],
                        )])
                    })
                    .collect();
                match reattach {
                    "add" => {
                        child.parent_id = Some(99);
                        session.add(&child);
                    }
                    "mark_dirty" => session.mark_dirty(&child),
                    "merge" => {
                        unwrap_outcome(session.merge_without_load(&cx, child.clone()).await);
                    }
                    "get" => {
                        unwrap_outcome(session.get::<DependencyRow<3>>(&cx, 1_i64).await);
                        child = unwrap_outcome(session.get::<DependencyRow<3>>(&cx, 2_i64).await)
                            .expect("reloaded child");
                    }
                    _ => {}
                }
                session.delete(&root);
                session.delete(&child);
                unwrap_outcome(session.flush(&cx).await);
                let guard = state.lock().unwrap();
                let deleted_ids: Vec<_> = guard
                    .executed
                    .iter()
                    .filter(|(sql, _)| sql.starts_with("DELETE"))
                    .map(|(_, params)| params[0].as_i64().unwrap())
                    .collect();
                assert_eq!(deleted_ids, [2, 1], "{reattach}: child before parent");
                assert_eq!(guard.query_calls, 4, "{reattach}: two fresh rows");
                drop(guard);

                // A refreshed snapshot must still use the model's Value
                // representation when rollback restores the deleted identity.
                unwrap_outcome(session.rollback(&cx).await);
                session.add(&DependencyRow::<3> {
                    id: 2,
                    parent_id: Some(1),
                });
                assert_eq!(
                    session.pending_dirty_count(),
                    0,
                    "{reattach}: typed snapshot"
                );
            });
        }
    }

    #[test]
    fn rollback_delete_refresh_failures_preserve_the_entire_pending_batch() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for failure in ["error", "cancelled", "panicked", "malformed", "dropped"] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let teams = rt.block_on(async {
                unwrap_outcome(session.begin(&cx).await);
                let first = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
                let second = unwrap_outcome(session.get::<Team>(&cx, 2_i64).await).unwrap();
                unwrap_outcome(session.rollback(&cx).await);
                [first, second]
            });
            for team in &teams {
                session.delete(team);
            }
            let keys = session.pending_delete.clone();
            let originals: Vec<_> = keys
                .iter()
                .map(|key| session.identity_map[key].original_state.clone())
                .collect();
            {
                let mut guard = state.lock().unwrap();
                guard.executed.clear();
                guard.query_outcomes.push_back(Outcome::Ok(vec![Row::new(
                    vec!["id".into(), "name".into()],
                    vec![Value::BigInt(1), Value::Text("Fresh database value".into())],
                )]));
                if failure == "dropped" {
                    guard.stall_query = true;
                } else {
                    guard.query_outcomes.push_back(match failure {
                        "error" => retry_terminal(RetryTerminal::Error, "delete refresh"),
                        "cancelled" => retry_terminal(RetryTerminal::Cancelled, "delete refresh"),
                        "panicked" => retry_terminal(RetryTerminal::Panicked, "delete refresh"),
                        _ => Outcome::Ok(vec![Row::new(
                            vec!["id".into(), "name".into()],
                            vec![
                                Value::Text("invalid integer".into()),
                                Value::Text("bad".into()),
                            ],
                        )]),
                    });
                }
            }
            if failure == "dropped" {
                drop_pending_flush(&mut session, &cx);
            } else {
                assert!(!rt.block_on(session.flush(&cx)).is_ok(), "{failure}");
            }
            assert_eq!(session.pending_delete, keys, "{failure}: complete queue");
            for (key, original) in keys.iter().zip(&originals) {
                assert_eq!(
                    session.identity_map[key].original_state, *original,
                    "{failure}"
                );
                assert!(
                    session.rollback_expired_snapshots.contains(key),
                    "{failure}"
                );
                assert_eq!(session.identity_map[key].state, ObjectState::Deleted);
            }
            assert!(
                state
                    .lock()
                    .unwrap()
                    .executed
                    .iter()
                    .all(|(sql, _)| sql == "BEGIN"),
                "{failure}: no DML before every refresh succeeds"
            );
            state.lock().unwrap().stall_query = false;
            rt.block_on(async {
                unwrap_outcome(session.rollback(&cx).await);
                for team in &teams {
                    session.delete(team);
                }
                unwrap_outcome(session.flush(&cx).await);
            });
            assert_eq!(session.pending_delete_count(), 0);
            assert_eq!(session.tracked_count(), 0);
        }
    }

    #[test]
    fn rollback_delete_refresh_respects_composite_keys_and_manual_transactions() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for dialect in [
            sqlmodel_core::Dialect::Sqlite,
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Mysql,
        ] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::with_config(
                MockConnection {
                    state: Arc::clone(&state),
                    dialect,
                },
                SessionConfig {
                    auto_begin: false,
                    ..SessionConfig::default()
                },
            );
            rt.block_on(async {
                unwrap_outcome(session.begin(&cx).await);
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                    vec!["id1".into(), "id2".into()],
                    vec![Value::BigInt(7), Value::BigInt(9)],
                )]));
                let parent = unwrap_outcome(
                    session
                        .get_by_pk::<TeamComposite>(&cx, &[Value::BigInt(7), Value::BigInt(9)])
                        .await,
                )
                .expect("composite parent");
                unwrap_outcome(session.rollback(&cx).await);
                session.delete(&parent);
                state.lock().unwrap().executed.clear();
                assert!(matches!(
                    session.flush(&cx).await,
                    Outcome::Err(Error::Custom(_))
                ));
                assert_eq!(state.lock().unwrap().query_calls, 1);
                assert!(state.lock().unwrap().executed.is_empty());
                assert_eq!(session.pending_delete_count(), 1);

                unwrap_outcome(session.begin(&cx).await);
                state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                    vec!["id1".into(), "id2".into()],
                    vec![Value::Int(7), Value::Int(9)],
                )]));
                unwrap_outcome(session.flush(&cx).await);
                let guard = state.lock().unwrap();
                assert_eq!(
                    guard.last_sql.as_deref(),
                    Some(
                        format!(
                            "SELECT * FROM {} WHERE {} = {} AND {} = {} LIMIT 1",
                            dialect.quote_table(TeamComposite::TABLE_NAME),
                            dialect.quote_identifier("id1"),
                            dialect.placeholder(1),
                            dialect.quote_identifier("id2"),
                            dialect.placeholder(2),
                        )
                        .as_str()
                    )
                );
                let (_, params) = guard.executed.last().expect("parent DELETE");
                assert_eq!(params, &[Value::BigInt(7), Value::BigInt(9)]);
            });
        }
    }

    #[test]
    fn rollback_of_untracked_insert_does_not_cascade_a_missing_parent() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            unwrap_outcome(session.begin(&cx).await);
            let parent = unwrap_outcome(session.get::<TeamWithHeroes>(&cx, 1_i64).await)
                .expect("first load of raw INSERT");
            unwrap_outcome(session.rollback(&cx).await);
            session.delete(&parent);
            state.lock().unwrap().query_outcome = Some(Outcome::Ok(Vec::new()));
            unwrap_outcome(session.flush(&cx).await);
            assert_eq!(session.pending_delete_count(), 0);
            assert_eq!(session.tracked_count(), 0);
        });
        assert!(state.lock().unwrap().executed.iter().all(|(sql, _)| {
            !sql.starts_with("DELETE") && !sql.starts_with("UPDATE") && !sql.starts_with("INSERT")
        }));
    }

    #[test]
    fn rollback_restores_snapshots_displaced_by_refresh_expiration_and_locking_reads() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for reload in ["refresh", "expire", "lock"] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                let durable = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
                unwrap_outcome(session.begin(&cx).await);
                let mut latest = durable.clone();
                for name in ["First uncommitted read", "Last uncommitted read"] {
                    state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                        vec!["id".into(), "name".into()],
                        vec![Value::BigInt(1), Value::Text(name.into())],
                    )]));
                    latest = match reload {
                        "refresh" => unwrap_outcome(session.refresh(&cx, &latest).await),
                        "expire" => {
                            session.expire(&latest, None);
                            unwrap_outcome(session.get::<Team>(&cx, 1_i64).await)
                        }
                        _ => unwrap_outcome(
                            session
                                .get_with_options::<Team>(
                                    &cx,
                                    &[Value::BigInt(1)],
                                    &GetOptions::new().with_for_update(true),
                                )
                                .await,
                        ),
                    }
                    .unwrap();
                    assert_eq!(latest.name, name);
                }
                unwrap_outcome(session.rollback(&cx).await);
                session.add(&durable);
                assert_eq!(
                    session.pending_dirty_count(),
                    0,
                    "{reload}: committed snapshot"
                );
                session.add(&latest);
                assert_eq!(
                    session.pending_dirty_count(),
                    1,
                    "{reload}: rolled-back edit"
                );
            });
        }
    }

    #[test]
    fn rollback_restores_deleted_identity_before_a_same_key_replacement() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for replacement in ["none", "session", "raw"] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            rt.block_on(async {
                let token = session.add(&GeneratedTeam::new("Durable"));
                unwrap_outcome(session.commit(&cx).await);
                let durable = session.tracked::<GeneratedTeam>(&token).unwrap();
                session.delete_tracked(&token);
                unwrap_outcome(session.flush(&cx).await);
                assert!(session.tracked::<GeneratedTeam>(&token).is_none());
                if replacement == "session" {
                    let mut replacement = durable.clone();
                    replacement.name = "Replacement".into();
                    session.add(&replacement);
                    unwrap_outcome(session.flush(&cx).await);
                } else if replacement == "raw" {
                    // A raw INSERT followed by a load is not in the Session's
                    // INSERT queue. Its later UPDATE must not overwrite the
                    // original row's rollback snapshot under the reused key.
                    state.lock().unwrap().query_outcome = Some(Outcome::Ok(vec![Row::new(
                        vec!["id".into(), "name".into()],
                        vec![Value::Int(1), Value::Text("Raw replacement".into())],
                    )]));
                    let mut replacement =
                        unwrap_outcome(session.get::<GeneratedTeam>(&cx, 1_i64).await).unwrap();
                    replacement.name = "Updated raw replacement".into();
                    session.mark_dirty(&replacement);
                    unwrap_outcome(session.flush(&cx).await);
                }

                state.lock().unwrap().rollback_outcome =
                    Some(Outcome::Err(Error::Custom("rollback failed".into())));
                assert!(matches!(session.rollback(&cx).await, Outcome::Err(_)));
                assert!(session.tracked::<GeneratedTeam>(&token).is_none());
                unwrap_outcome(session.rollback(&cx).await);
                assert_eq!(session.object_state(&durable), Some(ObjectState::Expired));
                assert_eq!(
                    session.tracked::<GeneratedTeam>(&token),
                    Some(durable.clone())
                );
                session.add(&durable);
                assert_eq!(session.pending_new_count(), 0);
                assert_eq!(session.pending_dirty_count(), 0);

                // A later committed deletion must release the journal instead
                // of letting an unrelated rollback resurrect the old identity.
                session.delete_tracked(&token);
                unwrap_outcome(session.commit(&cx).await);
                unwrap_outcome(session.rollback(&cx).await);
                assert!(session.tracked::<GeneratedTeam>(&token).is_none());
            });
        }
    }

    #[test]
    fn explicitly_detached_deletions_stay_detached_after_rollback() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for detach_all in [false, true] {
            let state = Arc::new(Mutex::new(MockState::default()));
            let mut session = Session::new(MockConnection::new(state));
            rt.block_on(async {
                let token = session.add(&GeneratedTeam::new("Durable"));
                unwrap_outcome(session.commit(&cx).await);
                let durable = session.tracked::<GeneratedTeam>(&token).unwrap();
                session.delete_tracked(&token);
                unwrap_outcome(session.flush(&cx).await);
                if detach_all {
                    session.expunge_all();
                } else {
                    session.expunge_tracked(&token);
                }
                unwrap_outcome(session.rollback(&cx).await);
                assert_eq!(session.object_state(&durable), Some(ObjectState::Detached));
                assert!(session.tracked::<GeneratedTeam>(&token).is_none());
                session.add(&durable);
                assert_eq!(
                    session.object_state(&durable),
                    Some(ObjectState::Persistent)
                );
                assert_eq!(session.pending_new_count(), 0);
            });
        }
    }

    #[test]
    fn rollback_preserves_an_insert_committed_in_manual_transaction_mode() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::with_config(
            MockConnection::new(Arc::clone(&state)),
            SessionConfig {
                auto_begin: false,
                ..SessionConfig::default()
            },
        );
        let durable = Team {
            id: Some(7),
            name: "Committed manually".into(),
        };
        rt.block_on(async {
            let key = session.add(&durable);
            assert!(matches!(
                session.flush(&cx).await,
                Outcome::Err(Error::Custom(message)) if message.contains("active transaction")
            ));
            assert_eq!(state.lock().unwrap().execute_calls, 0);
            assert_eq!(session.pending_new_count(), 1);
            assert!(!session.rollback_required);

            unwrap_outcome(session.begin(&cx).await);
            unwrap_outcome(session.flush(&cx).await);
            unwrap_outcome(session.commit(&cx).await);
            assert!(session.inserted_in_transaction.is_empty());

            // A later rollback must not forget the earlier durable INSERT or
            // turn reattaching its unchanged clone into a second INSERT.
            unwrap_outcome(session.begin(&cx).await);
            unwrap_outcome(session.rollback(&cx).await);
            assert_eq!(session.tracked::<Team>(&key), Some(durable.clone()));
            assert_eq!(session.object_state(&durable), Some(ObjectState::Expired));
            session.add(&durable);
            assert_eq!(session.pending_new_count(), 0);
            assert_eq!(session.pending_dirty_count(), 0);
            unwrap_outcome(session.flush(&cx).await);
            assert!(!session.in_transaction());
        });
        let statements: Vec<_> = state
            .lock()
            .unwrap()
            .executed
            .iter()
            .map(|(sql, _)| sql.split_whitespace().next().unwrap().to_string())
            .collect();
        assert_eq!(
            statements,
            ["BEGIN", "INSERT", "COMMIT", "BEGIN", "ROLLBACK"]
        );
    }

    /// An object inserted inside a transaction that is rolled back has no row
    /// any more; adding it again must insert again. Until 2026-09 it stayed
    /// persistent in the identity map and the second `add` was a no-op.
    #[test]
    fn rollback_forgets_objects_inserted_in_the_rolled_back_transaction() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // A committed object that must merely be expired by a later rollback.
            let old = Team {
                id: Some(1),
                name: "old".to_string(),
            };
            session.add(&old);
            unwrap_outcome(session.commit(&cx).await);
            session.expire_all();

            let fresh = Team {
                id: Some(2),
                name: "fresh".to_string(),
            };
            session.add(&fresh);
            unwrap_outcome(session.flush(&cx).await);
            assert_eq!(session.object_state(&fresh), Some(ObjectState::Persistent));
            unwrap_outcome(session.rollback(&cx).await);
            assert_eq!(
                session.object_state(&fresh),
                None,
                "a rolled-back insert is transient again"
            );
            assert_eq!(
                session.object_state(&old),
                Some(ObjectState::Expired),
                "other persistent objects are expired by the rollback"
            );

            session.add(&fresh);
            unwrap_outcome(session.flush(&cx).await);
        });

        let guard = state.lock().unwrap();
        let inserts = guard
            .executed
            .iter()
            .filter(|(sql, _)| sql.starts_with("INSERT") && sql.contains("teams"))
            .count();
        assert_eq!(
            inserts, 3,
            "old + fresh + fresh again: {:?}",
            guard.executed
        );
    }

    #[allow(clippy::result_large_err)] // Event callbacks use the public unboxed Error type.
    fn exercise_commit_rollback_acknowledgement(notification_fails: bool) {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::with_config(
            MockConnection::new(Arc::clone(&state)),
            SessionConfig {
                // Rollback must expire existing state even when a successful
                // commit would retain it.
                expire_on_commit: false,
                ..SessionConfig::default()
            },
        );
        let events = Arc::new(Mutex::new(Vec::new()));
        let committed_events = Arc::clone(&events);
        session.on_after_commit(move || {
            committed_events
                .lock()
                .unwrap()
                .push(SessionEvent::AfterCommit);
            Ok(())
        });
        let rolled_back_events = Arc::clone(&events);
        session.on_after_rollback(move || {
            rolled_back_events
                .lock()
                .unwrap()
                .push(SessionEvent::AfterRollback);
            if notification_fails {
                // A retryable notification failure must not replace the
                // server's definitive rollback acknowledgement.
                Err(Error::Timeout)
            } else {
                Ok(())
            }
        });

        rt.block_on(async {
            let mut existing = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await)
                .expect("existing database row");
            let flushed = Team {
                id: Some(3),
                name: "flushed before commit".to_string(),
            };
            session.add(&flushed);
            unwrap_outcome(session.flush(&cx).await);
            assert_eq!(
                session.object_state(&flushed),
                Some(ObjectState::Persistent)
            );
            assert_eq!(session.inserted_in_transaction.len(), 1);

            existing.name = "rolled-back update".to_string();
            session.mark_dirty(&existing);
            let pending = Team {
                id: Some(4),
                name: "flushed during commit".to_string(),
            };
            session.add(&pending);
            assert_eq!(session.debug_state().pending_new, 1);
            assert_eq!(session.debug_state().pending_dirty, 1);
            state.lock().unwrap().commit_error =
                Some(Error::Transaction(sqlmodel_core::error::TransactionError {
                    kind: sqlmodel_core::TransactionErrorKind::AlreadyRolledBack,
                    message: "server acknowledged ROLLBACK instead of COMMIT".to_string(),
                }));

            let outcome = session.commit(&cx).await;
            assert!(
                matches!(
                    outcome,
                    Outcome::Err(Error::Transaction(ref error))
                        if error.kind == sqlmodel_core::TransactionErrorKind::AlreadyRolledBack
                ),
                "definitive rollback must remain the returned outcome: {outcome:?}"
            );
            assert!(
                !session.in_transaction(),
                "the server has acknowledged the end of the transaction"
            );
            assert!(session.inserted_in_transaction.is_empty());
            let info = session.debug_state();
            assert_eq!(info.pending_new, 0);
            assert_eq!(info.pending_dirty, 0);
            assert_eq!(info.pending_delete, 0);
            assert_eq!(session.object_state(&flushed), None);
            assert_eq!(session.object_state(&pending), None);
            assert_eq!(
                session.object_state(&existing),
                Some(ObjectState::Expired),
                "the tracked update was rolled back"
            );
            assert!(matches!(session.expired_attributes(&existing), Some(None)));
            assert_eq!(*events.lock().unwrap(), vec![SessionEvent::AfterRollback]);

            let guard = state.lock().unwrap();
            assert_eq!(
                guard
                    .executed
                    .iter()
                    .filter(|(sql, _)| sql == "COMMIT")
                    .count(),
                1
            );
            assert!(
                guard.executed.iter().all(|(sql, _)| sql != "ROLLBACK"),
                "a definitive rollback acknowledgement needs no second ROLLBACK"
            );
            drop(guard);

            session.add(&flushed);
            assert_eq!(session.object_state(&flushed), Some(ObjectState::New));
            assert_eq!(session.debug_state().pending_new, 1);
        });
    }

    #[test]
    fn commit_rollback_acknowledgement_reconciles_session_tracking() {
        exercise_commit_rollback_acknowledgement(false);
    }

    #[test]
    fn commit_rollback_acknowledgement_preserves_error_when_notification_fails() {
        exercise_commit_rollback_acknowledgement(true);
    }

    #[derive(Debug, Clone, Copy)]
    enum RetryTerminal {
        Error,
        Cancelled,
        Panicked,
    }

    fn retry_terminal<T>(terminal: RetryTerminal, message: &'static str) -> Outcome<T, Error> {
        match terminal {
            RetryTerminal::Error => Outcome::Err(Error::Custom(message.to_string())),
            RetryTerminal::Cancelled => Outcome::Cancelled(CancelReason::user(message)),
            RetryTerminal::Panicked => {
                Outcome::Panicked(asupersync::types::PanicPayload::new(message))
            }
        }
    }

    fn assert_retry_terminal<T: std::fmt::Debug>(
        outcome: Outcome<T, Error>,
        terminal: RetryTerminal,
        message: &'static str,
    ) {
        match (outcome, terminal) {
            (Outcome::Err(Error::Custom(actual)), RetryTerminal::Error) => {
                assert_eq!(actual, message);
            }
            (Outcome::Cancelled(actual), RetryTerminal::Cancelled) => {
                assert_eq!(actual, CancelReason::user(message));
            }
            (Outcome::Panicked(actual), RetryTerminal::Panicked) => {
                assert_eq!(actual.message(), message);
            }
            (actual, expected) => panic!("expected {expected:?} ({message}), got {actual:?}"),
        }
    }

    fn retry_team(id: i64) -> Team {
        Team {
            id: Some(id),
            name: format!("retry team {id}"),
        }
    }

    async fn prepare_unfinished_retry_work(cx: &Cx, session: &mut Session<MockConnection>) {
        let mut changed =
            unwrap_outcome(session.get::<Team>(cx, 1_i64).await).expect("existing row to update");
        let deleted =
            unwrap_outcome(session.get::<Team>(cx, 2_i64).await).expect("existing row to delete");
        session.add(&retry_team(3));
        unwrap_outcome(session.flush(cx).await);
        session.add(&retry_team(4));
        changed.name = "uncommitted retry update".to_string();
        session.mark_dirty(&changed);
        session.delete(&deleted);
    }

    fn assert_unfinished_retry_work_retained(session: &Session<MockConnection>) {
        assert!(session.in_transaction());
        assert_eq!(session.tracked_count(), 4);
        assert_eq!(session.pending_new_count(), 1);
        assert_eq!(session.pending_dirty_count(), 1);
        assert_eq!(session.pending_delete_count(), 1);
        assert_eq!(session.inserted_in_transaction.len(), 1);
        assert!(
            session
                .inserted_in_transaction
                .contains(&ObjectKey::from_model(&retry_team(3)))
        );
        for (id, expected) in [
            (1, ObjectState::Persistent),
            (2, ObjectState::Deleted),
            (3, ObjectState::Persistent),
            (4, ObjectState::New),
        ] {
            assert_eq!(session.object_state(&retry_team(id)), Some(expected));
        }
    }

    fn assert_retry_recovery_error<T: std::fmt::Debug>(outcome: &Outcome<T, Error>) {
        assert!(
            matches!(
                outcome,
                Outcome::Err(Error::Transaction(error))
                    if error.kind == TransactionErrorKind::RollbackRequired
            ),
            "unfinished retry work requires explicit rollback: {outcome:?}"
        );
    }

    async fn assert_retry_recovery_and_resume(
        session: &mut Session<MockConnection>,
        state: &Mutex<MockState>,
    ) {
        let fresh_cx = Cx::for_testing();
        let before = {
            let guard = state.lock().unwrap();
            (guard.execute_calls, guard.query_calls, guard.executed.len())
        };
        assert_retry_recovery_error(&session.begin(&fresh_cx).await);
        assert_retry_recovery_error(&session.flush(&fresh_cx).await);
        assert_retry_recovery_error(&session.commit(&fresh_cx).await);
        let bodies = AtomicUsize::new(0);
        assert_retry_recovery_error(
            &session
                .with_retry(
                    &fresh_cx,
                    &RetryPolicy::immediate().max_attempts(2),
                    async |_, _| {
                        bodies.fetch_add(1, Ordering::Relaxed);
                        Outcome::Ok(())
                    },
                )
                .await,
        );
        assert_eq!(bodies.load(Ordering::Relaxed), 0);

        // Bulk writes must honor the same recovery gate, including their
        // empty-work fast paths and the default-batch wrapper.
        for models in [Vec::new(), vec![retry_team(8)]] {
            assert_retry_recovery_error(&session.bulk_insert(&fresh_cx, &models).await);
            assert_retry_recovery_error(
                &session
                    .bulk_insert_with_batch_size(&fresh_cx, &models, 1)
                    .await,
            );
            assert_retry_recovery_error(&session.bulk_update(&fresh_cx, &models).await);
        }

        let link = sqlmodel_core::LinkTableInfo::composite(
            "mm_link",
            &["parent_id1", "parent_id2"],
            &["child_id1", "child_id2"],
        );
        let mut parents = [MmParentComposite {
            id1: 1,
            id2: 2,
            children: sqlmodel_core::RelatedMany::with_link_table(link),
        }];
        parents[0]
            .children
            .link(&MmChildComposite { id1: 7, id2: 9 });
        parents[0]
            .children
            .unlink(&MmChildComposite { id1: 8, id2: 10 });
        assert_retry_recovery_error(
            &session
                .flush_related_many_pk(
                    &fresh_cx,
                    &mut parents,
                    |parent| &mut parent.children,
                    |parent| vec![Value::BigInt(parent.id1), Value::BigInt(parent.id2)],
                    &link,
                )
                .await,
        );
        assert_eq!(
            parents[0].children.take_pending_links(),
            vec![vec![Value::BigInt(7), Value::BigInt(9)]],
            "rejected writes must not take the caller's pending links"
        );
        assert_eq!(
            parents[0].children.take_pending_unlinks(),
            vec![vec![Value::BigInt(8), Value::BigInt(10)]],
            "rejected writes must not take the caller's pending unlinks"
        );
        assert_retry_recovery_error(
            &session
                .flush_related_many_pk::<MmParentComposite, MmChildComposite, _, _>(
                    &fresh_cx,
                    &mut [],
                    |parent| &mut parent.children,
                    |parent| vec![Value::BigInt(parent.id1), Value::BigInt(parent.id2)],
                    &link,
                )
                .await,
        );
        {
            let guard = state.lock().unwrap();
            assert_eq!(
                (guard.execute_calls, guard.query_calls, guard.executed.len()),
                before,
                "recovery gates must run before database calls"
            );
        }
        assert_unfinished_retry_work_retained(session);

        unwrap_outcome(session.rollback(&fresh_cx).await);
        assert!(!session.in_transaction());
        assert!(session.inserted_in_transaction.is_empty());
        assert_eq!(session.pending_new_count(), 0);
        assert_eq!(session.pending_dirty_count(), 0);
        assert_eq!(session.pending_delete_count(), 0);
        assert_eq!(session.object_state(&retry_team(3)), None);
        assert_eq!(session.object_state(&retry_team(4)), None);
        for id in [1, 2] {
            assert_eq!(
                session.object_state(&retry_team(id)),
                Some(ObjectState::Expired)
            );
        }
        unwrap_outcome(
            session
                .with_retry(
                    &fresh_cx,
                    &RetryPolicy::immediate().max_attempts(2),
                    async |_, session| {
                        bodies.fetch_add(1, Ordering::Relaxed);
                        session.add(&retry_team(5));
                        Outcome::Ok(())
                    },
                )
                .await,
        );
        assert_eq!(bodies.load(Ordering::Relaxed), 1);
        assert!(!session.in_transaction());
        assert!(session.inserted_in_transaction.is_empty());
        assert_eq!(session.pending_new_count(), 0);
        assert_eq!(
            session.object_state(&retry_team(5)),
            Some(ObjectState::Expired)
        );
    }

    fn assert_commit_outcome_unknown<T: std::fmt::Debug>(outcome: Outcome<T, Error>) {
        let Outcome::Err(error) = outcome else {
            panic!("expected unknown COMMIT outcome, got {outcome:?}");
        };
        assert!(matches!(
            &error,
            Error::Transaction(transaction)
                if transaction.kind == TransactionErrorKind::CommitOutcomeUnknown
        ));
        assert!(
            !error.is_retryable(),
            "uncertain durability is not replay-safe"
        );
    }

    fn commit_rejection(sqlstate: Option<&str>) -> Error {
        Error::Query(sqlmodel_core::error::QueryError {
            kind: sqlmodel_core::error::QueryErrorKind::Serialization,
            sql: Some("COMMIT".into()),
            sqlstate: sqlstate.map(str::to_owned),
            message: "transaction rejected".into(),
            detail: None,
            hint: None,
            position: None,
            source: None,
        })
    }

    #[test]
    fn dropped_begin_requires_recovery_before_writes_or_retry() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState {
            stall_after_execute_at: Some(1),
            ..MockState::default()
        }));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        session.add(&retry_team(3));
        drop(session.begin(&cx));
        assert!(
            !session.rollback_required,
            "an unpolled BEGIN did not dispatch"
        );
        {
            let mut begin = Box::pin(session.begin(&cx));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(begin.as_mut().poll(&mut context).is_pending());
        }
        assert!(session.rollback_required);
        assert!(!session.in_transaction(), "BEGIN was not acknowledged");
        assert_eq!(session.pending_new_count(), 1);
        assert_eq!(state.lock().unwrap().executed[0].0, "BEGIN");

        let bodies = AtomicUsize::new(0);
        rt.block_on(async {
            assert!(matches!(
                session.flush(&cx).await,
                Outcome::Err(Error::Transaction(error))
                    if error.kind == TransactionErrorKind::RollbackRequired
            ));
            let result: Outcome<(), Error> = session
                .with_retry(
                    &cx,
                    &RetryPolicy::immediate().max_attempts(2),
                    async |_, _| {
                        bodies.fetch_add(1, Ordering::Relaxed);
                        Outcome::Ok(())
                    },
                )
                .await;
            assert!(matches!(result, Outcome::Err(_)));
            assert_eq!(bodies.load(Ordering::Relaxed), 0);
            assert_eq!(state.lock().unwrap().execute_calls, 1);
            state.lock().unwrap().stall_after_execute_at = None;
            unwrap_outcome(session.rollback(&cx).await);
            session.add(&retry_team(3));
            unwrap_outcome(session.commit(&cx).await);
        });
        let sql: Vec<_> = state
            .lock()
            .unwrap()
            .executed
            .iter()
            .map(|(sql, _)| sql.split_whitespace().next().unwrap().to_string())
            .collect();
        assert_eq!(sql, ["BEGIN", "ROLLBACK", "BEGIN", "INSERT", "COMMIT"]);
    }

    #[test]
    fn with_retry_recovers_an_unacknowledged_begin_before_running_work() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);
        let state = Arc::new(Mutex::new(MockState {
            begin_outcome: Some(Outcome::Err(Error::Timeout)),
            ..MockState::default()
        }));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let bodies = AtomicUsize::new(0);
        unwrap_outcome(rt.block_on(session.with_retry(
            &cx,
            &RetryPolicy::immediate().max_attempts(2),
            async |_, _| {
                bodies.fetch_add(1, Ordering::Relaxed);
                let sql: Vec<_> = state
                    .lock()
                    .unwrap()
                    .executed
                    .iter()
                    .map(|(sql, _)| sql.clone())
                    .collect();
                assert_eq!(sql, ["BEGIN", "ROLLBACK", "BEGIN"]);
                Outcome::Ok(())
            },
        )));
        assert_eq!(bodies.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn preflight_cancellation_does_not_make_boundaries_uncertain() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let cancelled = Cx::for_testing();
        cancelled.cancel_with(asupersync::CancelKind::User, Some("before dispatch"));
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        rt.block_on(async {
            assert!(matches!(
                session.begin(&cancelled).await,
                Outcome::Cancelled(_)
            ));
            assert!(!session.rollback_required);
            assert_eq!(state.lock().unwrap().execute_calls, 0);
            session.add(&retry_team(3));
            unwrap_outcome(session.flush(&cx).await);
            assert!(matches!(
                session.commit(&cancelled).await,
                Outcome::Cancelled(_)
            ));
            assert!(!session.rollback_required);
            assert!(!session.commit_outcome_unknown);
            unwrap_outcome(session.commit(&cx).await);
        });
    }

    #[test]
    fn dropped_commit_remains_unknown_after_successful_cleanup() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        session.add(&retry_team(3));
        rt.block_on(async {
            unwrap_outcome(session.flush(&cx).await);
            {
                let mut guard = state.lock().unwrap();
                guard.stall_after_execute_at = Some(guard.execute_calls + 1);
            }
            {
                let mut commit = Box::pin(session.commit(&cx));
                let mut context = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(commit.as_mut().poll(&mut context).is_pending());
            }
            assert!(session.commit_outcome_unknown);
            state.lock().unwrap().stall_after_execute_at = None;
            assert_commit_outcome_unknown(session.rollback(&cx).await);
            assert!(!session.in_transaction());
            assert_eq!(
                session.object_state(&retry_team(3)),
                Some(ObjectState::Persistent)
            );
            let reads = state.lock().unwrap().query_calls;
            assert_commit_outcome_unknown(session.get::<Team>(&cx, 3_i64).await);
            assert_commit_outcome_unknown(session.get::<Team>(&cx, 1_i64).await);
            assert_commit_outcome_unknown(session.refresh(&cx, &retry_team(3)).await);
            assert_commit_outcome_unknown(session.merge_without_load(&cx, retry_team(3)).await);
            let owners = [Hero { id: Some(1), team: Lazy::from_fk(3_i64) }];
            assert_commit_outcome_unknown(session.load_many(&cx, &owners, |hero| &hero.team).await);
            assert!(!owners[0].team.is_loaded());
            assert_eq!(state.lock().unwrap().query_calls, reads);
            let calls = state.lock().unwrap().execute_calls;
            assert_commit_outcome_unknown(session.begin(&cx).await);
            assert_commit_outcome_unknown(session.flush(&cx).await);
            assert_commit_outcome_unknown(session.commit(&cx).await);
            assert_eq!(state.lock().unwrap().execute_calls, calls);
        });
    }

    #[test]
    fn cancelled_or_panicked_begin_retains_recovery_state() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        for terminal in [RetryTerminal::Cancelled, RetryTerminal::Panicked] {
            let state = Arc::new(Mutex::new(MockState {
                begin_outcome: Some(retry_terminal(terminal, "BEGIN response lost")),
                ..MockState::default()
            }));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            assert_retry_terminal(
                rt.block_on(session.begin(&cx)),
                terminal,
                "BEGIN response lost",
            );
            assert!(session.rollback_required);
            unwrap_outcome(rt.block_on(session.rollback(&cx)));
            assert!(!session.rollback_required);
            assert_eq!(state.lock().unwrap().executed[1].0, "ROLLBACK");
        }
    }

    #[test]
    fn with_retry_never_replays_unknown_commit_outcomes() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);
        for terminal in [
            RetryTerminal::Error,
            RetryTerminal::Cancelled,
            RetryTerminal::Panicked,
        ] {
            let state = Arc::new(Mutex::new(MockState {
                commit_outcome: Some(match terminal {
                    RetryTerminal::Error => Outcome::Err(Error::Timeout),
                    _ => retry_terminal(terminal, "COMMIT response lost"),
                }),
                ..MockState::default()
            }));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let bodies = AtomicUsize::new(0);
            let outcome = rt.block_on(session.with_retry(
                &cx,
                &RetryPolicy::immediate().max_attempts(2),
                async |_, session| {
                    bodies.fetch_add(1, Ordering::Relaxed);
                    session.add(&retry_team(3));
                    Outcome::Ok(())
                },
            ));
            match terminal {
                RetryTerminal::Error => assert_commit_outcome_unknown(outcome),
                _ => assert_retry_terminal(outcome, terminal, "COMMIT response lost"),
            }
            assert_eq!(bodies.load(Ordering::Relaxed), 1);
            assert!(!session.in_transaction(), "cleanup ROLLBACK succeeded");
            assert!(session.commit_outcome_unknown);
            assert_commit_outcome_unknown(rt.block_on(session.with_retry(
                &cx,
                &RetryPolicy::immediate(),
                async |_, _| {
                    bodies.fetch_add(1, Ordering::Relaxed);
                    Outcome::Ok(())
                },
            )));
            assert_eq!(bodies.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn with_retry_distinguishes_server_rejection_from_client_query_errors() {
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);
        for sqlstate in [Some("40001"), None] {
            let state = Arc::new(Mutex::new(MockState {
                commit_error: Some(commit_rejection(sqlstate)),
                ..MockState::default()
            }));
            let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
            let bodies = AtomicUsize::new(0);
            let outcome = rt.block_on(session.with_retry(
                &cx,
                &RetryPolicy::immediate().max_attempts(2),
                async |_, session| {
                    bodies.fetch_add(1, Ordering::Relaxed);
                    session.add(&retry_team(3));
                    Outcome::Ok(())
                },
            ));
            if sqlstate.is_some() {
                unwrap_outcome(outcome);
                assert_eq!(bodies.load(Ordering::Relaxed), 2);
                assert!(!session.commit_outcome_unknown);
            } else {
                assert_commit_outcome_unknown(outcome);
                assert_eq!(bodies.load(Ordering::Relaxed), 1);
            }
        }
    }

    fn exercise_retry_cleanup_failure(
        cleanup: RetryTerminal,
        original_terminal: Option<RetryTerminal>,
    ) {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);
        let state = Arc::new(Mutex::new(MockState {
            rollback_outcome: Some(retry_terminal(cleanup, "rollback failed")),
            ..MockState::default()
        }));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let bodies = AtomicUsize::new(0);
        let outcome: Outcome<(), Error> = rt.block_on(session.with_retry(
            &cx,
            &RetryPolicy::immediate().max_attempts(2),
            async |cx, session| {
                bodies.fetch_add(1, Ordering::Relaxed);
                prepare_unfinished_retry_work(cx, session).await;
                match original_terminal {
                    Some(terminal) => retry_terminal(terminal, "work stopped"),
                    None => Outcome::Err(Error::Timeout),
                }
            },
        ));
        if let Some(original) = original_terminal {
            assert_retry_terminal(outcome, original, "work stopped");
        } else {
            assert_retry_terminal(outcome, cleanup, "rollback failed");
        }
        assert_eq!(bodies.load(Ordering::Relaxed), 1);
        assert!(
            !cx.is_cancel_requested(),
            "driver outcomes leave the Cx live"
        );
        assert_unfinished_retry_work_retained(&session);
        let sql: Vec<_> = state
            .lock()
            .unwrap()
            .executed
            .iter()
            .map(|(sql, _)| sql.clone())
            .collect();
        assert_eq!(sql.iter().filter(|sql| sql.as_str() == "BEGIN").count(), 1);
        assert_eq!(
            sql.iter().filter(|sql| sql.as_str() == "ROLLBACK").count(),
            1
        );
        assert!(sql.iter().all(|sql| sql != "COMMIT"));
        rt.block_on(assert_retry_recovery_and_resume(&mut session, &state));
    }

    #[test]
    fn with_retry_stops_when_rollback_returns_error() {
        exercise_retry_cleanup_failure(RetryTerminal::Error, None);
    }

    #[test]
    fn with_retry_stops_when_rollback_returns_cancelled() {
        exercise_retry_cleanup_failure(RetryTerminal::Cancelled, None);
    }

    #[test]
    fn with_retry_stops_when_rollback_returns_panicked() {
        exercise_retry_cleanup_failure(RetryTerminal::Panicked, None);
    }

    #[test]
    fn with_retry_preserves_work_cancellation_when_cleanup_fails() {
        exercise_retry_cleanup_failure(RetryTerminal::Error, Some(RetryTerminal::Cancelled));
    }

    #[test]
    fn with_retry_preserves_work_panic_when_cleanup_fails() {
        exercise_retry_cleanup_failure(RetryTerminal::Error, Some(RetryTerminal::Panicked));
    }

    fn exercise_dropped_retry(during_rollback: bool) {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let bodies = AtomicUsize::new(0);
        let policy = RetryPolicy::immediate().max_attempts(2);

        rt.block_on(async {
            let mut retry = Box::pin(session.with_retry(&cx, &policy, async |cx, session| {
                bodies.fetch_add(1, Ordering::Relaxed);
                prepare_unfinished_retry_work(cx, session).await;
                if during_rollback {
                    let mut guard = state.lock().unwrap();
                    guard.stall_execute_at = Some(guard.execute_calls + 1);
                    Outcome::Err(Error::Timeout)
                } else {
                    std::future::pending::<Outcome<(), Error>>().await
                }
            }));
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(retry.as_mut().poll(&mut context).is_pending());
            // Destroy the actual retry future. Its surviving Session must not
            // allow this incomplete attempt to be committed or adopted anew.
            drop(retry);
        });
        assert_eq!(bodies.load(Ordering::Relaxed), 1);
        assert_unfinished_retry_work_retained(&session);
        {
            let mut guard = state.lock().unwrap();
            assert_eq!(guard.execute_calls, if during_rollback { 3 } else { 2 });
            assert_eq!(guard.executed.len(), 2);
            guard.stall_execute_at = None;
        }
        rt.block_on(assert_retry_recovery_and_resume(&mut session, &state));
    }

    #[test]
    fn with_retry_dropped_rollback_requires_explicit_recovery() {
        exercise_dropped_retry(true);
    }

    #[test]
    fn with_retry_dropped_work_requires_explicit_recovery() {
        exercise_dropped_retry(false);
    }

    #[test]
    #[allow(clippy::result_large_err)] // Event callbacks use the public unboxed Error type.
    fn with_retry_does_not_replay_after_commit_notification_failure() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::with_config(
            MockConnection::new(Arc::clone(&state)),
            SessionConfig {
                expire_on_commit: false,
                ..SessionConfig::default()
            },
        );
        let callbacks = Arc::new(AtomicUsize::new(0));
        let observed_callbacks = Arc::clone(&callbacks);
        session.on_after_commit(move || {
            if observed_callbacks.fetch_add(1, Ordering::Relaxed) == 0 {
                Err(Error::Timeout)
            } else {
                Ok(())
            }
        });
        let bodies = AtomicUsize::new(0);
        let outcome = rt.block_on(session.with_retry(
            &cx,
            &RetryPolicy::immediate().max_attempts(2),
            async |_, session| {
                bodies.fetch_add(1, Ordering::Relaxed);
                session.add(&retry_team(3));
                Outcome::Ok(7_u64)
            },
        ));

        assert!(
            matches!(outcome, Outcome::Err(Error::Timeout)),
            "a notification error cannot replay durable writes: {outcome:?}"
        );
        assert_eq!(bodies.load(Ordering::Relaxed), 1);
        assert_eq!(callbacks.load(Ordering::Relaxed), 1);
        assert!(!session.in_transaction());
        assert_eq!(
            session.object_state(&retry_team(3)),
            Some(ObjectState::Persistent)
        );
        assert!(session.inserted_in_transaction.is_empty());
        assert_eq!(session.pending_new_count(), 0);
        let guard = state.lock().unwrap();
        assert_eq!(
            guard
                .executed
                .iter()
                .filter(|(sql, _)| sql == "COMMIT")
                .count(),
            1
        );
        assert_eq!(
            guard
                .executed
                .iter()
                .filter(|(sql, _)| sql.starts_with("INSERT"))
                .count(),
            1
        );
        assert!(guard.executed.iter().all(|(sql, _)| sql != "ROLLBACK"));
    }

    #[test]
    #[allow(clippy::result_large_err)] // Event callbacks use the public unboxed Error type.
    fn with_retry_does_not_replay_manual_commit_followed_by_another_transaction() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
        let rollback_callbacks = Arc::new(AtomicUsize::new(0));
        let observed_rollbacks = Arc::clone(&rollback_callbacks);
        session.on_after_rollback(move || {
            observed_rollbacks.fetch_add(1, Ordering::Relaxed);
            Ok(())
        });
        let bodies = AtomicUsize::new(0);
        let outcome: Outcome<(), Error> = rt.block_on(session.with_retry(
            &cx,
            &RetryPolicy::immediate().max_attempts(2),
            async |cx, session| {
                bodies.fetch_add(1, Ordering::Relaxed);
                session.add(&retry_team(3));
                unwrap_outcome(session.commit(cx).await);
                unwrap_outcome(session.begin(cx).await);
                session.add(&retry_team(4));
                unwrap_outcome(session.flush(cx).await);
                Outcome::Err(Error::Timeout)
            },
        ));

        assert!(
            matches!(outcome, Outcome::Err(Error::Timeout)),
            "an active later transaction cannot hide an earlier durable commit: {outcome:?}"
        );
        assert_eq!(bodies.load(Ordering::Relaxed), 1);
        assert_eq!(rollback_callbacks.load(Ordering::Relaxed), 0);
        assert!(!session.in_transaction());
        assert!(session.inserted_in_transaction.is_empty());
        assert_eq!(session.pending_new_count(), 0);
        assert_eq!(
            session.object_state(&retry_team(3)),
            Some(ObjectState::Expired),
            "the earlier committed insertion remains durable and tracked"
        );
        assert_eq!(
            session.object_state(&retry_team(4)),
            None,
            "the later insertion was rolled back"
        );
        let guard = state.lock().unwrap();
        assert_eq!(
            guard
                .executed
                .iter()
                .filter(|(sql, _)| sql == "BEGIN")
                .count(),
            2
        );
        assert_eq!(
            guard
                .executed
                .iter()
                .filter(|(sql, _)| sql == "COMMIT")
                .count(),
            1
        );
        assert_eq!(
            guard
                .executed
                .iter()
                .filter(|(sql, _)| sql == "ROLLBACK")
                .count(),
            1
        );
    }

    #[test]
    fn with_retry_replays_after_acknowledged_rollback_without_old_attempt_state() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = rt.request_cx_with_budget(asupersync::Budget::INFINITE);
        let state = Arc::new(Mutex::new(MockState::default()));
        let mut session = Session::with_config(
            MockConnection::new(Arc::clone(&state)),
            SessionConfig {
                expire_on_commit: false,
                ..SessionConfig::default()
            },
        );
        // Earlier successful transactions do not forbid a later safe retry.
        session.add(&retry_team(9));
        rt.block_on(async { unwrap_outcome(session.commit(&cx).await) });
        let before = state.lock().unwrap().executed.len();
        let bodies = AtomicUsize::new(0);
        let value = unwrap_outcome(rt.block_on(session.with_retry(
            &cx,
            &RetryPolicy::immediate().max_attempts(2),
            async |cx, session| {
                let attempt = bodies.fetch_add(1, Ordering::Relaxed);
                if attempt > 0 {
                    assert_eq!(session.tracked_count(), 0);
                    assert_eq!(session.pending_new_count(), 0);
                    assert_eq!(session.pending_dirty_count(), 0);
                    assert_eq!(session.pending_delete_count(), 0);
                    assert!(session.inserted_in_transaction.is_empty());
                }
                assert!(session.in_transaction());
                session.add(&retry_team(3));
                unwrap_outcome(session.flush(cx).await);
                if attempt == 0 {
                    Outcome::Err(Error::Timeout)
                } else {
                    Outcome::Ok(7_u64)
                }
            },
        )));
        assert_eq!(value, 7);
        assert_eq!(bodies.load(Ordering::Relaxed), 2);
        assert!(!session.in_transaction());
        assert!(session.inserted_in_transaction.is_empty());
        assert_eq!(
            session.object_state(&retry_team(3)),
            Some(ObjectState::Persistent)
        );
        let guard = state.lock().unwrap();
        let executed = &guard.executed[before..];
        assert_eq!(executed.iter().filter(|(sql, _)| sql == "BEGIN").count(), 2);
        assert_eq!(
            executed.iter().filter(|(sql, _)| sql == "ROLLBACK").count(),
            1
        );
        assert_eq!(
            executed.iter().filter(|(sql, _)| sql == "COMMIT").count(),
            1
        );
        assert_eq!(
            executed
                .iter()
                .filter(|(sql, _)| sql.starts_with("INSERT"))
                .count(),
            2
        );
    }

    #[test]
    fn with_retry_checks_exact_deadline_after_begin_before_work() {
        use asupersync::lab::{LabConfig, LabRuntime};
        use asupersync::time::{TimerDriverHandle, VirtualClock};
        use asupersync::{Budget, Time};
        use std::task::{Context, Poll, Waker};

        let clock = Arc::new(VirtualClock::new());
        let mut runtime = LabRuntime::new(LabConfig::new(0x43_0052));
        runtime
            .state
            .set_timer_driver(TimerDriverHandle::with_virtual_clock(Arc::clone(&clock)));
        let region = runtime.state.create_root_region(Budget::INFINITE);
        let deadline = Time::from_millis(50);
        let state = Arc::new(Mutex::new(MockState {
            advance_on_begin: Some((Arc::clone(&clock), deadline)),
            ..MockState::default()
        }));
        let completed = Arc::new(AtomicUsize::new(0));
        let completion = Arc::clone(&completed);
        let (task, _) = runtime
            .state
            .create_task(
                region,
                Budget::INFINITE.with_deadline(deadline),
                async move {
                    let cx = Cx::current().expect("lab task context");
                    let mut session = Session::new(MockConnection::new(Arc::clone(&state)));
                    session.add(&retry_team(3));
                    let bodies = AtomicUsize::new(0);
                    let policy = RetryPolicy::immediate().max_attempts(2);
                    let outcome = {
                        let mut retry = Box::pin(session.with_retry(&cx, &policy, async |_, _| {
                            bodies.fetch_add(1, Ordering::Relaxed);
                            Outcome::Ok(())
                        }));
                        let mut context = Context::from_waker(Waker::noop());
                        let Poll::Ready(outcome) = retry.as_mut().poll(&mut context) else {
                            panic!("synchronous BEGIN and rollback must finish in one poll");
                        };
                        outcome
                    };

                    assert!(
                        matches!(outcome, Outcome::Err(Error::Timeout)),
                        "a BEGIN that consumes the budget must stop before work: {outcome:?}"
                    );
                    assert_eq!(cx.now(), deadline);
                    assert!(!cx.is_cancel_requested());
                    assert_eq!(bodies.load(Ordering::Relaxed), 0);
                    assert!(!session.in_transaction());
                    assert_eq!(session.tracked_count(), 0);
                    assert_eq!(session.pending_new_count(), 0);
                    assert!(session.inserted_in_transaction.is_empty());
                    let sql: Vec<_> = state
                        .lock()
                        .unwrap()
                        .executed
                        .iter()
                        .map(|(sql, _)| sql.clone())
                        .collect();
                    assert_eq!(sql, vec!["BEGIN", "ROLLBACK"]);

                    // The late BEGIN is still owned and its rollback was
                    // acknowledged, so a fresh context can safely do work.
                    let fresh_cx = Cx::for_testing();
                    let recovered = {
                        let mut retry =
                            Box::pin(session.with_retry(&fresh_cx, &policy, async |_, session| {
                                session.add(&retry_team(5));
                                Outcome::Ok(())
                            }));
                        let mut context = Context::from_waker(Waker::noop());
                        let Poll::Ready(outcome) = retry.as_mut().poll(&mut context) else {
                            panic!(
                                "healthy retry with synchronous mock I/O must finish in one poll"
                            );
                        };
                        outcome
                    };
                    unwrap_outcome(recovered);
                    assert!(!session.in_transaction());
                    assert_eq!(
                        session.object_state(&retry_team(5)),
                        Some(ObjectState::Expired)
                    );
                    completion.store(1, Ordering::Release);
                },
            )
            .expect("spawn retry BEGIN deadline regression");
        runtime.scheduler.lock().schedule(task, 0);
        runtime.run_with_auto_advance();
        assert_eq!(completed.load(Ordering::Acquire), 1);
    }

    /// `mark_dirty` on an object expired by `commit` must still produce the
    /// UPDATE; it used to return silently for anything not `Persistent`.
    #[test]
    fn mark_dirty_after_commit_updates_the_expired_object() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            let team = Team {
                id: Some(3),
                name: "before".to_string(),
            };
            session.add(&team);
            unwrap_outcome(session.commit(&cx).await);
            assert_eq!(session.object_state(&team), Some(ObjectState::Expired));

            let mut renamed = team.clone();
            renamed.name = "after".to_string();
            session.mark_dirty(&renamed);
            assert!(session.is_modified(&renamed));
            unwrap_outcome(session.flush(&cx).await);
        });

        let guard = state.lock().unwrap();
        let updates: Vec<&(String, Vec<Value>)> = guard
            .executed
            .iter()
            .filter(|(sql, _)| sql.starts_with("UPDATE"))
            .collect();
        assert_eq!(updates.len(), 1, "executed: {:?}", guard.executed);
        assert!(
            updates[0].1.contains(&Value::Text("after".into())),
            "{:?}",
            updates[0]
        );
    }

    #[test]
    fn test_merge_with_load_queries_database() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Merge an object that exists in the "database" (mock returns it for id=1)
            let detached = Team {
                id: Some(1),
                name: "Detached Update".to_string(),
            };

            let merged = unwrap_outcome(session.merge(&cx, detached, true).await);

            // Should have the name from our detached object (merged onto DB values)
            assert_eq!(merged.id, Some(1));
            assert_eq!(merged.name, "Detached Update");

            // Should be tracked and marked as dirty
            let info = session.debug_state();
            assert_eq!(info.tracked, 1);
            assert_eq!(info.pending_dirty, 1);
        });

        // Should have queried DB once (load=true)
        assert_eq!(state.lock().expect("lock poisoned").query_calls, 1);
    }

    #[test]
    fn test_merge_with_load_not_found_creates_new() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Merge an object that doesn't exist in DB (mock returns None for id=999)
            let detached = Team {
                id: Some(999),
                name: "Not In DB".to_string(),
            };

            let merged = unwrap_outcome(session.merge(&cx, detached, true).await);

            // Should keep the values we provided
            assert_eq!(merged.id, Some(999));
            assert_eq!(merged.name, "Not In DB");

            // Should be tracked as new
            let info = session.debug_state();
            assert_eq!(info.pending_new, 1);
            assert_eq!(info.tracked, 1);
        });

        // Should have queried DB once
        assert_eq!(state.lock().expect("lock poisoned").query_calls, 1);
    }

    #[test]
    fn test_merge_without_load_convenience() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            let team = Team {
                id: Some(42),
                name: "Test".to_string(),
            };

            // Use the convenience method
            let merged = unwrap_outcome(session.merge_without_load(&cx, team).await);

            assert_eq!(merged.id, Some(42));
            assert_eq!(merged.name, "Test");

            let info = session.debug_state();
            assert_eq!(info.pending_new, 1);
        });

        // Should not have queried DB
        assert_eq!(state.lock().expect("lock poisoned").query_calls, 0);
    }

    #[test]
    fn test_merge_null_pk_treated_as_new() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Merge object with null PK (new record)
            let new_team = Team {
                id: None,
                name: "Brand New".to_string(),
            };

            let merged = unwrap_outcome(session.merge(&cx, new_team, true).await);

            // Should keep the null id
            assert_eq!(merged.id, None);
            assert_eq!(merged.name, "Brand New");

            // Should be tracked as new (no DB query for null PK)
            let info = session.debug_state();
            assert_eq!(info.pending_new, 1);
        });

        // Should not have queried DB for null PK
        assert_eq!(state.lock().expect("lock poisoned").query_calls, 0);
    }

    // ==================== is_modified Tests ====================

    #[test]
    fn test_is_modified_new_object_returns_true() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        let team = Team {
            id: Some(100),
            name: "New Team".to_string(),
        };

        // Add as new - should be modified
        session.add(&team);
        assert!(session.is_modified(&team));
    }

    #[test]
    fn test_is_modified_untracked_returns_false() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let session = Session::<MockConnection>::new(conn);

        let team = Team {
            id: Some(100),
            name: "Not Tracked".to_string(),
        };

        // Not tracked - should not be modified
        assert!(!session.is_modified(&team));
    }

    #[test]
    fn test_is_modified_after_load_returns_false() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Load from DB
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();

            // Fresh from DB - should not be modified
            assert!(!session.is_modified(&team));
        });
    }

    #[test]
    fn test_is_modified_after_mark_dirty_returns_true() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Load from DB
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            assert!(!session.is_modified(&team));

            // Modify and mark dirty
            let mut modified_team = team.clone();
            modified_team.name = "Modified Name".to_string();
            session.mark_dirty(&modified_team);

            // Should now be modified
            assert!(session.is_modified(&modified_team));
        });
    }

    #[test]
    fn test_is_modified_deleted_returns_true() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Load from DB
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            assert!(!session.is_modified(&team));

            // Delete
            session.delete(&team);

            // Should be modified (pending delete)
            assert!(session.is_modified(&team));
        });
    }

    #[test]
    fn reads_preserve_pending_deletions_until_commit() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            session.delete(&team);

            assert!(unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).is_none());
            assert!(
                unwrap_outcome(session.get_by_pk::<Team>(&cx, &[Value::Int(1)]).await).is_none()
            );
            assert!(
                unwrap_outcome(
                    session
                        .get_with_options::<Team>(
                            &cx,
                            &[Value::BigInt(1)],
                            &GetOptions::new().with_for_update(true),
                        )
                        .await,
                )
                .is_none()
            );
            assert!(matches!(session.refresh(&cx, &team).await, Outcome::Err(_)));
            assert_eq!(session.object_state(&team), Some(ObjectState::Deleted));
            assert_eq!(session.pending_delete_count(), 1);
            assert_eq!(state.lock().expect("lock poisoned").query_calls, 1);

            unwrap_outcome(session.commit(&cx).await);
            assert_eq!(session.pending_delete_count(), 0);
            let state = state.lock().expect("lock poisoned");
            let deletes: Vec<_> = state
                .executed
                .iter()
                .filter(|(sql, _)| sql.starts_with("DELETE FROM"))
                .collect();
            assert_eq!(deletes.len(), 1);
            assert_eq!(deletes[0].1, vec![Value::BigInt(1)]);
            assert!(state.executed.iter().any(|(sql, _)| sql == "COMMIT"));
        });
    }

    #[test]
    fn rolled_back_deletions_and_detached_objects_can_be_loaded_again() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            session.delete(&team);
            assert!(unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).is_none());
            unwrap_outcome(session.rollback(&cx).await);
            assert_eq!(session.pending_delete_count(), 0);
            let reloaded = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            assert_eq!(reloaded, team);
            assert_eq!(state.lock().expect("lock poisoned").query_calls, 2);

            session.expunge(&team);
            let reattached =
                unwrap_outcome(session.get_by_pk::<Team>(&cx, &[Value::BigInt(1)]).await).unwrap();
            assert_eq!(reattached, team);
            assert_eq!(session.object_state(&team), Some(ObjectState::Persistent));
            assert_eq!(state.lock().expect("lock poisoned").query_calls, 3);
        });
    }

    #[test]
    fn test_is_modified_detached_returns_false() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Load from DB
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();

            // Detach
            session.expunge(&team);

            // Detached objects aren't modified in session context
            assert!(!session.is_modified(&team));
        });
    }

    #[test]
    fn test_object_state_returns_correct_state() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        // Untracked object
        let untracked = Team {
            id: Some(999),
            name: "Untracked".to_string(),
        };
        assert_eq!(session.object_state(&untracked), None);

        // New object
        let new_team = Team {
            id: Some(100),
            name: "New".to_string(),
        };
        session.add(&new_team);
        assert_eq!(session.object_state(&new_team), Some(ObjectState::New));

        rt.block_on(async {
            // Persistent object
            let persistent = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            assert_eq!(
                session.object_state(&persistent),
                Some(ObjectState::Persistent)
            );

            // Deleted object
            session.delete(&persistent);
            assert_eq!(
                session.object_state(&persistent),
                Some(ObjectState::Deleted)
            );
        });
    }

    #[test]
    fn test_modified_attributes_returns_changed_columns() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Load from DB
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();

            // No modifications yet
            let modified = session.modified_attributes(&team);
            assert!(modified.is_empty());

            // Modify and mark dirty
            let mut modified_team = team.clone();
            modified_team.name = "Changed Name".to_string();
            session.mark_dirty(&modified_team);

            // Should show 'name' as modified
            let modified = session.modified_attributes(&modified_team);
            assert!(modified.contains(&"name"));
        });
    }

    #[test]
    fn test_modified_attributes_untracked_returns_empty() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let session = Session::<MockConnection>::new(conn);

        let team = Team {
            id: Some(100),
            name: "Not Tracked".to_string(),
        };

        let modified = session.modified_attributes(&team);
        assert!(modified.is_empty());
    }

    #[test]
    fn test_modified_attributes_new_returns_empty() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        let team = Team {
            id: Some(100),
            name: "New".to_string(),
        };
        session.add(&team);

        // New objects don't have original values to compare
        let modified = session.modified_attributes(&team);
        assert!(modified.is_empty());
    }

    // ==================== Expire Tests ====================

    #[test]
    fn test_expire_marks_object_as_expired() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Get an object from DB (creates Persistent state)
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await);
            assert!(team.is_some());
            let team = team.unwrap();

            // Verify it's not expired initially
            assert!(!session.is_expired(&team));
            assert_eq!(session.object_state(&team), Some(ObjectState::Persistent));

            // Expire all attributes
            session.expire(&team, None);

            // Should now be expired
            assert!(session.is_expired(&team));
            assert_eq!(session.object_state(&team), Some(ObjectState::Expired));
        });
    }

    #[test]
    fn test_expire_specific_attributes() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Get an object from DB
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();

            // Expire specific attributes
            session.expire(&team, Some(&["name"]));

            // Should be expired
            assert!(session.is_expired(&team));

            // Check expired attributes
            let expired = session.expired_attributes(&team);
            assert!(expired.is_some());
            let expired_set = expired.unwrap();
            assert!(expired_set.is_some());
            assert!(expired_set.unwrap().contains("name"));
        });
    }

    #[test]
    fn test_expire_all_marks_all_objects_expired() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Get multiple objects from DB
            let team1 = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            let team2 = unwrap_outcome(session.get::<Team>(&cx, 2_i64).await).unwrap();

            // Verify neither is expired
            assert!(!session.is_expired(&team1));
            assert!(!session.is_expired(&team2));

            // Expire all
            session.expire_all();

            // Both should be expired
            assert!(session.is_expired(&team1));
            assert!(session.is_expired(&team2));
        });
    }

    #[test]
    fn test_expire_does_not_affect_new_objects() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        // Add a new object
        let team = Team {
            id: Some(100),
            name: "New Team".to_string(),
        };
        session.add(&team);

        // Try to expire it
        session.expire(&team, None);

        // Should still be New, not Expired
        assert_eq!(session.object_state(&team), Some(ObjectState::New));
        assert!(!session.is_expired(&team));
    }

    #[test]
    fn test_expired_object_reloads_on_get() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Get an object (query 1)
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            assert_eq!(team.name, "Avengers");

            // Get again - should use cache (no additional query)
            let team2 = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            assert_eq!(team2.name, "Avengers");

            // Verify only 1 query so far
            {
                let s = state.lock().expect("lock poisoned");
                assert_eq!(s.query_calls, 1);
            }

            // Expire the object
            session.expire(&team, None);

            // Get again - should reload from DB (query 2)
            let team3 = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();
            assert_eq!(team3.name, "Avengers");

            // Verify a second query was made
            {
                let s = state.lock().expect("lock poisoned");
                assert_eq!(s.query_calls, 2);
            }

            // Should no longer be expired after reload
            assert!(!session.is_expired(&team3));
            assert_eq!(session.object_state(&team3), Some(ObjectState::Persistent));
        });
    }

    #[test]
    fn test_is_expired_returns_false_for_untracked() {
        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let session = Session::<MockConnection>::new(conn);

        let team = Team {
            id: Some(999),
            name: "Not Tracked".to_string(),
        };

        // Should return false for untracked objects
        assert!(!session.is_expired(&team));
    }

    #[test]
    fn test_expired_attributes_returns_none_for_persistent() {
        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        let state = Arc::new(Mutex::new(MockState::default()));
        let conn = MockConnection::new(Arc::clone(&state));
        let mut session = Session::new(conn);

        rt.block_on(async {
            // Get an object (Persistent state)
            let team = unwrap_outcome(session.get::<Team>(&cx, 1_i64).await).unwrap();

            // Should return None for non-expired objects
            let expired = session.expired_attributes(&team);
            assert!(expired.is_none());
        });
    }
}
