//! Relationship metadata for SQLModel Rust.
//!
//! Relationships are defined at compile-time (via derive macros) and represented
//! as static metadata on each `Model`. This allows higher-level layers (query
//! builder, session/UoW, eager/lazy loaders) to generate correct SQL and load
//! related objects without runtime reflection.

use crate::field::{FieldInfo, InheritanceInfo};
use crate::{Error, Model, Value};
use asupersync::{Cx, Outcome};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::future::Future;
use std::sync::OnceLock;

/// The type of relationship between two models.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RelationshipKind {
    /// One-to-one: `Hero` has one `Profile`.
    OneToOne,
    /// Many-to-one: many `Hero`s belong to one `Team`.
    #[default]
    ManyToOne,
    /// One-to-many: one `Team` has many `Hero`s.
    OneToMany,
    /// Many-to-many: `Hero`s have many `Power`s via a link table.
    ManyToMany,
}

/// Passive delete behavior for relationships.
///
/// Controls whether the ORM emits DELETE statements for related objects
/// or relies on the database's foreign key ON DELETE cascade behavior.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PassiveDeletes {
    /// ORM emits DELETE for related objects (default behavior).
    #[default]
    Active,
    /// ORM relies on database ON DELETE CASCADE; no DELETE emitted.
    /// The database foreign key must have ON DELETE CASCADE configured.
    Passive,
    /// Like Passive, but also disables orphan tracking entirely.
    /// Use when you want complete database-side cascade with no ORM overhead.
    All,
}

/// Lazy loading strategy for relationships.
///
/// Controls how and when related objects are loaded from the database.
/// Maps to SQLAlchemy's relationship lazy parameter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LazyLoadStrategy {
    /// Load items on first access via separate SELECT (default).
    #[default]
    Select,
    /// Eager load via JOIN in parent query.
    Joined,
    /// Eager load via separate SELECT using IN clause.
    Subquery,
    /// Eager load via subquery correlated to parent.
    Selectin,
    /// Return a query object instead of loading items (for large collections).
    Dynamic,
    /// Never load - access raises error (useful for write-only relationships).
    NoLoad,
    /// Always raise error on access (strict write-only).
    RaiseOnSql,
    /// Write-only collection (append/remove only, no iteration).
    WriteOnly,
}

/// Information about a link/join table for many-to-many relationships.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkTableInfo {
    /// The link table name (e.g., `"hero_powers"`).
    pub table_name: &'static str,

    /// Column in link table pointing to the local model (e.g., `"hero_id"`).
    pub local_column: &'static str,

    /// Column in link table pointing to the remote model (e.g., `"power_id"`).
    pub remote_column: &'static str,

    /// Composite local key columns (for composite PK parents).
    ///
    /// If set, this takes precedence over `local_column`.
    pub local_columns: Option<&'static [&'static str]>,

    /// Composite remote key columns (for composite PK children).
    ///
    /// If set, this takes precedence over `remote_column`.
    pub remote_columns: Option<&'static [&'static str]>,
}

impl LinkTableInfo {
    /// Create a new link-table definition.
    #[must_use]
    pub const fn new(
        table_name: &'static str,
        local_column: &'static str,
        remote_column: &'static str,
    ) -> Self {
        Self {
            table_name,
            local_column,
            remote_column,
            local_columns: None,
            remote_columns: None,
        }
    }

    /// Create a new composite link-table definition.
    ///
    /// Column order matters:
    /// - `local_columns` must match the parent PK value ordering
    /// - `remote_columns` must match the child PK value ordering
    #[must_use]
    pub const fn composite(
        table_name: &'static str,
        local_columns: &'static [&'static str],
        remote_columns: &'static [&'static str],
    ) -> Self {
        Self {
            table_name,
            local_column: "",
            remote_column: "",
            local_columns: Some(local_columns),
            remote_columns: Some(remote_columns),
        }
    }

    /// Return the local key columns (single or composite).
    #[must_use]
    pub fn local_cols(&self) -> &[&'static str] {
        if let Some(cols) = self.local_columns {
            return cols;
        }
        if self.local_column.is_empty() {
            return &[];
        }
        std::slice::from_ref(&self.local_column)
    }

    /// Return the remote key columns (single or composite).
    #[must_use]
    pub fn remote_cols(&self) -> &[&'static str] {
        if let Some(cols) = self.remote_columns {
            return cols;
        }
        if self.remote_column.is_empty() {
            return &[];
        }
        std::slice::from_ref(&self.remote_column)
    }
}

/// Metadata about a relationship between models.
#[derive(Debug, Clone, Copy)]
pub struct RelationshipInfo {
    /// Name of the relationship field.
    pub name: &'static str,

    /// The related model's table name.
    pub related_table: &'static str,

    /// Kind of relationship.
    pub kind: RelationshipKind,

    /// Local foreign key column (for ManyToOne).
    /// e.g., `"team_id"` on `Hero`.
    pub local_key: Option<&'static str>,

    /// Composite local foreign key columns (for ManyToOne).
    ///
    /// If set, this takes precedence over `local_key`.
    pub local_keys: Option<&'static [&'static str]>,

    /// Remote foreign key column (for OneToMany).
    /// e.g., `"team_id"` on `Hero` when accessed from `Team`.
    pub remote_key: Option<&'static str>,

    /// Composite remote foreign key columns (for OneToMany / OneToOne).
    ///
    /// If set, this takes precedence over `remote_key`.
    pub remote_keys: Option<&'static [&'static str]>,

    /// Link table for ManyToMany relationships.
    pub link_table: Option<LinkTableInfo>,

    /// The field on the related model that points back.
    pub back_populates: Option<&'static str>,

    /// Whether to use lazy loading (simple flag).
    pub lazy: bool,

    /// Cascade delete behavior.
    pub cascade_delete: bool,

    /// Passive delete behavior - whether ORM emits DELETE or relies on DB cascade.
    pub passive_deletes: PassiveDeletes,

    /// Default ordering for related items (e.g., "name", "created_at DESC").
    pub order_by: Option<&'static str>,

    /// Loading strategy for this relationship.
    pub lazy_strategy: Option<LazyLoadStrategy>,

    /// Full cascade options string (e.g., "all, delete-orphan").
    pub cascade: Option<&'static str>,

    /// Force list or single (override field type inference).
    /// - `Some(true)`: Always return a list
    /// - `Some(false)`: Always return a single item
    /// - `None`: Infer from field type
    pub uselist: Option<bool>,

    /// Function pointer returning the related model's fields metadata.
    ///
    /// This keeps relationship metadata "zero-cost" (static + no allocation) while still
    /// letting higher layers (query builder, eager loaders) build stable projections for
    /// related models without runtime reflection.
    pub related_fields_fn: fn() -> &'static [FieldInfo],

    /// Function returning the related model's declared primary key column order.
    ///
    /// Older hand-written metadata that only supplies fields may leave this empty;
    /// loaders can then fall back to the fields marked as primary keys.
    pub related_primary_key_fn: fn() -> &'static [&'static str],

    /// Function returning the related model's relationships for nested eager paths.
    ///
    /// A callback avoids recursive constant evaluation for self-referential models
    /// and pairs of models that refer to each other.
    pub related_relationships_fn: fn() -> &'static [RelationshipInfo],

    /// Function returning the related model's inheritance configuration.
    pub related_inheritance_fn: fn() -> InheritanceInfo,
}

impl PartialEq for RelationshipInfo {
    fn eq(&self, other: &Self) -> bool {
        // Intentionally ignore metadata callbacks: function-pointer equality is not stable
        // across codegen units and is not part of the semantic identity of a relationship.
        self.name == other.name
            && self.related_table == other.related_table
            && self.kind == other.kind
            && self.local_key_cols() == other.local_key_cols()
            && self.remote_key_cols() == other.remote_key_cols()
            && self.link_table == other.link_table
            && self.back_populates == other.back_populates
            && self.lazy == other.lazy
            && self.cascade_delete == other.cascade_delete
            && self.passive_deletes == other.passive_deletes
            && self.order_by == other.order_by
            && self.lazy_strategy == other.lazy_strategy
            && self.cascade == other.cascade
            && self.uselist == other.uselist
    }
}

impl Eq for RelationshipInfo {}

impl RelationshipInfo {
    fn empty_related_fields() -> &'static [FieldInfo] {
        &[]
    }

    fn empty_related_primary_key() -> &'static [&'static str] {
        &[]
    }

    fn empty_related_relationships() -> &'static [RelationshipInfo] {
        &[]
    }

    fn model_primary_key<M: Model>() -> &'static [&'static str] {
        M::PRIMARY_KEY
    }

    fn model_relationships<M: Model>() -> &'static [RelationshipInfo] {
        M::RELATIONSHIPS
    }

    /// Create a new relationship with required fields.
    #[must_use]
    pub const fn new(
        name: &'static str,
        related_table: &'static str,
        kind: RelationshipKind,
    ) -> Self {
        Self {
            name,
            related_table,
            kind,
            local_key: None,
            local_keys: None,
            remote_key: None,
            remote_keys: None,
            link_table: None,
            back_populates: None,
            lazy: false,
            cascade_delete: false,
            passive_deletes: PassiveDeletes::Active,
            order_by: None,
            lazy_strategy: None,
            cascade: None,
            uselist: None,
            related_fields_fn: Self::empty_related_fields,
            related_primary_key_fn: Self::empty_related_primary_key,
            related_relationships_fn: Self::empty_related_relationships,
            related_inheritance_fn: InheritanceInfo::none,
        }
    }

    /// Return the local key columns for this relationship (empty slice if unset).
    ///
    /// For single-column relationships, this returns a 1-element slice backed by `self.local_key`.
    #[must_use]
    pub fn local_key_cols(&self) -> &[&'static str] {
        if let Some(keys) = self.local_keys {
            return keys;
        }
        match &self.local_key {
            Some(key) => std::slice::from_ref(key),
            None => &[],
        }
    }

    /// Return the remote key columns for this relationship (empty slice if unset).
    ///
    /// For single-column relationships, this returns a 1-element slice backed by `self.remote_key`.
    #[must_use]
    pub fn remote_key_cols(&self) -> &[&'static str] {
        if let Some(keys) = self.remote_keys {
            return keys;
        }
        match &self.remote_key {
            Some(key) => std::slice::from_ref(key),
            None => &[],
        }
    }

    /// Provide the related model's `Model::fields()` function pointer.
    ///
    /// Hand-written leaf relationships can use this when only projection metadata
    /// is available. Use [`Self::related_model`] to support nested paths and the
    /// related model's declared primary key order and inheritance configuration.
    #[must_use]
    pub const fn related_fields(mut self, f: fn() -> &'static [FieldInfo]) -> Self {
        self.related_fields_fn = f;
        self
    }

    /// Supply the complete related model metadata through deferred callbacks.
    ///
    /// This is safe in a model's `RELATIONSHIPS` constant even when `M` is the
    /// declaring model itself: its relationships are read only when traversed.
    #[must_use]
    pub const fn related_model<M: Model>(mut self) -> Self {
        self.related_fields_fn = M::fields;
        self.related_primary_key_fn = Self::model_primary_key::<M>;
        self.related_relationships_fn = Self::model_relationships::<M>;
        self.related_inheritance_fn = M::inheritance;
        self
    }

    /// Set the local foreign key column (ManyToOne).
    #[must_use]
    pub const fn local_key(mut self, key: &'static str) -> Self {
        self.local_key = Some(key);
        self.local_keys = None;
        self
    }

    /// Set composite local foreign key columns (ManyToOne).
    ///
    /// The column order must match the parent primary key value ordering.
    #[must_use]
    pub const fn local_keys(mut self, keys: &'static [&'static str]) -> Self {
        self.local_keys = Some(keys);
        self.local_key = None;
        self
    }

    /// Set the remote foreign key column (OneToMany).
    #[must_use]
    pub const fn remote_key(mut self, key: &'static str) -> Self {
        self.remote_key = Some(key);
        self.remote_keys = None;
        self
    }

    /// Set composite remote foreign key columns (OneToMany / OneToOne).
    ///
    /// The column order must match the parent primary key value ordering.
    #[must_use]
    pub const fn remote_keys(mut self, keys: &'static [&'static str]) -> Self {
        self.remote_keys = Some(keys);
        self.remote_key = None;
        self
    }

    /// Set the link table metadata (ManyToMany).
    #[must_use]
    pub const fn link_table(mut self, info: LinkTableInfo) -> Self {
        self.link_table = Some(info);
        self
    }

    /// Set the back-populates field name (bidirectional relationships).
    #[must_use]
    pub const fn back_populates(mut self, field: &'static str) -> Self {
        self.back_populates = Some(field);
        self
    }

    /// Enable/disable lazy loading.
    #[must_use]
    pub const fn lazy(mut self, value: bool) -> Self {
        self.lazy = value;
        self
    }

    /// Enable/disable cascade delete behavior.
    #[must_use]
    pub const fn cascade_delete(mut self, value: bool) -> Self {
        self.cascade_delete = value;
        self
    }

    /// Set passive delete behavior.
    ///
    /// - `PassiveDeletes::Active` (default): ORM emits DELETE for related objects
    /// - `PassiveDeletes::Passive`: Relies on DB ON DELETE CASCADE
    /// - `PassiveDeletes::All`: Passive + disables orphan tracking
    #[must_use]
    pub const fn passive_deletes(mut self, value: PassiveDeletes) -> Self {
        self.passive_deletes = value;
        self
    }

    /// Set default ordering for related items.
    #[must_use]
    pub const fn order_by(mut self, ordering: &'static str) -> Self {
        self.order_by = Some(ordering);
        self
    }

    /// Set default ordering from optional.
    #[must_use]
    pub const fn order_by_opt(mut self, ordering: Option<&'static str>) -> Self {
        self.order_by = ordering;
        self
    }

    /// Set the lazy loading strategy.
    #[must_use]
    pub const fn lazy_strategy(mut self, strategy: LazyLoadStrategy) -> Self {
        self.lazy_strategy = Some(strategy);
        self
    }

    /// Set the lazy loading strategy from optional.
    #[must_use]
    pub const fn lazy_strategy_opt(mut self, strategy: Option<LazyLoadStrategy>) -> Self {
        self.lazy_strategy = strategy;
        self
    }

    /// Set full cascade options string.
    #[must_use]
    pub const fn cascade(mut self, opts: &'static str) -> Self {
        self.cascade = Some(opts);
        self
    }

    /// Set cascade options from optional.
    #[must_use]
    pub const fn cascade_opt(mut self, opts: Option<&'static str>) -> Self {
        self.cascade = opts;
        self
    }

    /// Force list or single.
    #[must_use]
    pub const fn uselist(mut self, value: bool) -> Self {
        self.uselist = Some(value);
        self
    }

    /// Set uselist from optional.
    #[must_use]
    pub const fn uselist_opt(mut self, value: Option<bool>) -> Self {
        self.uselist = value;
        self
    }

    /// Check if passive deletes are enabled (Passive or All).
    #[must_use]
    pub const fn is_passive_deletes(&self) -> bool {
        matches!(
            self.passive_deletes,
            PassiveDeletes::Passive | PassiveDeletes::All
        )
    }

    /// Check if orphan tracking is disabled (passive_deletes='all').
    #[must_use]
    pub const fn is_passive_deletes_all(&self) -> bool {
        matches!(self.passive_deletes, PassiveDeletes::All)
    }
}

impl Default for RelationshipInfo {
    fn default() -> Self {
        Self::new("", "", RelationshipKind::default())
    }
}

// ============================================================================
// Relationship Lookup Helpers
// ============================================================================

/// Find a relationship by field name in a model's RELATIONSHIPS.
///
/// # Example
///
/// ```ignore
/// let rel = find_relationship::<Hero>("team");
/// assert_eq!(rel.unwrap().related_table, "teams");
/// ```
pub fn find_relationship<M: crate::Model>(field_name: &str) -> Option<&'static RelationshipInfo> {
    M::RELATIONSHIPS.iter().find(|r| r.name == field_name)
}

/// Find the back-relationship from a target model back to the source.
///
/// Given `Hero::team` with `back_populates = "heroes"`, this finds
/// `Team::heroes` which should have `back_populates = "team"`.
///
/// # Arguments
///
/// * `source_rel` - The relationship on the source model
/// * `target_relationships` - The RELATIONSHIPS slice from the target model
pub fn find_back_relationship(
    source_rel: &RelationshipInfo,
    target_relationships: &'static [RelationshipInfo],
) -> Option<&'static RelationshipInfo> {
    let back_field = source_rel.back_populates?;
    target_relationships.iter().find(|r| r.name == back_field)
}

/// Validate that back_populates is symmetric between two models.
///
/// If `Hero::team` has `back_populates = "heroes"`, then `Team::heroes`
/// must exist and have `back_populates = "team"`.
///
/// Returns Ok(()) if valid, Err with message if invalid.
pub fn validate_back_populates<Source: crate::Model, Target: crate::Model>(
    source_field: &str,
) -> Result<(), String> {
    let source_rel = find_relationship::<Source>(source_field).ok_or_else(|| {
        format!(
            "No relationship '{}' on {}",
            source_field,
            Source::TABLE_NAME
        )
    })?;

    let Some(back_field) = source_rel.back_populates else {
        // No back_populates, nothing to validate
        return Ok(());
    };

    let target_rel = find_relationship::<Target>(back_field).ok_or_else(|| {
        format!(
            "{}.{} has back_populates='{}' but {}.{} does not exist",
            Source::TABLE_NAME,
            source_field,
            back_field,
            Target::TABLE_NAME,
            back_field
        )
    })?;

    // Validate that target points back to source
    if let Some(target_back) = target_rel.back_populates
        && target_back != source_field
    {
        return Err(format!(
            "{}.{} has back_populates='{}' but {}.{} has back_populates='{}' (expected '{}')",
            Source::TABLE_NAME,
            source_field,
            back_field,
            Target::TABLE_NAME,
            back_field,
            target_back,
            source_field
        ));
    }

    Ok(())
}

/// Minimal session interface needed to load lazy relationships.
///
/// This trait lives in `sqlmodel-core` to avoid circular dependencies: the
/// concrete `Session` type is defined in `sqlmodel-session` (which depends on
/// `sqlmodel-core`). `sqlmodel-session` provides the blanket impl.
pub trait LazyLoader<M: Model> {
    /// Load an object by primary key.
    ///
    /// Composite keys use `Value::Array` in `M::PRIMARY_KEY` order. For a
    /// single-column key an array remains that column's scalar value.
    fn get(&mut self, cx: &Cx, pk: Value)
    -> impl Future<Output = Outcome<Option<M>, Error>> + Send;

    /// Load by validated related-column values. A primary-key-only loader can
    /// keep implementing `get`; alternate keys require this method as well.
    fn get_by_lookup(
        &mut self,
        cx: &Cx,
        lookup: RelationshipLookup<M>,
    ) -> impl Future<Output = Outcome<Option<M>, Error>> + Send {
        // Construct the delegated future before entering the async block so
        // this default does not add a `Self: Send` requirement to the trait.
        let future = lookup
            .is_primary_key()
            .then(|| self.get(cx, lookup.into_value()));
        async move {
            match future {
                Some(future) => future.await,
                None => Outcome::Err(Error::Custom(format!(
                    "this lazy loader does not support alternate-key relationships to `{}`",
                    M::TABLE_NAME
                ))),
            }
        }
    }
}

/// A complete, validated to-one relationship lookup.
///
/// Primary keys are normalized to the model's declared key order. Alternate
/// keys retain their explicit column/value order and must be resolved by the
/// database before the result is enrolled under its actual primary key.
/// A loader must reject multiple matching identities rather than choosing one.
#[derive(Debug, Clone, PartialEq)]
pub struct RelationshipLookup<M: Model> {
    columns: &'static [&'static str],
    values: Vec<Value>,
    primary_key: bool,
    model: std::marker::PhantomData<fn() -> M>,
}

impl<M: Model> RelationshipLookup<M> {
    /// Validate a stored scalar or composite foreign key. A NULL component
    /// denotes an absent relationship; DEFAULT is never a lookup value.
    #[allow(clippy::result_large_err)]
    pub fn new(
        fk: Option<&Value>,
        columns: Option<&'static [&'static str]>,
    ) -> crate::Result<Option<Self>> {
        let Some(fk) = fk else {
            return Ok(None);
        };
        let columns = columns.unwrap_or(M::PRIMARY_KEY);
        let invalid = |detail: &str| {
            Error::Custom(format!(
                "cannot lazily load relationship to `{}` through columns {columns:?}: {detail}",
                M::TABLE_NAME
            ))
        };
        if columns.is_empty() || M::PRIMARY_KEY.is_empty() {
            return Err(invalid(
                "lookup columns and the target primary key must be nonempty",
            ));
        }
        for (index, column) in columns.iter().enumerate() {
            if column.is_empty() || columns[..index].contains(column) {
                return Err(invalid("lookup columns must be nonempty and distinct"));
            }
        }
        let primary_key = columns.len() == M::PRIMARY_KEY.len()
            && M::PRIMARY_KEY.iter().all(|key| columns.contains(key));
        if !primary_key {
            let inheritance = M::inheritance();
            let parent_fields = if inheritance.strategy.requires_join() {
                inheritance
                    .parent_fields_fn
                    .map_or(&[][..], |fields| fields())
            } else {
                &[]
            };
            for column in columns {
                if !M::PRIMARY_KEY.contains(column)
                    && !M::fields()
                        .iter()
                        .chain(parent_fields)
                        .any(|field| field.column_name == *column)
                {
                    return Err(invalid(&format!("unknown mapped lookup column `{column}`")));
                }
            }
        }
        let values = if columns.len() == 1 {
            // An array can itself be the value of one SQL column.
            std::slice::from_ref(fk)
        } else if let Value::Array(values) = fk {
            if values.len() != columns.len() {
                return Err(invalid("foreign-key tuple has the wrong number of values"));
            }
            values.as_slice()
        } else {
            return Err(invalid(
                "a composite foreign key requires a Value::Array tuple",
            ));
        };
        if values.iter().any(|value| matches!(value, Value::Default)) {
            return Err(invalid("DEFAULT is not a concrete foreign-key value"));
        }
        if values.iter().any(Value::is_null) {
            return Ok(None);
        }
        let values = if primary_key {
            M::PRIMARY_KEY
                .iter()
                .map(|key| {
                    let index = columns
                        .iter()
                        .position(|column| column == key)
                        .expect("validated key");
                    values[index].clone()
                })
                .collect()
        } else {
            values.to_vec()
        };
        Ok(Some(Self {
            columns: if primary_key { M::PRIMARY_KEY } else { columns },
            values,
            primary_key,
            model: std::marker::PhantomData,
        }))
    }

    /// Related SQL columns in the same order as [`Self::values`].
    #[must_use]
    pub fn columns(&self) -> &'static [&'static str] {
        self.columns
    }

    /// Concrete scalar values, including one array value for an array column.
    #[must_use]
    pub fn values(&self) -> &[Value] {
        &self.values
    }

    /// Whether this lookup is the complete primary key in declaration order.
    #[must_use]
    pub fn is_primary_key(&self) -> bool {
        self.primary_key
    }

    /// Pack a multi-column tuple while retaining a single column's value.
    #[must_use]
    pub fn into_value(mut self) -> Value {
        if self.values.len() == 1 {
            self.values.pop().expect("validated nonempty lookup")
        } else {
            Value::Array(self.values)
        }
    }
}

/// Resolve only primary-key mappings for callers that explicitly require one.
#[allow(clippy::result_large_err)]
fn relationship_primary_key<M: Model>(
    fk: Option<&Value>,
    columns: Option<&'static [&'static str]>,
) -> crate::Result<Option<Value>> {
    let Some(lookup) = RelationshipLookup::<M>::new(fk, columns)? else {
        return Ok(None);
    };
    if !lookup.is_primary_key() {
        return Err(Error::Custom(format!(
            "alternate-key relationship to `{}` through {:?} requires a column-aware lookup, not a primary-key lookup",
            M::TABLE_NAME,
            lookup.columns()
        )));
    }
    Ok(Some(lookup.into_value()))
}

/// A related single object (many-to-one or one-to-one).
///
/// This wrapper can be in one of three states:
/// - **Empty**: no relationship (`fk_value` is None)
/// - **Unloaded**: has FK value but not fetched yet (`fk_value` is Some, `loaded` unset)
/// - **Loaded**: the object has been fetched and cached (`loaded` set)
///
/// Cached objects are stored indirectly, so a model can contain `Related<Self>`
/// or participate in a cycle of related model types.
pub struct Related<T: Model> {
    fk_value: Option<Value>,
    fk_columns: Option<&'static [&'static str]>,
    loaded: OnceLock<Option<Box<T>>>,
}

impl<T: Model> Related<T> {
    /// Create an empty relationship (null FK, not loaded).
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            fk_value: None,
            fk_columns: None,
            loaded: OnceLock::new(),
        }
    }

    /// Create an empty relationship while retaining its declared lookup columns.
    ///
    /// A NULL foreign key does not change an alternate or reordered key mapping.
    /// Keeping that mapping allows a later assignment to use the same columns.
    #[must_use]
    pub const fn empty_with_columns(columns: &'static [&'static str]) -> Self {
        Self {
            fk_value: None,
            fk_columns: Some(columns),
            loaded: OnceLock::new(),
        }
    }

    /// Create from a foreign key value (not yet loaded).
    #[must_use]
    pub fn from_fk(fk: impl Into<Value>) -> Self {
        Self {
            fk_value: Some(fk.into()),
            fk_columns: None,
            loaded: OnceLock::new(),
        }
    }

    /// Store a foreign key in the order of explicit related lookup columns.
    ///
    /// The tuple remains available through [`Self::fk`]; [`Self::lookup`]
    /// validates it without mistaking alternate keys for primary keys.
    #[must_use]
    pub fn from_fk_columns(fk: impl Into<Value>, columns: &'static [&'static str]) -> Self {
        Self {
            fk_value: Some(fk.into()),
            fk_columns: Some(columns),
            loaded: OnceLock::new(),
        }
    }

    /// Create with an already-loaded object.
    #[must_use]
    pub fn loaded(obj: T) -> Self {
        let cell = OnceLock::new();
        let _ = cell.set(Some(Box::new(obj)));
        Self {
            fk_value: None,
            fk_columns: None,
            loaded: cell,
        }
    }

    /// Get the loaded object (None if not loaded or loaded as null).
    #[must_use]
    pub fn get(&self) -> Option<&T> {
        self.loaded.get().and_then(|o| o.as_deref())
    }

    /// Check if the relationship has been loaded (including loaded-null).
    #[must_use]
    pub fn is_loaded(&self) -> bool {
        self.loaded.get().is_some()
    }

    /// Check if the relationship is empty (null FK).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.fk_value.is_none()
    }

    /// Get the foreign key value (if present).
    #[must_use]
    pub fn fk(&self) -> Option<&Value> {
        self.fk_value.as_ref()
    }

    /// Explicit related lookup columns, or `None` for primary-key order.
    #[must_use]
    pub fn fk_columns(&self) -> Option<&'static [&'static str]> {
        self.fk_columns
    }

    /// Validate the lookup mapping and return its value in primary-key order.
    ///
    /// Alternate-key mappings fail explicitly. A NULL component returns `None`.
    #[allow(clippy::result_large_err)]
    pub fn lookup_primary_key(&self) -> crate::Result<Option<Value>> {
        relationship_primary_key::<T>(self.fk(), self.fk_columns)
    }

    /// Validate a complete primary- or alternate-key lookup.
    #[allow(clippy::result_large_err)]
    pub fn lookup(&self) -> crate::Result<Option<RelationshipLookup<T>>> {
        RelationshipLookup::<T>::new(self.fk(), self.fk_columns)
    }

    /// Set the loaded object (internal use by query system).
    pub fn set_loaded(&self, obj: Option<T>) -> Result<(), Option<T>> {
        self.loaded
            .set(obj.map(Box::new))
            .map_err(|rejected| rejected.map(|obj| *obj))
    }
}

impl<T: Model> Default for Related<T> {
    fn default() -> Self {
        Self::empty()
    }
}

impl<T: Model + Clone> Clone for Related<T> {
    fn clone(&self) -> Self {
        let cloned = Self {
            fk_value: self.fk_value.clone(),
            fk_columns: self.fk_columns,
            loaded: OnceLock::new(),
        };

        if let Some(value) = self.loaded.get() {
            let _ = cloned.loaded.set(value.clone());
        }

        cloned
    }
}

impl<T: Model + fmt::Debug> fmt::Debug for Related<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = if self.is_loaded() {
            "loaded"
        } else if self.is_empty() {
            "empty"
        } else {
            "unloaded"
        };

        f.debug_struct("Related")
            .field("state", &state)
            .field("fk_value", &self.fk_value)
            .field("fk_columns", &self.fk_columns)
            .field("loaded", &self.get())
            .finish()
    }
}

impl<T> Serialize for Related<T>
where
    T: Model + Serialize,
{
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.loaded.get() {
            Some(Some(obj)) => obj.serialize(serializer),
            Some(None) | None => serializer.serialize_none(),
        }
    }
}

impl<'de, T> Deserialize<'de> for Related<T>
where
    T: Model + Deserialize<'de>,
{
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let opt = Option::<T>::deserialize(deserializer)?;
        Ok(match opt {
            Some(obj) => Self::loaded(obj),
            None => Self::empty(),
        })
    }
}

/// A requested change to a many-to-many link table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkAction {
    /// Insert a link row.
    Link,
    /// Remove a link row.
    Unlink,
}

/// Read an ordered relationship key from a model's physical rows.
///
/// Joined children may store key components in either their own or their
/// parent's table. A name shared by both tables is only unambiguous for the
/// shared primary key. NULL and DEFAULT are retained so the caller can apply
/// the appropriate read or write semantics.
#[allow(clippy::result_large_err)]
pub fn relationship_key_values<M: Model>(
    model: &M,
    columns: &[&str],
    dialect: crate::Dialect,
) -> crate::Result<Vec<Value>> {
    relationship_snapshot_values::<M>(
        &model.primary_key_value(),
        &model.to_row(),
        model.joined_parent_row().as_deref().unwrap_or_default(),
        columns,
        dialect,
    )
}

#[allow(clippy::result_large_err)]
fn relationship_snapshot_values<M: Model>(
    primary_key: &[Value],
    row: &[(&str, Value)],
    parent_row: &[(&str, Value)],
    columns: &[&str],
    dialect: crate::Dialect,
) -> crate::Result<Vec<Value>> {
    relationship_key_sources::<M>(columns, dialect)?
        .into_iter()
        .map(|source| {
            let (column, value) = match source {
                RelationshipKeySource::Primary(index, column) => (column, primary_key.get(index)),
                RelationshipKeySource::Own(column) => (
                    column,
                    row.iter()
                        .find(|(name, _)| *name == column)
                        .map(|(_, value)| value),
                ),
                RelationshipKeySource::Parent(column) => (
                    column,
                    parent_row
                        .iter()
                        .find(|(name, _)| *name == column)
                        .map(|(_, value)| value),
                ),
            };
            value.cloned().ok_or_else(|| {
                Error::Custom(format!(
                    "relationship key on {} omitted column {column}",
                    M::TABLE_NAME,
                ))
            })
        })
        .collect()
}

/// Validate model-side relationship columns and return their canonical names.
/// This performs the same physical-column resolution used for queued links.
#[allow(clippy::result_large_err)]
pub fn relationship_key_columns<M: Model>(
    columns: &[&str],
    dialect: crate::Dialect,
) -> crate::Result<Vec<&'static str>> {
    Ok(relationship_key_sources::<M>(columns, dialect)?
        .into_iter()
        .map(|source| match source {
            RelationshipKeySource::Primary(_, column)
            | RelationshipKeySource::Own(column)
            | RelationshipKeySource::Parent(column) => column,
        })
        .collect())
}

enum RelationshipKeySource {
    Primary(usize, &'static str),
    Own(&'static str),
    Parent(&'static str),
}

#[allow(clippy::result_large_err)]
fn relationship_key_sources<M: Model>(
    columns: &[&str],
    dialect: crate::Dialect,
) -> crate::Result<Vec<RelationshipKeySource>> {
    let same = |left: &str, right: &str| match dialect {
        crate::Dialect::Postgres => left == right,
        crate::Dialect::Sqlite | crate::Dialect::Mysql => left.eq_ignore_ascii_case(right),
    };
    let invalid = |detail: String| {
        Error::Custom(format!(
            "invalid relationship key on {}: {detail}",
            M::TABLE_NAME
        ))
    };
    if columns.is_empty() {
        return Err(invalid("mapped columns must not be empty".into()));
    }
    let inheritance = M::inheritance();
    let parent_fields = if inheritance.strategy.requires_join() {
        inheritance
            .parent_fields_fn
            .map_or(&[][..], |fields| fields())
    } else {
        &[]
    };
    let mut sources = Vec::with_capacity(columns.len());
    for (index, column) in columns.iter().enumerate() {
        if column.is_empty() || columns[..index].iter().any(|other| same(other, column)) {
            return Err(invalid(
                "mapped columns must be nonempty and distinct".into(),
            ));
        }
        let own = M::fields()
            .iter()
            .find(|field| same(field.column_name, column));
        let parent = parent_fields
            .iter()
            .find(|field| same(field.column_name, column));
        let pk_index = M::PRIMARY_KEY.iter().position(|name| same(name, column));
        if own.is_some_and(|field| field.computed) || parent.is_some_and(|field| field.computed) {
            return Err(invalid(format!("computed column {column} is not stored")));
        }
        if own.is_some() && parent.is_some() && pk_index.is_none() {
            return Err(invalid(format!(
                "column {column} is ambiguous between child and parent"
            )));
        }
        let source = if let Some(index) = pk_index {
            RelationshipKeySource::Primary(index, M::PRIMARY_KEY[index])
        } else if let Some(field) = own {
            RelationshipKeySource::Own(field.column_name)
        } else if let Some(field) = parent {
            RelationshipKeySource::Parent(field.column_name)
        } else {
            return Err(invalid(format!("unknown mapped column {column}")));
        };
        sources.push(source);
    }
    Ok(sources)
}

#[derive(Clone)]
struct PendingLinkChange {
    action: LinkAction,
    primary_key: Vec<Value>,
    row: Vec<(&'static str, Value)>,
    parent_row: Vec<(&'static str, Value)>,
}

/// A collection of related objects (one-to-many or many-to-many).
///
/// This wrapper can be in one of two states:
/// - **Unloaded**: the collection has not been fetched yet
/// - **Loaded**: the objects have been fetched and cached
///
/// For many-to-many relationships, use `link()` and `unlink()` to track
/// changes that will be flushed to the link table.
pub struct RelatedMany<T: Model> {
    /// The loaded objects (if fetched).
    loaded: OnceLock<Vec<T>>,
    /// Foreign key column on the related model (for one-to-many).
    fk_column: &'static str,
    fk_columns: &'static [&'static str],
    local_columns: &'static [&'static str],
    /// Parent's primary key value.
    parent_pk: Option<Value>,
    /// Link table info for many-to-many relationships.
    link_table: Option<LinkTableInfo>,
    /// A single queue retains the order of reversals, including on composite keys.
    pending: std::sync::Mutex<Vec<PendingLinkChange>>,
}

impl<T: Model> RelatedMany<T> {
    /// Create a new unloaded RelatedMany with the FK column name.
    ///
    /// Use this for one-to-many relationships where the related model
    /// has a foreign key column pointing back to this model.
    #[must_use]
    pub fn new(fk_column: &'static str) -> Self {
        Self {
            loaded: OnceLock::new(),
            fk_column,
            fk_columns: &[],
            local_columns: &[],
            parent_pk: None,
            link_table: None,
            pending: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Construct a one-to-many collection with ordered parent and child columns.
    /// An empty local mapping uses the parent key supplied to the batch loader.
    #[must_use]
    pub fn with_key_columns(
        local: &'static [&'static str],
        remote: &'static [&'static str],
    ) -> Self {
        Self {
            local_columns: local,
            fk_columns: remote,
            ..Self::new(if let [column] = remote { column } else { "" })
        }
    }

    /// Create for a many-to-many relationship with a link table.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let link = LinkTableInfo::new("hero_powers", "hero_id", "power_id");
    /// let powers: RelatedMany<Power> = RelatedMany::with_link_table(link);
    /// ```
    #[must_use]
    pub fn with_link_table(link_table: LinkTableInfo) -> Self {
        Self {
            loaded: OnceLock::new(),
            fk_column: "",
            fk_columns: &[],
            local_columns: &[],
            parent_pk: None,
            link_table: Some(link_table),
            pending: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Construct a link-table collection with ordered model-side key columns.
    ///
    /// Each local column corresponds to a link-table local column, and each
    /// remote column corresponds to a link-table remote column. Empty mappings
    /// retain the default parent-key callback and related primary-key order.
    #[must_use]
    pub fn with_link_table_keys(
        link_table: LinkTableInfo,
        local: &'static [&'static str],
        remote: &'static [&'static str],
    ) -> Self {
        Self {
            local_columns: local,
            fk_columns: remote,
            ..Self::with_link_table(link_table)
        }
    }

    /// Create with a parent primary key for loading.
    #[must_use]
    pub fn with_parent_pk(fk_column: &'static str, pk: impl Into<Value>) -> Self {
        Self {
            loaded: OnceLock::new(),
            fk_column,
            fk_columns: &[],
            local_columns: &[],
            parent_pk: Some(pk.into()),
            link_table: None,
            pending: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Check if the collection has been loaded.
    #[must_use]
    pub fn is_loaded(&self) -> bool {
        self.loaded.get().is_some()
    }

    /// Get the loaded objects as a slice (None if not loaded).
    #[must_use]
    pub fn get(&self) -> Option<&[T]> {
        self.loaded.get().map(Vec::as_slice)
    }

    /// Get the number of loaded items (0 if not loaded).
    #[must_use]
    pub fn len(&self) -> usize {
        self.loaded.get().map_or(0, Vec::len)
    }

    /// Check if the collection is empty (true if not loaded or loaded empty).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.loaded.get().is_none_or(Vec::is_empty)
    }

    /// Set the loaded objects (internal use by query system).
    pub fn set_loaded(&self, objects: Vec<T>) -> Result<(), Vec<T>> {
        self.loaded.set(objects)
    }

    /// Iterate over the loaded items.
    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.loaded.get().map_or([].iter(), |v| v.iter())
    }

    /// Mark this collection as unloaded while retaining its key metadata and pending operations.
    /// The next batch load reads current membership from the database.
    pub fn reset(&mut self) {
        self.loaded.take();
    }

    /// Get the FK column name.
    #[must_use]
    pub fn fk_column(&self) -> &'static str {
        self.fk_column
    }

    /// Ordered child foreign-key columns for one-to-many loading.
    #[must_use]
    pub fn fk_columns(&self) -> &[&'static str] {
        if self.fk_columns.is_empty() && !self.fk_column.is_empty() {
            std::slice::from_ref(&self.fk_column)
        } else {
            self.fk_columns
        }
    }

    /// Explicit parent-side lookup columns in relationship declaration order.
    #[must_use]
    pub fn local_columns(&self) -> &'static [&'static str] {
        self.local_columns
    }

    /// Explicit related-model lookup columns for a many-to-many collection.
    /// An empty mapping uses the related model's primary-key order.
    #[must_use]
    pub fn link_remote_columns(&self) -> &'static [&'static str] {
        if self.is_many_to_many() {
            self.fk_columns
        } else {
            &[]
        }
    }

    /// Get the parent PK value (if set).
    #[must_use]
    pub fn parent_pk(&self) -> Option<&Value> {
        self.parent_pk.as_ref()
    }

    /// Set the parent PK value.
    pub fn set_parent_pk(&mut self, pk: impl Into<Value>) {
        self.parent_pk = Some(pk.into());
    }

    /// Get the link table info (if this is a many-to-many relationship).
    #[must_use]
    pub fn link_table(&self) -> Option<&LinkTableInfo> {
        self.link_table.as_ref()
    }

    /// Check if this is a many-to-many relationship (has link table).
    #[must_use]
    pub fn is_many_to_many(&self) -> bool {
        self.link_table.is_some()
    }

    /// Track a link operation (will INSERT into link table on flush).
    ///
    /// The object should already exist in the database. This method
    /// records the relationship to be persisted when flush() is called.
    ///
    /// Key values are snapshotted when this method is called. Later model edits
    /// do not change an already queued association. Repeating a link for the
    /// same identity refreshes its snapshot until an intervening unlink.
    ///
    /// # Example
    ///
    /// ```ignore
    /// hero.powers.link(&fireball);
    /// session.flush().await?; // Inserts into hero_powers table
    /// ```
    pub fn link(&self, obj: &T) {
        self.record_change(LinkAction::Link, obj);
    }

    /// Track an unlink operation (will DELETE from link table on flush).
    ///
    /// This method records the relationship removal to be persisted
    /// when flush() is called.
    ///
    /// Like [`Self::link`], this snapshots the object's current column values.
    /// Repeating an unlink refreshes its snapshot until an intervening link.
    ///
    /// # Example
    ///
    /// ```ignore
    /// hero.powers.unlink(&fireball);
    /// session.flush().await?; // Deletes from hero_powers table
    /// ```
    pub fn unlink(&self, obj: &T) {
        self.record_change(LinkAction::Unlink, obj);
    }

    fn record_change(&self, action: LinkAction, obj: &T) {
        let change = PendingLinkChange {
            action,
            primary_key: obj.primary_key_value(),
            row: obj.to_row(),
            parent_row: obj.joined_parent_row().unwrap_or_default(),
        };
        let complete = !change.primary_key.is_empty()
            && !change
                .primary_key
                .iter()
                .any(|value| matches!(value, Value::Null | Value::Default));
        let mut changes = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(previous) = changes
            .iter_mut()
            .rev()
            .find(|previous| complete && previous.primary_key == change.primary_key)
            && previous.action == action
        {
            *previous = change;
            return;
        }
        changes.push(change);
    }

    /// Snapshot pending changes in request order, using complete entity primary keys.
    /// These identities remain independent of the columns used by a link table.
    #[must_use]
    pub fn pending_changes(&self) -> Vec<(LinkAction, Vec<Value>)> {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|change| (change.action, change.primary_key.clone()))
            .collect()
    }

    /// Resolve queued association values in declared remote-column order.
    ///
    /// This reads the model snapshots captured by link/unlink without consuming
    /// any intent. Incomplete generated identities and malformed mappings fail
    /// before a Session can write any prefix of the batch.
    #[allow(clippy::result_large_err)]
    pub fn pending_changes_for_columns(
        &self,
        columns: &[&str],
        dialect: crate::Dialect,
    ) -> crate::Result<Vec<(LinkAction, Vec<Value>)>> {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|change| {
                if change.primary_key.len() != T::PRIMARY_KEY.len()
                    || change.primary_key.is_empty()
                    || change
                        .primary_key
                        .iter()
                        .any(|value| matches!(value, Value::Null | Value::Default))
                {
                    return Err(Error::Custom(
                        "relationship flush requires a complete child primary key".into(),
                    ));
                }
                let values = relationship_snapshot_values::<T>(
                    &change.primary_key,
                    &change.row,
                    &change.parent_row,
                    columns,
                    dialect,
                )?;
                Ok((change.action, values))
            })
            .collect()
    }

    fn pending_for(&self, action: LinkAction) -> Vec<Vec<Value>> {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|change| change.action == action)
            .map(|change| change.primary_key.clone())
            .collect()
    }

    fn take_pending_for(&self, action: LinkAction) -> Vec<Vec<Value>> {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .extract_if(.., |change| change.action == action)
            .map(|change| change.primary_key)
            .collect()
    }

    /// Snapshot pending link operations without consuming them.
    #[must_use]
    pub fn pending_links(&self) -> Vec<Vec<Value>> {
        self.pending_for(LinkAction::Link)
    }

    /// Snapshot pending unlink operations without consuming them.
    #[must_use]
    pub fn pending_unlinks(&self) -> Vec<Vec<Value>> {
        self.pending_for(LinkAction::Unlink)
    }

    /// Get and clear pending links, leaving unlinks in their original order.
    pub fn take_pending_links(&self) -> Vec<Vec<Value>> {
        self.take_pending_for(LinkAction::Link)
    }

    /// Get and clear pending unlinks, leaving links in their original order.
    pub fn take_pending_unlinks(&self) -> Vec<Vec<Value>> {
        self.take_pending_for(LinkAction::Unlink)
    }

    /// Acknowledge all changes after the complete batch has succeeded.
    pub fn clear_pending_changes(&mut self) {
        self.pending
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// Check if there are pending link/unlink operations.
    #[must_use]
    pub fn has_pending_ops(&self) -> bool {
        !self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }
}

impl<T: Model> Default for RelatedMany<T> {
    fn default() -> Self {
        Self::new("")
    }
}

impl<T: Model + Clone> Clone for RelatedMany<T> {
    fn clone(&self) -> Self {
        let cloned = Self {
            loaded: OnceLock::new(),
            fk_column: self.fk_column,
            fk_columns: self.fk_columns,
            local_columns: self.local_columns,
            parent_pk: self.parent_pk.clone(),
            link_table: self.link_table,
            pending: std::sync::Mutex::new(
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone(),
            ),
        };

        if let Some(vec) = self.loaded.get() {
            let _ = cloned.loaded.set(vec.clone());
        }

        cloned
    }
}

impl<T: Model + fmt::Debug> fmt::Debug for RelatedMany<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let changes = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let pending_links_count = changes
            .iter()
            .filter(|change| change.action == LinkAction::Link)
            .count();
        let pending_unlinks_count = changes.len() - pending_links_count;
        drop(changes);

        f.debug_struct("RelatedMany")
            .field("loaded", &self.loaded.get())
            .field("fk_column", &self.fk_column)
            .field("parent_pk", &self.parent_pk)
            .field("link_table", &self.link_table)
            .field("pending_links_count", &pending_links_count)
            .field("pending_unlinks_count", &pending_unlinks_count)
            .finish()
    }
}

impl<T> Serialize for RelatedMany<T>
where
    T: Model + Serialize,
{
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.loaded.get() {
            Some(vec) => vec.serialize(serializer),
            None => Vec::<T>::new().serialize(serializer),
        }
    }
}

impl<'de, T> Deserialize<'de> for RelatedMany<T>
where
    T: Model + Deserialize<'de>,
{
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let vec = Vec::<T>::deserialize(deserializer)?;
        let rel = Self::new("");
        let _ = rel.loaded.set(vec);
        Ok(rel)
    }
}

impl<'a, T: Model> IntoIterator for &'a RelatedMany<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.loaded.get().map_or([].iter(), |v| v.iter())
    }
}

// ============================================================================
// Lazy<T> - Deferred Loading
// ============================================================================

/// A lazily-loaded related object that requires explicit load() call.
///
/// Unlike `Related<T>` which is loaded during the query via JOIN, `Lazy<T>`
/// defers loading until explicitly requested with a Session reference.
///
/// # States
///
/// - **Empty**: No FK value (null relationship)
/// - **Unloaded**: Has FK but not fetched yet
/// - **Loaded**: Object fetched and cached
///
/// # Example
///
/// ```ignore
/// // Field definition
/// struct Hero {
///     team: Lazy<Team>,
/// }
///
/// // Loading (requires Session)
/// let team = hero.team.load(&mut session, &cx).await?;
///
/// // After loading, access is fast
/// if let Some(team) = hero.team.get() {
///     println!("Team: {}", team.name);
/// }
/// ```
///
/// # N+1 Prevention
///
/// Use `Session::load_many()` to batch-load lazy relationships:
///
/// ```ignore
/// // Load all teams in one query
/// session.load_many(&mut heroes, |h| &mut h.team).await?;
/// ```
pub struct Lazy<T: Model> {
    /// Foreign key value (if any).
    fk_value: Option<Value>,
    /// Explicit related lookup columns, if different metadata was supplied.
    fk_columns: Option<&'static [&'static str]>,
    /// Loaded object (cached after first load). Indirection permits `Lazy<Self>`.
    loaded: OnceLock<Option<Box<T>>>,
    /// Whether load() has been called.
    load_attempted: std::sync::atomic::AtomicBool,
}

impl<T: Model> Lazy<T> {
    /// Create an empty lazy relationship (null FK).
    #[must_use]
    pub fn empty() -> Self {
        Self {
            fk_value: None,
            fk_columns: None,
            loaded: OnceLock::new(),
            load_attempted: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Create an empty lazy relationship without losing its declared lookup columns.
    #[must_use]
    pub fn empty_with_columns(columns: &'static [&'static str]) -> Self {
        Self {
            fk_value: None,
            fk_columns: Some(columns),
            loaded: OnceLock::new(),
            load_attempted: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Create from a foreign key value (not yet loaded).
    #[must_use]
    pub fn from_fk(fk: impl Into<Value>) -> Self {
        Self {
            fk_value: Some(fk.into()),
            fk_columns: None,
            loaded: OnceLock::new(),
            load_attempted: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Store a foreign key in explicit related-column order.
    ///
    /// Primary-key permutations are reordered by [`Self::lookup`]. Alternate
    /// keys are dispatched to [`LazyLoader::get_by_lookup`], which Session
    /// resolves using the declared related columns.
    #[must_use]
    pub fn from_fk_columns(fk: impl Into<Value>, columns: &'static [&'static str]) -> Self {
        Self {
            fk_value: Some(fk.into()),
            fk_columns: Some(columns),
            loaded: OnceLock::new(),
            load_attempted: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Create with an already-loaded object.
    #[must_use]
    pub fn loaded(obj: T) -> Self {
        let cell = OnceLock::new();
        let _ = cell.set(Some(Box::new(obj)));
        Self {
            fk_value: None,
            fk_columns: None,
            loaded: cell,
            load_attempted: std::sync::atomic::AtomicBool::new(true),
        }
    }

    /// Load the related object via the provided loader (cached after first success).
    ///
    /// - If the FK is NULL, this caches `None` and returns `Ok(None)`.
    /// - If the loader errors/cancels/panics, this does **not** mark the
    ///   relationship as loaded, allowing retries.
    pub async fn load<L>(&mut self, cx: &Cx, loader: &mut L) -> Outcome<Option<&T>, Error>
    where
        L: LazyLoader<T> + ?Sized,
    {
        if self.is_loaded() {
            return Outcome::Ok(self.get());
        }

        let lookup = match self.lookup() {
            Ok(Some(lookup)) => lookup,
            Ok(None) => {
                let _ = self.set_loaded(None);
                return Outcome::Ok(None);
            }
            Err(error) => return Outcome::Err(error),
        };

        match loader.get_by_lookup(cx, lookup).await {
            Outcome::Ok(obj) => {
                let _ = self.set_loaded(obj);
                Outcome::Ok(self.get())
            }
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    /// Get the loaded object (None if not loaded or FK is null).
    #[must_use]
    pub fn get(&self) -> Option<&T> {
        self.loaded.get().and_then(|o| o.as_deref())
    }

    /// Check if load() has been called.
    #[must_use]
    pub fn is_loaded(&self) -> bool {
        self.load_attempted
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Check if the relationship is empty (null FK).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.fk_value.is_none()
    }

    /// Get the foreign key value.
    #[must_use]
    pub fn fk(&self) -> Option<&Value> {
        self.fk_value.as_ref()
    }

    /// Explicit related lookup columns, or `None` for primary-key order.
    #[must_use]
    pub fn fk_columns(&self) -> Option<&'static [&'static str]> {
        self.fk_columns
    }

    /// Validate the lookup mapping and return its value in primary-key order.
    ///
    /// Alternate-key mappings fail explicitly. A NULL component returns `None`.
    #[allow(clippy::result_large_err)]
    pub fn lookup_primary_key(&self) -> crate::Result<Option<Value>> {
        relationship_primary_key::<T>(self.fk(), self.fk_columns)
    }

    /// Validate a complete primary- or alternate-key lookup.
    #[allow(clippy::result_large_err)]
    pub fn lookup(&self) -> crate::Result<Option<RelationshipLookup<T>>> {
        RelationshipLookup::<T>::new(self.fk(), self.fk_columns)
    }

    /// Set the loaded object (internal use by Session::load_many).
    ///
    /// Returns `Ok(())` if successfully set, `Err` if already loaded.
    pub fn set_loaded(&self, obj: Option<T>) -> Result<(), Option<T>> {
        match self.loaded.set(obj.map(Box::new)) {
            Ok(()) => {
                self.load_attempted
                    .store(true, std::sync::atomic::Ordering::Release);
                Ok(())
            }
            Err(v) => Err(v.map(|obj| *obj)),
        }
    }

    /// Reset the lazy relationship to unloaded state.
    ///
    /// This is useful when refreshing an object after commit.
    pub fn reset(&mut self) {
        self.loaded = OnceLock::new();
        self.load_attempted = std::sync::atomic::AtomicBool::new(false);
    }
}

impl<T: Model> Default for Lazy<T> {
    fn default() -> Self {
        Self::empty()
    }
}

impl<T: Model + Clone> Clone for Lazy<T> {
    fn clone(&self) -> Self {
        let cloned = Self {
            fk_value: self.fk_value.clone(),
            fk_columns: self.fk_columns,
            loaded: OnceLock::new(),
            load_attempted: std::sync::atomic::AtomicBool::new(
                self.load_attempted
                    .load(std::sync::atomic::Ordering::Acquire),
            ),
        };

        if let Some(value) = self.loaded.get() {
            let _ = cloned.loaded.set(value.clone());
        }

        cloned
    }
}

impl<T: Model + fmt::Debug> fmt::Debug for Lazy<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = if self.is_loaded() {
            "loaded"
        } else if self.is_empty() {
            "empty"
        } else {
            "unloaded"
        };

        f.debug_struct("Lazy")
            .field("state", &state)
            .field("fk_value", &self.fk_value)
            .field("fk_columns", &self.fk_columns)
            .field("loaded", &self.get())
            .field(
                "load_attempted",
                &self
                    .load_attempted
                    .load(std::sync::atomic::Ordering::Acquire),
            )
            .finish()
    }
}

impl<T> Serialize for Lazy<T>
where
    T: Model + Serialize,
{
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.loaded.get() {
            Some(Some(obj)) => obj.serialize(serializer),
            Some(None) | None => serializer.serialize_none(),
        }
    }
}

impl<'de, T> Deserialize<'de> for Lazy<T>
where
    T: Model + Deserialize<'de>,
{
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let opt = Option::<T>::deserialize(deserializer)?;
        Ok(match opt {
            Some(obj) => Self::loaded(obj),
            None => Self::empty(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FieldInfo, Result, Row};
    use asupersync::runtime::RuntimeBuilder;
    use serde::{Deserialize, Serialize};

    #[test]
    fn test_relationship_kind_default() {
        assert_eq!(RelationshipKind::default(), RelationshipKind::ManyToOne);
    }

    #[test]
    fn test_relationship_info_builder_chain() {
        let info = RelationshipInfo::new("team", "teams", RelationshipKind::ManyToOne)
            .local_key("team_id")
            .back_populates("heroes")
            .lazy(true)
            .cascade_delete(true)
            .passive_deletes(PassiveDeletes::Passive);

        assert_eq!(info.name, "team");
        assert_eq!(info.related_table, "teams");
        assert_eq!(info.kind, RelationshipKind::ManyToOne);
        assert_eq!(info.local_key, Some("team_id"));
        assert_eq!(info.remote_key, None);
        assert_eq!(info.link_table, None);
        assert_eq!(info.back_populates, Some("heroes"));
        assert!(info.lazy);
        assert!(info.cascade_delete);
        assert_eq!(info.passive_deletes, PassiveDeletes::Passive);
    }

    #[test]
    fn test_passive_deletes_default() {
        assert_eq!(PassiveDeletes::default(), PassiveDeletes::Active);
    }

    #[test]
    fn test_passive_deletes_helper_methods() {
        // Active: ORM handles deletes
        let active_info = RelationshipInfo::new("test", "test", RelationshipKind::OneToMany)
            .passive_deletes(PassiveDeletes::Active);
        assert!(!active_info.is_passive_deletes());
        assert!(!active_info.is_passive_deletes_all());

        // Passive: DB handles deletes
        let passive_info = RelationshipInfo::new("test", "test", RelationshipKind::OneToMany)
            .passive_deletes(PassiveDeletes::Passive);
        assert!(passive_info.is_passive_deletes());
        assert!(!passive_info.is_passive_deletes_all());

        // All: DB handles + no orphan tracking
        let all_info = RelationshipInfo::new("test", "test", RelationshipKind::OneToMany)
            .passive_deletes(PassiveDeletes::All);
        assert!(all_info.is_passive_deletes());
        assert!(all_info.is_passive_deletes_all());
    }

    #[test]
    fn test_relationship_info_new_has_active_passive_deletes() {
        // New relationship should default to Active
        let info = RelationshipInfo::new("test", "test", RelationshipKind::ManyToOne);
        assert_eq!(info.passive_deletes, PassiveDeletes::Active);
        assert!(!info.is_passive_deletes());
    }

    #[test]
    fn test_link_table_info_new() {
        let link = LinkTableInfo::new("hero_powers", "hero_id", "power_id");
        assert_eq!(link.table_name, "hero_powers");
        assert_eq!(link.local_column, "hero_id");
        assert_eq!(link.remote_column, "power_id");
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Team {
        id: Option<i64>,
        name: String,
    }

    impl Model for Team {
        const TABLE_NAME: &'static str = "teams";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", crate::SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "name", crate::SqlType::Text).unique(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("name", self.name.clone().into()),
            ]
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Ok(Self {
                id: None,
                name: String::new(),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            match self.id {
                Some(id) => vec![Value::from(id)],
                None => vec![],
            }
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[derive(Debug, Clone)]
    struct CompositeTarget;

    impl Model for CompositeTarget {
        const TABLE_NAME: &'static str = "composite_targets";
        const PRIMARY_KEY: &'static [&'static str] = &["tenant", "number"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("tenant", "tenant", crate::SqlType::BigInt).primary_key(true),
                FieldInfo::new("number", "number", crate::SqlType::BigInt).primary_key(true),
                FieldInfo::new("external_id", "external_id", crate::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Ok(Self)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::from(1_i64), Value::from(7_i64)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn relationship_lookup_preserves_original_columns_and_reorders_primary_key_tuples() {
        let stored = Value::Array(vec![Value::from(7_i64), Value::from(1_i64)]);
        let ordered = Value::Array(vec![Value::from(1_i64), Value::from(7_i64)]);
        let lazy = Lazy::<CompositeTarget>::from_fk_columns(stored.clone(), &["number", "tenant"]);
        let related =
            Related::<CompositeTarget>::from_fk_columns(stored.clone(), &["number", "tenant"]);
        assert_eq!(lazy.lookup_primary_key().unwrap(), Some(ordered.clone()));
        assert_eq!(related.lookup_primary_key().unwrap(), Some(ordered));
        assert_eq!(lazy.fk(), Some(&stored));
        assert_eq!(related.fk(), Some(&stored));
        assert_eq!(lazy.clone().fk_columns(), Some(&["number", "tenant"][..]));
        assert_eq!(
            related.clone().fk_columns(),
            Some(&["number", "tenant"][..])
        );

        // The same Value::Array is one value for a one-column primary key.
        let scalar_array = Lazy::<Team>::from_fk(stored.clone());
        assert_eq!(scalar_array.lookup_primary_key().unwrap(), Some(stored));
    }

    #[test]
    fn relationship_lookup_validates_mapping_tuple_arity_and_null_components() {
        for value in [
            Value::from(1_i64),
            Value::Array(vec![Value::from(1_i64)]),
            Value::Array(vec![Value::from(1_i64), Value::Default]),
        ] {
            assert!(
                Lazy::<CompositeTarget>::from_fk(value)
                    .lookup_primary_key()
                    .is_err()
            );
        }
        let nullable =
            Lazy::<CompositeTarget>::from_fk(Value::Array(vec![Value::from(1_i64), Value::Null]));
        assert!(nullable.lookup_primary_key().unwrap().is_none());
        let alternate = Related::<CompositeTarget>::from_fk_columns(
            Value::Array(vec![Value::from(1_i64), Value::from(7_i64)]),
            &["tenant", "external_id"],
        );
        let error = alternate.lookup_primary_key().unwrap_err().to_string();
        assert!(error.contains("requires a column-aware lookup"), "{error}");
        assert!(error.contains("external_id"), "{error}");
    }

    #[test]
    fn primary_key_only_loaders_refuse_alternate_keys_without_corrupting_caches() {
        #[derive(Default)]
        struct Loader {
            calls: usize,
        }
        impl LazyLoader<Team> for Loader {
            fn get(
                &mut self,
                _cx: &Cx,
                _pk: Value,
            ) -> impl Future<Output = Outcome<Option<Team>, Error>> + Send {
                self.calls += 1;
                async { Outcome::Ok(None) }
            }
        }
        let rt = RuntimeBuilder::current_thread().build().expect("runtime");
        let cx = Cx::for_testing();
        rt.block_on(async {
            let mut lazy = Lazy::<Team>::from_fk_columns("Avengers", &["name"]);
            lazy.set_loaded(Some(Team {
                id: Some(1),
                name: "Avengers".into(),
            }))
            .unwrap();
            let mut loader = Loader::default();
            assert!(matches!(
                lazy.load(&cx, &mut loader).await,
                Outcome::Ok(Some(_))
            ));
            assert_eq!(loader.calls, 0);
            lazy.reset();
            let Outcome::Err(error) = lazy.load(&cx, &mut loader).await else {
                panic!("an alternate lookup must not silently query the primary key");
            };
            assert!(error.to_string().contains("does not support alternate-key"));
            assert_eq!(loader.calls, 0);
            assert!(!lazy.is_loaded());
            assert_eq!(lazy.fk(), Some(&Value::from("Avengers")));
            assert_eq!(lazy.fk_columns(), Some(&["name"][..]));
        });
    }

    #[test]
    fn relationship_lookup_validates_alternate_columns_and_preserves_tuple_order() {
        let scalar = Lazy::<Team>::from_fk_columns("engineering", &["name"])
            .lookup()
            .unwrap()
            .unwrap();
        assert!(!scalar.is_primary_key());
        assert_eq!(scalar.columns(), &["name"]);
        assert_eq!(scalar.values(), &[Value::from("engineering")]);
        let tuple = Value::Array(vec![Value::from("ext-7"), Value::Int(2)]);
        let composite =
            Related::<CompositeTarget>::from_fk_columns(tuple.clone(), &["external_id", "tenant"])
                .lookup()
                .unwrap()
                .unwrap();
        assert!(!composite.is_primary_key());
        assert_eq!(composite.columns(), &["external_id", "tenant"]);
        assert_eq!(composite.into_value(), tuple);
        for columns in [&["missing"][..], &["name", "name"], &[], &[""]] {
            assert!(
                Lazy::<Team>::from_fk_columns("engineering", columns)
                    .lookup()
                    .is_err()
            );
        }
        assert!(
            Lazy::<Team>::from_fk_columns(Value::Default, &["name"])
                .lookup()
                .is_err()
        );
        assert!(
            Lazy::<CompositeTarget>::from_fk_columns(
                Value::Array(vec![Value::Null, Value::Int(2)]),
                &["external_id", "tenant"],
            )
            .lookup()
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn lazy_dispatches_alternate_columns_and_retries_after_loader_failure() {
        #[derive(Default)]
        struct Loader {
            calls: usize,
        }
        impl LazyLoader<Team> for Loader {
            async fn get(&mut self, _cx: &Cx, _pk: Value) -> Outcome<Option<Team>, Error> {
                panic!("an alternate key must not be sent to the primary-key loader")
            }

            async fn get_by_lookup(
                &mut self,
                _cx: &Cx,
                lookup: RelationshipLookup<Team>,
            ) -> Outcome<Option<Team>, Error> {
                assert_eq!(lookup.columns(), &["name"]);
                assert_eq!(lookup.values(), &[Value::from("engineering")]);
                self.calls += 1;
                if self.calls == 1 {
                    Outcome::Err(Error::Custom("temporary failure".into()))
                } else {
                    Outcome::Ok(Some(Team {
                        id: Some(23),
                        name: "engineering".into(),
                    }))
                }
            }
        }
        let rt = RuntimeBuilder::current_thread().build().unwrap();
        let cx = Cx::for_testing();
        let mut loader = Loader::default();
        let mut lazy = Lazy::<Team>::from_fk_columns("engineering", &["name"]);
        rt.block_on(async {
            assert!(matches!(lazy.load(&cx, &mut loader).await, Outcome::Err(_)));
            assert!(!lazy.is_loaded());
            assert!(matches!(
                lazy.load(&cx, &mut loader).await,
                Outcome::Ok(Some(Team { id: Some(23), .. }))
            ));
            assert_eq!(lazy.fk_columns(), Some(&["name"][..]));
            assert!(matches!(
                lazy.load(&cx, &mut loader).await,
                Outcome::Ok(Some(_))
            ));
            assert_eq!(loader.calls, 2);
        });
    }

    #[test]
    fn test_related_empty_creates_unloaded_state() {
        let rel = Related::<Team>::empty();
        assert!(rel.is_empty());
        assert!(!rel.is_loaded());
        assert!(rel.get().is_none());
        assert!(rel.fk().is_none());
    }

    #[test]
    fn empty_to_one_wrappers_retain_explicit_lookup_columns() {
        let related = Related::<Team>::empty_with_columns(&["name"]);
        assert!(related.is_empty());
        assert!(!related.is_loaded());
        assert_eq!(related.fk_columns(), Some(&["name"][..]));
        assert!(related.lookup().unwrap().is_none());
        related.set_loaded(None).unwrap();
        let cloned = related.clone();
        assert!(cloned.is_loaded() && cloned.get().is_none());
        assert_eq!(cloned.fk_columns(), Some(&["name"][..]));

        let mut lazy = Lazy::<CompositeTarget>::empty_with_columns(&["external_id", "tenant"]);
        assert!(lazy.is_empty());
        assert!(!lazy.is_loaded());
        assert_eq!(lazy.fk_columns(), Some(&["external_id", "tenant"][..]));
        assert!(lazy.lookup().unwrap().is_none());
        lazy.set_loaded(None).unwrap();
        lazy.reset();
        let cloned = lazy.clone();
        assert!(!cloned.is_loaded());
        assert!(cloned.is_empty());
        assert_eq!(cloned.fk_columns(), Some(&["external_id", "tenant"][..]));
    }

    #[test]
    fn test_related_from_fk_stores_value() {
        let rel = Related::<Team>::from_fk(42_i64);
        assert!(!rel.is_empty());
        assert_eq!(rel.fk(), Some(&Value::from(42_i64)));
        assert!(!rel.is_loaded());
        assert!(rel.get().is_none());
    }

    #[test]
    fn test_related_loaded_sets_object() {
        let team = Team {
            id: Some(1),
            name: "Avengers".to_string(),
        };
        let rel = Related::loaded(team.clone());
        assert!(rel.is_loaded());
        assert!(rel.fk().is_none());
        assert_eq!(rel.get(), Some(&team));
    }

    #[test]
    fn test_related_set_loaded_succeeds_first_time() {
        let rel = Related::<Team>::from_fk(1_i64);
        let team = Team {
            id: Some(1),
            name: "Avengers".to_string(),
        };
        assert!(rel.set_loaded(Some(team.clone())).is_ok());
        assert!(rel.is_loaded());
        assert_eq!(rel.get(), Some(&team));
    }

    #[test]
    fn test_related_set_loaded_fails_second_time() {
        let rel = Related::<Team>::empty();
        assert!(rel.set_loaded(None).is_ok());
        assert!(rel.is_loaded());
        assert!(rel.set_loaded(None).is_err());
        let rejected = Team {
            id: Some(2),
            name: "Rejected".into(),
        };
        assert_eq!(rel.set_loaded(Some(rejected.clone())), Err(Some(rejected)));
        assert!(rel.get().is_none());
    }

    #[test]
    fn test_related_default_is_empty() {
        let rel: Related<Team> = Related::default();
        assert!(rel.is_empty());
    }

    #[test]
    fn test_related_clone_unloaded_is_unloaded() {
        let rel = Related::<Team>::from_fk(7_i64);
        let cloned = rel.clone();
        assert!(!cloned.is_loaded());
        assert_eq!(cloned.fk(), rel.fk());
    }

    #[test]
    fn test_related_clone_loaded_preserves_object() {
        let team = Team {
            id: Some(1),
            name: "Avengers".to_string(),
        };
        let rel = Related::loaded(team.clone());
        let cloned = rel.clone();
        assert!(cloned.is_loaded());
        assert_eq!(cloned.get(), Some(&team));
    }

    #[test]
    fn test_related_debug_output_shows_state() {
        let rel = Related::<Team>::from_fk(1_i64);
        let s = format!("{rel:?}");
        assert!(s.contains("state"));
        assert!(s.contains("unloaded"));
    }

    #[test]
    fn test_related_serde_serialize_loaded_outputs_object() {
        let rel = Related::loaded(Team {
            id: Some(1),
            name: "Avengers".to_string(),
        });
        let json = serde_json::to_value(&rel).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "id": 1,
                "name": "Avengers"
            })
        );
    }

    #[test]
    fn test_related_serde_serialize_unloaded_outputs_null() {
        let rel = Related::<Team>::from_fk(1_i64);
        let json = serde_json::to_value(&rel).unwrap();
        assert_eq!(json, serde_json::Value::Null);
    }

    #[test]
    fn test_related_serde_deserialize_object_creates_loaded() {
        let rel: Related<Team> = serde_json::from_value(serde_json::json!({
            "id": 1,
            "name": "Avengers"
        }))
        .unwrap();

        let expected = Team {
            id: Some(1),
            name: "Avengers".to_string(),
        };
        assert!(rel.is_loaded());
        assert_eq!(rel.get(), Some(&expected));
    }

    #[test]
    fn test_related_serde_deserialize_null_creates_empty() {
        let rel: Related<Team> = serde_json::from_value(serde_json::Value::Null).unwrap();
        assert!(rel.is_empty());
        assert!(!rel.is_loaded());
        assert!(rel.get().is_none());
    }

    #[test]
    fn test_related_serde_roundtrip_preserves_data() {
        let rel = Related::loaded(Team {
            id: Some(1),
            name: "Avengers".to_string(),
        });
        let json = serde_json::to_string(&rel).unwrap();
        let decoded: Related<Team> = serde_json::from_str(&json).unwrap();
        assert!(decoded.is_loaded());
        assert_eq!(decoded.get(), rel.get());
    }

    // ========================================================================
    // RelatedMany<T> Tests
    // ========================================================================

    #[test]
    fn test_related_many_new_is_unloaded() {
        let rel: RelatedMany<Team> = RelatedMany::new("team_id");
        assert!(!rel.is_loaded());
        assert!(rel.get().is_none());
        assert_eq!(rel.len(), 0);
        assert!(rel.is_empty());
    }

    #[test]
    fn test_related_many_set_loaded() {
        let rel: RelatedMany<Team> = RelatedMany::new("team_id");
        let teams = vec![
            Team {
                id: Some(1),
                name: "Avengers".to_string(),
            },
            Team {
                id: Some(2),
                name: "X-Men".to_string(),
            },
        ];
        assert!(rel.set_loaded(teams.clone()).is_ok());
        assert!(rel.is_loaded());
        assert_eq!(rel.len(), 2);
        assert!(!rel.is_empty());
    }

    #[test]
    fn test_related_many_get_returns_slice() {
        let rel: RelatedMany<Team> = RelatedMany::new("team_id");
        let teams = vec![Team {
            id: Some(1),
            name: "Avengers".to_string(),
        }];
        rel.set_loaded(teams.clone()).unwrap();
        let slice = rel.get().unwrap();
        assert_eq!(slice.len(), 1);
        assert_eq!(slice[0].name, "Avengers");
    }

    #[test]
    fn test_related_many_iter() {
        let rel: RelatedMany<Team> = RelatedMany::new("team_id");
        let teams = vec![
            Team {
                id: Some(1),
                name: "A".to_string(),
            },
            Team {
                id: Some(2),
                name: "B".to_string(),
            },
        ];
        rel.set_loaded(teams).unwrap();
        let names: Vec<_> = rel.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, vec!["A", "B"]);
    }

    #[test]
    fn test_related_many_default() {
        let rel: RelatedMany<Team> = RelatedMany::default();
        assert!(!rel.is_loaded());
        assert!(rel.is_empty());
    }

    #[test]
    fn test_related_many_clone() {
        let rel: RelatedMany<Team> = RelatedMany::new("team_id");
        rel.set_loaded(vec![Team {
            id: Some(1),
            name: "Test".to_string(),
        }])
        .unwrap();
        let cloned = rel.clone();
        assert!(cloned.is_loaded());
        assert_eq!(cloned.len(), 1);
    }

    #[test]
    fn test_related_many_debug() {
        let rel: RelatedMany<Team> = RelatedMany::new("team_id");
        let debug_str = format!("{:?}", rel);
        assert!(debug_str.contains("RelatedMany"));
        assert!(debug_str.contains("fk_column"));
    }

    #[test]
    fn test_related_many_serde_serialize_loaded() {
        let rel: RelatedMany<Team> = RelatedMany::new("team_id");
        rel.set_loaded(vec![Team {
            id: Some(1),
            name: "A".to_string(),
        }])
        .unwrap();
        let json = serde_json::to_value(&rel).unwrap();
        assert!(json.is_array());
        assert_eq!(json.as_array().unwrap().len(), 1);
    }

    #[test]
    fn test_related_many_serde_serialize_unloaded() {
        let rel: RelatedMany<Team> = RelatedMany::new("team_id");
        let json = serde_json::to_value(&rel).unwrap();
        assert!(json.is_array());
        assert!(json.as_array().unwrap().is_empty());
    }

    #[test]
    fn test_related_many_serde_deserialize() {
        let rel: RelatedMany<Team> = serde_json::from_value(serde_json::json!([
            {"id": 1, "name": "A"},
            {"id": 2, "name": "B"}
        ]))
        .unwrap();
        assert!(rel.is_loaded());
        assert_eq!(rel.len(), 2);
    }

    // ========================================================================
    // RelatedMany Many-to-Many Tests
    // ========================================================================

    #[test]
    fn test_related_many_with_link_table() {
        let link = LinkTableInfo::new("hero_powers", "hero_id", "power_id");
        let rel: RelatedMany<Team> = RelatedMany::with_link_table(link);

        assert!(rel.is_many_to_many());
        assert_eq!(rel.link_table().unwrap().table_name, "hero_powers");
        assert_eq!(rel.link_table().unwrap().local_column, "hero_id");
        assert_eq!(rel.link_table().unwrap().remote_column, "power_id");
    }

    #[test]
    fn association_snapshots_keep_entity_identity_and_refresh_repeated_actions() {
        let mut related = RelatedMany::with_link_table_keys(
            LinkTableInfo::new("team_links", "owner_code", "team_name"),
            &["code"],
            &["name"],
        );
        let mut team = Team {
            id: Some(7),
            name: "original".into(),
        };
        related.link(&team);
        team.name = "updated".into();
        // Mutating the caller's model alone cannot change a queued write.
        let keys = |collection: &RelatedMany<Team>| {
            collection
                .pending_changes_for_columns(&["name"], crate::Dialect::Sqlite)
                .unwrap()
        };
        assert_eq!(
            keys(&related),
            [(LinkAction::Link, vec![Value::from("original")])]
        );
        related.link(&team);
        assert_eq!(
            keys(&related),
            [(LinkAction::Link, vec![Value::from("updated")])]
        );
        related.unlink(&team);
        team.name = "later".into();
        related.link(&team);
        assert_eq!(
            related.pending_changes(),
            [
                (LinkAction::Link, vec![Value::BigInt(7)]),
                (LinkAction::Unlink, vec![Value::BigInt(7)]),
                (LinkAction::Link, vec![Value::BigInt(7)]),
            ]
        );
        assert_eq!(
            keys(&related),
            [
                (LinkAction::Link, vec![Value::from("updated")]),
                (LinkAction::Unlink, vec![Value::from("updated")]),
                (LinkAction::Link, vec![Value::from("later")]),
            ]
        );
        related.set_loaded(vec![team]).unwrap();
        related.reset();
        assert_eq!(related.local_columns(), &["code"]);
        assert_eq!(related.link_remote_columns(), &["name"]);
        assert_eq!(keys(&related.clone()), keys(&related));
        assert!(
            related
                .pending_changes_for_columns(&["missing"], crate::Dialect::Sqlite)
                .is_err()
        );
        assert_eq!(
            related.pending_changes().len(),
            3,
            "failed mapping must not consume intent"
        );
    }

    #[test]
    fn generated_association_identities_are_retained_and_rejected_until_assigned() {
        let related = RelatedMany::with_link_table_keys(
            LinkTableInfo::new("team_links", "owner", "team_name"),
            &[],
            &["name"],
        );
        related.link(&Team {
            id: None,
            name: "first".into(),
        });
        related.link(&Team {
            id: None,
            name: "second".into(),
        });
        assert_eq!(related.pending_changes().len(), 2);
        assert!(
            related
                .pending_changes_for_columns(&["name"], crate::Dialect::Sqlite)
                .is_err()
        );
        assert_eq!(related.pending_changes().len(), 2);
    }

    #[test]
    fn test_related_many_link_tracks_pending() {
        let rel: RelatedMany<Team> = RelatedMany::new("");
        let team = Team {
            id: Some(1),
            name: "A".to_string(),
        };

        assert!(!rel.has_pending_ops());
        rel.link(&team);
        assert!(rel.has_pending_ops());

        let pending = rel.take_pending_links();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0], vec![Value::from(1_i64)]);

        // Should be cleared
        assert!(!rel.has_pending_ops());
    }

    #[test]
    fn test_related_many_unlink_tracks_pending() {
        let rel: RelatedMany<Team> = RelatedMany::new("");
        let team = Team {
            id: Some(2),
            name: "B".to_string(),
        };

        rel.unlink(&team);
        assert!(rel.has_pending_ops());

        let pending = rel.take_pending_unlinks();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0], vec![Value::from(2_i64)]);
    }

    #[test]
    fn test_related_many_multiple_links() {
        let rel: RelatedMany<Team> = RelatedMany::new("");
        let team1 = Team {
            id: Some(1),
            name: "A".to_string(),
        };
        let team2 = Team {
            id: Some(2),
            name: "B".to_string(),
        };

        rel.link(&team1);
        rel.link(&team2);

        let pending = rel.take_pending_links();
        assert_eq!(pending.len(), 2);
    }

    #[test]
    fn test_related_many_link_and_unlink_together() {
        let rel: RelatedMany<Team> = RelatedMany::new("");
        let team1 = Team {
            id: Some(1),
            name: "A".to_string(),
        };
        let team2 = Team {
            id: Some(2),
            name: "B".to_string(),
        };

        rel.link(&team1);
        rel.unlink(&team2);
        assert!(rel.has_pending_ops());

        let links = rel.take_pending_links();
        let unlinks = rel.take_pending_unlinks();

        assert_eq!(links.len(), 1);
        assert_eq!(unlinks.len(), 1);
        assert!(!rel.has_pending_ops());
    }

    #[test]
    fn repeated_and_reversed_link_requests_keep_per_collection_order() {
        let rel = RelatedMany::with_link_table(LinkTableInfo::new("links", "owner", "team"));
        let a = Team {
            id: Some(1),
            name: "a".into(),
        };
        let b = Team {
            id: Some(2),
            name: "b".into(),
        };
        rel.unlink(&a);
        rel.link(&b);
        rel.unlink(&a);
        rel.link(&a);
        rel.unlink(&a);
        rel.link(&a);
        let pa = a.primary_key_value();
        let pb = b.primary_key_value();
        let expected = vec![
            (LinkAction::Unlink, pa.clone()),
            (LinkAction::Link, pb.clone()),
            (LinkAction::Link, pa.clone()),
            (LinkAction::Unlink, pa.clone()),
            (LinkAction::Link, pa.clone()),
        ];
        assert_eq!(rel.clone().pending_changes(), expected);
        assert_eq!(rel.take_pending_links(), [pb, pa.clone(), pa.clone()]);
        assert_eq!(rel.take_pending_unlinks(), [pa.clone(), pa]);
        assert!(!rel.has_pending_ops());
    }

    #[test]
    fn test_related_many_clone_preserves_pending() {
        let rel: RelatedMany<Team> = RelatedMany::new("");
        let team = Team {
            id: Some(1),
            name: "A".to_string(),
        };

        rel.link(&team);
        let cloned = rel.clone();

        assert!(cloned.has_pending_ops());
        let pending = cloned.take_pending_links();
        assert_eq!(pending.len(), 1);
    }

    #[test]
    fn test_related_many_set_parent_pk() {
        let mut rel: RelatedMany<Team> = RelatedMany::new("team_id");
        assert!(rel.parent_pk().is_none());

        rel.set_parent_pk(42_i64);
        assert_eq!(rel.parent_pk(), Some(&Value::from(42_i64)));
    }

    // ========================================================================
    // Lazy<T> Tests
    // ========================================================================

    #[test]
    fn test_lazy_empty_has_no_fk() {
        let lazy = Lazy::<Team>::empty();
        assert!(lazy.fk().is_none());
        assert!(lazy.is_empty());
        assert!(!lazy.is_loaded());
        assert!(lazy.get().is_none());
    }

    #[test]
    fn test_lazy_from_fk_stores_value() {
        let lazy = Lazy::<Team>::from_fk(42_i64);
        assert!(!lazy.is_empty());
        assert_eq!(lazy.fk(), Some(&Value::from(42_i64)));
        assert!(!lazy.is_loaded());
        assert!(lazy.get().is_none());
    }

    #[test]
    fn test_lazy_not_loaded_initially() {
        let lazy = Lazy::<Team>::from_fk(1_i64);
        assert!(!lazy.is_loaded());
    }

    #[test]
    fn test_lazy_loaded_creates_loaded_state() {
        let team = Team {
            id: Some(1),
            name: "Avengers".to_string(),
        };
        let lazy = Lazy::loaded(team.clone());
        assert!(lazy.is_loaded());
        assert!(lazy.fk().is_none()); // No FK needed when pre-loaded
        assert_eq!(lazy.get(), Some(&team));
    }

    #[test]
    fn test_lazy_set_loaded_succeeds_first_time() {
        let lazy = Lazy::<Team>::from_fk(1_i64);
        let team = Team {
            id: Some(1),
            name: "Avengers".to_string(),
        };
        assert!(lazy.set_loaded(Some(team.clone())).is_ok());
        assert!(lazy.is_loaded());
        assert_eq!(lazy.get(), Some(&team));
    }

    #[test]
    fn test_lazy_set_loaded_fails_second_time() {
        let lazy = Lazy::<Team>::empty();
        assert!(lazy.set_loaded(None).is_ok());
        assert!(lazy.is_loaded());
        assert!(lazy.set_loaded(None).is_err());
        let rejected = Team {
            id: Some(2),
            name: "Rejected".into(),
        };
        assert_eq!(lazy.set_loaded(Some(rejected.clone())), Err(Some(rejected)));
        assert!(lazy.get().is_none());
    }

    #[test]
    fn test_lazy_load_fetches_from_loader_and_caches() {
        #[derive(Default)]
        struct Loader {
            calls: usize,
        }

        impl LazyLoader<Team> for Loader {
            fn get(
                &mut self,
                _cx: &Cx,
                pk: Value,
            ) -> impl Future<Output = Outcome<Option<Team>, Error>> + Send {
                self.calls += 1;
                let team = match pk {
                    Value::BigInt(1) => Some(Team {
                        id: Some(1),
                        name: "Avengers".to_string(),
                    }),
                    _ => None,
                };
                async move { Outcome::Ok(team) }
            }
        }

        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        rt.block_on(async {
            let mut lazy = Lazy::<Team>::from_fk(1_i64);
            let mut loader = Loader::default();

            let outcome = lazy.load(&cx, &mut loader).await;
            assert!(matches!(outcome, Outcome::Ok(Some(_))));
            assert!(lazy.is_loaded());
            assert_eq!(loader.calls, 1);

            // Cached: no second call to the loader
            let outcome2 = lazy.load(&cx, &mut loader).await;
            assert!(matches!(outcome2, Outcome::Ok(Some(_))));
            assert_eq!(loader.calls, 1);
        });
    }

    #[test]
    fn test_lazy_load_empty_returns_none_without_calling_loader() {
        #[derive(Default)]
        struct Loader {
            calls: usize,
        }

        impl LazyLoader<Team> for Loader {
            fn get(
                &mut self,
                _cx: &Cx,
                _pk: Value,
            ) -> impl Future<Output = Outcome<Option<Team>, Error>> + Send {
                self.calls += 1;
                async { Outcome::Ok(None) }
            }
        }

        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        rt.block_on(async {
            let mut lazy = Lazy::<Team>::empty();
            let mut loader = Loader::default();

            let outcome = lazy.load(&cx, &mut loader).await;
            assert!(matches!(outcome, Outcome::Ok(None)));
            assert!(lazy.is_loaded());
            assert_eq!(loader.calls, 0);
        });
    }

    #[test]
    fn test_lazy_load_error_does_not_mark_loaded() {
        #[derive(Default)]
        struct Loader {
            calls: usize,
        }

        impl LazyLoader<Team> for Loader {
            fn get(
                &mut self,
                _cx: &Cx,
                _pk: Value,
            ) -> impl Future<Output = Outcome<Option<Team>, Error>> + Send {
                self.calls += 1;
                async { Outcome::Err(Error::Custom("boom".to_string())) }
            }
        }

        let rt = RuntimeBuilder::current_thread()
            .build()
            .expect("create asupersync runtime");
        let cx = Cx::for_testing();

        rt.block_on(async {
            let mut lazy = Lazy::<Team>::from_fk(1_i64);
            let mut loader = Loader::default();

            let outcome = lazy.load(&cx, &mut loader).await;
            assert!(matches!(outcome, Outcome::Err(_)));
            assert!(!lazy.is_loaded());
            assert_eq!(loader.calls, 1);
        });
    }

    #[test]
    fn test_lazy_get_before_load_returns_none() {
        let lazy = Lazy::<Team>::from_fk(1_i64);
        assert!(lazy.get().is_none());
    }

    #[test]
    fn test_lazy_default_is_empty() {
        let lazy: Lazy<Team> = Lazy::default();
        assert!(lazy.is_empty());
        assert!(!lazy.is_loaded());
    }

    #[test]
    fn test_lazy_clone_unloaded_is_unloaded() {
        let lazy = Lazy::<Team>::from_fk(7_i64);
        let cloned = lazy.clone();
        assert!(!cloned.is_loaded());
        assert_eq!(cloned.fk(), lazy.fk());
    }

    #[test]
    fn test_lazy_clone_loaded_preserves_object() {
        let team = Team {
            id: Some(1),
            name: "Avengers".to_string(),
        };
        let lazy = Lazy::loaded(team.clone());
        let cloned = lazy.clone();
        assert!(cloned.is_loaded());
        assert_eq!(cloned.get(), Some(&team));
    }

    #[test]
    fn test_lazy_debug_output_shows_state() {
        let lazy = Lazy::<Team>::from_fk(1_i64);
        let s = format!("{lazy:?}");
        assert!(s.contains("state"));
        assert!(s.contains("unloaded"));
    }

    #[test]
    fn test_lazy_serde_serialize_loaded_outputs_object() {
        let lazy = Lazy::loaded(Team {
            id: Some(1),
            name: "Avengers".to_string(),
        });
        let json = serde_json::to_value(&lazy).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "id": 1,
                "name": "Avengers"
            })
        );
    }

    #[test]
    fn test_lazy_serde_serialize_unloaded_outputs_null() {
        let lazy = Lazy::<Team>::from_fk(1_i64);
        let json = serde_json::to_value(&lazy).unwrap();
        assert_eq!(json, serde_json::Value::Null);
    }

    #[test]
    fn test_lazy_serde_deserialize_object_creates_loaded() {
        let lazy: Lazy<Team> = serde_json::from_value(serde_json::json!({
            "id": 1,
            "name": "Avengers"
        }))
        .unwrap();

        let expected = Team {
            id: Some(1),
            name: "Avengers".to_string(),
        };
        assert!(lazy.is_loaded());
        assert_eq!(lazy.get(), Some(&expected));
    }

    #[test]
    fn test_lazy_serde_deserialize_null_creates_empty() {
        let lazy: Lazy<Team> = serde_json::from_value(serde_json::Value::Null).unwrap();
        assert!(lazy.is_empty());
        assert!(!lazy.is_loaded());
        assert!(lazy.get().is_none());
    }

    #[test]
    fn test_lazy_serde_roundtrip_preserves_data() {
        let lazy = Lazy::loaded(Team {
            id: Some(1),
            name: "Avengers".to_string(),
        });
        let json = serde_json::to_string(&lazy).unwrap();
        let decoded: Lazy<Team> = serde_json::from_str(&json).unwrap();
        assert!(decoded.is_loaded());
        assert_eq!(decoded.get(), lazy.get());
    }

    #[test]
    fn test_lazy_reset_clears_loaded_state() {
        let mut lazy = Lazy::loaded(Team {
            id: Some(1),
            name: "Test".to_string(),
        });
        assert!(lazy.is_loaded());

        lazy.reset();
        assert!(!lazy.is_loaded());
        assert!(lazy.get().is_none());
    }

    #[test]
    fn test_lazy_is_empty_accurate() {
        let empty = Lazy::<Team>::empty();
        assert!(empty.is_empty());

        let with_fk = Lazy::<Team>::from_fk(1_i64);
        assert!(!with_fk.is_empty());

        let loaded = Lazy::loaded(Team {
            id: Some(1),
            name: "Test".to_string(),
        });
        assert!(loaded.is_empty()); // loaded() doesn't set FK value
    }

    #[test]
    fn test_lazy_load_missing_object_caches_none() {
        let lazy = Lazy::<Team>::from_fk(999_i64);
        // Simulate what Session::load_many does when object not found
        assert!(lazy.set_loaded(None).is_ok());
        assert!(lazy.is_loaded());
        assert!(lazy.get().is_none());

        // Second attempt should fail (already set)
        assert!(lazy.set_loaded(None).is_err());
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct RecursivePerson {
        id: i64,
        manager: Lazy<RecursivePerson>,
        mentor: Related<RecursivePerson>,
        profile: Related<RecursiveProfile>,
    }

    impl RecursivePerson {
        fn new(id: i64) -> Self {
            Self {
                id,
                manager: Lazy::empty(),
                mentor: Related::empty(),
                profile: Related::empty(),
            }
        }
    }

    impl Model for RecursivePerson {
        const TABLE_NAME: &'static str = "recursive_people";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] = &[
            RelationshipInfo::new("manager", Self::TABLE_NAME, RelationshipKind::ManyToOne)
                .related_model::<Self>(),
            RelationshipInfo::new("mentor", Self::TABLE_NAME, RelationshipKind::ManyToOne)
                .related_model::<Self>(),
            RelationshipInfo::new("profile", "recursive_profiles", RelationshipKind::OneToOne)
                .related_model::<RecursiveProfile>(),
        ];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] =
                &[FieldInfo::new("id", "id", crate::SqlType::BigInt).primary_key(true)];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("id", self.id.into())]
        }

        fn from_row(row: &Row) -> Result<Self> {
            Ok(Self::new(row.get_named("id")?))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.into()]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    struct RecursiveProfile {
        id: i64,
        owner: Lazy<RecursivePerson>,
    }

    impl Model for RecursiveProfile {
        const TABLE_NAME: &'static str = "recursive_profiles";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] = &[RelationshipInfo::new(
            "owner",
            RecursivePerson::TABLE_NAME,
            RelationshipKind::ManyToOne,
        )
        .related_model::<RecursivePerson>()];

        fn fields() -> &'static [FieldInfo] {
            RecursivePerson::fields()
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("id", self.id.into())]
        }

        fn from_row(row: &Row) -> Result<Self> {
            Ok(Self {
                id: row.get_named("id")?,
                owner: Lazy::empty(),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.into()]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn to_one_wrappers_support_self_and_mutually_recursive_models() {
        let manager = RecursivePerson::new(2);
        manager
            .mentor
            .set_loaded(Some(RecursivePerson::new(3)))
            .unwrap();
        let mut person = RecursivePerson::new(1);
        person.manager = Lazy::from_fk(2_i64);
        person.manager.set_loaded(Some(manager)).unwrap();
        person
            .profile
            .set_loaded(Some(RecursiveProfile {
                id: 4,
                owner: Lazy::loaded(RecursivePerson::new(5)),
            }))
            .unwrap();

        let cloned = person.clone();
        assert_eq!(cloned.manager.get().unwrap().mentor.get().unwrap().id, 3);
        assert_eq!(cloned.profile.get().unwrap().owner.get().unwrap().id, 5);
        let serialized = serde_json::to_value(&person).unwrap();
        assert_eq!(serialized["manager"]["mentor"]["id"], 3);
        assert_eq!(serialized["profile"]["owner"]["id"], 5);
        let decoded: RecursivePerson = serde_json::from_value(serialized).unwrap();
        assert_eq!(decoded.manager.get().unwrap().id, 2);
        assert_eq!(decoded.profile.get().unwrap().owner.get().unwrap().id, 5);

        person.manager.reset();
        assert!(!person.manager.is_loaded());
        assert!(person.manager.get().is_none());
        assert_eq!(person.manager.fk(), Some(&Value::from(2_i64)));
        assert!(cloned.manager.is_loaded());

        let profile = &RecursivePerson::RELATIONSHIPS[2];
        let owner = &(profile.related_relationships_fn)()[0];
        assert_eq!(
            (owner.related_relationships_fn)(),
            RecursivePerson::RELATIONSHIPS
        );
        assert_eq!((owner.related_primary_key_fn)(), &["id"]);
    }

    // ========================================================================
    // Relationship Lookup Helper Tests
    // ========================================================================

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Hero {
        id: Option<i64>,
        name: String,
    }

    impl Model for Hero {
        const TABLE_NAME: &'static str = "heroes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] =
            &[
                RelationshipInfo::new("team", "teams", RelationshipKind::ManyToOne)
                    .local_key("team_id")
                    .back_populates("heroes")
                    .related_model::<TeamWithRelationships>(),
            ];

        fn fields() -> &'static [FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Ok(Self {
                id: None,
                name: String::new(),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            match self.id {
                Some(id) => vec![Value::from(id)],
                None => vec![],
            }
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    // TeamWithRelationships has back_populates pointing to Hero
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct TeamWithRelationships {
        id: Option<i64>,
        name: String,
    }

    impl Model for TeamWithRelationships {
        const TABLE_NAME: &'static str = "teams";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] =
            &[
                RelationshipInfo::new("heroes", "heroes", RelationshipKind::OneToMany)
                    .remote_key("team_id")
                    .back_populates("team")
                    .related_model::<Hero>(),
            ];

        fn fields() -> &'static [FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Ok(Self {
                id: None,
                name: String::new(),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            match self.id {
                Some(id) => vec![Value::from(id)],
                None => vec![],
            }
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[test]
    fn test_find_relationship_found() {
        let rel = find_relationship::<Hero>("team");
        assert!(rel.is_some());
        let rel = rel.unwrap();
        assert_eq!(rel.name, "team");
        assert_eq!(rel.related_table, "teams");
        assert_eq!(rel.back_populates, Some("heroes"));
    }

    #[test]
    fn test_find_relationship_not_found() {
        let rel = find_relationship::<Hero>("powers");
        assert!(rel.is_none());
    }

    #[test]
    fn test_find_relationship_empty_relationships() {
        // Team has no relationships defined
        let rel = find_relationship::<Team>("heroes");
        assert!(rel.is_none());
    }

    #[test]
    fn test_find_back_relationship_found() {
        let hero_team_rel = find_relationship::<Hero>("team").unwrap();
        let back = find_back_relationship(hero_team_rel, TeamWithRelationships::RELATIONSHIPS);
        assert!(back.is_some());
        let back = back.unwrap();
        assert_eq!(back.name, "heroes");
        assert_eq!(back.back_populates, Some("team"));
    }

    #[test]
    fn test_find_back_relationship_no_back_populates() {
        let rel = RelationshipInfo::new("team", "teams", RelationshipKind::ManyToOne);
        let back = find_back_relationship(&rel, TeamWithRelationships::RELATIONSHIPS);
        assert!(back.is_none());
    }

    #[test]
    fn test_validate_back_populates_valid() {
        let result = validate_back_populates::<Hero, TeamWithRelationships>("team");
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_back_populates_no_source_relationship() {
        let result = validate_back_populates::<Hero, TeamWithRelationships>("nonexistent");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("No relationship"));
    }

    #[test]
    fn test_validate_back_populates_no_target_relationship() {
        // Team has no RELATIONSHIPS, so validation will fail
        let result = validate_back_populates::<Hero, Team>("team");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("does not exist"));
    }
}
