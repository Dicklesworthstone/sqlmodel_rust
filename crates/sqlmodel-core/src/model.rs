//! Model trait for ORM-style struct mapping.
//!
//! The `Model` trait defines the contract for structs that can be
//! mapped to database tables. It is typically derived using the
//! `#[derive(Model)]` macro from `sqlmodel-macros`.

use crate::Result;
use crate::field::{FieldInfo, InheritanceInfo};
use crate::relationship::RelationshipInfo;
use crate::row::Row;
use crate::value::Value;
use std::collections::{HashMap, HashSet};

/// One resolved relationship in an eager-loading projection tree.
///
/// The prefix identifies this path's columns in the joined row. Different paths
/// to the same model have distinct prefixes so their objects cannot be mixed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EagerRelation {
    /// The relationship field on the containing model.
    pub relationship: &'static str,
    /// The SQL projection prefix, without its trailing `__` separator.
    pub prefix: String,
    /// Relationships to hydrate on each object loaded at this path.
    pub nested: Vec<EagerRelation>,
}

/// Reconstruct a model graph from joined rows without discarding nested fanout.
///
/// Every occurrence of an identity remains in its row group until all requested
/// descendants have been hydrated. A child repeated by two joined collections
/// is returned once, while both collections still receive every joined row.
/// Result ordering follows the first occurrence of each model in `rows`.
///
/// Columns for `M` must have the supplied `prefix`, followed by `__`. An all-NULL
/// projection represents an absent LEFT JOIN target. Missing projections and
/// malformed rows are errors. Models without a primary key are grouped by their
/// mapped row values. Joined-inheritance parent projections are retained for
/// `Model::from_row`.
#[allow(clippy::result_large_err)]
pub fn hydrate_eager_rows<M: Model>(
    rows: &[&Row],
    prefix: &str,
    includes: &[EagerRelation],
) -> Result<Vec<M>> {
    let mut identities = HashMap::<String, usize>::new();
    let mut groups: Vec<(M, Vec<&Row>)> = Vec::new();
    for &row in rows {
        let Some(projected) = eager_projection(row, prefix, M::inheritance())? else {
            continue;
        };
        let model = M::from_row(&projected)?;
        let primary_key = model.primary_key_value();
        let identity = if primary_key.is_empty() {
            format!("{:?}", model.to_row())
        } else {
            format!("{primary_key:?}")
        };
        if let Some(&index) = identities.get(&identity) {
            groups[index].1.push(row);
        } else {
            identities.insert(identity, groups.len());
            groups.push((model, vec![row]));
        }
    }

    let mut models = Vec::with_capacity(groups.len());
    for (mut model, joined_rows) in groups {
        for include in includes {
            model.hydrate_eager_relationship(
                include.relationship,
                &joined_rows,
                &include.prefix,
                &include.nested,
            )?;
        }
        models.push(model);
    }
    Ok(models)
}

#[allow(clippy::result_large_err)]
fn eager_projection(row: &Row, prefix: &str, inheritance: InheritanceInfo) -> Result<Option<Row>> {
    if !row.has_prefix(prefix) {
        return Err(crate::Error::Custom(format!(
            "missing eager projection for prefix `{prefix}`"
        )));
    }
    let projected = row.subset_by_prefix(prefix);
    if projected.values().all(Value::is_null) {
        return Ok(None);
    }

    if inheritance.strategy.requires_join()
        && let Some(parent) = inheritance.parent
        && !projected.has_prefix(parent)
    {
        // Joined-inheritance root SELECTs project parent columns under their
        // physical table prefix. Keep that prefix for the embedded parent decoder.
        let parent_prefix = format!("{parent}__");
        let (columns, values) = projected
            .iter()
            .chain(
                row.iter()
                    .filter(|(name, _)| name.starts_with(&parent_prefix)),
            )
            .map(|(name, value)| (name.to_owned(), value.clone()))
            .unzip();
        return Ok(Some(Row::new(columns, values)));
    }
    Ok(Some(projected))
}

/// Behavior for handling extra fields during validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExtraFieldsBehavior {
    /// Allow extra fields (ignore them).
    #[default]
    Ignore,
    /// Forbid extra fields (return validation error).
    Forbid,
    /// Allow extra fields and preserve them.
    Allow,
}

/// Model-level configuration matching Pydantic's model_config.
///
/// This struct holds configuration options that affect model behavior
/// during validation, serialization, and database operations.
///
/// # Example
///
/// ```ignore
/// #[derive(Model)]
/// #[sqlmodel(
///     table,
///     from_attributes,
///     validate_assignment,
///     extra = "forbid",
///     strict,
///     populate_by_name,
///     use_enum_values
/// )]
/// struct User {
///     // ...
/// }
/// ```
#[derive(Debug, Clone, Default)]
pub struct ModelConfig {
    /// Whether this model maps to a database table.
    /// If true, DDL can be generated for this model.
    pub table: bool,

    /// Allow reading data from object attributes (ORM mode).
    /// When true, model_validate can accept objects with attributes
    /// in addition to dicts.
    pub from_attributes: bool,

    /// Validate field values when they are assigned.
    /// When true, assignment to fields triggers validation.
    pub validate_assignment: bool,

    /// How to handle extra fields during validation.
    pub extra: ExtraFieldsBehavior,

    /// Enable strict type checking during validation.
    /// When true, types must match exactly (no coercion).
    pub strict: bool,

    /// Allow populating fields by either name or alias.
    /// When true, both the field name and any aliases are accepted
    /// during deserialization.
    pub populate_by_name: bool,

    /// Use enum values instead of names during serialization.
    /// When true, enum fields serialize to their underlying values
    /// rather than variant names.
    pub use_enum_values: bool,

    /// Allow arbitrary types in fields.
    /// When true, fields can use types that aren't natively supported
    /// by the validation system.
    pub arbitrary_types_allowed: bool,

    /// Defer model validation to allow forward references.
    /// When true, validation of field types is deferred until
    /// the model is first used.
    pub defer_build: bool,

    /// Revalidate instances when converting to this model.
    /// Controls whether existing model instances are revalidated.
    pub revalidate_instances: bool,

    /// Custom JSON schema extra data.
    /// Additional data to include in generated JSON schema.
    pub json_schema_extra: Option<&'static str>,

    /// Title for JSON schema generation.
    pub title: Option<&'static str>,
}

impl ModelConfig {
    /// Create a new ModelConfig with all defaults.
    pub const fn new() -> Self {
        Self {
            table: false,
            from_attributes: false,
            validate_assignment: false,
            extra: ExtraFieldsBehavior::Ignore,
            strict: false,
            populate_by_name: false,
            use_enum_values: false,
            arbitrary_types_allowed: false,
            defer_build: false,
            revalidate_instances: false,
            json_schema_extra: None,
            title: None,
        }
    }

    /// Create a config for a database table model.
    pub const fn table() -> Self {
        Self {
            table: true,
            from_attributes: false,
            validate_assignment: false,
            extra: ExtraFieldsBehavior::Ignore,
            strict: false,
            populate_by_name: false,
            use_enum_values: false,
            arbitrary_types_allowed: false,
            defer_build: false,
            revalidate_instances: false,
            json_schema_extra: None,
            title: None,
        }
    }
}

/// Trait for types that can be mapped to database tables.
///
/// This trait provides metadata about the table structure and
/// methods for converting between Rust structs and database rows.
///
/// # Example
///
/// ```ignore
/// use sqlmodel::Model;
///
/// #[derive(Model)]
/// #[sqlmodel(table = "heroes")]
/// struct Hero {
///     #[sqlmodel(primary_key)]
///     id: Option<i64>,
///     name: String,
///     secret_name: String,
///     age: Option<i32>,
/// }
/// ```
pub trait Model: Sized + Send + Sync {
    /// The name of the database table.
    const TABLE_NAME: &'static str;

    /// The primary key column name(s).
    const PRIMARY_KEY: &'static [&'static str];

    /// Relationship metadata for this model.
    ///
    /// The derive macro will populate this for relationship fields; models with
    /// no relationships can rely on the default empty slice.
    const RELATIONSHIPS: &'static [RelationshipInfo] = &[];

    /// Inheritance metadata for this model as an associated constant.
    const INHERITANCE: InheritanceInfo = InheritanceInfo::none();

    /// Inheritance metadata for this model.
    ///
    /// Returns information about table inheritance if this model participates
    /// in an inheritance hierarchy (single, joined, or concrete table).
    /// The default implementation returns `Self::INHERITANCE`.
    fn inheritance() -> InheritanceInfo {
        Self::INHERITANCE
    }

    /// Get field metadata for all columns.
    fn fields() -> &'static [FieldInfo];

    /// Convert this model instance to a row of values.
    fn to_row(&self) -> Vec<(&'static str, Value)>;

    /// Construct a model instance from a database row.
    #[allow(clippy::result_large_err)]
    fn from_row(row: &Row) -> Result<Self>;

    /// Assign a primary-key column without rebuilding the model.
    ///
    /// A database lookup can resolve an alias (for example, a differently cased
    /// text key) to the stored identity. Sessions use this hook to retain that
    /// identity while merging the caller's other fields, including loaded
    /// relationships and fields that are not stored in the database. The derive
    /// implements checked assignment for every mapped primary-key column and
    /// keeps joined parent and child keys consistent.
    ///
    /// Hand-written models must implement this hook to support such merges.
    /// Unsupported columns and values must return an error without mutation.
    #[allow(clippy::result_large_err)]
    fn set_primary_key(&mut self, column: &str, value: Value) -> Result<()> {
        let _ = value;
        Err(crate::Error::Custom(format!(
            "model `{}` cannot assign primary key `{column}`",
            Self::TABLE_NAME
        )))
    }

    /// Assign a database-generated primary key without rebuilding the model.
    ///
    /// Sessions call this after a successful auto-increment INSERT so loaded
    /// relationships and fields that are not stored in the database survive.
    /// By default this uses [`Self::set_primary_key`], which the derive implements
    /// using checked value conversion. Hand-written models with generated keys
    /// can implement either hook; unsupported columns must return an error.
    #[allow(clippy::result_large_err)]
    fn set_generated_primary_key(&mut self, column: &str, value: Value) -> Result<()> {
        self.set_primary_key(column, value)
    }

    /// If this is a joined-table inheritance *child* model, return the base (parent) table row.
    ///
    /// This enables query builders to implement joined inheritance DML (base+child insert/update/delete)
    /// without runtime reflection.
    ///
    /// The derive macro implements this automatically when a joined child declares exactly one
    /// `#[sqlmodel(parent)]` embedded parent field. Non-joined models (and joined bases) return `None`.
    #[must_use]
    fn joined_parent_row(&self) -> Option<Vec<(&'static str, Value)>> {
        None
    }

    /// Hydrate one relationship field from the rows an eager-loading JOIN
    /// produced for this instance.
    ///
    /// `relationship` is the field name (`RELATIONSHIPS[i].name`). `rows` are
    /// the related table's columns for every joined row that belonged to this
    /// instance, already stripped of their `table__` prefix and with the
    /// no-match rows of a LEFT JOIN removed. A to-one field (`Related<T>`,
    /// `Lazy<T>`) becomes loaded with the first row, or loaded-as-`None` when
    /// there is none; a `RelatedMany<T>` field becomes loaded with all of them.
    ///
    /// The derive macro implements this for every relationship field. The
    /// default is an error rather than a silent no-op, so a hand-written model
    /// that declares `RELATIONSHIPS` but not this method cannot return
    /// unloaded fields from an eager query as if they had been loaded.
    #[allow(clippy::result_large_err)]
    fn hydrate_relationship(&mut self, relationship: &str, rows: &[Row]) -> Result<()> {
        let _ = rows;
        Err(crate::Error::Custom(format!(
            "model `{}` has no eager hydration for relationship `{relationship}`",
            Self::TABLE_NAME
        )))
    }

    /// Hydrate a relationship path from the complete joined rows for this model.
    ///
    /// Generated implementations recursively call [`hydrate_eager_rows`] for
    /// the related type before assigning its wrapper. The full rows must remain
    /// available until nested collections have been populated.
    ///
    /// The default supports hand-written leaf hydration through
    /// [`Self::hydrate_relationship`], removing NULL targets and duplicate child
    /// identities. Hand-written models must override this hook for nested paths;
    /// otherwise a nested request fails explicitly.
    #[allow(clippy::result_large_err)]
    fn hydrate_eager_relationship(
        &mut self,
        relationship: &str,
        rows: &[&Row],
        prefix: &str,
        nested: &[EagerRelation],
    ) -> Result<()> {
        if !nested.is_empty() {
            return Err(crate::Error::Custom(format!(
                "model `{}` has no nested eager hydration for relationship `{relationship}`",
                Self::TABLE_NAME
            )));
        }
        let info = Self::RELATIONSHIPS
            .iter()
            .find(|info| info.name == relationship)
            .ok_or_else(|| {
                crate::Error::Custom(format!(
                    "model `{}` has no relationship `{relationship}`",
                    Self::TABLE_NAME
                ))
            })?;
        let declared_keys = (info.related_primary_key_fn)();
        let keys: Vec<&str> = if declared_keys.is_empty() {
            (info.related_fields_fn)()
                .iter()
                .filter(|field| field.primary_key)
                .map(|field| field.column_name)
                .collect()
        } else {
            declared_keys.to_vec()
        };
        let mut seen = HashSet::new();
        let mut related_rows = Vec::new();
        for &row in rows {
            let Some(projected) = eager_projection(row, prefix, (info.related_inheritance_fn)())?
            else {
                continue;
            };
            let values: Vec<&Value> = if keys.is_empty() {
                projected.values().collect()
            } else {
                keys.iter()
                    .map(|key| {
                        projected.get_by_name(key).ok_or_else(|| {
                            crate::Error::Custom(format!(
                                "missing eager primary key column `{prefix}__{key}`"
                            ))
                        })
                    })
                    .collect::<Result<_>>()?
            };
            if seen.insert(format!("{values:?}")) {
                related_rows.push(projected);
            }
        }
        self.hydrate_relationship(relationship, &related_rows)
    }

    /// Get the value of the primary key field(s).
    fn primary_key_value(&self) -> Vec<Value>;

    /// Check if this is a new record (primary key is None/default).
    fn is_new(&self) -> bool;

    /// Get the model configuration.
    ///
    /// Returns model-level configuration that affects validation,
    /// serialization, and database operations.
    fn model_config() -> ModelConfig {
        ModelConfig::new()
    }

    /// The shard key field name for horizontal sharding.
    ///
    /// Returns `None` if the model doesn't use sharding. When set,
    /// the sharded pool will use this field's value to determine
    /// which shard to route queries to.
    const SHARD_KEY: Option<&'static str> = None;

    /// Get the shard key value for this model instance.
    ///
    /// Returns `None` if the model doesn't have a shard key defined.
    /// The returned value is used by `ShardedPool` to determine the
    /// appropriate shard for insert/update/delete operations.
    fn shard_key_value(&self) -> Option<Value> {
        None
    }
}

/// Marker trait for models that support automatic ID generation.
pub trait AutoIncrement: Model {
    /// Set the auto-generated ID after insert.
    fn set_id(&mut self, id: i64);
}

/// Trait for models that track creation/update timestamps.
pub trait Timestamps: Model {
    /// Set the created_at timestamp.
    fn set_created_at(&mut self, timestamp: i64);

    /// Set the updated_at timestamp.
    fn set_updated_at(&mut self, timestamp: i64);
}

/// Trait for soft-deletable models.
pub trait SoftDelete: Model {
    /// Mark the model as deleted.
    fn mark_deleted(&mut self);

    /// Check if the model is deleted.
    fn is_deleted(&self) -> bool;
}

/// Lifecycle event hooks for model instances.
///
/// Models can implement this trait to receive callbacks at various points
/// in the persistence lifecycle: before/after insert, update, and delete.
///
/// Enable dispatch explicitly with `session.enable_model_events::<MyModel>()`.
/// Registration is per Session and applies to already tracked instances too.
/// Before-insert/update and attribute-change hooks may change writable stored
/// non-key fields. All hooks preserve primary keys and subtype identity;
/// assign application-generated keys before adding the model to the Session.
/// After-write, delete, load, and refresh hooks may initialize nonstored fields,
/// but cannot alter mapped values that have not been persisted by their SQL.
///
/// Hooks run on cloned candidates. Model clones must independently own mutable
/// state changed by hooks; shared interior state and external effects cannot be
/// undone. A rejected before-hook batch publishes no prepared candidates.
/// A failure after SQL requires rollback before further Session writes.
/// After-write is not after-commit. Direct query-builder or raw/bulk SQL and
/// cascade deletes without an explicitly queued instance delete bypass the hooks.
///
/// All methods have default no-op implementations, so you only need to
/// override the ones you care about.
///
/// # Example
///
/// ```ignore
/// use sqlmodel_core::{Model, ModelEvents, Result};
///
/// #[derive(Model)]
/// struct User {
///     id: Option<i64>,
///     name: String,
///     created_at: Option<i64>,
///     updated_at: Option<i64>,
/// }
///
/// impl ModelEvents for User {
///     fn before_insert(&mut self) -> Result<()> {
///         let now = std::time::SystemTime::now()
///             .duration_since(std::time::UNIX_EPOCH)
///             .unwrap()
///             .as_secs() as i64;
///         self.created_at = Some(now);
///         self.updated_at = Some(now);
///         Ok(())
///     }
///
///     fn before_update(&mut self) -> Result<()> {
///         let now = std::time::SystemTime::now()
///             .duration_since(std::time::UNIX_EPOCH)
///             .unwrap()
///             .as_secs() as i64;
///         self.updated_at = Some(now);
///         Ok(())
///     }
/// }
/// ```
pub trait ModelEvents: Model {
    /// Called before a new instance is inserted into the database.
    ///
    /// Use this to set default values, validate data, or perform
    /// any pre-insert logic. Return an error to abort the insert.
    #[allow(unused_variables, clippy::result_large_err)]
    fn before_insert(&mut self) -> Result<()> {
        Ok(())
    }

    /// Called after an instance has been successfully inserted.
    ///
    /// The instance now has its auto-generated ID (if applicable).
    /// Use this for post-insert notifications or logging.
    #[allow(unused_variables, clippy::result_large_err)]
    fn after_insert(&mut self) -> Result<()> {
        Ok(())
    }

    /// Called before an existing instance is updated in the database.
    ///
    /// Use this to update timestamps, validate changes, or perform
    /// any pre-update logic. Return an error to abort the update.
    #[allow(unused_variables, clippy::result_large_err)]
    fn before_update(&mut self) -> Result<()> {
        Ok(())
    }

    /// Called after an instance has been successfully updated.
    ///
    /// Use this for post-update notifications or logging.
    #[allow(unused_variables, clippy::result_large_err)]
    fn after_update(&mut self) -> Result<()> {
        Ok(())
    }

    /// Called before an instance is deleted from the database.
    ///
    /// Use this for cleanup, validation, or any pre-delete logic.
    /// Return an error to abort the delete.
    #[allow(unused_variables, clippy::result_large_err)]
    fn before_delete(&mut self) -> Result<()> {
        Ok(())
    }

    /// Called after an instance has been successfully deleted.
    ///
    /// Use this for post-delete notifications or logging.
    #[allow(unused_variables, clippy::result_large_err)]
    fn after_delete(&mut self) -> Result<()> {
        Ok(())
    }

    /// Called after an instance has been loaded from the database.
    ///
    /// Use this to perform post-load initialization or validation.
    #[allow(unused_variables, clippy::result_large_err)]
    fn on_load(&mut self) -> Result<()> {
        Ok(())
    }

    /// Called after an instance has been refreshed from the database.
    ///
    /// Use this to handle any logic needed after a refresh operation.
    #[allow(unused_variables, clippy::result_large_err)]
    fn on_refresh(&mut self) -> Result<()> {
        Ok(())
    }

    /// Called when individual attributes are detected as changed.
    ///
    /// This is invoked during flush when the change tracker detects that
    /// specific fields have been modified. Each change includes the field
    /// name and the old/new values as JSON.
    ///
    /// Return an error to abort the flush.
    ///
    /// # Example
    ///
    /// ```ignore
    /// impl ModelEvents for User {
    ///     fn on_attribute_change(&mut self, changes: &[AttributeChange]) -> Result<()> {
    ///         for change in changes {
    ///             if change.field_name == "email" {
    ///                 // trigger verification
    ///             }
    ///         }
    ///         Ok(())
    ///     }
    /// }
    /// ```
    #[allow(unused_variables, clippy::result_large_err)]
    fn on_attribute_change(&mut self, changes: &[AttributeChange]) -> Result<()> {
        Ok(())
    }
}

/// Describes a single attribute change detected by the change tracker.
#[derive(Debug, Clone)]
pub struct AttributeChange {
    /// The Rust field name resolved through the model's mapped field metadata.
    pub field_name: &'static str,
    /// For Session callbacks and typed snapshots, the prior SQL value as JSON,
    /// independent of serde aliases. Non-finite numeric values become null.
    pub old_value: serde_json::Value,
    /// The current value in the same representation as `old_value`.
    pub new_value: serde_json::Value,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FieldInfo, Row, SqlType, Value};

    #[derive(Debug)]
    struct TestModel;

    impl Model for TestModel {
        const TABLE_NAME: &'static str = "test_models";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] =
                &[FieldInfo::new("id", "id", SqlType::Integer).primary_key(true)];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Ok(Self)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::from(1_i64)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn test_default_relationships_is_empty() {
        assert!(TestModel::RELATIONSHIPS.is_empty());
    }

    #[test]
    fn default_hydrate_relationship_refuses_rather_than_pretending() {
        let mut model = TestModel;
        let err = model
            .hydrate_relationship("team", &[])
            .expect_err("a model without generated hydration must not report success");
        assert!(
            err.to_string()
                .contains("no eager hydration for relationship `team`"),
            "{err}"
        );
    }

    #[derive(Debug)]
    struct EagerNode {
        tenant: i64,
        id: i64,
        children: Vec<EagerNode>,
        siblings: Vec<EagerNode>,
    }

    impl Model for EagerNode {
        const TABLE_NAME: &'static str = "nodes";
        const PRIMARY_KEY: &'static [&'static str] = &["tenant", "id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] = &[
            RelationshipInfo::new("children", "nodes", crate::RelationshipKind::OneToMany)
                .related_model::<Self>(),
            RelationshipInfo::new("siblings", "nodes", crate::RelationshipKind::OneToMany)
                .related_model::<Self>(),
        ];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("tenant", "tenant", SqlType::BigInt).primary_key(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("id", self.id.into()), ("tenant", self.tenant.into())]
        }

        fn from_row(row: &Row) -> Result<Self> {
            Ok(Self {
                tenant: row.get_named("tenant")?,
                id: row.get_named("id")?,
                children: Vec::new(),
                siblings: Vec::new(),
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.tenant.into(), self.id.into()]
        }

        fn is_new(&self) -> bool {
            false
        }

        fn hydrate_eager_relationship(
            &mut self,
            relationship: &str,
            rows: &[&Row],
            prefix: &str,
            nested: &[EagerRelation],
        ) -> Result<()> {
            match relationship {
                "children" => self.children = hydrate_eager_rows(rows, prefix, nested)?,
                "siblings" => self.siblings = hydrate_eager_rows(rows, prefix, nested)?,
                other => return Err(crate::Error::Custom(format!("unknown path {other}"))),
            }
            Ok(())
        }
    }

    fn eager_row(
        root: (i64, i64),
        child: Option<(i64, i64)>,
        grandchild: Option<(i64, i64)>,
        sibling: Option<(i64, i64)>,
    ) -> Row {
        let mut names = Vec::new();
        let mut values = Vec::new();
        for (prefix, key) in [
            ("roots", Some(root)),
            ("kids", child),
            ("leaves", grandchild),
            ("siblings", sibling),
        ] {
            names.extend([format!("{prefix}__tenant"), format!("{prefix}__id")]);
            let (tenant, id) = key.map_or((Value::Null, Value::Null), |(tenant, id)| {
                (tenant.into(), id.into())
            });
            values.extend([tenant, id]);
        }
        Row::new(names, values)
    }

    #[test]
    fn eager_hydration_preserves_nested_and_sibling_fanout_with_composite_identities() {
        let mut rows = Vec::new();
        for sibling in [100, 101] {
            for grandchild in [90, 91] {
                rows.push(eager_row(
                    (1, 1),
                    Some((1, 7)),
                    Some((1, grandchild)),
                    Some((1, sibling)),
                ));
            }
            rows.push(eager_row(
                (1, 1),
                Some((2, 7)),
                Some((2, 92)),
                Some((1, sibling)),
            ));
        }
        rows.push(eager_row((1, 2), None, None, None));
        let includes = [
            EagerRelation {
                relationship: "children",
                prefix: "kids".into(),
                nested: vec![EagerRelation {
                    relationship: "children",
                    prefix: "leaves".into(),
                    nested: vec![],
                }],
            },
            EagerRelation {
                relationship: "siblings",
                prefix: "siblings".into(),
                nested: vec![],
            },
        ];
        let borrowed: Vec<&Row> = rows.iter().collect();
        let models = hydrate_eager_rows::<EagerNode>(&borrowed, "roots", &includes).unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, 1);
        assert_eq!(models[1].id, 2);
        let children = &models[0].children;
        assert_eq!(children.len(), 2);
        assert_eq!((children[0].tenant, children[0].id), (1, 7));
        assert_eq!((children[1].tenant, children[1].id), (2, 7));
        assert_eq!(
            children[0]
                .children
                .iter()
                .map(|node| node.id)
                .collect::<Vec<_>>(),
            vec![90, 91]
        );
        assert_eq!(children[1].children[0].id, 92);
        assert_eq!(
            models[0]
                .siblings
                .iter()
                .map(|node| node.id)
                .collect::<Vec<_>>(),
            vec![100, 101]
        );
        assert!(models[1].children.is_empty());
        assert!(models[1].siblings.is_empty());
    }

    #[test]
    fn related_model_callbacks_preserve_declared_keys_and_self_references() {
        let relation = &EagerNode::RELATIONSHIPS[0];
        assert_eq!((relation.related_primary_key_fn)(), &["tenant", "id"]);
        assert_eq!((relation.related_fields_fn)()[0].column_name, "id");
        let nested = (relation.related_relationships_fn)();
        assert_eq!(nested, EagerNode::RELATIONSHIPS);
        assert_eq!((nested[0].related_relationships_fn)(), nested);
    }

    #[derive(Debug)]
    struct LegacyParent {
        children: Vec<EagerNode>,
    }

    impl Model for LegacyParent {
        const TABLE_NAME: &'static str = "legacy_parents";
        const PRIMARY_KEY: &'static [&'static str] = &[];
        const RELATIONSHIPS: &'static [RelationshipInfo] =
            &[
                RelationshipInfo::new("children", "nodes", crate::RelationshipKind::OneToMany)
                    .related_fields(EagerNode::fields),
            ];

        fn fields() -> &'static [FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Ok(Self { children: vec![] })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            false
        }

        fn hydrate_relationship(&mut self, relationship: &str, rows: &[Row]) -> Result<()> {
            assert_eq!(relationship, "children");
            self.children = rows
                .iter()
                .map(EagerNode::from_row)
                .collect::<Result<_>>()?;
            Ok(())
        }
    }

    #[test]
    fn manual_leaf_hydration_deduplicates_and_refuses_unsupported_nested_paths() {
        let rows = [
            eager_row((1, 1), Some((1, 7)), None, Some((1, 100))),
            eager_row((1, 1), Some((1, 7)), None, Some((1, 101))),
            eager_row((1, 1), Some((2, 7)), None, None),
            eager_row((1, 1), None, None, None),
        ];
        let borrowed: Vec<&Row> = rows.iter().collect();
        let mut model = LegacyParent { children: vec![] };
        model
            .hydrate_eager_relationship("children", &borrowed, "kids", &[])
            .unwrap();
        assert_eq!(model.children.len(), 2);
        let nested = [EagerRelation {
            relationship: "children",
            prefix: "leaves".into(),
            nested: vec![],
        }];
        let error = model
            .hydrate_eager_relationship("children", &borrowed, "kids", &nested)
            .unwrap_err();
        assert!(error.to_string().contains("no nested eager hydration"));
        assert_eq!(model.children.len(), 2);
    }

    #[test]
    fn eager_hydration_reports_missing_projections_and_invalid_rows() {
        let row = eager_row((1, 1), None, None, None);
        let error = hydrate_eager_rows::<EagerNode>(&[&row], "missing", &[]).unwrap_err();
        assert!(error.to_string().contains("missing eager projection"));
        let malformed = Row::new(
            vec!["roots__tenant".into(), "roots__id".into()],
            vec![Value::from(1_i64), Value::Text("invalid id".into())],
        );
        assert!(hydrate_eager_rows::<EagerNode>(&[&malformed], "roots", &[]).is_err());
        let mut legacy = LegacyParent { children: vec![] };
        let missing_key = Row::new(vec!["kids__id".into()], vec![Value::from(1_i64)]);
        let error = legacy
            .hydrate_eager_relationship("children", &[&missing_key], "kids", &[])
            .unwrap_err();
        assert!(error.to_string().contains("kids__tenant"));
    }

    #[test]
    fn eager_projection_retains_joined_inheritance_parent_columns() {
        let row = Row::new(
            vec!["employees__id".into(), "people__name".into()],
            vec![Value::from(1_i64), Value::Text("Alice".into())],
        );
        let mut inheritance = InheritanceInfo::joined_table();
        inheritance.parent = Some("people");
        let projected = eager_projection(&row, "employees", inheritance)
            .unwrap()
            .unwrap();
        assert_eq!(projected.get_named::<i64>("id").unwrap(), 1);
        assert_eq!(
            projected
                .subset_by_prefix("people")
                .get_named::<String>("name")
                .unwrap(),
            "Alice"
        );
    }

    // Test default ModelEvents implementation
    impl ModelEvents for TestModel {}

    #[test]
    fn test_model_events_default_before_insert() {
        let mut model = TestModel;
        assert!(model.before_insert().is_ok());
    }

    #[test]
    fn test_model_events_default_after_insert() {
        let mut model = TestModel;
        assert!(model.after_insert().is_ok());
    }

    #[test]
    fn test_model_events_default_before_update() {
        let mut model = TestModel;
        assert!(model.before_update().is_ok());
    }

    #[test]
    fn test_model_events_default_after_update() {
        let mut model = TestModel;
        assert!(model.after_update().is_ok());
    }

    #[test]
    fn test_model_events_default_before_delete() {
        let mut model = TestModel;
        assert!(model.before_delete().is_ok());
    }

    #[test]
    fn test_model_events_default_after_delete() {
        let mut model = TestModel;
        assert!(model.after_delete().is_ok());
    }

    #[test]
    fn test_model_events_default_on_load() {
        let mut model = TestModel;
        assert!(model.on_load().is_ok());
    }

    #[test]
    fn test_model_events_default_on_refresh() {
        let mut model = TestModel;
        assert!(model.on_refresh().is_ok());
    }

    // Test custom ModelEvents implementation that modifies state
    #[derive(Debug)]
    struct TimestampedModel {
        id: Option<i64>,
        created_at: i64,
        updated_at: i64,
    }

    impl Model for TimestampedModel {
        const TABLE_NAME: &'static str = "timestamped_models";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] =
                &[FieldInfo::new("id", "id", SqlType::Integer).primary_key(true)];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("id", self.id.map_or(Value::Null, Value::from))]
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Ok(Self {
                id: Some(1),
                created_at: 0,
                updated_at: 0,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.map_or(Value::Null, Value::from)]
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    impl ModelEvents for TimestampedModel {
        fn before_insert(&mut self) -> Result<()> {
            // Simulate setting created_at timestamp
            self.created_at = 1000;
            self.updated_at = 1000;
            Ok(())
        }

        fn before_update(&mut self) -> Result<()> {
            // Simulate updating updated_at timestamp
            self.updated_at = 2000;
            Ok(())
        }
    }

    #[test]
    fn test_model_events_custom_before_insert_sets_timestamps() {
        let mut model = TimestampedModel {
            id: None,
            created_at: 0,
            updated_at: 0,
        };

        assert_eq!(model.created_at, 0);
        assert_eq!(model.updated_at, 0);

        model.before_insert().unwrap();

        assert_eq!(model.created_at, 1000);
        assert_eq!(model.updated_at, 1000);
    }

    #[test]
    fn test_model_events_custom_before_update_sets_timestamp() {
        let mut model = TimestampedModel {
            id: Some(1),
            created_at: 1000,
            updated_at: 1000,
        };

        model.before_update().unwrap();

        // created_at should remain unchanged
        assert_eq!(model.created_at, 1000);
        // updated_at should be updated
        assert_eq!(model.updated_at, 2000);
    }

    #[test]
    fn test_model_events_custom_defaults_still_work() {
        // Ensure overriding some methods doesn't break the defaults
        let mut model = TimestampedModel {
            id: Some(1),
            created_at: 0,
            updated_at: 0,
        };

        // These use default implementations
        assert!(model.after_insert().is_ok());
        assert!(model.after_update().is_ok());
        assert!(model.before_delete().is_ok());
        assert!(model.after_delete().is_ok());
        assert!(model.on_load().is_ok());
        assert!(model.on_refresh().is_ok());
    }

    // ==================== ModelConfig Tests ====================

    #[test]
    fn test_model_config_new_defaults() {
        let config = ModelConfig::new();
        assert!(!config.table);
        assert!(!config.from_attributes);
        assert!(!config.validate_assignment);
        assert_eq!(config.extra, ExtraFieldsBehavior::Ignore);
        assert!(!config.strict);
        assert!(!config.populate_by_name);
        assert!(!config.use_enum_values);
        assert!(!config.arbitrary_types_allowed);
        assert!(!config.defer_build);
        assert!(!config.revalidate_instances);
        assert!(config.json_schema_extra.is_none());
        assert!(config.title.is_none());
    }

    #[test]
    fn test_model_config_table_constructor() {
        let config = ModelConfig::table();
        assert!(config.table);
        assert!(!config.from_attributes);
    }

    #[test]
    fn test_extra_fields_behavior_default() {
        let behavior = ExtraFieldsBehavior::default();
        assert_eq!(behavior, ExtraFieldsBehavior::Ignore);
    }

    #[test]
    fn test_model_default_config() {
        // TestModel uses default implementation of model_config()
        let config = TestModel::model_config();
        assert!(!config.table);
        assert!(!config.from_attributes);
    }
}
