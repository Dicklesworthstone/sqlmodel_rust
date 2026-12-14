//! Expected schema extraction from Model definitions.
//!
//! This module provides utilities to extract the "expected" database schema
//! from Rust Model definitions, which can then be compared against the
//! actual database schema obtained via introspection.

use crate::introspect::{
    CheckConstraintInfo, ColumnInfo, DatabaseSchema, Dialect, ForeignKeyInfo, IndexInfo,
    MysqlColumnInfo, ParsedSqlType, PostgresColumnInfo, PostgresGeneratedColumn, TableInfo,
    UniqueConstraintInfo,
};
use sqlmodel_core::{Error, FieldInfo, InheritanceStrategy, Model, Result};

// ============================================================================
// Extension Trait for Model
// ============================================================================

/// Extension trait that adds schema extraction to Model types.
///
/// This trait is automatically implemented for all types that implement `Model`.
/// It provides the `table_schema()` method to extract the expected table schema
/// from the Model's metadata.
///
/// # Example
///
/// ```ignore
/// use sqlmodel::Model;
/// use sqlmodel_schema::expected::ModelSchema;
///
/// #[derive(Model)]
/// #[sqlmodel(table = "heroes")]
/// struct Hero {
///     #[sqlmodel(primary_key, auto_increment)]
///     id: Option<i64>,
///     name: String,
/// }
///
/// // Extract the expected schema
/// let schema = Hero::table_schema(Dialect::Sqlite);
/// assert_eq!(schema.name, "heroes");
/// ```
pub trait ModelSchema: Model {
    /// Get the expected table schema for this model, typed for `dialect`.
    ///
    /// # Panics
    /// Panics when manually implemented model metadata contains invalid foreign
    /// keys. Use [`Self::try_table_schema`] to report that error to a caller.
    fn table_schema(dialect: Dialect) -> TableInfo {
        table_schema_from_model::<Self>(dialect)
    }

    /// Validate model foreign keys and extract their complete expected schema.
    #[allow(clippy::result_large_err)]
    fn try_table_schema(dialect: Dialect) -> Result<TableInfo> {
        try_table_schema_from_model::<Self>(dialect)
    }
}

// Blanket implementation for all Model types
impl<M: Model> ModelSchema for M {}

// ============================================================================
// Schema Extraction Functions
// ============================================================================

/// Extract a TableInfo from a Model type, including the parent constraint that
/// joined inheritance creates on the child's complete primary key.
///
/// # Panics
/// Panics for invalid manual foreign-key metadata. The fallible equivalent is
/// [`try_table_schema_from_model`]. No invalid member is silently discarded.
pub fn table_schema_from_model<M: Model>(dialect: Dialect) -> TableInfo {
    try_table_schema_from_model::<M>(dialect).expect("invalid model foreign-key metadata")
}

/// Validate foreign-key metadata and extract a TableInfo from a Model type,
/// including the implicit parent constraint of a joined child.
#[allow(clippy::result_large_err)]
pub fn try_table_schema_from_model<M: Model>(dialect: Dialect) -> Result<TableInfo> {
    sqlmodel_core::validate_model_generated_columns::<M>()?;
    validate_inherited_unique_groups::<M>(dialect)?;
    let mut table =
        try_table_schema_from_fields(dialect, M::TABLE_NAME, M::fields(), M::PRIMARY_KEY)?;
    let inheritance = M::inheritance();
    if inheritance.strategy == InheritanceStrategy::None
        && inheritance.discriminator_value.is_some()
        && let Some(parent) = inheritance.parent
    {
        // A subtype's fields are not a complete physical-table declaration.
        // In particular, omitting a base UNIQUE group must not plan its removal.
        let parent_fields = inheritance
            .parent_fields_fn
            .map_or(&[][..], |fields| fields());
        for inherited in model_indexes(dialect, parent, parent_fields) {
            if let Some(index) = table
                .indexes
                .iter_mut()
                .find(|index| constraint_names_equal(dialect, &index.name, &inherited.name))
            {
                if index.columns != inherited.columns {
                    return Err(Error::Custom(format!(
                        "STI model {} redefines inherited index {:?} with different columns",
                        M::TABLE_NAME,
                        inherited.name
                    )));
                }
                index.name = inherited.name;
            } else if inherited
                .columns
                .iter()
                .all(|column| table.column(column).is_some())
            {
                table.indexes.push(inherited);
            } else {
                return Err(Error::Custom(format!(
                    "STI model {} omits columns of inherited index {:?}; provide the complete physical schema before planning a migration",
                    M::TABLE_NAME,
                    inherited.name
                )));
            }
        }
        let parent_constraints = model_unique_constraints(dialect, parent, parent_fields)?;
        for group in sqlmodel_core::unique_groups(parent_fields)? {
            let inherited = parent_constraints
                .iter()
                .find(|constraint| constraint.name.as_deref() == Some(group.name));
            if inherited.is_none_or(|inherited| {
                !table.unique_constraints.iter().any(|constraint| {
                    constraint.name == inherited.name && constraint.columns == inherited.columns
                })
            }) {
                return Err(Error::Custom(format!(
                    "STI model {} omits inherited UNIQUE group {:?}; provide a complete physical model or explicit TableInfo before planning a migration",
                    M::TABLE_NAME,
                    group.name
                )));
            }
        }
    }
    if inheritance.strategy == InheritanceStrategy::Joined
        && let Some(parent) = inheritance.parent
        && !M::PRIMARY_KEY.is_empty()
    {
        // CreateTable emits one constraint over the whole tuple, in the child's
        // declared key order. Keep the same name on every member so the differ
        // preserves a composite constraint rather than splitting it into scalar
        // references. Omitting this implicit constraint makes a model-derived
        // migration drop the very foreign key that joined CREATE TABLE added.
        let name = format!("fk_{}_parent", M::TABLE_NAME);
        if table.foreign_keys.iter().any(|key| {
            key.name.as_deref().is_some_and(|existing| match dialect {
                Dialect::Postgres => existing == name,
                Dialect::Sqlite | Dialect::Mysql => existing.eq_ignore_ascii_case(&name),
            })
        }) || table.unique_constraints.iter().any(|constraint| {
            constraint
                .name
                .as_deref()
                .is_some_and(|existing| constraint_names_equal(dialect, existing, &name))
        }) {
            return Err(Error::Custom(format!(
                "duplicate constraint name {name:?} on joined model table {}",
                M::TABLE_NAME
            )));
        }
        let parent = crate::introspect::resolve_table_reference(parent, M::TABLE_NAME, dialect);
        table
            .foreign_keys
            .extend(M::PRIMARY_KEY.iter().map(|column| ForeignKeyInfo {
                postgres: None,
                name: Some(name.clone()),
                column: (*column).to_owned(),
                foreign_table: parent.clone(),
                foreign_column: (*column).to_owned(),
                on_delete: Some("CASCADE".to_owned()),
                on_update: None,
                deferrability: sqlmodel_core::ForeignKeyDeferrability::NotDeferrable,
            }));
    }
    Ok(table)
}

/// Convert field metadata to a TableInfo.
///
/// This is the core conversion function that transforms the compile-time
/// FieldInfo array into a runtime TableInfo structure compatible with
/// database introspection.
/// Column types follow the dialect exactly as `SchemaBuilder` renders them
/// (`FieldInfo::effective_sql_type_for`), so the schema this produces is what
/// the generated DDL creates: for example a keyed `String` is `VARCHAR(255)`
/// on MySQL, where a `TEXT` column cannot carry a key.
///
/// # Panics
/// Panics for invalid foreign-key metadata. Use [`try_table_schema_from_fields`]
/// when accepting manually constructed metadata from callers.
pub fn table_schema_from_fields(
    dialect: Dialect,
    table_name: &str,
    fields: &[FieldInfo],
    primary_key_cols: &[&str],
) -> TableInfo {
    try_table_schema_from_fields(dialect, table_name, fields, primary_key_cols)
        .expect("invalid model foreign-key metadata")
}

/// Fallible schema extraction that preserves every declared foreign-key group.
///
/// Named group members retain field declaration order. Invalid references,
/// inconsistent groups and constraint-name collisions fail before a schema is
/// returned, so migration planning cannot accidentally enforce a shorter tuple.
#[allow(clippy::result_large_err)]
pub fn try_table_schema_from_fields(
    dialect: Dialect,
    table_name: &str,
    fields: &[FieldInfo],
    primary_key_cols: &[&str],
) -> Result<TableInfo> {
    sqlmodel_core::validate_generated_columns(fields, primary_key_cols)?;
    let mut columns = Vec::with_capacity(fields.len());
    let foreign_keys = model_foreign_keys(dialect, table_name, fields)?;
    let unique_constraints = model_unique_constraints(dialect, table_name, fields)?;
    let indexes = model_indexes(dialect, table_name, fields);
    let mut check_constraints = Vec::new();

    // Keep schema planning consistent with model DML and CREATE TABLE:
    // computed/hybrid metadata belongs to serialization, not storage.
    for field in fields.iter().filter(|field| !field.computed) {
        if dialect == Dialect::Mysql
            && field
                .generated
                .is_some_and(|generated| generated.expression.contains('\\'))
        {
            return Err(Error::Custom(format!(
                "generated expression for '{}' contains a backslash whose MySQL meaning depends on SQL mode; use a mode-independent expression",
                field.column_name
            )));
        }
        // Convert FieldInfo to ColumnInfo
        // The model CREATE builder uses a rowid alias for this field. SQLite
        // requires the exact declared type INTEGER even when Rust uses i64.
        let sql_type = if dialect == Dialect::Sqlite
            && field.primary_key
            && field.auto_increment
            && primary_key_cols == [field.column_name]
        {
            "INTEGER".to_owned()
        } else {
            field.effective_sql_type_for(dialect)
        };
        columns.push(ColumnInfo {
            name: field.column_name.to_string(),
            sql_type: sql_type.clone(),
            parsed_type: ParsedSqlType::parse(&sql_type),
            sqlite_collation: None,
            sqlite_generated: (dialect == Dialect::Sqlite)
                .then(|| {
                    field
                        .generated
                        .map(sqlmodel_core::GeneratedColumn::sql_clause)
                })
                .flatten(),
            // Even an ordinary model field declares absence of generation.
            // Otherwise removing its generated attribute would preserve a live
            // generated column while the model starts trying to write it.
            mysql: (dialect == Dialect::Mysql).then(|| MysqlColumnInfo {
                generation_only: true,
                generated: field
                    .generated
                    .map(sqlmodel_core::GeneratedColumn::sql_clause),
                ..Default::default()
            }),
            postgres: (dialect == Dialect::Postgres).then(|| PostgresColumnInfo {
                generation_only: true,
                generated: field.generated.map(|generated| PostgresGeneratedColumn {
                    expression: generated.expression.to_owned(),
                    stored: generated.stored,
                }),
                ..Default::default()
            }),
            // A primary-key column is NOT NULL by definition, whatever the Rust
            // field type says: `id: Option<i64>` is the idiomatic "assigned by
            // the database" key, not a nullable column.
            nullable: field.nullable && !field.primary_key,
            default: field.default.map(String::from),
            primary_key: field.primary_key,
            auto_increment: field.auto_increment,
            comment: field.column_comment.map(str::to_string),
        });
        for constraint in field.column_constraints {
            check_constraints.push(CheckConstraintInfo {
                name: None,
                expression: crate::ddl::model_check_expression(constraint).to_string(),
            });
        }
    }

    Ok(TableInfo {
        name: table_name.to_string(),
        columns,
        primary_key: primary_key_cols.iter().map(|s| s.to_string()).collect(),
        foreign_keys,
        unique_constraints,
        check_constraints,
        indexes,
        comment: None,
        // Model auto_increment uses SQLite's ordinary rowid alias. Explicit
        // AUTOINCREMENT is retained separately when introspecting a database.
        sqlite_autoincrement: false,
        sqlite_strict: false,
        sqlite_without_rowid: false,
        sqlite_inline_desc_pk: None,
        sqlite_conflict_policies: Default::default(),
    })
}

/// Collect the physical columns of each named index in declaration order.
pub(crate) fn model_indexes(dialect: Dialect, table: &str, fields: &[FieldInfo]) -> Vec<IndexInfo> {
    let mut indexes: Vec<IndexInfo> = Vec::new();
    for field in fields.iter().filter(|field| !field.computed) {
        let Some(name) = field.index else { continue };
        let name = if name.is_empty() {
            format!("ix_{table}_{}", field.column_name)
        } else {
            name.to_owned()
        };
        if let Some(index) = indexes
            .iter_mut()
            .find(|index| constraint_names_equal(dialect, &index.name, &name))
        {
            index.columns.push(field.column_name.to_owned());
        } else {
            indexes.push(IndexInfo {
                name,
                columns: vec![field.column_name.to_owned()],
                unique: false,
                primary: false,
                native_terms: None,
                sqlite_terms: None,
                sqlite_key_collations: Vec::new(),
                index_type: None,
            });
        }
    }
    indexes
}

fn constraint_names_equal(dialect: Dialect, left: &str, right: &str) -> bool {
    match dialect {
        Dialect::Postgres => left == right,
        Dialect::Sqlite | Dialect::Mysql => left.eq_ignore_ascii_case(right),
    }
}

/// Extract explicit ordered UNIQUE groups together with independent scalar
/// constraints. Share this representation between CREATE and migration plans.
#[allow(clippy::result_large_err)]
pub(crate) fn model_unique_constraints(
    dialect: Dialect,
    table_name: &str,
    fields: &[FieldInfo],
) -> Result<Vec<UniqueConstraintInfo>> {
    let groups = sqlmodel_core::unique_groups(fields)?;
    let mut constraints: Vec<_> = fields
        .iter()
        .filter(|field| !field.computed && field.unique && !field.primary_key)
        .map(|field| UniqueConstraintInfo {
            postgres: None,
            sqlite_key_collations: Vec::new(),
            name: Some(format!("uk_{table_name}_{}", field.column_name)),
            columns: vec![field.column_name.to_owned()],
        })
        .collect();
    for group in groups {
        let mut columns = Vec::with_capacity(group.fields.len());
        for field in group.fields {
            if fields
                .iter()
                .filter(|candidate| {
                    !candidate.computed
                        && constraint_names_equal(dialect, candidate.column_name, field.column_name)
                })
                .count()
                != 1
            {
                return Err(Error::Custom(format!(
                    "UNIQUE group {:?} has an ambiguous physical column {:?} for {dialect:?}",
                    group.name, field.column_name
                )));
            }
            if columns
                .iter()
                .any(|column: &String| constraint_names_equal(dialect, column, field.column_name))
            {
                return Err(Error::Custom(format!(
                    "UNIQUE group {:?} has duplicate columns for {dialect:?}",
                    group.name
                )));
            }
            columns.push(field.column_name.to_owned());
        }
        constraints.push(UniqueConstraintInfo {
            postgres: None,
            sqlite_key_collations: Vec::new(),
            name: Some(group.name.to_owned()),
            columns,
        });
    }
    let indexes = model_indexes(dialect, table_name, fields);
    for (index, constraint) in constraints.iter().enumerate() {
        let name = constraint.name.as_deref().unwrap_or_default();
        if constraints[..index].iter().any(|previous| {
            previous
                .name
                .as_deref()
                .is_some_and(|previous| constraint_names_equal(dialect, previous, name))
        }) || indexes
            .iter()
            .any(|index| constraint_names_equal(dialect, &index.name, name))
        {
            return Err(Error::Custom(format!(
                "duplicate constraint or index name {name:?} on model table {table_name}"
            )));
        }
    }
    Ok(constraints)
}

/// A reused group name must describe the same complete physical constraint.
/// In particular, an embedded joined parent cannot contribute half of a
/// child's UNIQUE key, and an STI child cannot silently shorten a base key.
#[allow(clippy::result_large_err)]
pub(crate) fn validate_inherited_unique_groups<M: Model>(dialect: Dialect) -> Result<()> {
    let inheritance = M::inheritance();
    let Some(parent_table) = inheritance.parent else {
        return Ok(());
    };
    let shared_table = inheritance.strategy == InheritanceStrategy::None
        && inheritance.discriminator_value.is_some();
    if !shared_table && inheritance.strategy != InheritanceStrategy::Joined {
        return Ok(());
    }
    let fields = M::fields();
    let physical_table = if shared_table {
        parent_table
    } else {
        M::TABLE_NAME
    };
    let child = model_unique_constraints(dialect, physical_table, fields)?;
    let parent_fields = inheritance
        .parent_fields_fn
        .map_or(&[][..], |fields| fields());
    let parent = model_unique_constraints(dialect, parent_table, parent_fields)?;
    for group in sqlmodel_core::unique_groups(fields)? {
        let current = child
            .iter()
            .find(|constraint| constraint.name.as_deref() == Some(group.name))
            .expect("validated unique group is present");
        if let Some(previous) = parent.iter().find(|constraint| {
            constraint
                .name
                .as_deref()
                .is_some_and(|name| constraint_names_equal(dialect, name, group.name))
        }) && (current.name != previous.name || current.columns != previous.columns)
        {
            return Err(Error::Custom(format!(
                "UNIQUE group {:?} on {} does not match its inherited complete constraint",
                group.name,
                M::TABLE_NAME
            )));
        }
        if shared_table {
            let parent_foreign_keys = model_foreign_keys(dialect, parent_table, parent_fields)?;
            if parent_foreign_keys.iter().any(|key| {
                key.name
                    .as_deref()
                    .is_some_and(|name| constraint_names_equal(dialect, name, group.name))
            }) || parent_fields.iter().any(|field| {
                !field.computed
                    && field
                        .index
                        .is_some_and(|name| constraint_names_equal(dialect, name, group.name))
            }) {
                return Err(Error::Custom(format!(
                    "UNIQUE group {:?} collides with an inherited constraint or index on {parent_table}",
                    group.name
                )));
            }
        }
    }
    Ok(())
}

/// Resolve validated model groups in the dialect's identifier domain. Keep this
/// shared by direct CREATE and expected schemas so they cannot disagree about
/// whether annotated columns form one constraint or several independent ones.
#[allow(clippy::result_large_err)]
pub(crate) fn model_foreign_keys(
    dialect: Dialect,
    table_name: &str,
    fields: &[FieldInfo],
) -> Result<Vec<ForeignKeyInfo>> {
    let groups = sqlmodel_core::foreign_key_groups(fields)?;
    let same_name = |left: &str, right: &str| match dialect {
        Dialect::Postgres => left == right,
        Dialect::Sqlite | Dialect::Mysql => left.eq_ignore_ascii_case(right),
    };
    let mut names: Vec<String> = model_unique_constraints(dialect, table_name, fields)?
        .into_iter()
        .filter_map(|constraint| constraint.name)
        .collect();
    let mut result = Vec::new();
    for group in groups {
        let Some(first) = group.fields.first() else {
            return Err(Error::Custom("foreign-key group has no members".into()));
        };
        let name = group.name.map_or_else(
            || format!("fk_{table_name}_{}", first.column_name),
            str::to_owned,
        );
        // Core validation compares effective policies, so an omitted action and
        // explicit NO ACTION may coexist. Store one consistent spelling for all
        // members to keep every migration consumer's group contract identical.
        let on_delete = first.on_delete.map(|action| action.as_sql().to_owned());
        let on_update = first.on_update.map(|action| action.as_sql().to_owned());
        let deferrability = first.foreign_key_deferrability.unwrap_or_default();
        if names.iter().any(|previous| same_name(previous, &name)) {
            return Err(Error::Custom(format!(
                "duplicate constraint name {name:?} on model table {table_name}"
            )));
        }
        names.push(name.clone());
        let start = result.len();
        for field in group.fields {
            let reference = field.foreign_key.ok_or_else(|| {
                Error::Custom(format!(
                    "foreign-key group {name:?} has a member without a target"
                ))
            })?;
            let (target, column) = parse_fk_reference(reference, dialect).ok_or_else(|| {
                Error::Custom(format!(
                    "invalid foreign-key reference {reference:?} in group {name:?} for {dialect:?}"
                ))
            })?;
            let target = crate::introspect::resolve_table_reference(&target, table_name, dialect);
            if result[start..].iter().any(|previous: &ForeignKeyInfo| {
                !same_name(&previous.foreign_table, &target)
                    || same_name(&previous.column, field.column_name)
                    || same_name(&previous.foreign_column, &column)
            }) {
                return Err(Error::Custom(format!(
                    "foreign-key group {name:?} has duplicate columns or incompatible targets"
                )));
            }
            result.push(ForeignKeyInfo {
                postgres: None,
                name: Some(name.clone()),
                column: field.column_name.to_owned(),
                foreign_table: target,
                foreign_column: column,
                on_delete: on_delete.clone(),
                on_update: on_update.clone(),
                deferrability,
            });
        }
    }
    Ok(result)
}

/// Parse a foreign key reference string (e.g., "users.id") into (table, column).
pub(crate) fn parse_fk_reference(reference: &str, dialect: Dialect) -> Option<(String, String)> {
    let mut parts = crate::introspect::identifier_parts(reference, dialect)?;
    let max = if dialect == Dialect::Sqlite { 2 } else { 3 };
    if !(2..=max).contains(&parts.len()) {
        return None;
    }
    let column = parts.pop()?;
    let table = if dialect == Dialect::Sqlite {
        parts.pop()?
    } else {
        crate::introspect::encode_identifier_parts(&parts, dialect)
    };
    Some((table, column))
}

// ============================================================================
// Schema Aggregation
// ============================================================================

/// Build a DatabaseSchema from a single Model.
///
/// # Example
///
/// ```ignore
/// let schema = expected_schema::<Hero>(Dialect::Sqlite);
/// ```
pub fn expected_schema<M: Model>(dialect: Dialect) -> DatabaseSchema {
    let mut schema = DatabaseSchema::new(dialect);
    let table_info = table_schema_from_model::<M>(dialect);
    schema.tables.insert(table_info.name.clone(), table_info);
    schema
}

/// Trait for tuples of Models to aggregate their schemas.
///
/// This allows building a complete expected schema from multiple models.
pub trait ModelTuple {
    /// Get all table schemas from this tuple of models, typed for `dialect`.
    fn all_table_schemas(dialect: Dialect) -> Vec<TableInfo>;

    /// Build a complete database schema from all models in this tuple.
    fn database_schema(dialect: Dialect) -> DatabaseSchema {
        let mut schema = DatabaseSchema::new(dialect);
        for table in Self::all_table_schemas(dialect) {
            schema.tables.insert(table.name.clone(), table);
        }
        schema
    }
}

// Implement for single model
impl<A: Model> ModelTuple for (A,) {
    fn all_table_schemas(dialect: Dialect) -> Vec<TableInfo> {
        vec![table_schema_from_model::<A>(dialect)]
    }
}

// Implement for 2-tuple
impl<A: Model, B: Model> ModelTuple for (A, B) {
    fn all_table_schemas(dialect: Dialect) -> Vec<TableInfo> {
        vec![
            table_schema_from_model::<A>(dialect),
            table_schema_from_model::<B>(dialect),
        ]
    }
}

// Implement for 3-tuple
impl<A: Model, B: Model, C: Model> ModelTuple for (A, B, C) {
    fn all_table_schemas(dialect: Dialect) -> Vec<TableInfo> {
        vec![
            table_schema_from_model::<A>(dialect),
            table_schema_from_model::<B>(dialect),
            table_schema_from_model::<C>(dialect),
        ]
    }
}

// Implement for 4-tuple
impl<A: Model, B: Model, C: Model, D: Model> ModelTuple for (A, B, C, D) {
    fn all_table_schemas(dialect: Dialect) -> Vec<TableInfo> {
        vec![
            table_schema_from_model::<A>(dialect),
            table_schema_from_model::<B>(dialect),
            table_schema_from_model::<C>(dialect),
            table_schema_from_model::<D>(dialect),
        ]
    }
}

// Implement for 5-tuple
impl<A: Model, B: Model, C: Model, D: Model, E: Model> ModelTuple for (A, B, C, D, E) {
    fn all_table_schemas(dialect: Dialect) -> Vec<TableInfo> {
        vec![
            table_schema_from_model::<A>(dialect),
            table_schema_from_model::<B>(dialect),
            table_schema_from_model::<C>(dialect),
            table_schema_from_model::<D>(dialect),
            table_schema_from_model::<E>(dialect),
        ]
    }
}

// Implement for 6-tuple
impl<A: Model, B: Model, C: Model, D: Model, E: Model, F: Model> ModelTuple for (A, B, C, D, E, F) {
    fn all_table_schemas(dialect: Dialect) -> Vec<TableInfo> {
        vec![
            table_schema_from_model::<A>(dialect),
            table_schema_from_model::<B>(dialect),
            table_schema_from_model::<C>(dialect),
            table_schema_from_model::<D>(dialect),
            table_schema_from_model::<E>(dialect),
            table_schema_from_model::<F>(dialect),
        ]
    }
}

// Implement for 7-tuple
impl<A: Model, B: Model, C: Model, D: Model, E: Model, F: Model, G: Model> ModelTuple
    for (A, B, C, D, E, F, G)
{
    fn all_table_schemas(dialect: Dialect) -> Vec<TableInfo> {
        vec![
            table_schema_from_model::<A>(dialect),
            table_schema_from_model::<B>(dialect),
            table_schema_from_model::<C>(dialect),
            table_schema_from_model::<D>(dialect),
            table_schema_from_model::<E>(dialect),
            table_schema_from_model::<F>(dialect),
            table_schema_from_model::<G>(dialect),
        ]
    }
}

// Implement for 8-tuple
impl<A: Model, B: Model, C: Model, D: Model, E: Model, F: Model, G: Model, H: Model> ModelTuple
    for (A, B, C, D, E, F, G, H)
{
    fn all_table_schemas(dialect: Dialect) -> Vec<TableInfo> {
        vec![
            table_schema_from_model::<A>(dialect),
            table_schema_from_model::<B>(dialect),
            table_schema_from_model::<C>(dialect),
            table_schema_from_model::<D>(dialect),
            table_schema_from_model::<E>(dialect),
            table_schema_from_model::<F>(dialect),
            table_schema_from_model::<G>(dialect),
            table_schema_from_model::<H>(dialect),
        ]
    }
}

// ============================================================================
// Type Normalization
// ============================================================================

/// Normalize a SQL type for comparison across dialects.
///
/// This handles common type aliases and dialect-specific variations
/// to enable meaningful comparison between expected and actual schemas.
pub fn normalize_sql_type(sql_type: &str, dialect: Dialect) -> String {
    let upper = sql_type.to_uppercase();

    match dialect {
        Dialect::Sqlite => {
            // SQLite type affinity normalization
            if upper.contains("INT") {
                "INTEGER".to_string()
            } else if upper.contains("CHAR") || upper.contains("TEXT") || upper.contains("CLOB") {
                "TEXT".to_string()
            } else if upper.contains("REAL") || upper.contains("FLOAT") || upper.contains("DOUB") {
                "REAL".to_string()
            } else if upper.contains("BLOB") || upper.is_empty() {
                "BLOB".to_string()
            } else {
                // Numeric affinity for anything else
                upper
            }
        }
        Dialect::Postgres => normalize_postgres_type(sql_type, &upper),
        Dialect::Mysql => {
            // MySQL type normalizations
            match upper.as_str() {
                "INTEGER" => "INT".to_string(),
                "BOOL" | "BOOLEAN" => "TINYINT".to_string(),
                _ => upper,
            }
        }
    }
}

/// Canonical form shared by schema consumers and migration comparisons.
pub(crate) fn normalize_postgres_type(sql_type: &str, upper: &str) -> String {
    // PostgreSQL stores one array type per element, independent of declared dimensions.
    let mut element = if sql_type.contains('"') {
        sql_type.trim()
    } else {
        upper.trim()
    };
    let mut array_suffix = "";
    while let Some((base, bound)) = element.strip_suffix(']').and_then(|s| s.rsplit_once('[')) {
        if !bound.trim().bytes().all(|b| b.is_ascii_digit()) {
            break;
        }
        element = base.trim_end();
        array_suffix = "[]";
    }
    if element.contains('"') {
        return format!("{element}{array_suffix}");
    }
    let parts = crate::introspect::split_type_modifier(element);
    let name = parts.as_ref().map_or(element, |(base, _)| base.as_str());
    let canonical = match name {
        "INT" | "INT4" | "SERIAL" | "SERIAL4" => "INTEGER",
        "INT8" | "BIGSERIAL" | "SERIAL8" => "BIGINT",
        "INT2" | "SMALLSERIAL" | "SERIAL2" => "SMALLINT",
        "FLOAT4" => "REAL",
        "FLOAT8" => "DOUBLE PRECISION",
        "BOOL" => "BOOLEAN",
        "CHARACTER VARYING" => "VARCHAR",
        "CHARACTER" => "CHAR",
        "BPCHAR" if parts.is_some() => "CHAR",
        "DECIMAL" => "NUMERIC",
        "BIT VARYING" => "VARBIT",
        "TIMESTAMP WITHOUT TIME ZONE" => "TIMESTAMP",
        "TIMESTAMP WITH TIME ZONE" => "TIMESTAMPTZ",
        "TIME WITHOUT TIME ZONE" => "TIME",
        "TIME WITH TIME ZONE" => "TIMETZ",
        other => other,
    };
    let mut result = canonical.to_owned();
    if let Some((_, modifier)) = &parts {
        result.push('(');
        result.extend(modifier.chars().filter(|c| !c.is_whitespace()));
        if canonical == "NUMERIC" && !modifier.contains(',') {
            result.push_str(",0");
        }
        result.push(')');
    } else if matches!(canonical, "CHAR" | "BIT") {
        result.push_str("(1)");
    }
    result.push_str(array_suffix);
    result
}

// ============================================================================
// Unit Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use sqlmodel_core::{ReferentialAction, Row, SqlType, Value};

    #[derive(sqlmodel_macros::Model)]
    #[sqlmodel(table = "generated_invoices")]
    struct GeneratedInvoice {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(column = "units")]
        quantity: i64,
        unit_price: i64,
        code: String,
        #[sqlmodel(generated = "units * unit_price")]
        total: i64,
        #[sqlmodel(generated = "code")]
        copied_code: String,
        #[sqlmodel(computed)]
        display: String,
    }

    #[derive(sqlmodel_macros::Model)]
    #[sqlmodel(table = "generated_virtual")]
    struct VirtualInvoice {
        id: i64,
        units: i64,
        #[sqlmodel(generated = "units * 2", generated_storage = "virtual")]
        preview: i64,
    }

    #[test]
    fn model_generation_reaches_direct_and_migration_ddl_without_becoming_computed() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let table = GeneratedInvoice::try_table_schema(dialect).unwrap();
            assert_eq!(table.columns.len(), 6);
            assert!(table.column("total").unwrap().is_generated(dialect));
            assert!(!table.column("units").unwrap().is_generated(dialect));
            let direct = crate::create_table::<GeneratedInvoice>()
                .dialect(dialect)
                .build();
            let migration = crate::generator_for_dialect(dialect)
                .generate(&crate::diff::SchemaOperation::CreateTable(table))
                .join("\n");
            for sql in [direct, migration] {
                assert!(
                    sql.contains("GENERATED ALWAYS AS (units * unit_price) STORED"),
                    "{sql}"
                );
                assert!(sql.contains("GENERATED ALWAYS AS (code) STORED"), "{sql}");
                assert!(!sql.contains("display"), "{sql}");
            }
            // This is a syntax-generation assertion. Executing VIRTUAL on
            // PostgreSQL requires 18+, unlike the portable STORED default.
            let virtual_sql = crate::create_table::<VirtualInvoice>()
                .dialect(dialect)
                .build();
            assert!(
                virtual_sql.contains("GENERATED ALWAYS AS (units * 2) VIRTUAL"),
                "{virtual_sql}"
            );
            assert!(
                VirtualInvoice::table_schema(dialect)
                    .column("preview")
                    .unwrap()
                    .is_generated(dialect)
            );
        }
        let field = GeneratedInvoice::fields()
            .iter()
            .find(|field| field.column_name == "total")
            .unwrap();
        assert!(field.skip_insert && field.skip_update && !field.computed);
    }

    #[test]
    fn invalid_manual_generated_metadata_never_produces_an_expected_schema() {
        let source = FieldInfo::new("units", "units", SqlType::BigInt);
        let generated =
            FieldInfo::new("total", "total", SqlType::BigInt).generated_stored("units * 2");
        for invalid in [
            generated.clone().default("0"),
            generated.clone().computed(true),
            generated.primary_key(true),
        ] {
            for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
                assert!(
                    try_table_schema_from_fields(
                        dialect,
                        "bad",
                        &[source.clone(), invalid.clone()],
                        &[]
                    )
                    .is_err()
                );
            }
        }
    }

    #[test]
    fn generated_model_native_fixpoints_preserve_catalog_policies_and_real_changes() {
        use crate::diff::schema_diff;
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let expected = expected_schema::<GeneratedInvoice>(dialect);
            let mut current = expected.clone();
            for column in &mut current
                .tables
                .get_mut("generated_invoices")
                .unwrap()
                .columns
            {
                match dialect {
                    Dialect::Postgres => {
                        if let Some(native) = &mut column.postgres {
                            native.generation_only = false;
                            if let Some(generated) = &mut native.generated {
                                generated.expression = match column.name.as_str() {
                                    "total" => "(\"units\" * \"unit_price\")".into(),
                                    _ => "\"code\"".into(),
                                };
                            }
                            if matches!(column.name.as_str(), "code" | "copied_code") {
                                native.collation = Some("tenant.case_sensitive".into());
                            }
                            if column.name == "id" {
                                column.auto_increment = true;
                                native.identity = Some(crate::PostgresIdentityInfo {
                                    always: false,
                                    start: 1,
                                    increment: 1,
                                    minimum: 1,
                                    maximum: i64::MAX,
                                    cache: 1,
                                    cycle: false,
                                });
                            }
                        }
                    }
                    Dialect::Mysql => {
                        if let Some(native) = &mut column.mysql {
                            native.generation_only = false;
                            if native.generated.is_some() {
                                native.generated = Some(match column.name.as_str() {
                                    "total" => {
                                        "GENERATED ALWAYS AS ((`units` * `unit_price`)) STORED"
                                            .into()
                                    }
                                    _ => "GENERATED ALWAYS AS (`code`) STORED".into(),
                                });
                            }
                            if matches!(column.name.as_str(), "code" | "copied_code") {
                                native.character_set = Some("utf8mb4".into());
                                native.collation = Some("utf8mb4_bin".into());
                                native.invisible = true;
                            }
                            if column.name == "id" {
                                column.auto_increment = true;
                            }
                        }
                    }
                    Dialect::Sqlite => unreachable!(),
                }
                if column.name == "copied_code" {
                    column.comment = Some("catalog-owned comment".into());
                }
            }
            assert!(schema_diff(&current, &expected).is_empty(), "{dialect:?}");
            if dialect == Dialect::Postgres {
                let mut serial = current.clone();
                let key = serial
                    .tables
                    .get_mut("generated_invoices")
                    .unwrap()
                    .columns
                    .iter_mut()
                    .find(|column| column.name == "id")
                    .unwrap();
                key.postgres.as_mut().unwrap().identity = None;
                key.default = Some("nextval('generated_invoices_id_seq'::regclass)".into());
                assert!(
                    schema_diff(&serial, &expected).is_empty(),
                    "portable generation intent must retain a serial allocator"
                );
            }

            // Removing generation must be detected, even though unrelated
            // native attributes remain catalog-owned. A native backend needs
            // an explicit migration for this change, not an empty fixpoint.
            let fields: Vec<_> = GeneratedInvoice::fields()
                .iter()
                .cloned()
                .map(|mut field| {
                    if field.column_name == "total" {
                        field.generated = None;
                        field.skip_insert = false;
                        field.skip_update = false;
                    }
                    field
                })
                .collect();
            let mut ordinary = DatabaseSchema::new(dialect);
            ordinary.tables.insert(
                "generated_invoices".into(),
                try_table_schema_from_fields(dialect, "generated_invoices", &fields, &["id"])
                    .unwrap(),
            );
            let removal = schema_diff(&current, &ordinary);
            assert!(
                !removal.is_empty(),
                "{dialect:?}: generation removal cannot be ignored"
            );
            assert!(
                crate::generator_for_dialect(dialect)
                    .generate_all(&removal.operations)
                    .iter()
                    .any(|sql| sql.contains("__sqlmodel_unsupported"))
            );

            let mut changed = expected.clone();
            let column = changed
                .tables
                .get_mut("generated_invoices")
                .unwrap()
                .columns
                .iter_mut()
                .find(|column| column.name == "copied_code")
                .unwrap();
            column.sql_type = "VARCHAR(40)".into();
            column.parsed_type = ParsedSqlType::parse(&column.sql_type);
            column.nullable = true;
            let changes = schema_diff(&current, &changed);
            assert!(!changes.is_empty(), "{dialect:?}");
            let generator = crate::generator_for_dialect(dialect);
            for sql in generator
                .generate_all(&changes.operations)
                .into_iter()
                .chain(generator.generate_rollback(&changes.operations))
            {
                assert!(!sql.contains("__sqlmodel_unsupported"), "{sql}");
            }

            let column = changed
                .tables
                .get_mut("generated_invoices")
                .unwrap()
                .columns
                .iter_mut()
                .find(|column| column.name == "total")
                .unwrap();
            match dialect {
                Dialect::Postgres => {
                    column
                        .postgres
                        .as_mut()
                        .unwrap()
                        .generated
                        .as_mut()
                        .unwrap()
                        .expression = "units + unit_price".into()
                }
                Dialect::Mysql => {
                    column.mysql.as_mut().unwrap().generated =
                        Some("GENERATED ALWAYS AS (units + unit_price) STORED".into())
                }
                Dialect::Sqlite => unreachable!(),
            }
            let changes = schema_diff(&current, &changed);
            assert!(
                generator
                    .generate_all(&changes.operations)
                    .iter()
                    .any(|sql| sql.contains("__sqlmodel_unsupported")),
                "a changed generation expression needs an explicit native migration"
            );

            // A full native policy still requests changes, unlike a model's
            // generation-only declaration. Do not silently retain a reset.
            let mut full = expected.clone();
            let column = full
                .tables
                .get_mut("generated_invoices")
                .unwrap()
                .columns
                .iter_mut()
                .find(|column| column.name == "copied_code")
                .unwrap();
            match dialect {
                Dialect::Postgres => column.postgres.as_mut().unwrap().generation_only = false,
                Dialect::Mysql => column.mysql.as_mut().unwrap().generation_only = false,
                Dialect::Sqlite => unreachable!(),
            }
            assert!(!schema_diff(&current, &full).is_empty());
        }
    }

    // Test model
    struct TestHero;

    impl Model for TestHero {
        const TABLE_NAME: &'static str = "heroes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt)
                    .nullable(true)
                    .primary_key(true)
                    .auto_increment(true),
                FieldInfo::new("name", "name", SqlType::Text)
                    .sql_type_override("VARCHAR(100)")
                    .unique(true),
                FieldInfo::new("age", "age", SqlType::Integer)
                    .nullable(true)
                    .index("idx_heroes_age"),
                FieldInfo::new("team_id", "team_id", SqlType::BigInt)
                    .nullable(true)
                    .foreign_key("teams.id")
                    .on_delete(ReferentialAction::Cascade),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestHero)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_model_schema_table_name() {
        let schema = TestHero::table_schema(Dialect::Sqlite);
        assert_eq!(schema.name, "heroes");
    }

    #[test]
    fn test_model_schema_columns() {
        let schema = TestHero::table_schema(Dialect::Sqlite);
        assert_eq!(schema.columns.len(), 4);

        let id_col = schema.column("id").unwrap();
        assert_eq!(id_col.sql_type, "INTEGER");
        assert_eq!(schema.sqlite_rowid_alias(), Some("id"));
        assert!(!schema.has_sqlite_autoincrement());
        assert!(id_col.primary_key);
        assert!(id_col.auto_increment);

        let name_col = schema.column("name").unwrap();
        assert_eq!(name_col.sql_type, "VARCHAR(100)");
        assert!(!name_col.nullable);
    }

    #[test]
    fn only_single_generated_sqlite_keys_get_the_rowid_type() {
        let generated = FieldInfo::new("id", "id", SqlType::BigInt)
            .primary_key(true)
            .auto_increment(true);
        let manual = FieldInfo::new("other", "other", SqlType::BigInt).primary_key(true);
        let composite = table_schema_from_fields(
            Dialect::Sqlite,
            "pairs",
            &[generated, manual.clone()],
            &["id", "other"],
        );
        assert!(composite.columns.iter().all(|col| col.sql_type == "BIGINT"));
        let manual_key = table_schema_from_fields(Dialect::Sqlite, "manual", &[manual], &["other"]);
        assert_eq!(manual_key.columns[0].sql_type, "BIGINT");
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            assert_eq!(
                TestHero::table_schema(dialect)
                    .column("id")
                    .unwrap()
                    .sql_type,
                "BIGINT"
            );
        }
    }

    #[test]
    fn test_model_schema_primary_key() {
        let schema = TestHero::table_schema(Dialect::Sqlite);
        assert_eq!(schema.primary_key, vec!["id"]);
    }

    #[test]
    fn test_model_schema_foreign_keys() {
        let schema = TestHero::table_schema(Dialect::Sqlite);
        assert_eq!(schema.foreign_keys.len(), 1);

        let fk = &schema.foreign_keys[0];
        assert_eq!(fk.column, "team_id");
        assert_eq!(fk.foreign_table, "teams");
        assert_eq!(fk.foreign_column, "id");
        assert_eq!(fk.on_delete, Some("CASCADE".to_string()));
    }

    #[test]
    fn unique_group_migrations_retain_named_tuples_and_independent_scalar_rules() {
        let fields = [
            FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
            FieldInfo::new("tenant", "tenant_ref", SqlType::BigInt).unique_group("uq_tenant_code"),
            FieldInfo::new("external", "external_id", SqlType::BigInt).unique(true),
            FieldInfo::new("code", "member_code", SqlType::BigInt).unique_group("uq_tenant_code"),
        ];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let table = try_table_schema_from_fields(dialect, "members", &fields, &["id"])
                .expect("valid complete unique tuple");
            assert_eq!(table.unique_constraints.len(), 2);
            assert_eq!(
                table.unique_constraints[0].name.as_deref(),
                Some("uk_members_external_id")
            );
            assert_eq!(table.unique_constraints[0].columns, ["external_id"]);
            assert_eq!(
                table.unique_constraints[1].name.as_deref(),
                Some("uq_tenant_code")
            );
            assert_eq!(
                table.unique_constraints[1].columns,
                ["tenant_ref", "member_code"]
            );
            let mut desired = DatabaseSchema::new(dialect);
            desired.tables.insert("members".into(), table);
            let mut current = desired.clone();
            current
                .tables
                .get_mut("members")
                .unwrap()
                .unique_constraints
                .pop();
            let changes = crate::diff::schema_diff(&current, &desired);
            assert!(matches!(changes.operations.as_slice(), [
                crate::diff::SchemaOperation::AddUnique { constraint, .. }
            ] if constraint.columns == ["tenant_ref", "member_code"]));
            let ddl = crate::generator_for_dialect(dialect);
            let q = |name| dialect.quote_identifier(name);
            let name = q("uq_tenant_code");
            let columns = format!("{}, {}", q("tenant_ref"), q("member_code"));
            let clause = match dialect {
                Dialect::Sqlite => format!(
                    "CREATE UNIQUE INDEX main.{name} ON {}({columns})",
                    q("members")
                ),
                _ => format!("CONSTRAINT {name} UNIQUE ({columns})"),
            };
            let up = ddl.generate_all(&changes.operations).join("\n");
            assert!(up.contains(&clause), "{up}");
            let removals = crate::diff::schema_diff(&desired, &current);
            let down = ddl.generate_rollback(&removals.operations).join("\n");
            assert!(down.contains(&clause), "{down}");
            let original = &desired.tables["members"];
            assert!(removals.operations.iter().all(|operation| match operation {
                crate::diff::SchemaOperation::DropUnique {
                    name, table_info, ..
                } =>
                    name == "uq_tenant_code"
                        && table_info.as_ref().is_some_and(|before| {
                            before
                                .unique_constraints
                                .iter()
                                .map(|key| (&key.name, &key.columns))
                                .eq(original
                                    .unique_constraints
                                    .iter()
                                    .map(|key| (&key.name, &key.columns)))
                        }),
                _ => false,
            }));
        }
    }

    #[test]
    fn grouped_uniques_reject_colliding_names_and_dialect_duplicate_columns() {
        let cases = [
            vec![
                FieldInfo::new("a", "a", SqlType::BigInt)
                    .unique(true)
                    .unique_group("uk_members_a"),
            ],
            vec![
                FieldInfo::new("a", "a", SqlType::BigInt).unique_group("fk_members_b"),
                FieldInfo::new("b", "b", SqlType::BigInt).foreign_key("parents.id"),
            ],
            vec![
                FieldInfo::new("a", "a", SqlType::BigInt).unique_group("named"),
                FieldInfo::new("b", "b", SqlType::BigInt).index("named"),
            ],
            vec![
                FieldInfo::new("a", "a", SqlType::BigInt).unique_group("named"),
                FieldInfo::new("b", "b", SqlType::BigInt)
                    .computed(true)
                    .unique_group("named"),
            ],
        ];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            for fields in &cases {
                assert!(
                    try_table_schema_from_fields(dialect, "members", fields, &[]).is_err(),
                    "{dialect:?}: {fields:?}"
                );
            }
        }
        let case_names = [
            FieldInfo::new("a", "a", SqlType::BigInt).unique_group("named"),
            FieldInfo::new("b", "b", SqlType::BigInt).unique_group("NAMED"),
        ];
        let case_columns = [
            FieldInfo::new("a", "code", SqlType::BigInt).unique_group("named"),
            FieldInfo::new("b", "CODE", SqlType::BigInt).unique_group("named"),
        ];
        for fields in [&case_names, &case_columns] {
            for dialect in [Dialect::Sqlite, Dialect::Mysql] {
                assert!(try_table_schema_from_fields(dialect, "members", fields, &[]).is_err());
            }
            assert!(
                try_table_schema_from_fields(Dialect::Postgres, "members", fields, &[]).is_ok()
            );
        }
    }

    #[derive(sqlmodel_macros::Model)]
    #[sqlmodel(table = "people", inheritance = "joined")]
    struct JoinedParent {
        #[sqlmodel(primary_key)]
        tenant: i64,
        #[sqlmodel(primary_key)]
        id: i64,
    }

    #[derive(sqlmodel_macros::Model)]
    #[sqlmodel(table = "tenant.staff", inherits = "JoinedParent")]
    struct JoinedChild {
        #[sqlmodel(parent)]
        parent: JoinedParent,
        // Deliberately use a different declaration order from the parent.
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(primary_key)]
        tenant: i64,
        #[sqlmodel(foreign_key = "reviewers.id", on_delete = "SET NULL")]
        reviewer: Option<i64>,
    }

    #[test]
    fn joined_schema_keeps_one_complete_parent_constraint_and_independent_references() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let table = JoinedChild::table_schema(dialect);
            assert_eq!(table.primary_key, ["id", "tenant"]);
            assert_eq!(table.foreign_keys.len(), 3);
            assert_eq!(table.foreign_keys[0].column, "reviewer");
            assert_eq!(table.foreign_keys[0].on_delete.as_deref(), Some("SET NULL"));
            let members = &table.foreign_keys[1..];
            assert_eq!(
                members
                    .iter()
                    .map(|fk| fk.column.as_str())
                    .collect::<Vec<_>>(),
                ["id", "tenant"]
            );
            let parent = if dialect == Dialect::Sqlite {
                "people"
            } else {
                "tenant.people"
            };
            for member in members {
                assert_eq!(member.name.as_deref(), Some("fk_tenant.staff_parent"));
                assert_eq!(member.foreign_table, parent);
                assert_eq!(member.foreign_column, member.column);
                assert_eq!(member.on_delete.as_deref(), Some("CASCADE"));
                assert!(member.on_update.is_none());
                assert_eq!(
                    member.deferrability,
                    sqlmodel_core::ForeignKeyDeferrability::NotDeferrable
                );
            }
            // A fresh migration and direct model DDL must both contain this
            // complete constraint, including native namespace qualification.
            let q = |name: &str| dialect.quote_identifier(name);
            let clause = format!(
                "CONSTRAINT {} FOREIGN KEY ({}, {}) REFERENCES {}({}, {}) ON DELETE CASCADE",
                q("fk_tenant.staff_parent"),
                q("id"),
                q("tenant"),
                crate::introspect::quote_table_reference(parent, dialect),
                q("id"),
                q("tenant")
            );
            let direct = crate::create_table::<JoinedChild>()
                .dialect(dialect)
                .build();
            assert!(direct.contains(&clause), "{direct}");
            let generated = crate::generator_for_dialect(dialect)
                .generate(&crate::diff::SchemaOperation::CreateTable(table))
                .join("\n");
            assert!(generated.contains(&clause), "{generated}");
            assert!(JoinedParent::table_schema(dialect).foreign_keys.is_empty());
        }
    }

    #[test]
    fn joined_schema_rejects_explicit_groups_colliding_with_the_parent_constraint() {
        struct JoinedNameCollision<const UPPERCASE: bool>;

        impl<const UPPERCASE: bool> Model for JoinedNameCollision<UPPERCASE> {
            const TABLE_NAME: &'static str = "staff";
            const PRIMARY_KEY: &'static [&'static str] = &["id", "tenant"];

            fn fields() -> &'static [FieldInfo] {
                static EXACT: &[FieldInfo] = &[
                    FieldInfo::new("id", "id", SqlType::BigInt)
                        .primary_key(true)
                        .foreign_key("reviewers.id")
                        .foreign_key_group("fk_staff_parent"),
                    FieldInfo::new("tenant", "tenant", SqlType::BigInt)
                        .primary_key(true)
                        .foreign_key("reviewers.tenant")
                        .foreign_key_group("fk_staff_parent"),
                ];
                static UPPER: &[FieldInfo] = &[
                    FieldInfo::new("id", "id", SqlType::BigInt)
                        .primary_key(true)
                        .foreign_key("reviewers.id")
                        .foreign_key_group("FK_STAFF_PARENT"),
                    FieldInfo::new("tenant", "tenant", SqlType::BigInt)
                        .primary_key(true)
                        .foreign_key("reviewers.tenant")
                        .foreign_key_group("FK_STAFF_PARENT"),
                ];
                if UPPERCASE { UPPER } else { EXACT }
            }

            fn inheritance() -> sqlmodel_core::InheritanceInfo {
                JoinedChild::inheritance()
            }

            fn to_row(&self) -> Vec<(&'static str, Value)> {
                vec![]
            }

            fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
                Ok(Self)
            }

            fn primary_key_value(&self) -> Vec<Value> {
                vec![]
            }

            fn is_new(&self) -> bool {
                true
            }
        }

        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let error = try_table_schema_from_model::<JoinedNameCollision<false>>(dialect)
                .expect_err("an explicit group must not absorb the implicit parent group");
            assert!(error.to_string().contains("duplicate constraint name"));
            assert!(error.to_string().contains("fk_staff_parent"));
        }
        for dialect in [Dialect::Sqlite, Dialect::Mysql] {
            assert!(JoinedNameCollision::<true>::try_table_schema(dialect).is_err());
        }
        let postgres = JoinedNameCollision::<true>::try_table_schema(Dialect::Postgres)
            .expect("quoted PostgreSQL constraint names are case-sensitive");
        assert_eq!(postgres.foreign_keys.len(), 4);
        assert_eq!(
            postgres.foreign_keys[0].name.as_deref(),
            Some("FK_STAFF_PARENT")
        );
        assert_eq!(
            postgres.foreign_keys[2].name.as_deref(),
            Some("fk_staff_parent")
        );
    }

    #[test]
    fn grouped_model_keys_preserve_order_and_independent_constraints() {
        let fields = [
            FieldInfo::new("parent", "parent_ref", SqlType::BigInt)
                .nullable(true)
                .foreign_key("parents.id")
                .foreign_key_group("child_parent")
                .on_delete(ReferentialAction::Cascade),
            FieldInfo::new("audit", "audit", SqlType::BigInt).foreign_key("audits.id"),
            FieldInfo::new("tenant", "tenant", SqlType::BigInt)
                .nullable(true)
                .foreign_key("parents.tenant")
                .foreign_key_group("child_parent")
                .on_delete(ReferentialAction::Cascade),
        ];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let schema = try_table_schema_from_fields(dialect, "children", &fields, &[])
                .expect("complete grouped model schema");
            let grouped: Vec<_> = schema
                .foreign_keys
                .iter()
                .filter(|key| key.name.as_deref() == Some("child_parent"))
                .collect();
            assert_eq!(grouped.len(), 2);
            assert_eq!(grouped[0].column, "parent_ref");
            assert_eq!(grouped[0].foreign_column, "id");
            assert_eq!(grouped[1].column, "tenant");
            assert_eq!(grouped[1].foreign_column, "tenant");
            assert!(grouped.iter().all(|key| {
                key.foreign_table == "parents" && key.on_delete.as_deref() == Some("CASCADE")
            }));
            assert!(schema.foreign_keys.iter().any(|key| {
                key.name.as_deref() == Some("fk_children_audit") && key.foreign_table == "audits"
            }));

            let mut current = DatabaseSchema::new(dialect);
            current.tables.insert(schema.name.clone(), schema);
            let mut target = current.clone();
            for key in &mut target.tables.get_mut("children").unwrap().foreign_keys {
                if key.name.as_deref() == Some("child_parent") {
                    key.on_delete = Some("SET NULL".into());
                }
            }
            let diff = crate::diff::schema_diff(&current, &target);
            assert!(diff.operations.iter().any(|operation| matches!(
                operation,
                crate::diff::SchemaOperation::SetCompositeForeignKey { members, .. }
                    if members.len() == 2
            )));
            let ddl = crate::generator_for_dialect(dialect);
            for (statements, action) in [
                (ddl.generate_all(&diff.operations), "SET NULL"),
                (ddl.generate_rollback(&diff.operations), "CASCADE"),
            ] {
                let sql = statements.join("\n");
                let q = |column| dialect.quote_identifier(column);
                assert!(
                    sql.contains(&format!(
                        "FOREIGN KEY ({}, {}) REFERENCES {}({}, {}) ON DELETE {action}",
                        q("parent_ref"),
                        q("tenant"),
                        q("parents"),
                        q("id"),
                        q("tenant"),
                    )),
                    "{sql}"
                );
            }
        }
    }

    #[test]
    fn invalid_grouped_metadata_never_returns_a_partial_schema() {
        let first = FieldInfo::new("a", "a", SqlType::BigInt)
            .foreign_key("parents.a")
            .foreign_key_group("grouped");
        let second = FieldInfo::new("b", "b", SqlType::BigInt)
            .foreign_key("parents.b")
            .foreign_key_group("grouped");
        let invalid_members = [
            second.clone().foreign_key("parents.a"),
            second.clone().foreign_key("others.b"),
            second.clone().on_delete(ReferentialAction::Cascade),
            second.clone().computed(true),
            second.foreign_key("parents."),
            FieldInfo::new("b", "b", SqlType::BigInt).foreign_key_group("grouped"),
        ];
        for member in invalid_members {
            let fields = [first.clone(), member];
            for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
                assert!(try_table_schema_from_fields(dialect, "children", &fields, &[]).is_err());
            }
        }
        let collision = [
            first.clone().foreign_key_group("fk_children_b"),
            FieldInfo::new("b", "b", SqlType::BigInt).foreign_key("parents.b"),
        ];
        let unique_collision = [
            first.foreign_key_group("uk_children_b"),
            FieldInfo::new("b", "b", SqlType::BigInt).unique(true),
        ];
        for fields in [collision, unique_collision] {
            assert!(
                try_table_schema_from_fields(Dialect::Sqlite, "children", &fields, &[]).is_err()
            );
            assert!(
                std::panic::catch_unwind(|| {
                    table_schema_from_fields(Dialect::Sqlite, "children", &fields, &[])
                })
                .is_err()
            );
        }
    }

    #[test]
    fn grouped_expected_keys_resolve_namespaces_and_quoted_column_names() {
        let native = [
            FieldInfo::new("a", "a", SqlType::BigInt)
                .foreign_key("catalog.parents.a")
                .foreign_key_group("scoped"),
            FieldInfo::new("b", "b", SqlType::BigInt)
                .foreign_key("catalog.parents.b")
                .foreign_key_group("scoped"),
        ];
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let schema = try_table_schema_from_fields(dialect, "catalog.children", &native, &[])
                .expect("native qualified group");
            assert!(
                schema
                    .foreign_keys
                    .iter()
                    .all(|key| key.foreign_table == "catalog.parents")
            );
        }
        assert!(try_table_schema_from_fields(Dialect::Sqlite, "children", &native, &[]).is_err());

        let quoted = [
            FieldInfo::new("a", "a", SqlType::BigInt)
                .foreign_key("\"parent.with.dot\".\"a.with.dot\"")
                .foreign_key_group("quoted"),
            FieldInfo::new("b", "b", SqlType::BigInt)
                .foreign_key("\"parent.with.dot\".\"b.with.dot\"")
                .foreign_key_group("quoted"),
        ];
        let schema = try_table_schema_from_fields(Dialect::Sqlite, "children", &quoted, &[])
            .expect("quoted group");
        assert_eq!(schema.foreign_keys[0].foreign_column, "a.with.dot");
        assert_eq!(schema.foreign_keys[1].foreign_column, "b.with.dot");
        let sql = crate::generator_for_dialect(Dialect::Sqlite)
            .generate(&crate::diff::SchemaOperation::CreateTable(schema))
            .join("\n");
        assert!(
            sql.contains("REFERENCES \"parent.with.dot\"(\"a.with.dot\", \"b.with.dot\")"),
            "{sql}"
        );
    }

    #[test]
    fn grouped_effective_default_actions_have_consistent_schema_metadata() {
        let fields = [
            FieldInfo::new("a", "a", SqlType::BigInt)
                .foreign_key("parents.a")
                .foreign_key_group("grouped"),
            FieldInfo::new("b", "b", SqlType::BigInt)
                .foreign_key("parents.b")
                .foreign_key_group("grouped")
                .on_delete(ReferentialAction::NoAction)
                .on_update(ReferentialAction::NoAction),
        ];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let schema = try_table_schema_from_fields(dialect, "children", &fields, &[])
                .expect("equivalent default group actions");
            assert_eq!(
                schema.foreign_keys[0].on_delete,
                schema.foreign_keys[1].on_delete
            );
            assert_eq!(
                schema.foreign_keys[0].on_update,
                schema.foreign_keys[1].on_update
            );
            let sql = crate::generator_for_dialect(dialect)
                .generate(&crate::diff::SchemaOperation::CreateTable(schema))
                .join("\n");
            assert!(sql.starts_with("CREATE TABLE"), "{sql}");
            assert_eq!(sql.matches("FOREIGN KEY").count(), 1);
        }
    }

    #[test]
    fn test_model_schema_unique_constraints() {
        let schema = TestHero::table_schema(Dialect::Sqlite);
        assert_eq!(schema.unique_constraints.len(), 1);

        let uk = &schema.unique_constraints[0];
        assert_eq!(uk.columns, vec!["name"]);
    }

    #[test]
    fn test_model_schema_indexes() {
        let schema = TestHero::table_schema(Dialect::Sqlite);
        assert_eq!(schema.indexes.len(), 1);

        let idx = &schema.indexes[0];
        assert_eq!(idx.name, "idx_heroes_age");
        assert_eq!(idx.columns, vec!["age"]);
        assert!(!idx.unique);
    }

    #[test]
    fn test_expected_schema() {
        let schema = expected_schema::<TestHero>(Dialect::Sqlite);
        assert_eq!(schema.dialect, Dialect::Sqlite);
        assert!(schema.table("heroes").is_some());
    }

    #[test]
    fn test_model_tuple_two() {
        struct TestTeam;

        impl Model for TestTeam {
            const TABLE_NAME: &'static str = "teams";
            const PRIMARY_KEY: &'static [&'static str] = &["id"];

            fn fields() -> &'static [FieldInfo] {
                static FIELDS: &[FieldInfo] = &[FieldInfo::new("id", "id", SqlType::BigInt)
                    .nullable(true)
                    .primary_key(true)
                    .auto_increment(true)];
                FIELDS
            }

            fn to_row(&self) -> Vec<(&'static str, Value)> {
                vec![]
            }

            fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
                Ok(TestTeam)
            }

            fn primary_key_value(&self) -> Vec<Value> {
                vec![]
            }

            fn is_new(&self) -> bool {
                true
            }
        }

        let schema = <(TestHero, TestTeam)>::database_schema(Dialect::Postgres);
        assert_eq!(schema.tables.len(), 2);
        assert!(schema.table("heroes").is_some());
        assert!(schema.table("teams").is_some());
    }

    #[test]
    fn test_normalize_sql_type_sqlite() {
        assert_eq!(normalize_sql_type("INTEGER", Dialect::Sqlite), "INTEGER");
        assert_eq!(normalize_sql_type("INT", Dialect::Sqlite), "INTEGER");
        assert_eq!(normalize_sql_type("BIGINT", Dialect::Sqlite), "INTEGER");
        assert_eq!(normalize_sql_type("VARCHAR(100)", Dialect::Sqlite), "TEXT");
        assert_eq!(normalize_sql_type("TEXT", Dialect::Sqlite), "TEXT");
        assert_eq!(normalize_sql_type("REAL", Dialect::Sqlite), "REAL");
        assert_eq!(normalize_sql_type("FLOAT", Dialect::Sqlite), "REAL");
    }

    #[test]
    fn test_normalize_sql_type_postgres() {
        assert_eq!(normalize_sql_type("INT", Dialect::Postgres), "INTEGER");
        assert_eq!(normalize_sql_type("INT4", Dialect::Postgres), "INTEGER");
        assert_eq!(normalize_sql_type("INT8", Dialect::Postgres), "BIGINT");
        assert_eq!(
            normalize_sql_type("FLOAT8", Dialect::Postgres),
            "DOUBLE PRECISION"
        );
        assert_eq!(normalize_sql_type("BOOL", Dialect::Postgres), "BOOLEAN");
        assert_eq!(normalize_sql_type("SERIAL", Dialect::Postgres), "INTEGER");
        for (reported, declared) in [
            ("int4[]", "INTEGER[]"),
            ("float8[][]", "DOUBLE PRECISION[]"),
            ("character varying(7)[]", "VARCHAR(7)[]"),
            ("numeric(12, 3)[]", "DECIMAL(12,3)[]"),
        ] {
            assert_eq!(
                normalize_sql_type(reported, Dialect::Postgres),
                normalize_sql_type(declared, Dialect::Postgres),
            );
        }
        assert_ne!(
            normalize_sql_type("varchar(7)[]", Dialect::Postgres),
            normalize_sql_type("varchar(8)[]", Dialect::Postgres),
        );
    }

    #[test]
    fn test_normalize_sql_type_mysql() {
        assert_eq!(normalize_sql_type("INTEGER", Dialect::Mysql), "INT");
        assert_eq!(normalize_sql_type("BOOLEAN", Dialect::Mysql), "TINYINT");
        assert_eq!(normalize_sql_type("BOOL", Dialect::Mysql), "TINYINT");
    }

    #[test]
    fn test_parse_fk_reference() {
        assert_eq!(
            parse_fk_reference("users.id", Dialect::Postgres),
            Some(("users".to_string(), "id".to_string()))
        );
        assert_eq!(
            parse_fk_reference("teams.team_id", Dialect::Postgres),
            Some(("teams".to_string(), "team_id".to_string()))
        );
        assert_eq!(parse_fk_reference("invalid", Dialect::Postgres), None);
        assert_eq!(parse_fk_reference("too.many.parts", Dialect::Sqlite), None);
        assert_eq!(
            parse_fk_reference("tenant.users.id", Dialect::Postgres),
            Some(("tenant.users".into(), "id".into()))
        );
        assert_eq!(
            parse_fk_reference("`tenant.db`.`user.table`.`user.id`", Dialect::Mysql),
            Some(("`tenant.db`.`user.table`".into(), "user.id".into()))
        );
    }
}
