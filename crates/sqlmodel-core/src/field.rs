//! Field and column definitions.

use crate::types::SqlType;

/// Referential action for foreign key constraints (ON DELETE / ON UPDATE).
///
/// These define what happens to referencing rows when the referenced row is
/// deleted or updated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReferentialAction {
    /// No action - raise error if any references exist.
    /// This is the default and most restrictive option.
    #[default]
    NoAction,
    /// Restrict - same as NO ACTION (alias for compatibility).
    Restrict,
    /// Cascade - automatically delete/update referencing rows.
    Cascade,
    /// Set null - set referencing columns to NULL.
    SetNull,
    /// Set default - set referencing columns to their default values.
    SetDefault,
}

impl ReferentialAction {
    /// Get the SQL representation of this action.
    #[must_use]
    pub const fn as_sql(&self) -> &'static str {
        match self {
            ReferentialAction::NoAction => "NO ACTION",
            ReferentialAction::Restrict => "RESTRICT",
            ReferentialAction::Cascade => "CASCADE",
            ReferentialAction::SetNull => "SET NULL",
            ReferentialAction::SetDefault => "SET DEFAULT",
        }
    }

    /// Parse a referential action from a string (case-insensitive).
    ///
    /// Returns `None` if the string is not a recognized action.
    #[must_use]
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_uppercase().as_str() {
            "NO ACTION" | "NOACTION" | "NO_ACTION" => Some(ReferentialAction::NoAction),
            "RESTRICT" => Some(ReferentialAction::Restrict),
            "CASCADE" => Some(ReferentialAction::Cascade),
            "SET NULL" | "SETNULL" | "SET_NULL" => Some(ReferentialAction::SetNull),
            "SET DEFAULT" | "SETDEFAULT" | "SET_DEFAULT" => Some(ReferentialAction::SetDefault),
            _ => None,
        }
    }
}

/// When a foreign-key constraint checks referential integrity.
///
/// PostgreSQL can switch a deferrable constraint with `SET CONSTRAINTS`.
/// SQLite uses the declared initial mode unless all constraints are deferred
/// with `PRAGMA defer_foreign_keys`. MySQL supports only [`Self::NotDeferrable`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ForeignKeyDeferrability {
    /// Check each statement; the constraint cannot be deferred individually.
    #[default]
    NotDeferrable,
    /// Start with immediate checking, but permit individual deferral on PostgreSQL.
    InitiallyImmediate,
    /// Check when the transaction commits unless explicitly made immediate.
    InitiallyDeferred,
}

impl ForeignKeyDeferrability {
    /// SQL declaration for this checking policy.
    #[must_use]
    pub const fn as_sql(self) -> &'static str {
        match self {
            Self::NotDeferrable => "NOT DEFERRABLE",
            Self::InitiallyImmediate => "DEFERRABLE INITIALLY IMMEDIATE",
            Self::InitiallyDeferred => "DEFERRABLE INITIALLY DEFERRED",
        }
    }
}

/// The ordered column pairs belonging to one foreign-key constraint.
///
/// Names and references retain their declared spelling; consumers that render
/// SQL resolve and quote them for their dialect. An unnamed group always
/// contains exactly one field and represents an independent scalar constraint.
#[derive(Debug)]
pub struct ForeignKeyGroup<'a> {
    /// Explicit constraint name, or `None` for an ordinary scalar foreign key.
    pub name: Option<&'static str>,
    /// Local members, in model field declaration order.
    pub fields: Vec<&'a FieldInfo>,
    /// Referenced table, including any declared namespace or identifier quotes.
    pub foreign_table: &'static str,
    /// Referenced columns paired with `fields`, in the same order.
    pub foreign_columns: Vec<&'static str>,
}

/// Collect complete foreign-key constraints without splitting composite keys.
///
/// Groups appear at their first member's position and keep member declaration
/// order. A group is rejected when its members disagree about the target table,
/// actions or checking policy, repeat a column, or describe a nonstored field.
/// Ungrouped computed fields remain serialization-only and are ignored.
#[allow(clippy::result_large_err)]
pub fn foreign_key_groups(fields: &[FieldInfo]) -> crate::Result<Vec<ForeignKeyGroup<'_>>> {
    let mut groups: Vec<ForeignKeyGroup<'_>> = Vec::new();
    let mut named = std::collections::HashMap::new();
    for field in fields {
        if let Some(name) = field.foreign_key_group {
            if !valid_constraint_group_name(name) {
                return Err(crate::Error::Custom(format!(
                    "invalid foreign-key group name `{name}`: use a letter or underscore followed by letters, digits or underscores"
                )));
            }
            if field.computed || field.foreign_key.is_none() {
                return Err(crate::Error::Custom(format!(
                    "foreign-key group `{name}` requires a foreign key on stored column `{}`",
                    field.column_name
                )));
            }
        }
        if field.computed {
            continue;
        }
        let Some(reference) = field.foreign_key else {
            continue;
        };
        let (table, column) = split_foreign_key_reference(reference).ok_or_else(|| {
            crate::Error::Custom(format!(
                "invalid foreign-key reference `{reference}` on column `{}`",
                field.column_name
            ))
        })?;
        let existing = field
            .foreign_key_group
            .and_then(|name| named.get(name).copied());
        if let Some(index) = existing {
            let group: &mut ForeignKeyGroup<'_> = &mut groups[index];
            let first = group.fields[0];
            let name = field.foreign_key_group.unwrap_or_default();
            if group.foreign_table != table {
                return Err(crate::Error::Custom(format!(
                    "foreign-key group `{name}` references different tables"
                )));
            }
            if group
                .fields
                .iter()
                .any(|member| member.column_name == field.column_name)
                || group.foreign_columns.contains(&column)
            {
                return Err(crate::Error::Custom(format!(
                    "foreign-key group `{name}` repeats a local or referenced column"
                )));
            }
            if first.on_delete.unwrap_or_default() != field.on_delete.unwrap_or_default()
                || first.on_update.unwrap_or_default() != field.on_update.unwrap_or_default()
                || first.foreign_key_deferrability.unwrap_or_default()
                    != field.foreign_key_deferrability.unwrap_or_default()
            {
                return Err(crate::Error::Custom(format!(
                    "foreign-key group `{name}` has inconsistent referential actions or checking policies"
                )));
            }
            group.fields.push(field);
            group.foreign_columns.push(column);
        } else {
            if let Some(name) = field.foreign_key_group {
                named.insert(name, groups.len());
            }
            groups.push(ForeignKeyGroup {
                name: field.foreign_key_group,
                fields: vec![field],
                foreign_table: table,
                foreign_columns: vec![column],
            });
        }
    }
    Ok(groups)
}

fn valid_constraint_group_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first == '_' || first.is_alphabetic())
        && chars.all(|character| character == '_' || character.is_alphanumeric())
}

/// One named table-level UNIQUE constraint, in model declaration order.
///
/// A column's independent [`FieldInfo::unique`] constraint is not included in
/// this collection. A field can participate in both constraints explicitly.
#[derive(Debug)]
pub struct UniqueGroup<'a> {
    /// The declared constraint name.
    pub name: &'static str,
    /// The complete ordered set of stored columns that must be unique together.
    pub fields: Vec<&'a FieldInfo>,
}

/// Collect explicitly named UNIQUE groups without making each member unique.
///
/// Groups retain their first member's position and their members' declaration
/// order. A named single-column group is valid. Computed members, duplicate
/// column mappings and invalid constraint names are rejected before schema or
/// conflict-target planning can silently use an incomplete key.
#[allow(clippy::result_large_err)]
pub fn unique_groups(fields: &[FieldInfo]) -> crate::Result<Vec<UniqueGroup<'_>>> {
    if !fields.iter().any(|field| field.unique_group.is_some()) {
        return Ok(Vec::new());
    }
    let mut columns = std::collections::HashMap::new();
    for field in fields.iter().filter(|field| !field.computed) {
        *columns.entry(field.column_name).or_insert(0_usize) += 1;
    }
    let mut groups: Vec<UniqueGroup<'_>> = Vec::new();
    let mut named = std::collections::HashMap::new();
    for field in fields {
        let Some(name) = field.unique_group else {
            continue;
        };
        if !valid_constraint_group_name(name) {
            return Err(crate::Error::Custom(format!(
                "invalid unique group name `{name}`: use a letter or underscore followed by letters, digits or underscores"
            )));
        }
        if field.computed {
            return Err(crate::Error::Custom(format!(
                "unique group `{name}` requires a stored column, but `{}` is computed",
                field.column_name
            )));
        }
        if columns.get(field.column_name) != Some(&1) {
            return Err(crate::Error::Custom(format!(
                "unique group `{name}` has an ambiguous repeated column `{}`",
                field.column_name
            )));
        }
        if let Some(&index) = named.get(name) {
            let group: &mut UniqueGroup<'_> = &mut groups[index];
            group.fields.push(field);
        } else {
            named.insert(name, groups.len());
            groups.push(UniqueGroup {
                name,
                fields: vec![field],
            });
        }
    }
    Ok(groups)
}

/// Keep dots inside quoted identifiers out of the table/column separator.
/// Dialect-specific decoding and namespace resolution belongs to the consumer.
/// Also used for the final relation component of qualified row-lock targets.
#[doc(hidden)]
pub fn split_foreign_key_reference(reference: &str) -> Option<(&str, &str)> {
    let reference = reference.trim();
    let bytes = reference.as_bytes();
    let mut cursor = 0;
    let mut last_separator = None;
    let mut component_start = 0;
    while cursor < bytes.len() {
        if bytes[cursor] == 0 {
            return None;
        }
        if matches!(bytes[cursor], b'"' | b'`' | b'[') {
            // A quote must enclose the whole identifier, not a suffix.
            if !reference[component_start..cursor].trim().is_empty() {
                return None;
            }
            let close = if bytes[cursor] == b'[' {
                b']'
            } else {
                bytes[cursor]
            };
            cursor += 1;
            let content_start = cursor;
            loop {
                let byte = *bytes.get(cursor)?;
                if byte == 0 {
                    return None;
                }
                if byte == close {
                    if bytes.get(cursor + 1) == Some(&close) {
                        cursor += 2;
                        continue;
                    }
                    if cursor == content_start {
                        return None;
                    }
                    cursor += 1;
                    break;
                }
                cursor += 1;
            }
            while bytes.get(cursor).is_some_and(u8::is_ascii_whitespace) {
                cursor += 1;
            }
            if cursor < bytes.len() && bytes[cursor] != b'.' {
                return None;
            }
            continue;
        }
        if bytes[cursor] == b'.' {
            if reference[component_start..cursor].trim().is_empty() {
                return None;
            }
            last_separator = Some(cursor);
            component_start = cursor + 1;
        }
        cursor += 1;
    }
    let separator = last_separator?;
    let table = reference[..separator].trim();
    let column = reference[separator + 1..].trim();
    (!column.is_empty()).then_some((table, column))
}

/// A database expression evaluated when its source columns change.
///
/// Generated columns remain readable model fields. Unlike Rust-only computed
/// fields, they participate in SELECTs and schema definitions, while INSERT
/// and UPDATE leave their values to the database. Expressions use physical
/// column names and the target database's SQL syntax.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GeneratedColumn {
    /// SQL expression, without the surrounding `GENERATED ALWAYS AS (...)`.
    pub expression: &'static str,
    /// STORED is supported by SQLite, PostgreSQL and MySQL/MariaDB. VIRTUAL
    /// requires PostgreSQL 18 or later when targeting PostgreSQL.
    pub stored: bool,
}

impl GeneratedColumn {
    /// Render the generation clause shared by SQLite, PostgreSQL and MySQL.
    /// The caller remains responsible for the server version and expression
    /// capabilities (PostgreSQL VIRTUAL requires version 18 or later).
    pub fn sql_clause(self) -> String {
        let storage = if self.stored { "STORED" } else { "VIRTUAL" };
        format!("GENERATED ALWAYS AS ({}) {storage}", self.expression)
    }
}

/// Validate database-generation metadata, including hand-written models.
#[allow(clippy::result_large_err)]
pub fn validate_generated_columns(fields: &[FieldInfo], primary_key: &[&str]) -> crate::Result<()> {
    for field in fields {
        let Some(generated) = field.generated else {
            continue;
        };
        if generated.expression.trim().is_empty()
            || generated.expression.contains('\0')
            || field.primary_key
            || primary_key.contains(&field.column_name)
            || field.auto_increment
            || field.default.is_some()
            || field.computed
            || !field.skip_insert
            || !field.skip_update
        {
            return Err(crate::Error::Custom(format!(
                "database-generated column '{}' needs a nonempty expression and protected INSERT/UPDATE metadata, without primary-key, default, auto-increment or Rust computed policies",
                field.column_name
            )));
        }
    }
    Ok(())
}

/// Validate generated columns and shared-table inheritance declarations.
/// A subtype that maps an inherited generated column must retain its complete
/// definition and write protection instead of silently treating it as writable.
#[allow(clippy::result_large_err)]
pub fn validate_model_generated_columns<M: crate::Model>() -> crate::Result<()> {
    validate_generated_columns(M::fields(), M::PRIMARY_KEY)?;
    let inheritance = M::inheritance();
    let parent_fields = inheritance.parent_fields_fn.map(|fields| fields());
    if let Some(fields) = parent_fields {
        let keys = if inheritance.strategy == InheritanceStrategy::Joined {
            M::PRIMARY_KEY
        } else {
            &[]
        };
        validate_generated_columns(fields, keys)?;
    }
    if M::fields()
        .iter()
        .chain(parent_fields.unwrap_or(&[]))
        .any(|field| {
            field.generated.is_some() && inheritance.discriminator_column == Some(field.column_name)
        })
    {
        return Err(crate::Error::Custom(
            "database-generated columns cannot be inheritance discriminators".into(),
        ));
    }
    if inheritance.strategy == InheritanceStrategy::None
        && inheritance.discriminator_value.is_some()
        && let Some(parent_fields) = parent_fields
    {
        for field in M::fields() {
            if let Some(parent) = parent_fields
                .iter()
                .find(|parent| parent.column_name == field.column_name && !parent.computed)
                && parent.generated != field.generated
                && (parent.generated.is_some() || field.generated.is_some())
            {
                return Err(crate::Error::Custom(format!(
                    "shared-table model {} changes inherited generated column '{}'; repeat its generated definition and storage policy",
                    M::TABLE_NAME,
                    field.column_name
                )));
            }
        }
    }
    Ok(())
}

/// Metadata about a model field/column.
#[derive(Debug, Clone)]
pub struct FieldInfo {
    /// Rust field name
    pub name: &'static str,
    /// Database column name (may differ from field name)
    pub column_name: &'static str,
    /// SQL type for this field
    pub sql_type: SqlType,
    /// Explicit SQL type override string (e.g., "VARCHAR(255)", "DECIMAL(10,2)")
    /// When set, this takes precedence over `sql_type` in DDL generation.
    pub sql_type_override: Option<&'static str>,
    /// Precision for DECIMAL/NUMERIC types (total digits)
    pub precision: Option<u8>,
    /// Scale for DECIMAL/NUMERIC types (digits after decimal point)
    pub scale: Option<u8>,
    /// Whether this field is nullable
    pub nullable: bool,
    /// Whether this is a primary key
    pub primary_key: bool,
    /// Whether this field auto-increments
    pub auto_increment: bool,
    /// Whether this field has a unique constraint
    pub unique: bool,
    /// Name of a table-level UNIQUE constraint containing this field.
    ///
    /// Fields sharing a name are unique as a complete tuple, in declaration
    /// order. This does not make any individual member unique; `unique` remains
    /// an independent scalar constraint when both are set.
    pub unique_group: Option<&'static str>,
    /// Default value expression (SQL)
    pub default: Option<&'static str>,
    /// Database-computed expression. This is a physical, readable column whose
    /// values cannot be supplied by INSERT, UPDATE or conflict assignments.
    pub generated: Option<GeneratedColumn>,
    /// Foreign key reference (table.column)
    pub foreign_key: Option<&'static str>,
    /// Name of the table-level foreign-key constraint containing this column.
    ///
    /// Fields with the same name form one ordered composite constraint. The
    /// order follows their declaration in [`Model::fields`](crate::Model::fields).
    /// Without a group, this field declares an independent scalar constraint.
    pub foreign_key_group: Option<&'static str>,
    /// Explicit checking policy for this field's foreign key.
    /// `None` uses the immediate default and distinguishes an unannotated
    /// inherited column from an explicitly requested policy override.
    pub foreign_key_deferrability: Option<ForeignKeyDeferrability>,
    /// Referential action for ON DELETE (only valid with foreign_key)
    pub on_delete: Option<ReferentialAction>,
    /// Referential action for ON UPDATE (only valid with foreign_key)
    pub on_update: Option<ReferentialAction>,
    /// Index name if indexed
    pub index: Option<&'static str>,
    /// Alias for both input and output (like serde rename).
    /// When set, this name is used instead of `name` for serialization/deserialization.
    pub alias: Option<&'static str>,
    /// Alias used only during deserialization/validation (input-only).
    /// Accepts this name as an alternative to `name` or `alias` during parsing.
    pub validation_alias: Option<&'static str>,
    /// Alias used only during serialization (output-only).
    /// Overrides `alias` when outputting the field name.
    pub serialization_alias: Option<&'static str>,
    /// Whether this is a computed field (not stored in database).
    /// Computed fields are excluded from database operations but included
    /// in serialization (model_dump) unless exclude_computed_fields is set.
    pub computed: bool,
    /// Whether to exclude this field from serialization (model_dump).
    /// When true, the field will never appear in serialized output.
    pub exclude: bool,
    /// Schema title for JSON Schema generation.
    /// Used as the "title" property in the generated JSON Schema.
    pub title: Option<&'static str>,
    /// Schema description for JSON Schema generation.
    /// Used as the "description" property in the generated JSON Schema.
    pub description: Option<&'static str>,
    /// Extra JSON Schema properties (as JSON string, merged into schema).
    /// The string should be valid JSON that will be merged into the field's schema.
    pub schema_extra: Option<&'static str>,
    /// JSON representation of the field's default value (for exclude_defaults).
    /// When set, model_dump with exclude_defaults=true will compare the current
    /// value against this and exclude the field if they match.
    pub default_json: Option<&'static str>,
    /// Whether this field has a default value (used for exclude_unset tracking).
    /// Fields with defaults can be distinguished from fields that were explicitly set.
    pub has_default: bool,
    /// Whether this field is constant (immutable after creation).
    /// Const fields cannot be modified after initial construction.
    /// This is enforced at validation/session level, not compile-time.
    pub const_field: bool,
    /// Never written by `insert!`, `InsertMany`, or a session flush INSERT:
    /// the database supplies the value (a `server_default`, a trigger, a
    /// generated column). Until 2026-09 the attribute parsed but did nothing.
    pub skip_insert: bool,
    /// Never written by `update!` or a session flush UPDATE (an immutable
    /// `created_at`, a database-maintained column).
    pub skip_update: bool,
    /// Additional SQL constraints for DDL generation (e.g., CHECK constraints).
    /// Each string is a SQL constraint expression that will be added to the column definition.
    pub column_constraints: &'static [&'static str],
    /// SQL comment for the column (used in DDL generation).
    /// This maps to the COMMENT ON COLUMN or inline COMMENT clause depending on the database.
    pub column_comment: Option<&'static str>,
    /// Extra metadata as JSON string (for custom extensions/info).
    /// This can be used to store additional information that doesn't fit in other fields.
    pub column_info: Option<&'static str>,
    /// SQL expression for hybrid properties.
    ///
    /// When set, this field is a hybrid property: it has both a Rust-side computed
    /// value and a SQL expression that can be used in queries (WHERE, ORDER BY, etc.).
    /// The macro generates a `{field}_expr()` associated function that returns
    /// `Expr::raw(this_sql)`.
    pub hybrid_sql: Option<&'static str>,
    /// Discriminator field name for union types.
    ///
    /// When this field contains a union/enum type, the discriminator specifies
    /// which field within the union variants is used to determine the type.
    /// This maps to Pydantic's `Field(discriminator='field_name')`.
    ///
    /// In Rust, discriminated unions are typically handled by serde's
    /// `#[serde(tag = "field_name")]` attribute on the enum. This field
    /// stores the discriminator info for:
    /// - JSON Schema generation (OpenAPI discriminator)
    /// - Documentation purposes
    /// - Runtime validation hints
    ///
    /// Example:
    /// ```ignore
    /// #[derive(Model)]
    /// struct Owner {
    ///     #[sqlmodel(discriminator = "pet_type")]
    ///     pet: PetUnion, // PetUnion should have #[serde(tag = "pet_type")]
    /// }
    /// ```
    pub discriminator: Option<&'static str>,
}

impl FieldInfo {
    /// Create a new field info with minimal required data.
    pub const fn new(name: &'static str, column_name: &'static str, sql_type: SqlType) -> Self {
        Self {
            name,
            column_name,
            sql_type,
            sql_type_override: None,
            precision: None,
            scale: None,
            nullable: false,
            primary_key: false,
            auto_increment: false,
            unique: false,
            unique_group: None,
            default: None,
            generated: None,
            foreign_key: None,
            foreign_key_group: None,
            foreign_key_deferrability: None,
            on_delete: None,
            on_update: None,
            index: None,
            alias: None,
            validation_alias: None,
            serialization_alias: None,
            computed: false,
            exclude: false,
            title: None,
            description: None,
            schema_extra: None,
            default_json: None,
            has_default: false,
            const_field: false,
            skip_insert: false,
            skip_update: false,
            column_constraints: &[],
            column_comment: None,
            column_info: None,
            hybrid_sql: None,
            discriminator: None,
        }
    }

    /// Set the database column name.
    pub const fn column(mut self, name: &'static str) -> Self {
        self.column_name = name;
        self
    }

    /// Set explicit SQL type override.
    ///
    /// When set, this string will be used directly in DDL generation instead
    /// of the `sql_type.sql_name()`. Use this for database-specific types like
    /// `VARCHAR(255)`, `DECIMAL(10,2)`, `TINYINT UNSIGNED`, etc.
    pub const fn sql_type_override(mut self, type_str: &'static str) -> Self {
        self.sql_type_override = Some(type_str);
        self
    }

    /// Set SQL type override from optional.
    pub const fn sql_type_override_opt(mut self, type_str: Option<&'static str>) -> Self {
        self.sql_type_override = type_str;
        self
    }

    /// Set precision for DECIMAL/NUMERIC types.
    ///
    /// Precision is the total number of digits (before and after decimal point).
    /// Typical range: 1-38, depends on database.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // DECIMAL(10, 2) - 10 total digits, 2 after decimal
    /// FieldInfo::new("price", "price", SqlType::Decimal { precision: 10, scale: 2 })
    ///     .precision(10)
    ///     .scale(2)
    /// ```
    pub const fn precision(mut self, value: u8) -> Self {
        self.precision = Some(value);
        self
    }

    /// Set precision from optional.
    pub const fn precision_opt(mut self, value: Option<u8>) -> Self {
        self.precision = value;
        self
    }

    /// Set scale for DECIMAL/NUMERIC types.
    ///
    /// Scale is the number of digits after the decimal point.
    /// Must be less than or equal to precision.
    pub const fn scale(mut self, value: u8) -> Self {
        self.scale = Some(value);
        self
    }

    /// Set scale from optional.
    pub const fn scale_opt(mut self, value: Option<u8>) -> Self {
        self.scale = value;
        self
    }

    /// Set both precision and scale for DECIMAL/NUMERIC types.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // DECIMAL(10, 2) for currency
    /// FieldInfo::new("price", "price", SqlType::Decimal { precision: 10, scale: 2 })
    ///     .decimal_precision(10, 2)
    /// ```
    pub const fn decimal_precision(mut self, precision: u8, scale: u8) -> Self {
        self.precision = Some(precision);
        self.scale = Some(scale);
        self
    }

    /// Get the effective SQL type name for DDL generation.
    ///
    /// Priority:
    /// 1. `sql_type_override` if set
    /// 2. For DECIMAL/NUMERIC: uses `precision` and `scale` fields if set
    /// 3. Falls back to `sql_type.sql_name()`
    #[must_use]
    pub fn effective_sql_type(&self) -> String {
        // sql_type_override takes highest precedence
        if let Some(override_str) = self.sql_type_override {
            return override_str.to_string();
        }

        // For Decimal/Numeric types, use precision/scale fields if available
        match self.sql_type {
            SqlType::Decimal { .. } | SqlType::Numeric { .. } => {
                if let (Some(p), Some(s)) = (self.precision, self.scale) {
                    let type_name = if matches!(self.sql_type, SqlType::Decimal { .. }) {
                        "DECIMAL"
                    } else {
                        "NUMERIC"
                    };
                    return format!("{}({}, {})", type_name, p, s);
                }
            }
            _ => {}
        }

        // Fall back to sql_type's own name generation
        self.sql_type.sql_name()
    }

    /// The DDL type for `dialect`: the explicit `sql_type` override if any,
    /// otherwise the precision-aware name, adapted to the dialect via
    /// [`SqlType::sql_name_for`] (for example `BYTEA` instead of `BLOB` on
    /// PostgreSQL, `BINARY(16)` instead of `UUID` on MySQL).
    pub fn effective_sql_type_for(&self, dialect: crate::connection::Dialect) -> String {
        if let Some(override_str) = self.sql_type_override {
            return override_str.to_string();
        }
        // MySQL cannot put a TEXT column in a key (primary, unique, index, or
        // foreign key) without a prefix length, so keyed strings become VARCHAR.
        if matches!(dialect, crate::connection::Dialect::Mysql)
            && matches!(self.sql_type, SqlType::Text)
            && (self.primary_key
                || self.unique
                || self.unique_group.is_some()
                || self.index.is_some()
                || self.foreign_key.is_some())
        {
            return "VARCHAR(255)".to_string();
        }
        // SQLite: exact decimals need TEXT affinity regardless of precision/scale.
        if matches!(dialect, crate::connection::Dialect::Sqlite)
            && matches!(
                self.sql_type,
                SqlType::Decimal { .. } | SqlType::Numeric { .. }
            )
        {
            return self.sql_type.sql_name_for(dialect);
        }
        if let (SqlType::Decimal { .. } | SqlType::Numeric { .. }, Some(p), Some(s)) =
            (&self.sql_type, self.precision, self.scale)
        {
            let type_name = if matches!(self.sql_type, SqlType::Decimal { .. }) {
                "DECIMAL"
            } else {
                "NUMERIC"
            };
            return format!("{type_name}({p}, {s})");
        }
        self.sql_type.sql_name_for(dialect)
    }

    /// Set nullable flag.
    pub const fn nullable(mut self, value: bool) -> Self {
        self.nullable = value;
        self
    }

    /// Set primary key flag.
    pub const fn primary_key(mut self, value: bool) -> Self {
        self.primary_key = value;
        self
    }

    /// Set auto-increment flag.
    pub const fn auto_increment(mut self, value: bool) -> Self {
        self.auto_increment = value;
        self
    }

    /// Set unique flag.
    pub const fn unique(mut self, value: bool) -> Self {
        self.unique = value;
        self
    }

    /// Join a named table-level UNIQUE constraint.
    pub const fn unique_group(mut self, name: &'static str) -> Self {
        self.unique_group = Some(name);
        self
    }

    /// Set an optional table-level UNIQUE constraint group.
    pub const fn unique_group_opt(mut self, name: Option<&'static str>) -> Self {
        self.unique_group = name;
        self
    }

    /// Set default value.
    pub const fn default(mut self, expr: &'static str) -> Self {
        self.default = Some(expr);
        self
    }

    /// Set default value from optional.
    pub const fn default_opt(mut self, expr: Option<&'static str>) -> Self {
        self.default = expr;
        self
    }

    /// Set foreign key reference.
    pub const fn foreign_key(mut self, reference: &'static str) -> Self {
        self.foreign_key = Some(reference);
        self
    }

    /// Set foreign key reference from optional.
    pub const fn foreign_key_opt(mut self, reference: Option<&'static str>) -> Self {
        self.foreign_key = reference;
        self
    }

    /// Join a named table-level foreign-key constraint.
    ///
    /// Every member must name the same target table and use the same effective
    /// referential actions and checking policy. Column pairs keep field order.
    pub const fn foreign_key_group(mut self, name: &'static str) -> Self {
        self.foreign_key_group = Some(name);
        self
    }

    /// Set an optional foreign-key constraint group.
    pub const fn foreign_key_group_opt(mut self, name: Option<&'static str>) -> Self {
        self.foreign_key_group = name;
        self
    }

    /// Set when this field's foreign key is checked.
    ///
    /// Requires a foreign key on a stored database column. MySQL supports only
    /// [`ForeignKeyDeferrability::NotDeferrable`].
    pub const fn foreign_key_deferrability(mut self, policy: ForeignKeyDeferrability) -> Self {
        self.foreign_key_deferrability = Some(policy);
        self
    }

    /// Set an optional explicit checking policy for this field's foreign key.
    pub const fn foreign_key_deferrability_opt(
        mut self,
        policy: Option<ForeignKeyDeferrability>,
    ) -> Self {
        self.foreign_key_deferrability = policy;
        self
    }

    /// Set ON DELETE action for foreign key.
    ///
    /// This is only meaningful when `foreign_key` is also set.
    pub const fn on_delete(mut self, action: ReferentialAction) -> Self {
        self.on_delete = Some(action);
        self
    }

    /// Set ON DELETE action from optional.
    pub const fn on_delete_opt(mut self, action: Option<ReferentialAction>) -> Self {
        self.on_delete = action;
        self
    }

    /// Set ON UPDATE action for foreign key.
    ///
    /// This is only meaningful when `foreign_key` is also set.
    pub const fn on_update(mut self, action: ReferentialAction) -> Self {
        self.on_update = Some(action);
        self
    }

    /// Set ON UPDATE action from optional.
    pub const fn on_update_opt(mut self, action: Option<ReferentialAction>) -> Self {
        self.on_update = action;
        self
    }

    /// Set index name.
    pub const fn index(mut self, name: &'static str) -> Self {
        self.index = Some(name);
        self
    }

    /// Set index name from optional.
    pub const fn index_opt(mut self, name: Option<&'static str>) -> Self {
        self.index = name;
        self
    }

    /// Set alias for both input and output.
    ///
    /// When set, this name is used instead of the field name for both
    /// serialization and deserialization.
    pub const fn alias(mut self, name: &'static str) -> Self {
        self.alias = Some(name);
        self
    }

    /// Set alias from optional.
    pub const fn alias_opt(mut self, name: Option<&'static str>) -> Self {
        self.alias = name;
        self
    }

    /// Set validation alias (input-only).
    ///
    /// This name is accepted as an alternative during deserialization,
    /// in addition to the field name and regular alias.
    pub const fn validation_alias(mut self, name: &'static str) -> Self {
        self.validation_alias = Some(name);
        self
    }

    /// Set validation alias from optional.
    pub const fn validation_alias_opt(mut self, name: Option<&'static str>) -> Self {
        self.validation_alias = name;
        self
    }

    /// Set serialization alias (output-only).
    ///
    /// This name is used instead of the field name or regular alias
    /// when serializing the field.
    pub const fn serialization_alias(mut self, name: &'static str) -> Self {
        self.serialization_alias = Some(name);
        self
    }

    /// Set serialization alias from optional.
    pub const fn serialization_alias_opt(mut self, name: Option<&'static str>) -> Self {
        self.serialization_alias = name;
        self
    }

    /// Mark this field as computed (not stored in database).
    ///
    /// Computed fields are:
    /// - Excluded from database operations (INSERT, UPDATE, SELECT)
    /// - Initialized with Default::default() when loading from database
    /// - Included in serialization (model_dump) unless exclude_computed_fields is set
    ///
    /// Use this for fields whose value is derived from other fields at access time.
    pub const fn computed(mut self, value: bool) -> Self {
        self.computed = value;
        self
    }

    /// Mark this field as excluded from serialization (model_dump).
    ///
    /// Excluded fields will never appear in serialized output, regardless
    /// of other serialization settings. This is useful for sensitive data
    /// like passwords or internal fields.
    ///
    /// # Example
    ///
    /// ```ignore
    /// #[derive(Model)]
    /// struct User {
    ///     id: i32,
    ///     #[sqlmodel(exclude)]
    ///     password_hash: String,  // Never serialized
    /// }
    /// ```
    pub const fn exclude(mut self, value: bool) -> Self {
        self.exclude = value;
        self
    }

    /// Set the schema title for JSON Schema generation.
    ///
    /// The title appears as the "title" property in the field's JSON Schema.
    pub const fn title(mut self, value: &'static str) -> Self {
        self.title = Some(value);
        self
    }

    /// Set the schema title from optional.
    pub const fn title_opt(mut self, value: Option<&'static str>) -> Self {
        self.title = value;
        self
    }

    /// Set the schema description for JSON Schema generation.
    ///
    /// The description appears as the "description" property in the field's JSON Schema.
    pub const fn description(mut self, value: &'static str) -> Self {
        self.description = Some(value);
        self
    }

    /// Set the schema description from optional.
    pub const fn description_opt(mut self, value: Option<&'static str>) -> Self {
        self.description = value;
        self
    }

    /// Set extra JSON Schema properties (as JSON string).
    ///
    /// The string should be valid JSON that will be merged into the field's schema.
    /// For example: `{"examples": ["John Doe"], "minLength": 1}`
    pub const fn schema_extra(mut self, value: &'static str) -> Self {
        self.schema_extra = Some(value);
        self
    }

    /// Set schema_extra from optional.
    pub const fn schema_extra_opt(mut self, value: Option<&'static str>) -> Self {
        self.schema_extra = value;
        self
    }

    /// Set the JSON representation of the field's default value.
    ///
    /// This is used by model_dump with exclude_defaults=true to compare
    /// the current value against the default.
    ///
    /// # Example
    ///
    /// ```ignore
    /// FieldInfo::new("count", "count", SqlType::Integer)
    ///     .default_json("0")
    ///     .has_default(true)
    /// ```
    pub const fn default_json(mut self, value: &'static str) -> Self {
        self.default_json = Some(value);
        self.has_default = true;
        self
    }

    /// Set default_json from optional.
    pub const fn default_json_opt(mut self, value: Option<&'static str>) -> Self {
        self.default_json = value;
        if value.is_some() {
            self.has_default = true;
        }
        self
    }

    /// Mark whether this field has a default value.
    ///
    /// Used for exclude_unset tracking - fields with defaults may not need
    /// to be explicitly set.
    pub const fn has_default(mut self, value: bool) -> Self {
        self.has_default = value;
        self
    }

    /// Mark this field as constant (immutable after creation).
    ///
    /// Const fields cannot be modified after the model is initially created.
    /// This is useful for version numbers, creation timestamps, or other
    /// immutable identifiers.
    ///
    /// # Example
    ///
    /// ```ignore
    /// FieldInfo::new("version", "version", SqlType::Text)
    ///     .const_field(true)
    /// ```
    pub const fn const_field(mut self, value: bool) -> Self {
        self.const_field = value;
        self
    }

    /// Set additional SQL constraints for DDL generation.
    ///
    /// These constraints are added to the column definition.
    /// Common uses include CHECK constraints.
    ///
    /// # Example
    ///
    /// ```ignore
    /// FieldInfo::new("age", "age", SqlType::Integer)
    ///     .column_constraints(&["CHECK(age >= 0)", "CHECK(age <= 150)"])
    /// ```
    pub const fn column_constraints(mut self, constraints: &'static [&'static str]) -> Self {
        self.column_constraints = constraints;
        self
    }

    /// Exclude the column from INSERT statements (the database supplies it).
    pub const fn skip_insert(mut self, value: bool) -> Self {
        self.skip_insert = value || self.generated.is_some();
        self
    }

    /// Exclude the column from UPDATE statements.
    pub const fn skip_update(mut self, value: bool) -> Self {
        self.skip_update = value || self.generated.is_some();
        self
    }

    /// Declare a stored database-generated expression and protect it from writes.
    pub const fn generated_stored(self, expression: &'static str) -> Self {
        self.generated_opt(Some(GeneratedColumn {
            expression,
            stored: true,
        }))
    }

    /// Declare a virtual database-generated expression and protect it from writes.
    /// PostgreSQL requires version 18 or later for virtual generated columns.
    pub const fn generated_virtual(self, expression: &'static str) -> Self {
        self.generated_opt(Some(GeneratedColumn {
            expression,
            stored: false,
        }))
    }

    /// Set database generation metadata. A generated column is always omitted
    /// from implicit INSERT and UPDATE assignments, regardless of builder order.
    pub const fn generated_opt(mut self, generated: Option<GeneratedColumn>) -> Self {
        self.generated = generated;
        if generated.is_some() {
            self.skip_insert = true;
            self.skip_update = true;
        }
        self
    }

    /// Set a SQL comment for the column.
    ///
    /// The comment will be included in DDL generation.
    pub const fn column_comment(mut self, comment: &'static str) -> Self {
        self.column_comment = Some(comment);
        self
    }

    /// Set column comment from optional.
    pub const fn column_comment_opt(mut self, comment: Option<&'static str>) -> Self {
        self.column_comment = comment;
        self
    }

    /// Set extra metadata as JSON string.
    ///
    /// This can be used for custom extensions or information
    /// that doesn't fit in other fields.
    pub const fn column_info(mut self, info: &'static str) -> Self {
        self.column_info = Some(info);
        self
    }

    /// Set column info from optional.
    pub const fn column_info_opt(mut self, info: Option<&'static str>) -> Self {
        self.column_info = info;
        self
    }

    /// Set hybrid SQL expression.
    pub const fn hybrid_sql(mut self, sql: &'static str) -> Self {
        self.hybrid_sql = Some(sql);
        self
    }

    /// Set hybrid SQL expression from optional.
    pub const fn hybrid_sql_opt(mut self, sql: Option<&'static str>) -> Self {
        self.hybrid_sql = sql;
        self
    }

    /// Set discriminator field name for union types.
    ///
    /// This specifies which field in the union variants is used to determine
    /// the concrete type during deserialization. The union type should have
    /// a matching `#[serde(tag = "discriminator_field")]` attribute.
    pub const fn discriminator(mut self, field: &'static str) -> Self {
        self.discriminator = Some(field);
        self
    }

    /// Set discriminator from optional.
    pub const fn discriminator_opt(mut self, field: Option<&'static str>) -> Self {
        self.discriminator = field;
        self
    }

    /// Get the name to use when serializing (output).
    ///
    /// Priority: serialization_alias > alias > name
    #[must_use]
    pub const fn output_name(&self) -> &'static str {
        if let Some(ser_alias) = self.serialization_alias {
            ser_alias
        } else if let Some(alias) = self.alias {
            alias
        } else {
            self.name
        }
    }

    /// Check if a given name matches this field for input (deserialization).
    ///
    /// Matches: name, alias, or validation_alias
    #[must_use]
    pub fn matches_input_name(&self, input: &str) -> bool {
        if input == self.name {
            return true;
        }
        if let Some(alias) = self.alias
            && input == alias
        {
            return true;
        }
        if let Some(val_alias) = self.validation_alias
            && input == val_alias
        {
            return true;
        }
        false
    }

    /// Check if this field has any alias configuration.
    #[must_use]
    pub const fn has_alias(&self) -> bool {
        self.alias.is_some()
            || self.validation_alias.is_some()
            || self.serialization_alias.is_some()
    }
}

/// A column reference used in queries.
#[derive(Debug, Clone)]
pub struct Column {
    /// Table name (optional, for joins)
    pub table: Option<String>,
    /// Column name
    pub name: String,
    /// Alias (AS name)
    pub alias: Option<String>,
}

impl Column {
    /// Create a new column reference.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            table: None,
            name: name.into(),
            alias: None,
        }
    }

    /// Create a column reference with table prefix.
    pub fn qualified(table: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            table: Some(table.into()),
            name: name.into(),
            alias: None,
        }
    }

    /// Set an alias for this column.
    pub fn alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = Some(alias.into());
        self
    }

    /// Generate SQL for this column reference.
    pub fn to_sql(&self) -> String {
        let mut sql = if let Some(table) = &self.table {
            format!("{}.{}", table, self.name)
        } else {
            self.name.clone()
        };

        if let Some(alias) = &self.alias {
            sql.push_str(" AS ");
            sql.push_str(alias);
        }

        sql
    }
}

/// A field reference for type-safe column access.
///
/// This is used by generated code to provide compile-time
/// checked column references.
#[derive(Debug, Clone, Copy)]
pub struct Field<T> {
    /// The column name
    pub name: &'static str,
    /// Phantom data for the field type
    _marker: std::marker::PhantomData<T>,
}

impl<T> Field<T> {
    /// Create a new typed field reference.
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            _marker: std::marker::PhantomData,
        }
    }
}

/// Table inheritance strategy.
///
/// Determines how model hierarchies are mapped to database tables.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum InheritanceStrategy {
    /// No inheritance (default). Model is standalone.
    #[default]
    None,
    /// Single table inheritance: all subclasses share one table with discriminator column.
    ///
    /// The base model specifies this strategy and the discriminator column name.
    /// Child models inherit from the base and specify their discriminator value.
    ///
    /// Example:
    /// ```ignore
    /// #[derive(Model)]
    /// #[sqlmodel(table, inheritance = "single", discriminator = "type")]
    /// struct Employee { type_: String, ... }
    ///
    /// #[derive(Model)]
    /// #[sqlmodel(inherits = "Employee", discriminator_value = "manager")]
    /// struct Manager { department: String, ... }
    /// ```
    Single,
    /// Joined table inheritance: each class has its own table with FK to parent.
    ///
    /// Base and child models each have their own table. Child tables have a foreign
    /// key column referencing the parent's primary key. Queries join the tables.
    ///
    /// Example:
    /// ```ignore
    /// #[derive(Model)]
    /// #[sqlmodel(table, inheritance = "joined")]
    /// struct Person { id: i64, name: String }
    ///
    /// #[derive(Model)]
    /// #[sqlmodel(table, inherits = "Person")]
    /// struct Employee { employee_id: i64, department: String }
    /// ```
    Joined,
    /// Concrete table inheritance: each class is independent, no DB-level inheritance.
    ///
    /// Each model has its own complete table with all columns. There's no database
    /// relationship between parent and child tables. Useful for shared behavior
    /// without database relationships.
    Concrete,
}

impl InheritanceStrategy {
    /// Check if this strategy uses a discriminator column.
    #[must_use]
    pub const fn uses_discriminator(&self) -> bool {
        matches!(self, Self::Single)
    }

    /// Check if this strategy requires table joins for child models.
    #[must_use]
    pub const fn requires_join(&self) -> bool {
        matches!(self, Self::Joined)
    }

    /// Check if this is any form of inheritance (not None).
    #[must_use]
    pub const fn is_inheritance(&self) -> bool {
        !matches!(self, Self::None)
    }
}

/// Inheritance metadata for a model.
///
/// This struct captures the inheritance configuration for models that participate
/// in table inheritance hierarchies.
#[derive(Debug, Clone, Copy, Default)]
pub struct InheritanceInfo {
    /// The inheritance strategy for this model.
    pub strategy: InheritanceStrategy,
    /// The parent table name (for child models).
    ///
    /// When set, this model inherits from the specified parent table.
    pub parent: Option<&'static str>,
    /// Function returning the parent's field metadata (for joined inheritance).
    ///
    /// This is used by query builders to project and alias parent columns when selecting
    /// a joined-table inheritance child.
    pub parent_fields_fn: Option<fn() -> &'static [FieldInfo]>,
    /// The discriminator column name (for single table inheritance base models).
    ///
    /// For single table inheritance, this specifies which column contains the
    /// type discriminator values that distinguish between different model types.
    pub discriminator_column: Option<&'static str>,
    /// The discriminator value for this model (single table inheritance child).
    ///
    /// For single table inheritance, this value is stored in the discriminator
    /// column to identify rows belonging to this specific model type.
    pub discriminator_value: Option<&'static str>,
}

impl InheritanceInfo {
    /// Create a new InheritanceInfo with no inheritance.
    pub const fn none() -> Self {
        Self {
            strategy: InheritanceStrategy::None,
            parent: None,
            parent_fields_fn: None,
            discriminator_column: None,
            discriminator_value: None,
        }
    }

    /// Create inheritance info for a base model with single table inheritance.
    pub const fn single_table() -> Self {
        Self {
            strategy: InheritanceStrategy::Single,
            parent: None,
            parent_fields_fn: None,
            discriminator_column: None,
            discriminator_value: None,
        }
    }

    /// Create inheritance info for a base model with joined table inheritance.
    pub const fn joined_table() -> Self {
        Self {
            strategy: InheritanceStrategy::Joined,
            parent: None,
            parent_fields_fn: None,
            discriminator_column: None,
            discriminator_value: None,
        }
    }

    /// Create inheritance info for a base model with concrete table inheritance.
    pub const fn concrete_table() -> Self {
        Self {
            strategy: InheritanceStrategy::Concrete,
            parent: None,
            parent_fields_fn: None,
            discriminator_column: None,
            discriminator_value: None,
        }
    }

    /// Create inheritance info for a child model.
    pub const fn child(parent_table: &'static str) -> Self {
        Self {
            strategy: InheritanceStrategy::None, // Inherits from parent's strategy
            parent: Some(parent_table),
            parent_fields_fn: None,
            discriminator_column: None,
            discriminator_value: None,
        }
    }

    /// Check if this model has a parent model in an inheritance hierarchy.
    pub const fn has_parent(&self) -> bool {
        self.parent.is_some()
    }

    /// Set the discriminator column name (builder pattern, for base models).
    pub const fn with_discriminator_column(mut self, column: &'static str) -> Self {
        self.discriminator_column = Some(column);
        self
    }

    /// Set the discriminator value (builder pattern, for child models).
    pub const fn with_discriminator_value(mut self, value: &'static str) -> Self {
        self.discriminator_value = Some(value);
        self
    }

    /// Check if this model is a child in an inheritance hierarchy.
    #[must_use]
    pub const fn is_child(&self) -> bool {
        self.parent.is_some()
    }

    /// Check if this model is a base model in an inheritance hierarchy.
    #[must_use]
    pub const fn is_base(&self) -> bool {
        self.parent.is_none() && self.strategy.is_inheritance()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqlType;

    #[test]
    fn generated_columns_remain_readable_and_cannot_be_unprotected_by_builder_order() {
        const TOTAL: FieldInfo = FieldInfo::new("total", "stored_total", SqlType::BigInt)
            .generated_stored("units * unit_price")
            .skip_insert(false)
            .skip_update(false);
        assert!(!TOTAL.computed);
        assert!(TOTAL.skip_insert && TOTAL.skip_update);
        assert_eq!(
            TOTAL.generated.unwrap().sql_clause(),
            "GENERATED ALWAYS AS (units * unit_price) STORED"
        );
        validate_generated_columns(&[TOTAL], &["id"]).unwrap();
        let virtual_column = FieldInfo::new("total", "total", SqlType::BigInt)
            .generated_virtual("units * unit_price");
        assert!(!virtual_column.generated.unwrap().stored);
        assert!(
            virtual_column
                .generated
                .unwrap()
                .sql_clause()
                .ends_with(" VIRTUAL")
        );
        assert!(validate_generated_columns(&[virtual_column], &["total"]).is_err());
    }

    #[test]
    fn generated_columns_reject_inconsistent_manual_metadata() {
        let field = FieldInfo::new("total", "total", SqlType::BigInt).generated_stored("units * 2");
        let mut unprotected = field.clone();
        unprotected.skip_update = false;
        for invalid in [
            field.clone().default("9"),
            field.clone().primary_key(true),
            field.clone().auto_increment(true),
            field.clone().computed(true),
            field.clone().generated_stored(" "),
            field.generated_stored("units\0*2"),
            unprotected,
        ] {
            assert!(validate_generated_columns(&[invalid], &["id"]).is_err());
        }
    }

    #[test]
    fn unique_groups_preserve_order_aliases_and_independent_scalar_constraints() {
        let fields = [
            FieldInfo::new("tenant", "tenant_id", SqlType::BigInt).unique_group("uq_tenant_email"),
            FieldInfo::new("slug", "slug", SqlType::Text)
                .unique(true)
                .unique_group("uq_slug"),
            FieldInfo::new("email", "email_address", SqlType::Text).unique_group("uq_tenant_email"),
            FieldInfo::new("unrelated", "unrelated", SqlType::Text).unique(true),
        ];
        let groups = unique_groups(&fields).unwrap();
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].name, "uq_tenant_email");
        assert_eq!(
            groups[0]
                .fields
                .iter()
                .map(|field| field.column_name)
                .collect::<Vec<_>>(),
            ["tenant_id", "email_address"]
        );
        assert!(groups[0].fields.iter().all(|field| !field.unique));
        assert_eq!(groups[1].name, "uq_slug");
        assert_eq!(groups[1].fields.len(), 1);
        assert!(groups[1].fields[0].unique);
        assert!(unique_groups(&[]).unwrap().is_empty());
        assert!(unique_groups(&fields[3..]).unwrap().is_empty());
    }

    #[test]
    fn unique_groups_reject_nonstored_ambiguous_and_invalid_members() {
        let tenant =
            FieldInfo::new("tenant", "tenant_id", SqlType::BigInt).unique_group("uq_tenant_email");
        let email = FieldInfo::new("email", "email", SqlType::Text).unique_group("uq_tenant_email");
        for invalid in [
            email.clone().computed(true),
            email.clone().column("tenant_id"),
            email.clone().unique_group(""),
            email.clone().unique_group("1bad"),
            email.clone().unique_group("two groups"),
        ] {
            let error = unique_groups(&[tenant.clone(), invalid]).unwrap_err();
            assert!(error.to_string().contains("unique group"), "{error}");
        }
        assert!(
            unique_groups(&[
                tenant,
                email,
                FieldInfo::new("alias", "email", SqlType::Text),
            ])
            .is_err()
        );
    }

    #[test]
    fn mysql_grouped_strings_get_indexable_types_without_scalar_uniqueness() {
        let field = FieldInfo::new("email", "email", SqlType::Text).unique_group("uq_tenant_email");
        assert!(!field.unique);
        assert_eq!(
            field.effective_sql_type_for(crate::Dialect::Mysql),
            "VARCHAR(255)"
        );
        assert_eq!(
            field.effective_sql_type_for(crate::Dialect::Postgres),
            "TEXT"
        );
        assert_eq!(field.effective_sql_type_for(crate::Dialect::Sqlite), "TEXT");
        assert_eq!(
            field
                .sql_type_override("VARCHAR(80)")
                .effective_sql_type_for(crate::Dialect::Mysql),
            "VARCHAR(80)"
        );
    }

    #[test]
    fn foreign_key_groups_keep_complete_ordered_tuples_and_independent_scalars() {
        let fields = [
            FieldInfo::new("customer", "customer_id", SqlType::BigInt)
                .foreign_key("accounts.id")
                .foreign_key_group("fk_order_account"),
            FieldInfo::new("owner", "owner_id", SqlType::BigInt).foreign_key("users.id"),
            FieldInfo::new("tenant", "tenant_id", SqlType::BigInt)
                .foreign_key("accounts.tenant")
                .foreign_key_group("fk_order_account")
                .on_delete(ReferentialAction::NoAction)
                .on_update(ReferentialAction::NoAction)
                .foreign_key_deferrability(ForeignKeyDeferrability::NotDeferrable),
            FieldInfo::new("reviewer", "reviewer_id", SqlType::BigInt).foreign_key("users.id"),
            FieldInfo::new("virtual", "virtual", SqlType::BigInt)
                .computed(true)
                .foreign_key("ignored.id"),
        ];
        let groups = foreign_key_groups(&fields).unwrap();
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0].name, Some("fk_order_account"));
        assert_eq!(groups[0].foreign_table, "accounts");
        assert_eq!(groups[0].foreign_columns, ["id", "tenant"]);
        assert_eq!(
            groups[0]
                .fields
                .iter()
                .map(|field| field.column_name)
                .collect::<Vec<_>>(),
            ["customer_id", "tenant_id"]
        );
        assert_eq!(groups[1].name, None);
        assert_eq!(groups[1].fields[0].column_name, "owner_id");
        assert_eq!(groups[2].fields[0].column_name, "reviewer_id");
        assert!(foreign_key_groups(&[]).unwrap().is_empty());
    }

    #[test]
    fn foreign_key_groups_reject_incomplete_or_inconsistent_constraints() {
        let first = FieldInfo::new("tenant", "tenant", SqlType::BigInt)
            .foreign_key("parents.tenant")
            .foreign_key_group("fk_parent");
        let second = FieldInfo::new("parent", "parent_id", SqlType::BigInt)
            .foreign_key("parents.id")
            .foreign_key_group("fk_parent");
        for invalid in [
            second.clone().foreign_key("others.id"),
            second.clone().foreign_key("parents.tenant"),
            second.clone().column("tenant"),
            second.clone().on_delete(ReferentialAction::Cascade),
            second.clone().on_update(ReferentialAction::Cascade),
            second
                .clone()
                .foreign_key_deferrability(ForeignKeyDeferrability::InitiallyDeferred),
            second.clone().computed(true),
            second.clone().foreign_key_opt(None),
            second.clone().foreign_key_group(""),
            second.clone().foreign_key_group("1bad"),
            second.clone().foreign_key_group("two groups"),
        ] {
            let error = foreign_key_groups(&[first.clone(), invalid]).unwrap_err();
            assert!(error.to_string().contains("foreign-key"), "{error}");
        }
        let named_scalar = [second];
        assert_eq!(
            foreign_key_groups(&named_scalar).unwrap()[0].fields.len(),
            1
        );
    }

    #[test]
    fn foreign_key_reference_splitting_preserves_quoted_dots_and_namespaces() {
        for (reference, table, column) in [
            ("accounts.tenant", "accounts", "tenant"),
            ("public.accounts.tenant", "public.accounts", "tenant"),
            (
                "\"odd.schema\".\"accounts\".\"tenant.id\"",
                "\"odd.schema\".\"accounts\"",
                "\"tenant.id\"",
            ),
            ("`odd``table`.`key.part`", "`odd``table`", "`key.part`"),
            ("[odd.table].[key]]part]", "[odd.table]", "[key]]part]"),
        ] {
            let fields = [FieldInfo::new("key", "key", SqlType::BigInt).foreign_key(reference)];
            let groups = foreign_key_groups(&fields).unwrap();
            assert_eq!(groups[0].foreign_table, table);
            assert_eq!(groups[0].foreign_columns, [column]);
        }
        for reference in [
            "parents",
            "parents.",
            ".id",
            "parents..id",
            "\"parents.id",
            "parents.\"\"",
            "par\"ents\".id",
            "parents.\0id",
        ] {
            let fields = [FieldInfo::new("key", "key", SqlType::BigInt).foreign_key(reference)];
            assert!(foreign_key_groups(&fields).is_err(), "{reference:?}");
        }
    }

    #[test]
    fn foreign_key_checking_policy_is_available_in_const_field_metadata() {
        const FIELD: FieldInfo = FieldInfo::new("parent", "parent", SqlType::BigInt)
            .foreign_key("parents.id")
            .foreign_key_deferrability(ForeignKeyDeferrability::InitiallyDeferred);
        assert_eq!(FIELD.foreign_key, Some("parents.id"));
        assert_eq!(
            FIELD.foreign_key_deferrability.unwrap().as_sql(),
            "DEFERRABLE INITIALLY DEFERRED"
        );
        assert_eq!(
            ForeignKeyDeferrability::InitiallyImmediate.as_sql(),
            "DEFERRABLE INITIALLY IMMEDIATE"
        );
        assert_eq!(
            FieldInfo::new("id", "id", SqlType::BigInt).foreign_key_deferrability,
            None
        );
    }

    #[test]
    fn test_field_info_new() {
        let field = FieldInfo::new(
            "price",
            "price",
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
        );
        assert_eq!(field.name, "price");
        assert_eq!(field.column_name, "price");
        assert!(field.precision.is_none());
        assert!(field.scale.is_none());
    }

    #[test]
    fn test_field_info_precision_scale() {
        let field = FieldInfo::new(
            "amount",
            "amount",
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
        )
        .precision(12)
        .scale(4);
        assert_eq!(field.precision, Some(12));
        assert_eq!(field.scale, Some(4));
    }

    #[test]
    fn test_field_info_decimal_precision() {
        let field = FieldInfo::new(
            "total",
            "total",
            SqlType::Numeric {
                precision: 10,
                scale: 2,
            },
        )
        .decimal_precision(18, 6);
        assert_eq!(field.precision, Some(18));
        assert_eq!(field.scale, Some(6));
    }

    #[test]
    fn test_effective_sql_type_override_takes_precedence() {
        let field = FieldInfo::new(
            "amount",
            "amount",
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
        )
        .sql_type_override("MONEY")
        .precision(18)
        .scale(4);
        // Override should take precedence over precision/scale
        assert_eq!(field.effective_sql_type(), "MONEY");
    }

    #[test]
    fn test_effective_sql_type_uses_precision_scale() {
        let field = FieldInfo::new(
            "price",
            "price",
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
        )
        .precision(15)
        .scale(3);
        assert_eq!(field.effective_sql_type(), "DECIMAL(15, 3)");
    }

    #[test]
    fn test_effective_sql_type_numeric_uses_precision_scale() {
        let field = FieldInfo::new(
            "value",
            "value",
            SqlType::Numeric {
                precision: 10,
                scale: 2,
            },
        )
        .precision(20)
        .scale(8);
        assert_eq!(field.effective_sql_type(), "NUMERIC(20, 8)");
    }

    #[test]
    fn test_effective_sql_type_fallback_to_sql_type() {
        let field = FieldInfo::new("count", "count", SqlType::BigInt);
        assert_eq!(field.effective_sql_type(), "BIGINT");
    }

    #[test]
    fn test_effective_sql_type_decimal_without_precision_scale() {
        // When precision/scale not set on FieldInfo, use SqlType's values
        let field = FieldInfo::new(
            "amount",
            "amount",
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
        );
        // Falls back to sql_type.sql_name() which should generate "DECIMAL(10, 2)"
        assert_eq!(field.effective_sql_type(), "DECIMAL(10, 2)");
    }

    #[test]
    fn test_precision_opt() {
        let field = FieldInfo::new(
            "test",
            "test",
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
        )
        .precision_opt(Some(16));
        assert_eq!(field.precision, Some(16));

        let field2 = FieldInfo::new(
            "test2",
            "test2",
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
        )
        .precision_opt(None);
        assert_eq!(field2.precision, None);
    }

    #[test]
    fn test_scale_opt() {
        let field = FieldInfo::new(
            "test",
            "test",
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
        )
        .scale_opt(Some(5));
        assert_eq!(field.scale, Some(5));

        let field2 = FieldInfo::new(
            "test2",
            "test2",
            SqlType::Decimal {
                precision: 10,
                scale: 2,
            },
        )
        .scale_opt(None);
        assert_eq!(field2.scale, None);
    }

    // ========================================================================
    // Field alias tests
    // ========================================================================

    #[test]
    fn test_field_info_alias() {
        let field = FieldInfo::new("name", "name", SqlType::Text).alias("userName");
        assert_eq!(field.alias, Some("userName"));
        assert!(field.validation_alias.is_none());
        assert!(field.serialization_alias.is_none());
    }

    #[test]
    fn test_field_info_validation_alias() {
        let field = FieldInfo::new("name", "name", SqlType::Text).validation_alias("user_name");
        assert!(field.alias.is_none());
        assert_eq!(field.validation_alias, Some("user_name"));
        assert!(field.serialization_alias.is_none());
    }

    #[test]
    fn test_field_info_serialization_alias() {
        let field = FieldInfo::new("name", "name", SqlType::Text).serialization_alias("user-name");
        assert!(field.alias.is_none());
        assert!(field.validation_alias.is_none());
        assert_eq!(field.serialization_alias, Some("user-name"));
    }

    #[test]
    fn test_field_info_all_aliases() {
        let field = FieldInfo::new("name", "name", SqlType::Text)
            .alias("nm")
            .validation_alias("input_name")
            .serialization_alias("outputName");

        assert_eq!(field.alias, Some("nm"));
        assert_eq!(field.validation_alias, Some("input_name"));
        assert_eq!(field.serialization_alias, Some("outputName"));
    }

    #[test]
    fn test_field_info_alias_opt() {
        let field1 = FieldInfo::new("name", "name", SqlType::Text).alias_opt(Some("userName"));
        assert_eq!(field1.alias, Some("userName"));

        let field2 = FieldInfo::new("name", "name", SqlType::Text).alias_opt(None);
        assert!(field2.alias.is_none());
    }

    #[test]
    fn test_field_info_validation_alias_opt() {
        let field1 =
            FieldInfo::new("name", "name", SqlType::Text).validation_alias_opt(Some("user_name"));
        assert_eq!(field1.validation_alias, Some("user_name"));

        let field2 = FieldInfo::new("name", "name", SqlType::Text).validation_alias_opt(None);
        assert!(field2.validation_alias.is_none());
    }

    #[test]
    fn test_field_info_serialization_alias_opt() {
        let field1 = FieldInfo::new("name", "name", SqlType::Text)
            .serialization_alias_opt(Some("user-name"));
        assert_eq!(field1.serialization_alias, Some("user-name"));

        let field2 = FieldInfo::new("name", "name", SqlType::Text).serialization_alias_opt(None);
        assert!(field2.serialization_alias.is_none());
    }

    #[test]
    fn test_field_info_output_name() {
        // No aliases - uses field name
        let field1 = FieldInfo::new("name", "name", SqlType::Text);
        assert_eq!(field1.output_name(), "name");

        // Only alias - uses alias
        let field2 = FieldInfo::new("name", "name", SqlType::Text).alias("nm");
        assert_eq!(field2.output_name(), "nm");

        // serialization_alias takes precedence
        let field3 = FieldInfo::new("name", "name", SqlType::Text)
            .alias("nm")
            .serialization_alias("outputName");
        assert_eq!(field3.output_name(), "outputName");

        // Only serialization_alias
        let field4 = FieldInfo::new("name", "name", SqlType::Text).serialization_alias("userName");
        assert_eq!(field4.output_name(), "userName");
    }

    #[test]
    fn test_field_info_matches_input_name() {
        // No aliases - only matches field name
        let field1 = FieldInfo::new("name", "name", SqlType::Text);
        assert!(field1.matches_input_name("name"));
        assert!(!field1.matches_input_name("userName"));

        // With alias - matches both
        let field2 = FieldInfo::new("name", "name", SqlType::Text).alias("nm");
        assert!(field2.matches_input_name("name"));
        assert!(field2.matches_input_name("nm"));
        assert!(!field2.matches_input_name("userName"));

        // With validation_alias - matches both
        let field3 = FieldInfo::new("name", "name", SqlType::Text).validation_alias("user_name");
        assert!(field3.matches_input_name("name"));
        assert!(field3.matches_input_name("user_name"));
        assert!(!field3.matches_input_name("userName"));

        // With both - matches all three
        let field4 = FieldInfo::new("name", "name", SqlType::Text)
            .alias("nm")
            .validation_alias("user_name");
        assert!(field4.matches_input_name("name"));
        assert!(field4.matches_input_name("nm"));
        assert!(field4.matches_input_name("user_name"));
    }

    #[test]
    fn test_field_info_has_alias() {
        let field1 = FieldInfo::new("name", "name", SqlType::Text);
        assert!(!field1.has_alias());

        let field2 = FieldInfo::new("name", "name", SqlType::Text).alias("nm");
        assert!(field2.has_alias());

        let field3 = FieldInfo::new("name", "name", SqlType::Text).validation_alias("user_name");
        assert!(field3.has_alias());

        let field4 = FieldInfo::new("name", "name", SqlType::Text).serialization_alias("userName");
        assert!(field4.has_alias());

        let field5 = FieldInfo::new("name", "name", SqlType::Text)
            .alias("nm")
            .validation_alias("user_name")
            .serialization_alias("userName");
        assert!(field5.has_alias());
    }

    #[test]
    fn test_field_info_exclude() {
        // Default: not excluded
        let field1 = FieldInfo::new("name", "name", SqlType::Text);
        assert!(!field1.exclude);

        // Excluded field
        let field2 = FieldInfo::new("password", "password", SqlType::Text).exclude(true);
        assert!(field2.exclude);

        // Exclude can be explicitly set to false
        let field3 = FieldInfo::new("email", "email", SqlType::Text).exclude(false);
        assert!(!field3.exclude);
    }

    #[test]
    fn test_field_info_exclude_combined_with_other_attrs() {
        // Exclude can be combined with other attributes
        let field = FieldInfo::new("secret", "secret", SqlType::Text)
            .exclude(true)
            .nullable(true)
            .alias("hidden_value");

        assert!(field.exclude);
        assert!(field.nullable);
        assert_eq!(field.alias, Some("hidden_value"));
    }

    #[test]
    fn test_field_info_title() {
        let field1 = FieldInfo::new("name", "name", SqlType::Text);
        assert_eq!(field1.title, None);

        let field2 = FieldInfo::new("name", "name", SqlType::Text).title("User Name");
        assert_eq!(field2.title, Some("User Name"));
    }

    #[test]
    fn test_field_info_description() {
        let field1 = FieldInfo::new("name", "name", SqlType::Text);
        assert_eq!(field1.description, None);

        let field2 =
            FieldInfo::new("name", "name", SqlType::Text).description("The full name of the user");
        assert_eq!(field2.description, Some("The full name of the user"));
    }

    #[test]
    fn test_field_info_schema_extra() {
        let field1 = FieldInfo::new("name", "name", SqlType::Text);
        assert_eq!(field1.schema_extra, None);

        let field2 =
            FieldInfo::new("name", "name", SqlType::Text).schema_extra(r#"{"examples": ["John"]}"#);
        assert_eq!(field2.schema_extra, Some(r#"{"examples": ["John"]}"#));
    }

    #[test]
    fn test_field_info_all_schema_metadata() {
        let field = FieldInfo::new("name", "name", SqlType::Text)
            .title("User Name")
            .description("The full name of the user")
            .schema_extra(r#"{"examples": ["John Doe"]}"#);

        assert_eq!(field.title, Some("User Name"));
        assert_eq!(field.description, Some("The full name of the user"));
        assert_eq!(field.schema_extra, Some(r#"{"examples": ["John Doe"]}"#));
    }

    #[test]
    fn test_field_info_const_field() {
        // Default should be false
        let field1 = FieldInfo::new("version", "version", SqlType::Text);
        assert!(!field1.const_field);

        // Explicitly set to true
        let field2 = FieldInfo::new("version", "version", SqlType::Text).const_field(true);
        assert!(field2.const_field);

        // Can combine with other attributes
        let field3 = FieldInfo::new("version", "version", SqlType::Text)
            .const_field(true)
            .default("'1.0.0'");
        assert!(field3.const_field);
        assert_eq!(field3.default, Some("'1.0.0'"));
    }

    #[test]
    fn test_field_info_column_constraints() {
        static CONSTRAINTS: &[&str] = &["CHECK(price > 0)", "CHECK(price < 1000)"];

        // Default should be empty
        let field1 = FieldInfo::new("price", "price", SqlType::Integer);
        assert!(field1.column_constraints.is_empty());

        // With constraints
        let field2 =
            FieldInfo::new("price", "price", SqlType::Integer).column_constraints(CONSTRAINTS);
        assert_eq!(field2.column_constraints.len(), 2);
        assert_eq!(field2.column_constraints[0], "CHECK(price > 0)");
    }

    #[test]
    fn test_field_info_column_comment() {
        // Default should be None
        let field1 = FieldInfo::new("name", "name", SqlType::Text);
        assert_eq!(field1.column_comment, None);

        // With comment
        let field2 =
            FieldInfo::new("name", "name", SqlType::Text).column_comment("User's display name");
        assert_eq!(field2.column_comment, Some("User's display name"));
    }

    #[test]
    fn test_field_info_column_info() {
        // Default should be None
        let field1 = FieldInfo::new("email", "email", SqlType::Text);
        assert_eq!(field1.column_info, None);

        // With info
        let field2 =
            FieldInfo::new("email", "email", SqlType::Text).column_info(r#"{"deprecated": true}"#);
        assert_eq!(field2.column_info, Some(r#"{"deprecated": true}"#));
    }

    #[test]
    fn test_field_info_discriminator() {
        // Default should be None
        let field1 = FieldInfo::new("pet", "pet", SqlType::Json);
        assert_eq!(field1.discriminator, None);

        // With discriminator
        let field2 = FieldInfo::new("pet", "pet", SqlType::Json).discriminator("pet_type");
        assert_eq!(field2.discriminator, Some("pet_type"));

        // With discriminator_opt(None)
        let field3 = FieldInfo::new("pet", "pet", SqlType::Json).discriminator_opt(None);
        assert_eq!(field3.discriminator, None);

        // With discriminator_opt(Some)
        let field4 = FieldInfo::new("pet", "pet", SqlType::Json).discriminator_opt(Some("kind"));
        assert_eq!(field4.discriminator, Some("kind"));
    }

    // =========================================================================
    // InheritanceStrategy Tests
    // =========================================================================

    #[test]
    fn test_inheritance_strategy_default() {
        let strategy = InheritanceStrategy::default();
        assert_eq!(strategy, InheritanceStrategy::None);
        assert!(!strategy.is_inheritance());
        assert!(!strategy.uses_discriminator());
        assert!(!strategy.requires_join());
    }

    #[test]
    fn test_inheritance_strategy_single() {
        let strategy = InheritanceStrategy::Single;
        assert!(strategy.is_inheritance());
        assert!(strategy.uses_discriminator());
        assert!(!strategy.requires_join());
    }

    #[test]
    fn test_inheritance_strategy_joined() {
        let strategy = InheritanceStrategy::Joined;
        assert!(strategy.is_inheritance());
        assert!(!strategy.uses_discriminator());
        assert!(strategy.requires_join());
    }

    #[test]
    fn test_inheritance_strategy_concrete() {
        let strategy = InheritanceStrategy::Concrete;
        assert!(strategy.is_inheritance());
        assert!(!strategy.uses_discriminator());
        assert!(!strategy.requires_join());
    }

    // =========================================================================
    // InheritanceInfo Tests
    // =========================================================================

    #[test]
    fn test_inheritance_info_none() {
        let info = InheritanceInfo::none();
        assert_eq!(info.strategy, InheritanceStrategy::None);
        assert!(info.parent.is_none());
        assert!(info.discriminator_value.is_none());
        assert!(!info.is_child());
        assert!(!info.is_base());
    }

    #[test]
    fn test_inheritance_info_single_table_base() {
        let info = InheritanceInfo::single_table();
        assert_eq!(info.strategy, InheritanceStrategy::Single);
        assert!(info.parent.is_none());
        assert!(info.is_base());
        assert!(!info.is_child());
    }

    #[test]
    fn test_inheritance_info_joined_table_base() {
        let info = InheritanceInfo::joined_table();
        assert_eq!(info.strategy, InheritanceStrategy::Joined);
        assert!(info.parent.is_none());
        assert!(info.is_base());
        assert!(!info.is_child());
    }

    #[test]
    fn test_inheritance_info_concrete_table_base() {
        let info = InheritanceInfo::concrete_table();
        assert_eq!(info.strategy, InheritanceStrategy::Concrete);
        assert!(info.parent.is_none());
        assert!(info.is_base());
        assert!(!info.is_child());
    }

    #[test]
    fn test_inheritance_info_child() {
        let info = InheritanceInfo::child("employees");
        assert_eq!(info.parent, Some("employees"));
        assert!(info.is_child());
        assert!(!info.is_base());
    }

    #[test]
    fn test_inheritance_info_child_with_discriminator_value() {
        let info = InheritanceInfo::child("employees").with_discriminator_value("manager");
        assert_eq!(info.parent, Some("employees"));
        assert_eq!(info.discriminator_value, Some("manager"));
        assert!(info.is_child());
    }

    #[test]
    fn test_inheritance_info_single_table_with_discriminator_column() {
        let info = InheritanceInfo::single_table().with_discriminator_column("type");
        assert_eq!(info.strategy, InheritanceStrategy::Single);
        assert_eq!(info.discriminator_column, Some("type"));
        assert!(info.is_base());
    }
}
