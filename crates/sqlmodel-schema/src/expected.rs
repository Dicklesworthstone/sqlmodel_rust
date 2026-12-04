//! Expected schema extraction from Model definitions.
//!
//! This module provides utilities to extract the "expected" database schema
//! from Rust Model definitions, which can then be compared against the
//! actual database schema obtained via introspection.

use crate::introspect::{
    CheckConstraintInfo, ColumnInfo, DatabaseSchema, Dialect, ForeignKeyInfo, IndexInfo,
    ParsedSqlType, TableInfo, UniqueConstraintInfo,
};
use sqlmodel_core::{FieldInfo, InheritanceStrategy, Model};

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
    fn table_schema(dialect: Dialect) -> TableInfo {
        table_schema_from_model::<Self>(dialect)
    }
}

// Blanket implementation for all Model types
impl<M: Model> ModelSchema for M {}

// ============================================================================
// Schema Extraction Functions
// ============================================================================

/// Extract a TableInfo from a Model type, including the parent constraint that
/// joined inheritance creates on the child's complete primary key.
pub fn table_schema_from_model<M: Model>(dialect: Dialect) -> TableInfo {
    let mut table = table_schema_from_fields(dialect, M::TABLE_NAME, M::fields(), M::PRIMARY_KEY);
    let inheritance = M::inheritance();
    if inheritance.strategy == InheritanceStrategy::Joined
        && let Some(parent) = inheritance.parent
    {
        // CreateTable emits one constraint over the whole tuple, in the child's
        // declared key order. Keep the same name on every member so the differ
        // preserves a composite constraint rather than splitting it into scalar
        // references. Omitting this implicit constraint makes a model-derived
        // migration drop the very foreign key that joined CREATE TABLE added.
        let name = format!("fk_{}_parent", M::TABLE_NAME);
        let parent = crate::introspect::resolve_table_reference(parent, M::TABLE_NAME, dialect);
        table
            .foreign_keys
            .extend(M::PRIMARY_KEY.iter().map(|column| ForeignKeyInfo {
                name: Some(name.clone()),
                column: (*column).to_owned(),
                foreign_table: parent.clone(),
                foreign_column: (*column).to_owned(),
                on_delete: Some("CASCADE".to_owned()),
                on_update: None,
                deferrability: sqlmodel_core::ForeignKeyDeferrability::NotDeferrable,
            }));
    }
    table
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
pub fn table_schema_from_fields(
    dialect: Dialect,
    table_name: &str,
    fields: &[FieldInfo],
    primary_key_cols: &[&str],
) -> TableInfo {
    let mut columns = Vec::with_capacity(fields.len());
    let mut foreign_keys = Vec::new();
    let mut unique_constraints = Vec::new();
    let mut indexes = Vec::new();
    let mut check_constraints = Vec::new();

    // Keep schema planning consistent with model DML and CREATE TABLE:
    // computed/hybrid metadata belongs to serialization, not storage.
    for field in fields.iter().filter(|field| !field.computed) {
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
            sqlite_generated: None,
            mysql: None,
            postgres: None,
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

        // Extract foreign key if present
        if let Some(fk_ref) = field.foreign_key
            && let Some((ref_table, ref_col)) = parse_fk_reference(fk_ref, dialect)
        {
            foreign_keys.push(ForeignKeyInfo {
                deferrability: field.foreign_key_deferrability.unwrap_or_default(),
                name: Some(format!("fk_{}_{}", table_name, field.column_name)),
                column: field.column_name.to_string(),
                foreign_table: crate::introspect::resolve_table_reference(
                    &ref_table, table_name, dialect,
                ),
                foreign_column: ref_col,
                on_delete: field.on_delete.map(|a| a.as_sql().to_string()),
                on_update: field.on_update.map(|a| a.as_sql().to_string()),
            });
        }

        // Extract unique constraint if present (and not part of PK)
        if field.unique && !field.primary_key {
            unique_constraints.push(UniqueConstraintInfo {
                postgres: None,
                sqlite_key_collations: Vec::new(),
                name: Some(format!("uk_{}_{}", table_name, field.column_name)),
                columns: vec![field.column_name.to_string()],
            });
        }

        // Extract index if present
        if let Some(idx_name) = field.index {
            indexes.push(IndexInfo {
                native_terms: None,
                sqlite_key_collations: Vec::new(),
                name: idx_name.to_string(),
                sqlite_terms: None,
                columns: vec![field.column_name.to_string()],
                unique: false,
                index_type: None,
                primary: false,
            });
        }
    }

    TableInfo {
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
    }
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
