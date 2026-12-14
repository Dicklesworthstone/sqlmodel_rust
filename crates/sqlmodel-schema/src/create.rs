//! CREATE TABLE statement builder.

#[cfg(test)]
use sqlmodel_core::quote_ident;
use sqlmodel_core::{Dialect, FieldInfo, ForeignKeyDeferrability, InheritanceStrategy, Model};
use std::marker::PhantomData;

use crate::introspect::{ForeignKeyInfo, UniqueConstraintInfo};

/// Builder for CREATE TABLE statements.
///
/// Output is generated for a [`Dialect`]: identifier quoting and the spelling of
/// an auto-increment primary key differ per engine. The default is SQLite (the
/// historical behaviour of this builder); call [`Self::dialect`] with
/// `conn.dialect()` for PostgreSQL or MySQL.
#[derive(Debug)]
pub struct CreateTable<M: Model> {
    if_not_exists: bool,
    dialect: Dialect,
    _marker: PhantomData<M>,
}

impl<M: Model> CreateTable<M> {
    /// Create a new CREATE TABLE builder (SQLite dialect).
    pub fn new() -> Self {
        Self {
            if_not_exists: false,
            dialect: Dialect::Sqlite,
            _marker: PhantomData,
        }
    }

    /// Generate SQL for `dialect` (identifier quoting, auto-increment form).
    pub fn dialect(mut self, dialect: Dialect) -> Self {
        self.dialect = dialect;
        self
    }

    /// Add IF NOT EXISTS clause.
    pub fn if_not_exists(mut self) -> Self {
        self.if_not_exists = true;
        self
    }

    /// Build the CREATE TABLE SQL.
    ///
    /// # Inheritance Handling
    ///
    /// - **Single Table Inheritance (child)**: Returns empty string (child uses parent's table)
    /// - **Joined Table Inheritance (child)**: Adds FK constraint to parent table
    /// - **Concrete Table Inheritance**: Each model gets independent table (normal behavior)
    ///
    /// Invalid foreign-key groups, unsupported inheritance changes and MySQL
    /// deferral requests produce a refusal statement. [`crate::create_all`]
    /// checks these statements before executing any DDL in its batch.
    pub fn build(&self) -> String {
        let fields = M::fields();
        if unsupported_model_generated_policy::<M>(self.dialect) {
            return crate::ddl::UNSUPPORTED_GENERATED_COLUMN.into();
        }
        if let Some(refusal) = unsupported_model_unique_policy::<M>(self.dialect) {
            return refusal.into();
        }
        if let Some(refusal) = unsupported_model_fk_policy::<M>(self.dialect) {
            return refusal.into();
        }
        let inheritance = M::inheritance();
        let q = |name: &str| self.dialect.quote_identifier(name);

        // Single table inheritance: child models don't create their own table
        // They share the parent's table and are distinguished by the discriminator column
        if inheritance.strategy == InheritanceStrategy::None
            && inheritance.parent.is_some()
            && inheritance.discriminator_value.is_some()
        {
            tracing::debug!(
                target: "sqlmodel_schema::inheritance",
                model = %M::TABLE_NAME,
                parent = ?inheritance.parent,
                "skipping table creation for STI child model"
            );
            // This is a single table inheritance child - no table to create
            // Child-specific columns are handled by higher-level schema planning (e.g. SchemaBuilder)
            return String::new();
        }

        let foreign_keys =
            match crate::expected::model_foreign_keys(self.dialect, M::TABLE_NAME, fields) {
                Ok(keys) => keys,
                Err(_) => return crate::ddl::UNSUPPORTED_COMPOSITE_FK.into(),
            };
        let unique_groups =
            match crate::expected::model_unique_constraints(self.dialect, M::TABLE_NAME, fields) {
                Ok(constraints) => constraints
                    .into_iter()
                    .filter(|constraint| {
                        constraint.name.as_deref().is_some_and(|name| {
                            fields.iter().any(|field| field.unique_group == Some(name))
                        })
                    })
                    .collect::<Vec<_>>(),
                Err(_) => return crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION.into(),
            };

        let mut sql = String::from("CREATE TABLE ");

        if self.if_not_exists {
            sql.push_str("IF NOT EXISTS ");
        }

        sql.push_str(&crate::introspect::quote_table_reference(
            M::TABLE_NAME,
            self.dialect,
        ));
        sql.push_str(" (\n");

        let mut column_defs = Vec::new();
        let mut constraints = Vec::new();
        let mut foreign_clauses = foreign_key_clauses(self.dialect, &foreign_keys).into_iter();
        let mut rendered_groups = std::collections::HashSet::new();

        // SQLite auto-increment requires `INTEGER PRIMARY KEY` on the column itself.
        // When we detect a single-column PK marked `auto_increment`, we embed the PK
        // constraint in the column definition and skip the table-level PK clause.
        let embedded_autoinc_pk: Option<&str> = {
            let pk_cols = M::PRIMARY_KEY;
            if pk_cols.len() == 1 {
                let pk = pk_cols[0];
                let has_autoinc_pk = fields.iter().any(|f| {
                    !f.computed && f.column_name == pk && f.primary_key && f.auto_increment
                });
                if has_autoinc_pk { Some(pk) } else { None }
            } else {
                None
            }
        };

        // Model metadata also describes serialization-only computed/hybrid
        // fields. They have no physical column and cannot contribute DDL.
        for field in fields.iter().filter(|field| !field.computed) {
            let embed_pk = embedded_autoinc_pk.is_some_and(|col| {
                col == field.column_name && field.primary_key && field.auto_increment
            });
            column_defs.push(self.column_definition(field, embed_pk));

            // Collect constraints
            if field.unique && !field.primary_key {
                let constraint_name = format!("uk_{}_{}", M::TABLE_NAME, field.column_name);
                let constraint = format!(
                    "CONSTRAINT {} UNIQUE ({})",
                    q(&constraint_name),
                    q(field.column_name)
                );
                constraints.push(constraint);
            }
            if field.foreign_key.is_some()
                && field
                    .foreign_key_group
                    .is_none_or(|name| rendered_groups.insert(name))
                && let Some(clause) = foreign_clauses.next()
            {
                constraints.push(clause);
            }
        }

        constraints.extend(unique_constraint_clauses(self.dialect, &unique_groups));

        // For joined table inheritance child models, add FK to parent table
        if inheritance.strategy == InheritanceStrategy::Joined
            && let Some(parent_table) = inheritance.parent
        {
            // In joined inheritance, the child's primary key columns are also a foreign key
            // to the parent table's primary key columns (same column names).
            let pk_cols = M::PRIMARY_KEY;
            if !pk_cols.is_empty() {
                let quoted_child_cols: Vec<String> = pk_cols.iter().map(|c| q(c)).collect();
                let quoted_parent_cols = quoted_child_cols.clone();
                let constraint_name = format!("fk_{}_parent", M::TABLE_NAME);
                if foreign_keys.iter().any(|key| {
                    key.name.as_deref().is_some_and(|name| {
                        constraint_names_equal(self.dialect, name, &constraint_name)
                    })
                }) {
                    return crate::ddl::UNSUPPORTED_COMPOSITE_FK.into();
                }
                let fk_sql = format!(
                    "CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {}({}) ON DELETE CASCADE",
                    q(&constraint_name),
                    quoted_child_cols.join(", "),
                    crate::introspect::quote_table_reference(
                        &crate::introspect::resolve_table_reference(
                            parent_table,
                            M::TABLE_NAME,
                            self.dialect
                        ),
                        self.dialect
                    ),
                    quoted_parent_cols.join(", ")
                );
                tracing::debug!(
                    target: "sqlmodel_schema::inheritance",
                    model = %M::TABLE_NAME,
                    parent = %parent_table,
                    fk_constraint = %constraint_name,
                    "added joined inheritance foreign key to parent primary key"
                );
                constraints.push(fk_sql);
            }
        }

        // Add primary key constraint (unless embedded for SQLite-style auto-increment single PK).
        let pk_cols = M::PRIMARY_KEY;
        if !pk_cols.is_empty() {
            let embedded = embedded_autoinc_pk.is_some_and(|pk| pk_cols == [pk]);
            if !embedded {
                let quoted_pk: Vec<String> = pk_cols.iter().map(|c| q(c)).collect();
                let mut constraint = String::new();
                constraint.push_str("PRIMARY KEY (");
                constraint.push_str(&quoted_pk.join(", "));
                constraint.push(')');
                constraints.insert(0, constraint);
            }
        }

        // Combine column definitions and constraints
        let all_parts: Vec<_> = column_defs.into_iter().chain(constraints).collect();

        sql.push_str(&all_parts.join(",\n  "));
        sql.push_str("\n)");

        sql
    }

    /// Check if this model should skip table creation.
    ///
    /// Returns true for single table inheritance child models, which
    /// share their parent's table rather than having their own.
    pub fn should_skip_table_creation() -> bool {
        let inheritance = M::inheritance();
        // Single table inheritance child: has parent + discriminator_value but no explicit strategy
        inheritance.strategy == InheritanceStrategy::None
            && inheritance.parent.is_some()
            && inheritance.discriminator_value.is_some()
    }

    fn column_definition(&self, field: &FieldInfo, embed_primary_key: bool) -> String {
        let mut def = String::from("  ");
        def.push_str(&self.dialect.quote_identifier(field.column_name));
        def.push(' ');

        if embed_primary_key {
            // A single-column auto-increment primary key; every engine spells it
            // differently, and getting this wrong silently yields a key that never
            // auto-assigns (which is what happened on PostgreSQL and MySQL before the
            // builder knew its dialect).
            let sql_type = field.effective_sql_type_for(self.dialect);
            match self.dialect {
                // Only `INTEGER PRIMARY KEY` is rowid-backed and auto-assigning in SQLite.
                Dialect::Sqlite => def.push_str("INTEGER PRIMARY KEY"),
                Dialect::Postgres => {
                    def.push_str(&sql_type);
                    def.push_str(" PRIMARY KEY");
                    // A user-specified SERIAL/BIGSERIAL already auto-assigns.
                    if field.default.is_none() && !crate::ddl::postgres_is_serial(&sql_type) {
                        def.push_str(" GENERATED BY DEFAULT AS IDENTITY");
                    }
                }
                Dialect::Mysql => {
                    def.push_str(&sql_type);
                    def.push_str(" NOT NULL AUTO_INCREMENT PRIMARY KEY");
                }
            }
        } else {
            def.push_str(&field.effective_sql_type_for(self.dialect));
            if let Some(generated) = field.generated {
                def.push(' ');
                def.push_str(&generated.sql_clause());
            }
            if !field.nullable && !field.auto_increment {
                def.push_str(" NOT NULL");
            }
        }

        if let Some(default) = field.default {
            def.push_str(" DEFAULT ");
            def.push_str(&crate::ddl::format_default(default, self.dialect));
        }

        // Declared CHECK constraints (`#[sqlmodel(check = "...")]` /
        // `sa_column(check = ...)`) were carried in the metadata but never
        // rendered until 2026-09. Every dialect accepts them inline.
        for constraint in field.column_constraints {
            let expression = crate::ddl::model_check_expression(constraint);
            def.push_str(" CHECK (");
            def.push_str(expression);
            def.push(')');
        }

        // MySQL takes the column comment inline; PostgreSQL needs a separate
        // `COMMENT ON COLUMN` (emitted by `SchemaBuilder`); SQLite has none.
        if self.dialect == Dialect::Mysql
            && let Some(comment) = field.column_comment
        {
            def.push_str(" COMMENT '");
            def.push_str(&comment.replace('\'', "''"));
            def.push('\'');
        }

        def
    }
}

fn unsupported_model_generated_policy<M: Model>(dialect: Dialect) -> bool {
    sqlmodel_core::validate_model_generated_columns::<M>().is_err()
        || (dialect == Dialect::Mysql
            && M::fields().iter().any(|field| {
                field
                    .generated
                    .is_some_and(|generated| generated.expression.contains('\\'))
            }))
}

fn constraint_names_equal(dialect: Dialect, left: &str, right: &str) -> bool {
    match dialect {
        Dialect::Postgres => left == right,
        Dialect::Sqlite | Dialect::Mysql => left.eq_ignore_ascii_case(right),
    }
}

fn unique_constraint_clauses(
    dialect: Dialect,
    constraints: &[UniqueConstraintInfo],
) -> Vec<String> {
    constraints
        .iter()
        .map(|constraint| {
            let columns = constraint
                .columns
                .iter()
                .map(|column| dialect.quote_identifier(column))
                .collect::<Vec<_>>()
                .join(", ");
            format!(
                "CONSTRAINT {} UNIQUE ({columns})",
                dialect.quote_identifier(constraint.name.as_deref().unwrap_or_default()),
            )
        })
        .collect()
}

/// The expected-schema extractor returns each validated group contiguously,
/// retaining declaration order. Render complete groups, never scalar fragments.
fn foreign_key_clauses(dialect: Dialect, keys: &[ForeignKeyInfo]) -> Vec<String> {
    let mut clauses = Vec::new();
    let mut start = 0;
    while let Some(first) = keys.get(start) {
        let end = start
            + keys[start..]
                .iter()
                .take_while(|member| member.name == first.name)
                .count();
        let members = &keys[start..end];
        let local: Vec<_> = members
            .iter()
            .map(|member| dialect.quote_identifier(&member.column))
            .collect();
        let remote: Vec<_> = members
            .iter()
            .map(|member| dialect.quote_identifier(&member.foreign_column))
            .collect();
        let mut clause = format!(
            "CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {}({})",
            dialect.quote_identifier(first.name.as_deref().unwrap_or_default()),
            local.join(", "),
            crate::introspect::quote_table_reference(&first.foreign_table, dialect),
            remote.join(", "),
        );
        if let Some(action) = &first.on_delete {
            clause.push_str(" ON DELETE ");
            clause.push_str(action);
        }
        if let Some(action) = &first.on_update {
            clause.push_str(" ON UPDATE ");
            clause.push_str(action);
        }
        if first.deferrability != ForeignKeyDeferrability::NotDeferrable {
            clause.push(' ');
            clause.push_str(first.deferrability.as_sql());
        }
        clauses.push(clause);
        start = end;
    }
    clauses
}

impl<M: Model> Default for CreateTable<M> {
    fn default() -> Self {
        Self::new()
    }
}

fn unsupported_model_unique_policy<M: Model>(dialect: Dialect) -> Option<&'static str> {
    let inheritance = M::inheritance();
    let physical_table = if CreateTable::<M>::should_skip_table_creation() {
        inheritance.parent.unwrap_or(M::TABLE_NAME)
    } else {
        M::TABLE_NAME
    };
    let constraints =
        match crate::expected::model_unique_constraints(dialect, physical_table, M::fields()) {
            Ok(constraints) => constraints,
            Err(_) => return Some(crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION),
        };
    if crate::expected::validate_inherited_unique_groups::<M>(dialect).is_err() {
        return Some(crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION);
    }
    if inheritance.strategy == InheritanceStrategy::Joined
        && inheritance.parent.is_some()
        && constraints.iter().any(|constraint| {
            constraint.name.as_deref().is_some_and(|name| {
                constraint_names_equal(dialect, name, &format!("fk_{}_parent", M::TABLE_NAME))
            })
        })
    {
        return Some(crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION);
    }
    if CreateTable::<M>::should_skip_table_creation() && sti_unique_additions::<M>(dialect).is_err()
    {
        return Some(crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION);
    }
    None
}

/// Adding any UNIQUE constraint to an existing SQLite table needs the rebuild path.
/// Native engines can add it atomically with any new subtype columns.
fn sti_unique_additions<M: Model>(dialect: Dialect) -> Result<Vec<UniqueConstraintInfo>, ()> {
    let inheritance = M::inheritance();
    let Some(parent_table) = inheritance.parent else {
        return Ok(Vec::new());
    };
    let parent_fields = inheritance
        .parent_fields_fn
        .map_or(&[][..], |fields| fields());
    let parent = crate::expected::model_unique_constraints(dialect, parent_table, parent_fields)
        .map_err(|_| ())?;
    let child = crate::expected::model_unique_constraints(dialect, parent_table, M::fields())
        .map_err(|_| ())?;
    let parent_foreign_keys =
        crate::expected::model_foreign_keys(dialect, parent_table, parent_fields)
            .map_err(|_| ())?;
    let mut additions = Vec::new();
    for constraint in child {
        let name = constraint.name.as_deref().ok_or(())?;
        if let Some(previous) = parent.iter().find(|previous| {
            previous
                .name
                .as_deref()
                .is_some_and(|previous| constraint_names_equal(dialect, previous, name))
        }) {
            if constraint.name != previous.name || constraint.columns != previous.columns {
                return Err(());
            }
            continue;
        }
        if parent_foreign_keys.iter().any(|key| {
            key.name
                .as_deref()
                .is_some_and(|previous| constraint_names_equal(dialect, previous, name))
        }) || parent_fields.iter().any(|field| {
            !field.computed
                && field
                    .index
                    .is_some_and(|previous| constraint_names_equal(dialect, previous, name))
        }) {
            return Err(());
        }
        additions.push(constraint);
    }
    if dialect == Dialect::Sqlite && !additions.is_empty() {
        return Err(());
    }
    Ok(additions)
}

/// Inheritance owns existing physical constraints. Refuse annotations that
/// the CREATE/ADD COLUMN mapping cannot apply instead of discarding them.
fn unsupported_model_fk_policy<M: Model>(dialect: Dialect) -> Option<&'static str> {
    let fields = M::fields();
    let inheritance = M::inheritance();
    let physical_table = if CreateTable::<M>::should_skip_table_creation() {
        inheritance.parent.unwrap_or(M::TABLE_NAME)
    } else {
        M::TABLE_NAME
    };
    let keys = match crate::expected::model_foreign_keys(dialect, physical_table, fields) {
        Ok(keys) => keys,
        Err(_) => return Some(crate::ddl::UNSUPPORTED_COMPOSITE_FK),
    };
    if inheritance.strategy == InheritanceStrategy::Joined
        && inheritance.parent.is_some()
        && keys.iter().any(|key| {
            key.name.as_deref().is_some_and(|name| {
                constraint_names_equal(dialect, name, &format!("fk_{}_parent", M::TABLE_NAME))
            })
        })
    {
        return Some(crate::ddl::UNSUPPORTED_COMPOSITE_FK);
    }
    if inheritance.strategy == InheritanceStrategy::Joined
        && inheritance.parent.is_some()
        && fields.iter().any(|field| {
            !field.computed
                && M::PRIMARY_KEY.contains(&field.column_name)
                && field.foreign_key_deferrability.unwrap_or_default()
                    != ForeignKeyDeferrability::NotDeferrable
        })
    {
        return Some(crate::ddl::UNSUPPORTED_INHERITED_FK_DEFERRABILITY);
    }
    if inheritance.strategy == InheritanceStrategy::None
        && inheritance.discriminator_value.is_some()
        && let Some(parent_table) = inheritance.parent
    {
        let parent_fields = inheritance
            .parent_fields_fn
            .map_or(&[][..], |fields| fields());
        if sti_group_additions::<M>(dialect).is_err() {
            return Some(crate::ddl::UNSUPPORTED_COMPOSITE_FK);
        }
        for field in fields
            .iter()
            .filter(|field| !field.computed && field.foreign_key_group.is_none())
        {
            let Some(policy) = field.foreign_key_deferrability else {
                continue;
            };
            let Some(parent) = parent_fields
                .iter()
                .find(|parent| !parent.computed && parent.column_name == field.column_name)
            else {
                continue;
            };
            let target = |field: &FieldInfo| {
                let (table, column) =
                    crate::expected::parse_fk_reference(field.foreign_key?, dialect)?;
                Some((
                    crate::introspect::resolve_table_reference(&table, parent_table, dialect),
                    column,
                ))
            };
            let same_target = match (target(field), target(parent)) {
                (Some((left_table, left_column)), Some((right_table, right_column))) => {
                    if dialect == Dialect::Sqlite {
                        left_table.eq_ignore_ascii_case(&right_table)
                            && left_column.eq_ignore_ascii_case(&right_column)
                    } else {
                        left_table == right_table && left_column == right_column
                    }
                }
                _ => false,
            };
            if !same_target || policy != parent.foreign_key_deferrability.unwrap_or_default() {
                return Some(crate::ddl::UNSUPPORTED_INHERITED_FK_DEFERRABILITY);
            }
        }
    }
    if dialect == Dialect::Mysql
        && fields.iter().any(|field| {
            !field.computed
                && field.foreign_key_deferrability.unwrap_or_default()
                    != ForeignKeyDeferrability::NotDeferrable
        })
    {
        return Some(crate::ddl::UNSUPPORTED_FK_DEFERRABILITY);
    }
    None
}

/// Determine which explicitly named constraints an STI child adds to its
/// parent's physical table. Repeated inherited definitions must be complete
/// and identical; SQLite can only add a new single-column inline reference.
fn sti_group_additions<M: Model>(dialect: Dialect) -> Result<Vec<ForeignKeyInfo>, ()> {
    let inheritance = M::inheritance();
    let Some(parent_table) = inheritance.parent else {
        return Ok(Vec::new());
    };
    let parent_fields = inheritance
        .parent_fields_fn
        .map_or(&[][..], |fields| fields());
    let child_fields = M::fields();
    let child_keys =
        crate::expected::model_foreign_keys(dialect, parent_table, child_fields).map_err(|_| ())?;
    let parent_keys = crate::expected::model_foreign_keys(dialect, parent_table, parent_fields)
        .map_err(|_| ())?;
    let mut additions = Vec::new();
    let mut visited = Vec::new();
    for name in child_fields
        .iter()
        .filter_map(|field| field.foreign_key_group)
    {
        if visited.contains(&name) {
            continue;
        }
        visited.push(name);
        let members: Vec<_> = child_keys
            .iter()
            .filter(|key| key.name.as_deref() == Some(name))
            .collect();
        let inherited: Vec<_> = parent_keys
            .iter()
            .filter(|key| {
                key.name
                    .as_deref()
                    .is_some_and(|previous| constraint_names_equal(dialect, previous, name))
            })
            .collect();
        if !inherited.is_empty() {
            if members.len() != inherited.len()
                || members.iter().zip(&inherited).any(|(member, previous)| {
                    member.column != previous.column
                        || member.foreign_table != previous.foreign_table
                        || member.foreign_column != previous.foreign_column
                        || member.deferrability != previous.deferrability
                        || member.on_delete.as_deref().unwrap_or("NO ACTION")
                            != previous.on_delete.as_deref().unwrap_or("NO ACTION")
                        || member.on_update.as_deref().unwrap_or("NO ACTION")
                            != previous.on_update.as_deref().unwrap_or("NO ACTION")
                })
            {
                return Err(());
            }
            continue;
        }
        if crate::expected::model_unique_constraints(dialect, parent_table, parent_fields)
            .map_err(|_| ())?
            .iter()
            .any(|constraint| {
                constraint
                    .name
                    .as_deref()
                    .is_some_and(|previous| constraint_names_equal(dialect, name, previous))
            })
        {
            return Err(());
        }
        for member in &members {
            let existing = parent_fields
                .iter()
                .any(|field| !field.computed && field.column_name == member.column);
            let child = child_fields
                .iter()
                .find(|field| field.column_name == member.column)
                .ok_or(())?;
            if !existing && (child.primary_key || M::PRIMARY_KEY.contains(&child.column_name)) {
                return Err(());
            }
            if dialect == Dialect::Sqlite && (members.len() > 1 || existing) {
                return Err(());
            }
        }
        additions.extend(members.into_iter().cloned());
    }
    Ok(additions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlmodel_core::{FieldInfo, Row, SqlType, Value};

    // Test model for CREATE TABLE generation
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
                FieldInfo::new("name", "name", SqlType::Text).unique(true),
                FieldInfo::new("age", "age", SqlType::Integer).nullable(true),
                FieldInfo::new("team_id", "team_id", SqlType::BigInt)
                    .nullable(true)
                    .foreign_key("teams.id"),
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
    fn create_table_is_dialect_aware() {
        let mysql = CreateTable::<TestHero>::new()
            .dialect(Dialect::Mysql)
            .build();
        assert!(mysql.contains("CREATE TABLE `heroes`"), "{mysql}");
        assert!(
            mysql.contains("`id` BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY"),
            "{mysql}"
        );
        assert!(!mysql.contains('"'), "{mysql}");

        let pg = CreateTable::<TestHero>::new()
            .dialect(Dialect::Postgres)
            .build();
        assert!(
            pg.contains("\"id\" BIGINT PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY"),
            "{pg}"
        );

        // Default (SQLite) output is unchanged: rowid-backed INTEGER PRIMARY KEY.
        let sqlite = CreateTable::<TestHero>::new().build();
        assert!(sqlite.contains("\"id\" INTEGER PRIMARY KEY"), "{sqlite}");

        let idx = SchemaBuilder::new()
            .dialect(Dialect::Mysql)
            .create_index("ix_heroes_name", "heroes", &["name"], false)
            .build();
        assert_eq!(idx[0], "CREATE INDEX `ix_heroes_name` ON `heroes` (`name`)");
    }

    #[test]
    fn test_create_table_basic() {
        let sql = CreateTable::<TestHero>::new().build();
        assert!(sql.starts_with("CREATE TABLE \"heroes\""));
        assert!(sql.contains("\"id\" INTEGER PRIMARY KEY"));
        assert!(sql.contains("\"name\" TEXT NOT NULL"));
        assert!(sql.contains("\"age\" INTEGER"));
        assert!(sql.contains("\"team_id\" BIGINT"));
    }

    #[test]
    fn test_create_table_if_not_exists() {
        let sql = CreateTable::<TestHero>::new().if_not_exists().build();
        assert!(sql.starts_with("CREATE TABLE IF NOT EXISTS \"heroes\""));
    }

    #[test]
    fn test_create_table_primary_key() {
        let sql = CreateTable::<TestHero>::new().build();
        assert!(sql.contains("\"id\" INTEGER PRIMARY KEY"));
    }

    #[test]
    fn test_create_table_unique_constraint() {
        let sql = CreateTable::<TestHero>::new().build();
        assert!(sql.contains("CONSTRAINT \"uk_heroes_name\" UNIQUE (\"name\")"));
    }

    #[test]
    fn test_create_table_foreign_key() {
        let sql = CreateTable::<TestHero>::new().build();
        assert!(sql.contains("FOREIGN KEY (\"team_id\") REFERENCES \"teams\"(\"id\")"));
    }

    #[test]
    fn test_create_table_auto_increment() {
        let sql = CreateTable::<TestHero>::new().build();
        assert!(sql.contains("\"id\" INTEGER PRIMARY KEY"));
    }

    #[test]
    fn test_schema_builder_single_table() {
        let statements = SchemaBuilder::new().create_table::<TestHero>().build();
        assert_eq!(statements.len(), 1);
        assert!(statements[0].contains("CREATE TABLE IF NOT EXISTS \"heroes\""));
    }

    #[test]
    fn test_schema_builder_with_index() {
        let statements = SchemaBuilder::new()
            .create_table::<TestHero>()
            .create_index("idx_hero_name", "heroes", &["name"], false)
            .build();
        assert_eq!(statements.len(), 2);
        assert!(
            statements[1]
                .contains("CREATE INDEX IF NOT EXISTS \"idx_hero_name\" ON \"heroes\" (\"name\")")
        );
    }

    #[test]
    fn test_schema_builder_unique_index() {
        let statements = SchemaBuilder::new()
            .create_index("idx_hero_email", "heroes", &["email"], true)
            .build();
        assert!(statements[0].contains("CREATE UNIQUE INDEX"));
    }

    #[test]
    fn test_schema_builder_raw_sql() {
        let statements = SchemaBuilder::new()
            .raw("ALTER TABLE heroes ADD COLUMN power TEXT")
            .build();
        assert_eq!(statements.len(), 1);
        assert_eq!(statements[0], "ALTER TABLE heroes ADD COLUMN power TEXT");
    }

    #[test]
    fn test_schema_builder_multi_column_index() {
        let statements = SchemaBuilder::new()
            .create_index("idx_hero_name_age", "heroes", &["name", "age"], false)
            .build();
        assert!(statements[0].contains("ON \"heroes\" (\"name\", \"age\")"));
    }

    // Test model with default values
    struct TestWithDefault;

    impl Model for TestWithDefault {
        const TABLE_NAME: &'static str = "settings";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::Integer).primary_key(true),
                FieldInfo::new("is_active", "is_active", SqlType::Boolean).default("true"),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestWithDefault)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_create_table_default_value() {
        let sql = CreateTable::<TestWithDefault>::new().build();
        assert!(sql.contains("\"is_active\" BOOLEAN NOT NULL DEFAULT true"));
    }

    /// CHECK constraints and column comments declared on a model were carried
    /// in `FieldInfo` but never rendered until 2026-09.
    struct TestWithCheckAndComment;

    impl Model for TestWithCheckAndComment {
        const TABLE_NAME: &'static str = "people";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::Integer).primary_key(true),
                FieldInfo::new("age", "age", SqlType::Integer)
                    .column_constraints(&["age >= 0", "CHECK (age <= 150)"])
                    .column_comment("years, it's an int")
                    .index("idx_people_age"),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestWithCheckAndComment)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn check_constraints_and_comments_reach_the_ddl() {
        let sqlite = CreateTable::<TestWithCheckAndComment>::new()
            .dialect(Dialect::Sqlite)
            .build();
        assert!(
            sqlite.contains("\"age\" INTEGER NOT NULL CHECK (age >= 0) CHECK (age <= 150)"),
            "{sqlite}"
        );
        assert!(
            !sqlite.contains("COMMENT"),
            "SQLite has no column comments: {sqlite}"
        );

        let mysql = CreateTable::<TestWithCheckAndComment>::new()
            .dialect(Dialect::Mysql)
            .build();
        assert!(
            mysql.contains("CHECK (age >= 0) CHECK (age <= 150) COMMENT 'years, it''s an int'"),
            "{mysql}"
        );

        let statements = SchemaBuilder::new()
            .dialect(Dialect::Postgres)
            .create_table::<TestWithCheckAndComment>()
            .build();
        assert!(
            statements[0].contains("CHECK (age >= 0)"),
            "{}",
            statements[0]
        );
        assert!(!statements[0].contains("COMMENT"), "{}", statements[0]);
        assert_eq!(
            statements[1],
            "COMMENT ON COLUMN \"people\".\"age\" IS 'years, it''s an int'"
        );
        // `index = "..."` on a field was silently dropped by `create_table` until
        // 2026-09; callers had to repeat it through `create_index` by hand.
        assert_eq!(
            statements[2],
            "CREATE INDEX IF NOT EXISTS \"idx_people_age\" ON \"people\" (\"age\")"
        );
        assert_eq!(statements.len(), 3);

        let mysql_statements = SchemaBuilder::new()
            .dialect(Dialect::Mysql)
            .create_table::<TestWithCheckAndComment>()
            .build();
        assert_eq!(
            mysql_statements[1],
            "CREATE INDEX `idx_people_age` ON `people` (`age`)"
        );
    }

    // Test model with ON DELETE CASCADE
    struct TestWithOnDelete;

    impl Model for TestWithOnDelete {
        const TABLE_NAME: &'static str = "comments";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            use sqlmodel_core::ReferentialAction;
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt)
                    .nullable(true)
                    .primary_key(true)
                    .auto_increment(true),
                FieldInfo::new("post_id", "post_id", SqlType::BigInt)
                    .foreign_key("posts.id")
                    .on_delete(ReferentialAction::Cascade)
                    .on_update(ReferentialAction::NoAction),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestWithOnDelete)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_create_table_on_delete_cascade() {
        let sql = CreateTable::<TestWithOnDelete>::new().build();
        assert!(sql.contains("FOREIGN KEY (\"post_id\") REFERENCES \"posts\"(\"id\") ON DELETE CASCADE ON UPDATE NO ACTION"));
    }

    #[test]
    fn test_referential_action_as_sql() {
        use sqlmodel_core::ReferentialAction;
        assert_eq!(ReferentialAction::NoAction.as_sql(), "NO ACTION");
        assert_eq!(ReferentialAction::Restrict.as_sql(), "RESTRICT");
        assert_eq!(ReferentialAction::Cascade.as_sql(), "CASCADE");
        assert_eq!(ReferentialAction::SetNull.as_sql(), "SET NULL");
        assert_eq!(ReferentialAction::SetDefault.as_sql(), "SET DEFAULT");
    }

    #[test]
    fn test_referential_action_from_str() {
        use sqlmodel_core::ReferentialAction;
        assert_eq!(
            ReferentialAction::from_str("CASCADE"),
            Some(ReferentialAction::Cascade)
        );
        assert_eq!(
            ReferentialAction::from_str("cascade"),
            Some(ReferentialAction::Cascade)
        );
        assert_eq!(
            ReferentialAction::from_str("SET NULL"),
            Some(ReferentialAction::SetNull)
        );
        assert_eq!(
            ReferentialAction::from_str("SETNULL"),
            Some(ReferentialAction::SetNull)
        );
        assert_eq!(ReferentialAction::from_str("invalid"), None);
    }

    #[derive(sqlmodel_macros::Model)]
    struct TestDerivedSqlTypeOverride {
        #[sqlmodel(primary_key)]
        id: i64,

        #[sqlmodel(sql_type = "TIMESTAMP WITH TIME ZONE")]
        created_at: String,
    }

    #[test]
    fn test_create_table_sql_type_attribute_preserves_raw_string() {
        let sql = CreateTable::<TestDerivedSqlTypeOverride>::new().build();
        assert!(sql.contains("\"created_at\" TIMESTAMP WITH TIME ZONE NOT NULL"));
    }

    #[derive(sqlmodel_macros::Model)]
    #[sqlmodel(table = "computed_schema_model")]
    struct ComputedSchemaModel {
        #[sqlmodel(primary_key)]
        id: i64,
        name: String,
        #[sqlmodel(
            computed,
            column = "virtual_label",
            unique,
            index = "virtual_label_index",
            foreign_key = "labels.id",
            column_constraints = ["CHECK (virtual_label <> '')"],
            column_comment = "serialization only"
        )]
        label: String,
    }

    #[test]
    fn computed_fields_do_not_create_columns_constraints_indexes_or_schema_drift() {
        use crate::expected::ModelSchema;

        assert!(
            ComputedSchemaModel::fields()
                .iter()
                .any(|field| field.column_name == "virtual_label" && field.computed),
            "serialization metadata must retain computed fields"
        );
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let statements = SchemaBuilder::new()
                .dialect(dialect)
                .create_table::<ComputedSchemaModel>()
                .build();
            assert_eq!(statements.len(), 1, "{dialect:?}: {statements:?}");
            assert!(statements[0].contains(&dialect.quote_identifier("name")));
            assert!(!statements[0].contains("virtual_label"), "{statements:?}");
            assert!(!statements[0].contains("labels"), "{statements:?}");
            let schema = ComputedSchemaModel::table_schema(dialect);
            assert_eq!(
                schema
                    .columns
                    .iter()
                    .map(|column| column.name.as_str())
                    .collect::<Vec<_>>(),
                ["id", "name"],
                "{dialect:?}: {schema:?}"
            );
            assert!(schema.foreign_keys.is_empty());
            assert!(schema.unique_constraints.is_empty());
            assert!(schema.check_constraints.is_empty());
            assert!(schema.indexes.is_empty());
        }
    }

    #[derive(sqlmodel_macros::Model)]
    #[sqlmodel(table = "grouped_children")]
    struct GroupedSchemaChild {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(
            column = "parent_ref",
            foreign_key = "parents.id",
            foreign_key_group = "fk_grouped_parent",
            on_delete = "CASCADE",
            on_update = "RESTRICT"
        )]
        parent_id: i64,
        #[sqlmodel(foreign_key = "audits.id")]
        audit_id: i64,
        #[sqlmodel(
            foreign_key = "parents.tenant_id",
            foreign_key_group = "fk_grouped_parent",
            on_delete = "CASCADE",
            on_update = "RESTRICT"
        )]
        tenant_id: i64,
    }

    #[test]
    fn derived_groups_create_one_complete_constraint_in_each_dialect() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let q = |name| dialect.quote_identifier(name);
            let sql = CreateTable::<GroupedSchemaChild>::new()
                .dialect(dialect)
                .build();
            let expected = format!(
                "CONSTRAINT {} FOREIGN KEY ({}, {}) REFERENCES {}({}, {}) ON DELETE CASCADE ON UPDATE RESTRICT",
                q("fk_grouped_parent"),
                q("parent_ref"),
                q("tenant_id"),
                q("parents"),
                q("id"),
                q("tenant_id"),
            );
            assert!(sql.contains(&expected), "{dialect:?}: {sql}");
            assert_eq!(sql.matches("FOREIGN KEY").count(), 2, "{sql}");
            assert!(sql.contains(&q("fk_grouped_children_audit_id")));

            let table = crate::try_table_schema_from_model::<GroupedSchemaChild>(dialect)
                .expect("derived schema");
            let generated = crate::generator_for_dialect(dialect)
                .generate(&crate::diff::SchemaOperation::CreateTable(table))
                .join("\n");
            assert!(generated.contains(&expected), "{generated}");
            assert_eq!(generated.matches("FOREIGN KEY").count(), 2);
        }
    }

    #[derive(sqlmodel_macros::Model)]
    #[sqlmodel(table = "unique_members")]
    struct GroupedUniqueMember {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(column = "tenant_ref", unique_group = "uq_tenant_code")]
        tenant: String,
        #[sqlmodel(column = "member_code", unique_group = "uq_tenant_code", unique)]
        code: String,
    }

    #[test]
    fn named_unique_groups_reach_direct_and_generated_ddl_without_scalarizing() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let q = |name: &str| dialect.quote_identifier(name);
            let group = format!(
                "CONSTRAINT {} UNIQUE ({}, {})",
                q("uq_tenant_code"),
                q("tenant_ref"),
                q("member_code"),
            );
            let scalar = format!(
                "CONSTRAINT {} UNIQUE ({})",
                q("uk_unique_members_member_code"),
                q("member_code"),
            );
            let table = crate::try_table_schema_from_model::<GroupedUniqueMember>(dialect)
                .expect("complete unique groups");
            let generated = crate::generator_for_dialect(dialect)
                .generate(&crate::diff::SchemaOperation::CreateTable(table))
                .join("\n");
            let direct = CreateTable::<GroupedUniqueMember>::new()
                .dialect(dialect)
                .build();
            let batch = SchemaBuilder::new()
                .dialect(dialect)
                .create_table::<GroupedUniqueMember>()
                .build();
            assert_eq!(batch.len(), 1);
            let mut inline = vec![&direct, &batch[0]];
            if dialect == Dialect::Sqlite {
                // The SQLite migration generator installs named UNIQUE indexes
                // separately so the inverse can drop each one by name.
                let index = |name, columns: &[&str]| {
                    format!(
                        "CREATE UNIQUE INDEX main.{} ON {}({})",
                        q(name),
                        q("unique_members"),
                        columns
                            .iter()
                            .map(|name| q(name))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )
                };
                assert_eq!(generated.matches("CREATE UNIQUE INDEX").count(), 2);
                assert!(
                    generated.contains(&index("uq_tenant_code", &["tenant_ref", "member_code"])),
                    "{generated}"
                );
                assert!(
                    generated.contains(&index("uk_unique_members_member_code", &["member_code"])),
                    "{generated}"
                );
            } else {
                inline.push(&generated);
            }
            for sql in inline {
                assert_eq!(sql.matches(&group).count(), 1, "{sql}");
                assert_eq!(sql.matches(&scalar).count(), 1, "{sql}");
                assert_eq!(sql.matches(" UNIQUE (").count(), 2, "{sql}");
                if dialect == Dialect::Mysql {
                    assert!(sql.contains("`tenant_ref` VARCHAR(255)"), "{sql}");
                }
            }
        }
    }

    struct UniqueInheritance<const MODE: u8>;

    impl<const MODE: u8> Model for UniqueInheritance<MODE> {
        const TABLE_NAME: &'static str = "unique_child";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        fn fields() -> &'static [FieldInfo] {
            static EXISTING: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("tenant", "tenant_ref", SqlType::Text).unique_group("uq_existing"),
                FieldInfo::new("code", "code", SqlType::Text)
                    .unique(true)
                    .unique_group("uq_existing"),
            ];
            static NEW: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("tenant", "tenant_ref", SqlType::Text).unique_group("uq_new"),
                FieldInfo::new("extra", "extra_code", SqlType::Text)
                    .unique(true)
                    .unique_group("uq_new"),
            ];
            static PARTIAL: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("tenant", "tenant_ref", SqlType::Text).unique_group("uq_existing"),
            ];
            static COMPUTED: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("tenant", "tenant_ref", SqlType::Text).unique_group("uq_bad"),
                FieldInfo::new("computed", "computed", SqlType::Text)
                    .computed(true)
                    .unique_group("uq_bad"),
            ];
            static IMPLICIT: &[FieldInfo] = &[FieldInfo::new("id", "id", SqlType::BigInt)
                .primary_key(true)
                .unique_group("fk_unique_child_parent")];
            static SCALAR_ONLY: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("tenant", "tenant_ref", SqlType::Text).unique(true),
            ];
            static SCALAR_COLLISION: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("code", "code", SqlType::Text).unique(true),
            ];
            static COLLISION_PARENT: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("tenant", "tenant_ref", SqlType::Text)
                    .unique_group("uk_unique_base_code"),
                FieldInfo::new("code", "code", SqlType::Text).unique_group("uk_unique_base_code"),
            ];
            match MODE {
                0 => EXISTING,
                1 => NEW,
                2 | 3 => PARTIAL,
                5 => IMPLICIT,
                6 => SCALAR_ONLY,
                8 => SCALAR_COLLISION,
                9 => COLLISION_PARENT,
                _ => COMPUTED,
            }
        }
        fn inheritance() -> sqlmodel_core::InheritanceInfo {
            sqlmodel_core::InheritanceInfo {
                strategy: if MODE == 3 || MODE == 5 {
                    InheritanceStrategy::Joined
                } else {
                    InheritanceStrategy::None
                },
                parent: Some("unique_base"),
                parent_fields_fn: Some(if MODE == 8 {
                    UniqueInheritance::<9>::fields
                } else {
                    UniqueInheritance::<0>::fields
                }),
                discriminator_column: Some("type_"),
                discriminator_value: if MODE == 3 || MODE == 5 {
                    None
                } else {
                    Some("unique")
                },
            }
        }
        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }
        fn from_row(_: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self)
        }
        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }
        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn inherited_unique_groups_preserve_full_keys_and_refuse_partial_batches() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            assert!(
                SchemaBuilder::new()
                    .dialect(dialect)
                    .create_table::<UniqueInheritance<0>>()
                    .build()
                    .is_empty()
            );
            for refusal in [
                CreateTable::<UniqueInheritance<2>>::new()
                    .dialect(dialect)
                    .build(),
                CreateTable::<UniqueInheritance<3>>::new()
                    .dialect(dialect)
                    .build(),
                CreateTable::<UniqueInheritance<4>>::new()
                    .dialect(dialect)
                    .build(),
                CreateTable::<UniqueInheritance<5>>::new()
                    .dialect(dialect)
                    .build(),
            ] {
                assert_eq!(refusal, crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION);
            }
            assert!(crate::try_table_schema_from_model::<UniqueInheritance<2>>(dialect).is_err());
            assert!(crate::try_table_schema_from_model::<UniqueInheritance<3>>(dialect).is_err());
            assert!(crate::try_table_schema_from_model::<UniqueInheritance<5>>(dialect).is_err());
            assert_eq!(
                SchemaBuilder::new()
                    .dialect(dialect)
                    .raw("CREATE TABLE earlier (id INTEGER)")
                    .create_table::<UniqueInheritance<2>>()
                    .build(),
                [crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION]
            );
        }
        assert_eq!(
            SchemaBuilder::new()
                .raw("CREATE TABLE earlier (id INTEGER)")
                .create_table::<UniqueInheritance<1>>()
                .build(),
            [crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION]
        );
        // A subtype-only expected schema must not silently remove the base's
        // original UNIQUE group when adding a differently named group.
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let error = crate::try_table_schema_from_model::<UniqueInheritance<1>>(dialect)
                .expect_err("incomplete physical-table schema must refuse migration planning");
            assert!(error.to_string().contains("omits inherited UNIQUE group"));
            assert!(
                error
                    .to_string()
                    .contains("complete physical model or explicit TableInfo")
            );
            assert!(crate::try_table_schema_from_model::<UniqueInheritance<0>>(dialect).is_ok());
        }
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let statements = SchemaBuilder::new()
                .dialect(dialect)
                .create_table::<UniqueInheritance<1>>()
                .build();
            assert_eq!(statements.len(), 1, "{statements:?}");
            let q = |name| dialect.quote_identifier(name);
            let sql = &statements[0];
            assert!(sql.starts_with(&format!("ALTER TABLE {} ", q("unique_base"))));
            assert_eq!(sql.matches("ADD COLUMN").count(), 1, "{sql}");
            assert!(sql.contains(&format!("ADD COLUMN {}", q("extra_code"))));
            assert!(
                sql.contains(&format!(
                    "ADD CONSTRAINT {} UNIQUE ({}, {})",
                    q("uq_new"),
                    q("tenant_ref"),
                    q("extra_code")
                )),
                "{sql}"
            );
            assert!(
                sql.contains(&format!(
                    "ADD CONSTRAINT {} UNIQUE ({})",
                    q("uk_unique_base_extra_code"),
                    q("extra_code")
                )),
                "{sql}"
            );
            assert_eq!(sql.matches(" UNIQUE (").count(), 2, "{sql}");
            assert!(!sql.contains("uq_existing"), "{sql}");
            assert!(!sql.contains("uk_unique_base_code"), "{sql}");
        }
    }

    #[test]
    fn sti_scalar_unique_additions_preserve_existing_columns_and_reject_name_conflicts() {
        // An existing base column can gain scalar uniqueness without being
        // re-added. The new rule still needs a rebuild on SQLite.
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let statements = SchemaBuilder::new()
                .dialect(dialect)
                .create_table::<UniqueInheritance<6>>()
                .build();
            let q = |name| dialect.quote_identifier(name);
            assert_eq!(
                statements,
                [format!(
                    "ALTER TABLE {} ADD CONSTRAINT {} UNIQUE ({})",
                    q("unique_base"),
                    q("uk_unique_base_tenant_ref"),
                    q("tenant_ref")
                )]
            );
        }
        assert_eq!(
            SchemaBuilder::new()
                .raw("CREATE TABLE earlier (id INTEGER)")
                .create_table::<UniqueInheritance<6>>()
                .build(),
            [crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION]
        );

        // A generated scalar name must not reuse the name of a different
        // complete constraint already owned by the base table.
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            assert_eq!(
                SchemaBuilder::new()
                    .dialect(dialect)
                    .raw("CREATE TABLE earlier (id INTEGER)")
                    .create_table::<UniqueInheritance<8>>()
                    .build(),
                [crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION]
            );
        }
    }

    #[derive(sqlmodel_macros::Model)]
    #[sqlmodel(table = "deferred_group_children")]
    struct DeferredGroupChild {
        #[sqlmodel(primary_key)]
        id: i64,
        #[sqlmodel(
            foreign_key = "parents.id",
            foreign_key_group = "deferred_parent",
            foreign_key_deferrability = "initially_deferred"
        )]
        parent_id: i64,
        #[sqlmodel(
            foreign_key = "parents.tenant_id",
            foreign_key_group = "deferred_parent",
            foreign_key_deferrability = "initially_deferred"
        )]
        tenant_id: i64,
    }

    #[test]
    fn grouped_deferral_is_rendered_once_and_mysql_refuses_the_entire_batch() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres] {
            let sql = CreateTable::<DeferredGroupChild>::new()
                .dialect(dialect)
                .build();
            assert_eq!(sql.matches("FOREIGN KEY").count(), 1);
            assert_eq!(sql.matches("DEFERRABLE INITIALLY DEFERRED").count(), 1);
        }
        assert_eq!(
            SchemaBuilder::new()
                .dialect(Dialect::Mysql)
                .raw("CREATE TABLE before_group (id INTEGER)")
                .create_table::<DeferredGroupChild>()
                .build(),
            [crate::ddl::UNSUPPORTED_FK_DEFERRABILITY],
        );
    }

    struct InvalidGroupedSchema;

    impl Model for InvalidGroupedSchema {
        const TABLE_NAME: &'static str = "invalid_grouped_schema";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("a", "a", SqlType::BigInt)
                    .foreign_key("parents.a")
                    .foreign_key_group("grouped"),
                FieldInfo::new("b", "b", SqlType::BigInt).foreign_key_group("grouped"),
            ];
            FIELDS
        }
        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }
        fn from_row(_: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self)
        }
        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }
        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn invalid_manual_group_refuses_direct_and_prefixed_schema_creation() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            assert_eq!(
                CreateTable::<InvalidGroupedSchema>::new()
                    .dialect(dialect)
                    .build(),
                crate::ddl::UNSUPPORTED_COMPOSITE_FK,
            );
            assert_eq!(
                SchemaBuilder::new()
                    .dialect(dialect)
                    .raw("CREATE TABLE before_group (id INTEGER)")
                    .create_table::<InvalidGroupedSchema>()
                    .build(),
                [crate::ddl::UNSUPPORTED_COMPOSITE_FK],
            );
        }
    }

    struct GroupedSti<const NEW: bool>;

    impl<const NEW: bool> Model for GroupedSti<NEW> {
        const TABLE_NAME: &'static str = "grouped_sti_child";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        fn fields() -> &'static [FieldInfo] {
            GroupedSchemaChild::fields()
        }
        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }
        fn from_row(_: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self)
        }
        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }
        fn is_new(&self) -> bool {
            true
        }
        fn inheritance() -> sqlmodel_core::InheritanceInfo {
            sqlmodel_core::InheritanceInfo {
                strategy: InheritanceStrategy::None,
                parent: Some("employees"),
                parent_fields_fn: Some(if NEW {
                    SingleTableBase::fields
                } else {
                    GroupedSchemaChild::fields
                }),
                discriminator_column: Some("type_"),
                discriminator_value: Some("grouped"),
            }
        }
    }

    #[test]
    fn inherited_groups_are_reused_and_new_native_groups_are_added_atomically() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            assert!(
                SchemaBuilder::new()
                    .dialect(dialect)
                    .create_table::<GroupedSti<false>>()
                    .build()
                    .is_empty()
            );
        }
        assert_eq!(
            SchemaBuilder::new()
                .raw("CREATE TABLE before_group (id INTEGER)")
                .create_table::<GroupedSti<true>>()
                .build(),
            [crate::ddl::UNSUPPORTED_COMPOSITE_FK],
        );
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let statements = SchemaBuilder::new()
                .dialect(dialect)
                .create_table::<GroupedSti<true>>()
                .build();
            assert_eq!(statements.len(), 1, "{statements:?}");
            let sql = &statements[0];
            let q = |name| dialect.quote_identifier(name);
            assert!(sql.starts_with(&format!("ALTER TABLE {} ", q("employees"))));
            assert_eq!(sql.matches("ADD COLUMN").count(), 3, "{sql}");
            assert!(
                sql.contains(&format!(
                    "ADD CONSTRAINT {} FOREIGN KEY ({}, {}) REFERENCES {}({}, {})",
                    q("fk_grouped_parent"),
                    q("parent_ref"),
                    q("tenant_id"),
                    q("parents"),
                    q("id"),
                    q("tenant_id"),
                )),
                "{sql}"
            );
            assert_eq!(sql.matches(&q("fk_grouped_parent")).count(), 1);
        }
    }

    // Test model with sql_type_override
    struct TestWithSqlTypeOverride;

    impl Model for TestWithSqlTypeOverride {
        const TABLE_NAME: &'static str = "products";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt)
                    .nullable(true)
                    .primary_key(true)
                    .auto_increment(true),
                FieldInfo::new("price", "price", SqlType::Real).sql_type_override("DECIMAL(10,2)"),
                FieldInfo::new("sku", "sku", SqlType::Text)
                    .sql_type_override("VARCHAR(50)")
                    .unique(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestWithSqlTypeOverride)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_create_table_sql_type_override() {
        let sql = CreateTable::<TestWithSqlTypeOverride>::new().build();
        // Override types should be used instead of base types
        assert!(sql.contains("\"price\" DECIMAL(10,2) NOT NULL"));
        assert!(sql.contains("\"sku\" VARCHAR(50) NOT NULL"));
        // Auto-increment single PK embeds as INTEGER PRIMARY KEY (SQLite compat)
        assert!(sql.contains("\"id\" INTEGER PRIMARY KEY"));
    }

    #[test]
    fn test_field_info_effective_sql_type() {
        let field_no_override = FieldInfo::new("col", "col", SqlType::Integer);
        assert_eq!(field_no_override.effective_sql_type(), "INTEGER");

        let field_with_override =
            FieldInfo::new("col", "col", SqlType::Text).sql_type_override("VARCHAR(255)");
        assert_eq!(field_with_override.effective_sql_type(), "VARCHAR(255)");
    }

    #[test]
    fn test_quote_ident_escapes_embedded_quotes() {
        // Simple identifier - no escaping needed
        assert_eq!(quote_ident("simple"), "\"simple\"");

        // Identifier with embedded quote - must be doubled
        assert_eq!(quote_ident("with\"quote"), "\"with\"\"quote\"");

        // Identifier with multiple quotes
        assert_eq!(quote_ident("a\"b\"c"), "\"a\"\"b\"\"c\"");

        // Already-doubled quotes stay doubled-doubled
        assert_eq!(quote_ident("test\"\"name"), "\"test\"\"\"\"name\"");
    }

    #[test]
    fn test_schema_builder_index_with_special_chars() {
        let statements = SchemaBuilder::new()
            .create_index("idx\"test", "my\"table", &["col\"name"], false)
            .build();
        // Verify quotes are escaped (doubled)
        assert!(statements[0].contains("\"idx\"\"test\""));
        assert!(statements[0].contains("\"my\"\"table\""));
        assert!(statements[0].contains("\"col\"\"name\""));
    }

    // ================================================================================
    // DDL Identifier Quoting Integration Tests
    // ================================================================================

    // Test model with SQL keyword table name
    struct TestOrderTable;

    impl Model for TestOrderTable {
        const TABLE_NAME: &'static str = "order"; // SQL keyword!
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt)
                    .nullable(true)
                    .primary_key(true),
                FieldInfo::new("select", "select", SqlType::Text), // SQL keyword column!
                FieldInfo::new("from", "from", SqlType::Text),     // SQL keyword column!
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestOrderTable)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_create_table_with_keyword_table_name() {
        let sql = CreateTable::<TestOrderTable>::new().build();
        // Table name "order" must be quoted
        assert!(sql.contains("CREATE TABLE \"order\""));
        // Column names that are keywords must be quoted
        assert!(sql.contains("\"select\" TEXT NOT NULL"));
        assert!(sql.contains("\"from\" TEXT NOT NULL"));
        assert!(sql.contains("\"id\" BIGINT"));
        assert!(sql.contains("PRIMARY KEY (\"id\")"));
    }

    #[test]
    fn test_schema_builder_with_keyword_table_name() {
        let statements = SchemaBuilder::new()
            .create_table::<TestOrderTable>()
            .build();
        assert!(statements[0].contains("CREATE TABLE IF NOT EXISTS \"order\""));
        assert!(statements[0].contains("\"select\" TEXT NOT NULL"));
    }

    #[test]
    fn test_create_index_with_keyword_names() {
        let statements = SchemaBuilder::new()
            .create_index("idx_order_select", "order", &["select", "from"], false)
            .build();
        // All identifiers must be quoted
        assert!(statements[0].contains("\"idx_order_select\""));
        assert!(statements[0].contains("ON \"order\""));
        assert!(statements[0].contains("(\"select\", \"from\")"));
    }

    // Test model with embedded quotes in table/column names
    struct TestQuotedNames;

    impl Model for TestQuotedNames {
        const TABLE_NAME: &'static str = "my\"table"; // Embedded quote!
        const PRIMARY_KEY: &'static [&'static str] = &["pk"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("pk", "pk", SqlType::BigInt).primary_key(true),
                FieldInfo::new("data\"col", "data\"col", SqlType::Text), // Embedded quote!
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestQuotedNames)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_create_table_with_embedded_quotes() {
        let sql = CreateTable::<TestQuotedNames>::new().build();
        // Embedded quotes must be doubled
        assert!(sql.contains("CREATE TABLE \"my\"\"table\""));
        assert!(sql.contains("\"data\"\"col\" TEXT NOT NULL"));
        // Primary key also needs quote escaping
        assert!(sql.contains("PRIMARY KEY (\"pk\")"));
    }

    // Test model with unicode characters
    struct TestUnicodeTable;

    impl Model for TestUnicodeTable {
        const TABLE_NAME: &'static str = "用户表"; // Chinese "user table"
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("名前", "名前", SqlType::Text), // Japanese "name"
                FieldInfo::new("émoji_🦀", "émoji_🦀", SqlType::Text), // Emoji in column name
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestUnicodeTable)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_create_table_with_unicode_names() {
        let sql = CreateTable::<TestUnicodeTable>::new().build();
        // Unicode should be preserved and quoted
        assert!(sql.contains("CREATE TABLE \"用户表\""));
        assert!(sql.contains("\"名前\" TEXT NOT NULL"));
        assert!(sql.contains("\"émoji_🦀\" TEXT NOT NULL"));
    }

    // Test model with spaces in names
    struct TestSpacedNames;

    impl Model for TestSpacedNames {
        const TABLE_NAME: &'static str = "my table";
        const PRIMARY_KEY: &'static [&'static str] = &["my id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("my id", "my id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("full name", "full name", SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestSpacedNames)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_create_table_with_spaces_in_names() {
        let sql = CreateTable::<TestSpacedNames>::new().build();
        // Spaces must be preserved within quotes
        assert!(sql.contains("CREATE TABLE \"my table\""));
        assert!(sql.contains("\"my id\" BIGINT"));
        assert!(sql.contains("\"full name\" TEXT NOT NULL"));
        assert!(sql.contains("PRIMARY KEY (\"my id\")"));
    }

    // Test foreign key with keyword table reference
    struct TestFkToKeyword;

    impl Model for TestFkToKeyword {
        const TABLE_NAME: &'static str = "user_orders";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt)
                    .nullable(true)
                    .primary_key(true),
                FieldInfo::new("order_id", "order_id", SqlType::BigInt)
                    .nullable(true)
                    .foreign_key("order.id"), // FK to keyword table!
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestFkToKeyword)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_foreign_key_to_keyword_table() {
        let sql = CreateTable::<TestFkToKeyword>::new().build();
        // FK reference must quote the keyword table name
        assert!(sql.contains("FOREIGN KEY (\"order_id\") REFERENCES \"order\"(\"id\")"));
    }

    // Test unique constraint with keyword column name
    struct TestUniqueKeyword;

    impl Model for TestUniqueKeyword {
        const TABLE_NAME: &'static str = "items";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("index", "index", SqlType::Integer).unique(true), // keyword!
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(TestUniqueKeyword)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_unique_constraint_with_keyword_column() {
        let sql = CreateTable::<TestUniqueKeyword>::new().build();
        // Unique constraint with keyword column name
        assert!(sql.contains("CONSTRAINT \"uk_items_index\" UNIQUE (\"index\")"));
        assert!(sql.contains("\"index\" INTEGER NOT NULL"));
    }

    // Edge cases: empty string, single quote, backslash
    #[test]
    fn test_quote_ident_edge_cases() {
        // Empty string
        assert_eq!(quote_ident(""), "\"\"");

        // Single character
        assert_eq!(quote_ident("x"), "\"x\"");

        // Just a quote
        assert_eq!(quote_ident("\""), "\"\"\"\"");

        // Backslash (should pass through)
        assert_eq!(quote_ident("back\\slash"), "\"back\\slash\"");

        // Multiple consecutive quotes
        assert_eq!(quote_ident("\"\"\""), "\"\"\"\"\"\"\"\"");

        // Mixed quotes and other chars
        assert_eq!(quote_ident("a\"b\"c\"d"), "\"a\"\"b\"\"c\"\"d\"");
    }

    // Test that all SQL keywords are properly quoted
    #[test]
    fn test_various_sql_keywords_as_identifiers() {
        // All these are SQL reserved words
        let keywords = [
            "select",
            "from",
            "where",
            "order",
            "group",
            "by",
            "having",
            "insert",
            "update",
            "delete",
            "create",
            "drop",
            "table",
            "index",
            "primary",
            "foreign",
            "key",
            "references",
            "constraint",
            "unique",
            "not",
            "null",
            "default",
            "and",
            "or",
            "in",
            "between",
            "like",
            "is",
            "as",
            "join",
            "inner",
            "outer",
            "left",
            "right",
            "on",
            "into",
            "values",
            "set",
            "limit",
            "offset",
            "asc",
            "desc",
            "user",
            "database",
        ];

        for keyword in keywords {
            let quoted = quote_ident(keyword);
            // Must be quoted with double quotes
            assert!(
                quoted.starts_with('"') && quoted.ends_with('"'),
                "Keyword '{}' not properly quoted: {}",
                keyword,
                quoted
            );
            // Content should be the keyword itself
            assert_eq!(
                &quoted[1..quoted.len() - 1],
                keyword,
                "Keyword '{}' mangled in quoting",
                keyword
            );
        }
    }

    // SchemaBuilder edge cases
    #[test]
    fn test_schema_builder_create_index_with_keywords() {
        let stmts = SchemaBuilder::new()
            .create_index("idx_user_select", "user", &["select"], true)
            .build();
        assert!(stmts[0].contains("CREATE UNIQUE INDEX IF NOT EXISTS \"idx_user_select\""));
        assert!(stmts[0].contains("ON \"user\" (\"select\")"));
    }

    #[test]
    fn test_schema_builder_multi_column_index_with_quotes() {
        let stmts = SchemaBuilder::new()
            .create_index("idx\"multi", "tbl\"name", &["col\"a", "col\"b"], false)
            .build();
        assert!(stmts[0].contains("\"idx\"\"multi\""));
        assert!(stmts[0].contains("ON \"tbl\"\"name\""));
        assert!(stmts[0].contains("(\"col\"\"a\", \"col\"\"b\")"));
    }

    // ================================================================================
    // Table Inheritance Schema Generation Tests
    // ================================================================================

    use sqlmodel_core::InheritanceInfo;

    // Single Table Inheritance Base Model
    struct SingleTableBase;

    impl Model for SingleTableBase {
        const TABLE_NAME: &'static str = "employees";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "name", SqlType::Text),
                FieldInfo::new("type_", "type_", SqlType::Text), // Discriminator column
                // A virtual base property must not hide the child's real column.
                FieldInfo::new("department", "department", SqlType::Text).computed(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(SingleTableBase)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }

        fn inheritance() -> InheritanceInfo {
            InheritanceInfo {
                strategy: sqlmodel_core::InheritanceStrategy::Single,
                parent: None,
                parent_fields_fn: None,
                discriminator_column: Some("type_"),
                discriminator_value: None,
            }
        }
    }

    #[test]
    fn added_foreign_key_uses_enforced_mysql_table_constraint() {
        let field = FieldInfo::new("parent_id", "parent_id", SqlType::BigInt)
            .nullable(true)
            .foreign_key("parents.id")
            .on_delete(sqlmodel_core::ReferentialAction::Cascade);
        assert_eq!(
            alter_table_add_column(Dialect::Mysql, "children", &field),
            "ALTER TABLE `children` ADD COLUMN `parent_id` BIGINT, ADD CONSTRAINT `fk_children_parent_id` FOREIGN KEY (`parent_id`) REFERENCES `parents`(`id`) ON DELETE CASCADE"
        );
        let deferred = field.foreign_key_deferrability(ForeignKeyDeferrability::InitiallyDeferred);
        for dialect in [Dialect::Sqlite, Dialect::Postgres] {
            let sql = alter_table_add_column(dialect, "children", &deferred);
            assert!(
                sql.contains("CONSTRAINT \"fk_children_parent_id\" REFERENCES \"parents\"(\"id\")")
            );
            assert!(sql.ends_with("ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED"));
            assert!(!sql.contains(", ADD CONSTRAINT"));
        }
    }

    #[test]
    fn manual_joined_identity_policy_is_refused_before_prefixed_ddl() {
        struct DeferredIdentity;
        impl Model for DeferredIdentity {
            const TABLE_NAME: &'static str = "deferred_identity";
            const PRIMARY_KEY: &'static [&'static str] = &["id"];
            fn fields() -> &'static [FieldInfo] {
                static FIELDS: &[FieldInfo] = &[FieldInfo::new("id", "id", SqlType::BigInt)
                    .primary_key(true)
                    .foreign_key("parents.id")
                    .foreign_key_deferrability(ForeignKeyDeferrability::InitiallyDeferred)];
                FIELDS
            }
            fn to_row(&self) -> Vec<(&'static str, Value)> {
                vec![]
            }
            fn from_row(_: &Row) -> sqlmodel_core::Result<Self> {
                Ok(Self)
            }
            fn primary_key_value(&self) -> Vec<Value> {
                vec![]
            }
            fn is_new(&self) -> bool {
                true
            }
            fn inheritance() -> InheritanceInfo {
                InheritanceInfo {
                    strategy: InheritanceStrategy::Joined,
                    parent: Some("parents"),
                    parent_fields_fn: None,
                    discriminator_column: None,
                    discriminator_value: None,
                }
            }
        }
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let refusal = crate::ddl::UNSUPPORTED_INHERITED_FK_DEFERRABILITY;
            assert_eq!(
                CreateTable::<DeferredIdentity>::new()
                    .dialect(dialect)
                    .build(),
                refusal
            );
            assert_eq!(
                SchemaBuilder::new()
                    .dialect(dialect)
                    .raw("DROP TABLE protected")
                    .create_table::<DeferredIdentity>()
                    .build(),
                [refusal]
            );
        }
    }

    // Single Table Inheritance Child Model (should not create table)
    struct SingleTableChild;

    impl Model for SingleTableChild {
        // Single-table inheritance child shares the parent's physical table.
        const TABLE_NAME: &'static str = "employees";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("department", "department", SqlType::Text).index("by_department"),
                FieldInfo::new("display_label", "display_label", SqlType::Text).computed(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(SingleTableChild)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }

        fn inheritance() -> InheritanceInfo {
            // Child model: has parent and discriminator_value but strategy is None
            // (inherits from parent's strategy implicitly)
            InheritanceInfo {
                strategy: sqlmodel_core::InheritanceStrategy::None,
                parent: Some("employees"),
                parent_fields_fn: Some(SingleTableBase::fields),
                discriminator_column: Some("type_"),
                discriminator_value: Some("manager"),
            }
        }
    }

    // Joined Table Inheritance Base Model
    struct JoinedTableBase;

    impl Model for JoinedTableBase {
        const TABLE_NAME: &'static str = "persons";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "name", SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(JoinedTableBase)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }

        fn inheritance() -> InheritanceInfo {
            InheritanceInfo {
                strategy: sqlmodel_core::InheritanceStrategy::Joined,
                parent: None,
                parent_fields_fn: None,
                discriminator_column: None,
                discriminator_value: None,
            }
        }
    }

    // Joined Table Inheritance Child Model (has FK to parent)
    struct JoinedTableChild;

    impl Model for JoinedTableChild {
        const TABLE_NAME: &'static str = "students";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("grade", "grade", SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(JoinedTableChild)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }

        fn inheritance() -> InheritanceInfo {
            InheritanceInfo {
                strategy: sqlmodel_core::InheritanceStrategy::Joined,
                parent: Some("persons"),
                parent_fields_fn: None,
                discriminator_column: None,
                discriminator_value: None,
            }
        }
    }

    #[test]
    fn test_single_table_inheritance_base_creates_table() {
        let sql = CreateTable::<SingleTableBase>::new().build();
        assert!(sql.contains("CREATE TABLE \"employees\""));
        assert!(sql.contains("\"type_\" TEXT NOT NULL")); // Discriminator column
    }

    #[test]
    fn test_single_table_inheritance_child_skips_table_creation() {
        // Child model should not create its own table
        let sql = CreateTable::<SingleTableChild>::new().build();
        assert!(
            sql.is_empty(),
            "Single table inheritance child should not create a table"
        );
    }

    #[test]
    fn test_single_table_inheritance_child_should_skip() {
        assert!(
            CreateTable::<SingleTableChild>::should_skip_table_creation(),
            "should_skip_table_creation should return true for STI child"
        );
        assert!(
            !CreateTable::<SingleTableBase>::should_skip_table_creation(),
            "should_skip_table_creation should return false for STI base"
        );
    }

    #[test]
    fn test_joined_table_inheritance_base_creates_table() {
        let sql = CreateTable::<JoinedTableBase>::new().build();
        assert!(sql.contains("CREATE TABLE \"persons\""));
        assert!(sql.contains("\"id\" BIGINT"));
        assert!(sql.contains("\"name\" TEXT NOT NULL"));
    }

    #[test]
    fn test_joined_table_inheritance_child_creates_table_with_fk() {
        let sql = CreateTable::<JoinedTableChild>::new().build();
        assert!(sql.contains("CREATE TABLE \"students\""));
        assert!(sql.contains("\"id\" BIGINT"));
        assert!(sql.contains("\"grade\" TEXT NOT NULL"));
        // Should have FK to parent table
        assert!(
            sql.contains("FOREIGN KEY (\"id\") REFERENCES \"persons\"(\"id\") ON DELETE CASCADE"),
            "Joined table child should have FK to parent: {}",
            sql
        );
    }

    #[test]
    fn test_schema_builder_applies_sti_child_columns() {
        let statements = SchemaBuilder::new()
            .create_table::<SingleTableBase>()
            .create_table::<SingleTableChild>() // Adds child-specific columns via ALTER TABLE
            .build();

        // Base creates the table, child adds the extra column(s).
        assert_eq!(
            statements.len(),
            3,
            "STI child should add its column and index"
        );
        assert!(statements[0].contains("CREATE TABLE IF NOT EXISTS \"employees\""));
        assert!(statements[1].contains("ALTER TABLE \"employees\" ADD COLUMN \"department\""));
        assert!(!statements[0].contains("department"));
        assert_eq!(
            statements[2],
            "CREATE INDEX IF NOT EXISTS \"by_department\" ON \"employees\" (\"department\")"
        );
        assert!(
            !statements
                .iter()
                .any(|statement| statement.contains("display_label"))
        );
    }

    #[test]
    fn test_schema_builder_creates_both_joined_tables() {
        let statements = SchemaBuilder::new()
            .create_table::<JoinedTableBase>()
            .create_table::<JoinedTableChild>()
            .build();

        // Both tables should be created
        assert_eq!(
            statements.len(),
            2,
            "Both joined inheritance tables should be created"
        );
        assert!(statements[0].contains("CREATE TABLE IF NOT EXISTS \"persons\""));
        assert!(statements[1].contains("CREATE TABLE IF NOT EXISTS \"students\""));
        assert!(statements[1].contains("FOREIGN KEY"));
    }
}

/// Builder for multiple schema operations.
///
/// Statements are generated for a [`Dialect`] (identifier quoting and the
/// auto-increment primary-key form differ per engine). The default is SQLite,
/// which also matches the double-quoted output this builder produced before it
/// became dialect-aware; pass `conn.dialect()` for anything else.
#[derive(Debug)]
pub struct SchemaBuilder {
    statements: Vec<String>,
    dialect: Dialect,
}

impl Default for SchemaBuilder {
    fn default() -> Self {
        Self {
            statements: Vec::new(),
            dialect: Dialect::Sqlite,
        }
    }
}

impl SchemaBuilder {
    /// Create a new schema builder (SQLite dialect; see [`Self::dialect`]).
    pub fn new() -> Self {
        Self::default()
    }

    /// Generate statements for `dialect` (identifier quoting, auto-increment form,
    /// `IF NOT EXISTS` support on indexes).
    pub fn dialect(mut self, dialect: Dialect) -> Self {
        self.dialect = dialect;
        self
    }

    /// Add a CREATE TABLE statement.
    ///
    /// For single table inheritance child models, this emits `ALTER TABLE .. ADD COLUMN ..`
    /// statements for the child-specific fields, since the child's logical table is the
    /// parent's physical table.
    /// Native databases add new grouped foreign keys together with the new columns in
    /// one ALTER. SQLite cannot add a composite constraint this way and refuses the
    /// complete batch; use a generated table-rebuild migration for that change.
    pub fn create_table<M: Model>(mut self) -> Self {
        if unsupported_model_generated_policy::<M>(self.dialect) {
            self.statements
                .push(crate::ddl::UNSUPPORTED_GENERATED_COLUMN.into());
            return self;
        }
        if let Some(refusal) = unsupported_model_unique_policy::<M>(self.dialect) {
            self.statements.push(refusal.into());
            return self;
        }
        if let Some(refusal) = unsupported_model_fk_policy::<M>(self.dialect) {
            self.statements.push(refusal.into());
            return self;
        }
        if CreateTable::<M>::should_skip_table_creation() {
            tracing::debug!(
                target: "sqlmodel_schema::inheritance",
                model = %M::TABLE_NAME,
                "skipping physical table creation in SchemaBuilder for STI child"
            );
            let inheritance = M::inheritance();
            let Some(parent_table) = inheritance.parent else {
                return self;
            };

            let pk_cols = M::PRIMARY_KEY;
            // Columns the base model already declares live on the base table; a child
            // that redeclares them (the natural way to give a child model access to
            // inherited columns such as `name`) must not try to ADD them again.
            let parent_columns: &[FieldInfo] = inheritance.parent_fields_fn.map_or(&[], |f| f());
            if self.dialect == Dialect::Sqlite
                && M::fields().iter().any(|field| {
                    field.generated.is_some_and(|generated| generated.stored)
                        && !parent_columns
                            .iter()
                            .any(|parent| parent.column_name == field.column_name)
                })
            {
                // SQLite cannot ADD a STORED column to an existing table.
                // The migration planner can rebuild it with all old values.
                self.statements
                    .push(crate::ddl::UNSUPPORTED_GENERATED_COLUMN.into());
                return self;
            }
            let additions = match sti_group_additions::<M>(self.dialect) {
                Ok(additions) => additions,
                Err(()) => {
                    self.statements
                        .push(crate::ddl::UNSUPPORTED_COMPOSITE_FK.into());
                    return self;
                }
            };
            let unique_additions = match sti_unique_additions::<M>(self.dialect) {
                Ok(additions) => additions,
                Err(()) => {
                    self.statements
                        .push(crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION.into());
                    return self;
                }
            };
            let combine = self.dialect != Dialect::Sqlite
                && (!additions.is_empty() || !unique_additions.is_empty());
            let prefix = format!(
                "ALTER TABLE {} ",
                crate::introspect::quote_table_reference(parent_table, self.dialect)
            );
            let mut alterations = Vec::new();
            for field in M::fields().iter().filter(|field| !field.computed) {
                // Avoid trying to re-add PK columns that are expected to be on the base table.
                if field.primary_key || pk_cols.contains(&field.column_name) {
                    continue;
                }
                if parent_columns
                    .iter()
                    .any(|p| !p.computed && p.column_name == field.column_name)
                {
                    continue;
                }
                let mut column = field.clone();
                if combine && column.foreign_key_group.is_some() {
                    // The complete table constraint follows all new columns.
                    column.foreign_key = None;
                    column.foreign_key_group = None;
                }
                let statement = alter_table_add_column(self.dialect, parent_table, &column);
                if combine {
                    alterations.push(statement[prefix.len()..].to_owned());
                } else {
                    self.statements.push(statement);
                }
            }
            if combine {
                alterations.extend(
                    foreign_key_clauses(self.dialect, &additions)
                        .into_iter()
                        .map(|constraint| format!("ADD {constraint}")),
                );
                alterations.extend(
                    unique_constraint_clauses(self.dialect, &unique_additions)
                        .into_iter()
                        .map(|constraint| format!("ADD {constraint}")),
                );
                self.statements
                    .push(format!("{prefix}{}", alterations.join(", ")));
            }
            return self.add_model_indexes(parent_table, M::fields(), parent_columns);
        }

        self.statements.push(
            CreateTable::<M>::new()
                .dialect(self.dialect)
                .if_not_exists()
                .build(),
        );
        // PostgreSQL column comments are separate statements (MySQL takes
        // them inline in the column definition; SQLite has none).
        if self.dialect == Dialect::Postgres {
            for field in M::fields().iter().filter(|field| !field.computed) {
                if let Some(comment) = field.column_comment {
                    self.statements.push(format!(
                        "COMMENT ON COLUMN {}.{} IS '{}'",
                        crate::introspect::quote_table_reference(M::TABLE_NAME, self.dialect),
                        self.dialect.quote_identifier(field.column_name),
                        comment.replace('\'', "''")
                    ));
                }
            }
        }
        self.add_model_indexes(M::TABLE_NAME, M::fields(), &[])
    }

    fn add_model_indexes(
        mut self,
        table: &str,
        fields: &[FieldInfo],
        parent_fields: &[FieldInfo],
    ) -> Self {
        let inherited = crate::expected::model_indexes(self.dialect, table, parent_fields);
        for index in crate::expected::model_indexes(self.dialect, table, fields) {
            if let Some(parent) = inherited
                .iter()
                .find(|parent| constraint_names_equal(self.dialect, &parent.name, &index.name))
            {
                if index.columns != parent.columns {
                    self.statements
                        .push(crate::ddl::UNSUPPORTED_INDEX_DEFINITION.into());
                    return self;
                }
                continue;
            }
            let columns: Vec<_> = index.columns.iter().map(String::as_str).collect();
            self = self.create_index(&index.name, table, &columns, false);
        }
        self
    }

    /// Add a raw SQL statement.
    pub fn raw(mut self, sql: impl Into<String>) -> Self {
        self.statements.push(sql.into());
        self
    }

    /// Add an index creation statement.
    pub fn create_index(mut self, name: &str, table: &str, columns: &[&str], unique: bool) -> Self {
        let unique_str = if unique { "UNIQUE " } else { "" };
        // MySQL has no `CREATE INDEX IF NOT EXISTS`.
        let if_not_exists = if matches!(self.dialect, Dialect::Mysql) {
            ""
        } else {
            "IF NOT EXISTS "
        };
        let quoted_cols: Vec<String> = columns
            .iter()
            .map(|c| self.dialect.quote_identifier(c))
            .collect();
        let stmt = format!(
            "CREATE {}INDEX {}{} ON {} ({})",
            unique_str,
            if_not_exists,
            self.dialect.quote_identifier(name),
            crate::introspect::quote_table_reference(table, self.dialect),
            quoted_cols.join(", ")
        );
        self.statements.push(stmt);
        self
    }

    /// Get all SQL statements.
    ///
    /// An unsupported foreign-key checking policy refuses the complete batch,
    /// including statements accumulated before the unsupported model.
    pub fn build(self) -> Vec<String> {
        if let Some(refusal) = self.statements.iter().find(|sql| {
            matches!(
                sql.as_str(),
                crate::ddl::UNSUPPORTED_FK_DEFERRABILITY
                    | crate::ddl::UNSUPPORTED_INHERITED_FK_DEFERRABILITY
                    | crate::ddl::UNSUPPORTED_COMPOSITE_FK
                    | crate::ddl::UNSUPPORTED_UNIQUE_DEFINITION
                    | crate::ddl::UNSUPPORTED_INDEX_DEFINITION
                    | crate::ddl::UNSUPPORTED_GENERATED_COLUMN
            )
        }) {
            return vec![refusal.clone()];
        }
        self.statements
    }
}

fn alter_table_add_column(dialect: Dialect, table: &str, field: &FieldInfo) -> String {
    let sql_type = field.effective_sql_type_for(dialect);
    let mut stmt = format!(
        "ALTER TABLE {} ADD COLUMN {} {}",
        crate::introspect::quote_table_reference(table, dialect),
        dialect.quote_identifier(field.column_name),
        sql_type
    );

    if let Some(generated) = field.generated {
        stmt.push(' ');
        stmt.push_str(&generated.sql_clause());
    }

    if !field.nullable && !field.auto_increment {
        stmt.push_str(" NOT NULL");
    }

    if let Some(default) = field.default {
        stmt.push_str(" DEFAULT ");
        stmt.push_str(&crate::ddl::format_default(default, dialect));
    }

    for constraint in field.column_constraints {
        let expression = crate::ddl::model_check_expression(constraint);
        stmt.push_str(" CHECK (");
        stmt.push_str(expression);
        stmt.push(')');
    }

    // STI children add their stored fields to the parent's physical table.
    // SQLite and PostgreSQL permit a REFERENCES column constraint here.
    // MySQL 8.x requires an explicit table constraint to enforce the reference.
    if let Some(reference) = field.foreign_key
        && let Some((foreign_table, foreign_column)) =
            crate::expected::parse_fk_reference(reference, dialect)
    {
        let foreign_table =
            crate::introspect::resolve_table_reference(&foreign_table, table, dialect);
        let constraint_name = field.foreign_key_group.map_or_else(
            || format!("fk_{table}_{}", field.column_name),
            str::to_owned,
        );
        let constraint = dialect.quote_identifier(&constraint_name);
        if dialect == Dialect::Mysql {
            stmt.push_str(&format!(
                ", ADD CONSTRAINT {constraint} FOREIGN KEY ({})",
                dialect.quote_identifier(field.column_name)
            ));
        } else {
            stmt.push_str(&format!(" CONSTRAINT {constraint}"));
        }
        stmt.push_str(&format!(
            " REFERENCES {}({})",
            crate::introspect::quote_table_reference(&foreign_table, dialect),
            dialect.quote_identifier(&foreign_column),
        ));
        if let Some(action) = field.on_delete {
            stmt.push_str(" ON DELETE ");
            stmt.push_str(action.as_sql());
        }
        if let Some(action) = field.on_update {
            stmt.push_str(" ON UPDATE ");
            stmt.push_str(action.as_sql());
        }
        let policy = field.foreign_key_deferrability.unwrap_or_default();
        if policy != ForeignKeyDeferrability::NotDeferrable {
            stmt.push(' ');
            stmt.push_str(policy.as_sql());
        }
    }

    stmt
}
