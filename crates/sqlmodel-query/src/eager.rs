//! Eager loading infrastructure for relationships.
//!
//! This module provides the `EagerLoader` builder for configuring which
//! relationships to load with a query. Eager loading fetches related
//! objects in the same query using SQL JOINs.

use sqlmodel_core::{Dialect, FieldInfo, Model, RelationshipInfo, RelationshipKind, Value};
use std::marker::PhantomData;

/// Builder for eager loading configuration.
///
/// # Example
///
/// ```ignore
/// let heroes = select!(Hero)
///     .eager(EagerLoader::new().include("team"))
///     .all_eager(&conn)
///     .await?;
/// ```
#[derive(Debug, Clone)]
pub struct EagerLoader<T: Model> {
    /// Relationships to eager-load.
    includes: Vec<IncludePath>,
    /// Model type marker.
    _marker: PhantomData<T>,
}

/// A path to a relationship to include.
#[derive(Debug, Clone)]
pub struct IncludePath {
    /// Relationship name on parent.
    pub relationship: &'static str,
    /// Nested relationships to load.
    pub nested: Vec<IncludePath>,
}

impl IncludePath {
    /// Create a new include path for a single relationship.
    #[must_use]
    pub fn new(relationship: &'static str) -> Self {
        Self {
            relationship,
            nested: Vec::new(),
        }
    }

    /// Add a nested relationship to load.
    #[must_use]
    pub fn nest(mut self, path: IncludePath) -> Self {
        self.nested.push(path);
        self
    }
}

impl<T: Model> EagerLoader<T> {
    /// Create a new empty eager loader.
    #[must_use]
    pub fn new() -> Self {
        Self {
            includes: Vec::new(),
            _marker: PhantomData,
        }
    }

    pub(crate) fn from_paths(includes: Vec<IncludePath>) -> Self {
        Self {
            includes,
            _marker: PhantomData,
        }
    }

    /// Include a relationship in eager loading.
    ///
    /// # Example
    ///
    /// ```ignore
    /// EagerLoader::<Hero>::new().include("team")
    /// ```
    #[must_use]
    pub fn include(mut self, relationship: &'static str) -> Self {
        self.includes.push(IncludePath::new(relationship));
        self
    }

    /// Include a nested relationship (e.g., "team.headquarters").
    ///
    /// # Example
    ///
    /// ```ignore
    /// EagerLoader::<Hero>::new().include_nested("team.headquarters")
    /// ```
    #[must_use]
    pub fn include_nested(mut self, path: &'static str) -> Self {
        // Handle empty or whitespace-only paths
        let path = path.trim();
        if path.is_empty() {
            return self;
        }

        let parts: Vec<&'static str> = path.split('.').collect();
        // Keep empty components so the query planner can reject malformed paths
        // instead of silently loading a different relationship.
        let include = Self::build_nested_path(&parts);
        self.includes.push(include);
        self
    }

    /// Build a nested IncludePath from path parts.
    fn build_nested_path(parts: &[&'static str]) -> IncludePath {
        if parts.len() == 1 {
            IncludePath::new(parts[0])
        } else {
            let mut path = IncludePath::new(parts[0]);
            path.nested.push(Self::build_nested_path(&parts[1..]));
            path
        }
    }

    /// Get the include paths.
    #[must_use]
    pub fn includes(&self) -> &[IncludePath] {
        &self.includes
    }

    /// Check if any relationships are included.
    #[must_use]
    pub fn has_includes(&self) -> bool {
        !self.includes.is_empty()
    }
}

impl<T: Model> Default for EagerLoader<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// Find a relationship by name in a model's RELATIONSHIPS.
#[must_use]
pub fn find_relationship<M: Model>(name: &str) -> Option<&'static RelationshipInfo> {
    M::RELATIONSHIPS.iter().find(|r| r.name == name)
}

/// Generate a JOIN clause for a relationship, comparing complete key tuples.
///
/// Explicit local/remote key metadata takes precedence. Unspecified keys use
/// the parent's and related model's declared primary keys. Metadata that only
/// supplies related fields falls back to the fields marked as primary keys.
///
/// Invalid or incomplete mappings fail before an eager query is dispatched.
#[allow(clippy::result_large_err)] // Use the workspace's rich public error type.
pub fn build_join_clause(
    dialect: Dialect,
    parent_table: &str,
    parent_primary_key: &[&str],
    rel: &RelationshipInfo,
) -> sqlmodel_core::Result<(String, Vec<Value>)> {
    build_aliased_join_clause(
        dialect,
        parent_table,
        parent_primary_key,
        rel,
        EagerJoinAliases::default(),
    )
}

/// SQL qualifiers for a particular path through the relationship graph.
#[derive(Clone, Copy, Default)]
pub(crate) struct EagerJoinAliases<'a> {
    pub parent: Option<&'a str>,
    pub related: Option<&'a str>,
    pub link: Option<&'a str>,
    pub parent_fields: &'a [FieldInfo],
    pub parent_base: Option<EagerJoinBase<'a>>,
    /// Physical base table and its independent SQL alias for a joined child.
    pub joined_base: Option<EagerJoinBase<'a>>,
}

/// The physical owner of fields inherited by one joined child role.
#[derive(Clone, Copy)]
pub(crate) struct EagerJoinBase<'a> {
    pub table: &'a str,
    pub alias: Option<&'a str>,
    pub fields: &'a [FieldInfo],
}

/// Build the same tuple predicates for physical tables or per-path aliases.
#[allow(clippy::result_large_err)]
pub(crate) fn build_aliased_join_clause(
    dialect: Dialect,
    parent_table: &str,
    parent_primary_key: &[&str],
    rel: &RelationshipInfo,
    aliases: EagerJoinAliases<'_>,
) -> sqlmodel_core::Result<(String, Vec<Value>)> {
    let invalid = |message: String| {
        sqlmodel_core::Error::Custom(format!(
            "invalid eager relationship `{parent_table}.{}`: {message}",
            rel.name
        ))
    };
    let related_primary_key = related_primary_key(rel);
    // An explicitly empty tuple is invalid, not permission to guess a key.
    let local_keys = if rel.local_keys.is_some() || rel.local_key.is_some() {
        rel.local_key_cols()
    } else {
        parent_primary_key
    };
    let remote_keys = if rel.remote_keys.is_some() || rel.remote_key.is_some() {
        rel.remote_key_cols()
    } else {
        &related_primary_key
    };
    if parent_table.is_empty() || rel.related_table.is_empty() {
        return Err(invalid("empty model table name".to_string()));
    }
    let qualifier = |table: &str, alias: Option<&str>| match alias {
        Some(alias) => dialect.quote_identifier(alias),
        None => dialect.quote_table(table),
    };
    let source = |table: &str, alias: Option<&str>| match alias {
        Some(alias) => format!(
            "{} AS {}",
            dialect.quote_table(table),
            dialect.quote_identifier(alias)
        ),
        None => dialect.quote_table(table),
    };
    let same_column = |left: &str, right: &str| {
        if dialect == Dialect::Postgres {
            left == right
        } else {
            left.eq_ignore_ascii_case(right)
        }
    };
    let key_references = |table: &str,
                          keys: &[&str],
                          primary_key: &[&str],
                          fields: &[FieldInfo],
                          base: Option<EagerJoinBase<'_>>| {
        keys.iter()
            .enumerate()
            .map(|(index, column)| {
                if column.is_empty() {
                    return Err(invalid(format!("empty key column on `{table}`")));
                }
                if keys[..index].iter().any(|other| same_column(other, column)) {
                    return Err(invalid(format!(
                        "duplicate key column `{column}` on `{table}`"
                    )));
                }
                let owner = if let Some(base) = base {
                    let child_has = fields.iter().any(|f| same_column(f.column_name, column));
                    let base_has = base
                        .fields
                        .iter()
                        .any(|f| same_column(f.column_name, column));
                    match (child_has, base_has) {
                        // Joined primary keys are equated by the inner join. Other
                        // duplicate names may hold different values; never guess.
                        (true, true) if !primary_key.iter().any(|key| same_column(key, column)) => {
                            return Err(invalid(format!(
                                "ambiguous joined key column `{column}` on `{table}`"
                            )));
                        }
                        (false, true) => qualifier(base.table, base.alias),
                        (false, false) => {
                            return Err(invalid(format!(
                                "unknown joined key column `{column}` on `{table}`"
                            )));
                        }
                        _ => table.to_string(),
                    }
                } else {
                    table.to_string()
                };
                Ok(format!("{owner}.{}", dialect.quote_identifier(column)))
            })
            .collect::<sqlmodel_core::Result<Vec<_>>>()
    };
    let predicate = |left: &[String], right: &[String]| {
        if left.is_empty() || left.len() != right.len() {
            return Err(invalid(format!(
                "key tuples must have the same nonzero length ({} and {})",
                left.len(),
                right.len()
            )));
        }
        Ok(left
            .iter()
            .zip(right)
            .map(|(left, right)| format!("{left} = {right}"))
            .collect::<Vec<_>>()
            .join(" AND "))
    };
    let parent_ref = qualifier(parent_table, aliases.parent);
    let related_ref = qualifier(rel.related_table, aliases.related);
    let parent_keys = key_references(
        &parent_ref,
        local_keys,
        parent_primary_key,
        aliases.parent_fields,
        aliases.parent_base,
    )?;
    let related_keys = key_references(
        &related_ref,
        remote_keys,
        &related_primary_key,
        (rel.related_fields_fn)(),
        aliases.joined_base,
    )?;
    let related = source(rel.related_table, aliases.related);
    // Only a complete base/child pair is a related object. Group the inner
    // join on the right of the LEFT JOIN so a missing target keeps its owner.
    let related = if let Some(base) = aliases.joined_base {
        let on = predicate(
            &key_references(&related_ref, &related_primary_key, &[], &[], None)?,
            &key_references(
                &qualifier(base.table, base.alias),
                &related_primary_key,
                &[],
                &[],
                None,
            )?,
        )?;
        format!(
            "({related} INNER JOIN {} ON {on})",
            source(base.table, base.alias)
        )
    } else {
        related
    };
    let sql = match rel.kind {
        RelationshipKind::ManyToOne | RelationshipKind::OneToOne => {
            let on = predicate(&parent_keys, &related_keys)?;
            format!(" LEFT JOIN {related} ON {on}")
        }
        RelationshipKind::OneToMany => {
            let on = predicate(&related_keys, &parent_keys)?;
            format!(" LEFT JOIN {related} ON {on}")
        }
        RelationshipKind::ManyToMany => {
            let link = rel.link_table.as_ref().ok_or_else(|| {
                invalid("many-to-many relationship has no link table".to_string())
            })?;
            if link.table_name.is_empty() {
                return Err(invalid("empty link table name".to_string()));
            }
            let link_ref = qualifier(link.table_name, aliases.link);
            let local_on = predicate(
                &parent_keys,
                &key_references(&link_ref, link.local_cols(), &[], &[], None)?,
            )?;
            let remote_on = predicate(
                &key_references(&link_ref, link.remote_cols(), &[], &[], None)?,
                &related_keys,
            )?;
            let link_table = source(link.table_name, aliases.link);
            format!(" LEFT JOIN {link_table} ON {local_on} LEFT JOIN {related} ON {remote_on}")
        }
    };
    Ok((sql, Vec::new()))
}

/// Prefer declared key order, including for hand-written composite-key models.
pub(crate) fn related_primary_key(rel: &RelationshipInfo) -> Vec<&'static str> {
    let declared = (rel.related_primary_key_fn)();
    if declared.is_empty() {
        (rel.related_fields_fn)()
            .iter()
            .filter(|field| field.primary_key)
            .map(|field| field.column_name)
            .collect()
    } else {
        declared.to_vec()
    }
}

/// Generate aliased column names for eager loading.
///
/// Prefixes each column with the table name to avoid conflicts. The alias
/// itself is `table__column` (what `Row::subset_by_prefix` expects); table,
/// column, and alias are quoted for the dialect.
#[must_use]
pub fn build_aliased_column_parts(
    dialect: Dialect,
    table_name: &str,
    columns: &[&str],
) -> Vec<String> {
    build_prefixed_column_parts(dialect, table_name, table_name, columns)
}

pub(crate) fn build_prefixed_column_parts(
    dialect: Dialect,
    table_name: &str,
    prefix: &str,
    columns: &[&str],
) -> Vec<String> {
    let table = dialect.quote_table(table_name);
    columns
        .iter()
        .map(|col| {
            format!(
                "{table}.{} AS {}",
                dialect.quote_identifier(col),
                dialect.quote_identifier(&format!("{prefix}__{col}"))
            )
        })
        .collect()
}

/// Generate aliased column list for eager loading.
///
/// Prefixes each column with the table name to avoid conflicts.
#[must_use]
pub fn build_aliased_columns(dialect: Dialect, table_name: &str, columns: &[&str]) -> String {
    build_aliased_column_parts(dialect, table_name, columns).join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlmodel_core::{Error, FieldInfo, Model, Result, Row, Value};

    #[derive(Debug, Clone)]
    struct TestHero;

    impl Model for TestHero {
        const TABLE_NAME: &'static str = "heroes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] =
            &[
                RelationshipInfo::new("team", "teams", RelationshipKind::ManyToOne)
                    .local_key("team_id")
                    .remote_key("id"),
            ];

        fn fields() -> &'static [FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_eager_loader_new() {
        let loader = EagerLoader::<TestHero>::new();
        assert!(!loader.has_includes());
        assert!(loader.includes().is_empty());
    }

    #[test]
    fn test_eager_loader_include() {
        let loader = EagerLoader::<TestHero>::new().include("team");
        assert!(loader.has_includes());
        assert_eq!(loader.includes().len(), 1);
        assert_eq!(loader.includes()[0].relationship, "team");
    }

    #[test]
    fn test_eager_loader_multiple_includes() {
        let loader = EagerLoader::<TestHero>::new()
            .include("team")
            .include("powers");
        assert_eq!(loader.includes().len(), 2);
    }

    #[test]
    fn test_eager_loader_include_nested() {
        let loader = EagerLoader::<TestHero>::new().include_nested("team.headquarters");
        assert_eq!(loader.includes().len(), 1);
        assert_eq!(loader.includes()[0].relationship, "team");
        assert_eq!(loader.includes()[0].nested.len(), 1);
        assert_eq!(loader.includes()[0].nested[0].relationship, "headquarters");
    }

    #[test]
    fn test_eager_loader_include_deeply_nested() {
        let loader =
            EagerLoader::<TestHero>::new().include_nested("team.headquarters.city.country");
        assert_eq!(loader.includes().len(), 1);
        assert_eq!(loader.includes()[0].relationship, "team");
        assert_eq!(loader.includes()[0].nested[0].relationship, "headquarters");
        assert_eq!(
            loader.includes()[0].nested[0].nested[0].relationship,
            "city"
        );
        assert_eq!(
            loader.includes()[0].nested[0].nested[0].nested[0].relationship,
            "country"
        );
    }

    #[test]
    fn test_find_relationship() {
        let rel = find_relationship::<TestHero>("team");
        assert!(rel.is_some());
        assert_eq!(rel.unwrap().name, "team");
        assert_eq!(rel.unwrap().related_table, "teams");
    }

    #[test]
    fn test_find_relationship_not_found() {
        let rel = find_relationship::<TestHero>("nonexistent");
        assert!(rel.is_none());
    }

    #[test]
    fn test_build_join_many_to_one() {
        let rel = RelationshipInfo::new("team", "teams", RelationshipKind::ManyToOne)
            .local_key("team_id")
            .remote_key("id");

        let (sql, params) = build_join_clause(Dialect::Sqlite, "heroes", &["id"], &rel).unwrap();

        assert_eq!(
            sql,
            " LEFT JOIN \"teams\" ON \"heroes\".\"team_id\" = \"teams\".\"id\""
        );
        assert!(params.is_empty());

        // MySQL quotes with backticks.
        let (sql, _) = build_join_clause(Dialect::Mysql, "heroes", &["id"], &rel).unwrap();
        assert_eq!(
            sql,
            " LEFT JOIN `teams` ON `heroes`.`team_id` = `teams`.`id`"
        );
    }

    #[test]
    fn test_build_join_one_to_many() {
        let rel = RelationshipInfo::new("heroes", "heroes", RelationshipKind::OneToMany)
            .remote_key("team_id");

        let (sql, params) = build_join_clause(Dialect::Sqlite, "teams", &["id"], &rel).unwrap();

        assert_eq!(
            sql,
            " LEFT JOIN \"heroes\" ON \"heroes\".\"team_id\" = \"teams\".\"id\""
        );
        assert!(params.is_empty());
    }

    #[test]
    fn test_build_join_many_to_many() {
        let rel = RelationshipInfo::new("powers", "powers", RelationshipKind::ManyToMany)
            .remote_key("id")
            .link_table(sqlmodel_core::LinkTableInfo::new(
                "hero_powers",
                "hero_id",
                "power_id",
            ));

        let (sql, params) = build_join_clause(Dialect::Sqlite, "heroes", &["id"], &rel).unwrap();

        assert!(sql.contains("LEFT JOIN \"hero_powers\""));
        assert!(sql.contains("LEFT JOIN \"powers\""));
        assert!(params.is_empty());
    }

    fn composite_related_fields() -> &'static [FieldInfo] {
        static FIELDS: &[FieldInfo] = &[
            FieldInfo::new("tenant", "tenant", sqlmodel_core::SqlType::BigInt).primary_key(true),
            FieldInfo::new("code", "code", sqlmodel_core::SqlType::BigInt).primary_key(true),
        ];
        FIELDS
    }

    #[test]
    fn composite_eager_joins_preserve_every_key_and_its_declared_order() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let q = |name: &str| dialect.quote_identifier(name);
            for kind in [RelationshipKind::ManyToOne, RelationshipKind::OneToOne] {
                let rel = RelationshipInfo::new("target", "targets", kind)
                    .local_keys(&["target_tenant", "target_code"])
                    .related_fields(composite_related_fields);
                let (sql, params) =
                    build_join_clause(dialect, "parents", &["tenant", "number"], &rel).unwrap();
                assert_eq!(
                    sql,
                    format!(
                        " LEFT JOIN {} ON {}.{} = {}.{} AND {}.{} = {}.{}",
                        q("targets"),
                        q("parents"),
                        q("target_tenant"),
                        q("targets"),
                        q("tenant"),
                        q("parents"),
                        q("target_code"),
                        q("targets"),
                        q("code")
                    )
                );
                assert!(params.is_empty());
            }
            let rel = RelationshipInfo::new("children", "children", RelationshipKind::OneToMany)
                .remote_keys(&["parent_tenant", "parent_number"]);
            let (sql, _) =
                build_join_clause(dialect, "parents", &["tenant", "number"], &rel).unwrap();
            assert_eq!(
                sql,
                format!(
                    " LEFT JOIN {} ON {}.{} = {}.{} AND {}.{} = {}.{}",
                    q("children"),
                    q("children"),
                    q("parent_tenant"),
                    q("parents"),
                    q("tenant"),
                    q("children"),
                    q("parent_number"),
                    q("parents"),
                    q("number")
                )
            );
            let rel = rel
                .local_keys(&["number", "tenant"])
                .remote_keys(&["parent_number", "parent_tenant"]);
            let (sql, _) =
                build_join_clause(dialect, "parents", &["tenant", "number"], &rel).unwrap();
            assert_eq!(
                sql,
                format!(
                    " LEFT JOIN {} ON {}.{} = {}.{} AND {}.{} = {}.{}",
                    q("children"),
                    q("children"),
                    q("parent_number"),
                    q("parents"),
                    q("number"),
                    q("children"),
                    q("parent_tenant"),
                    q("parents"),
                    q("tenant")
                )
            );
        }
    }

    #[test]
    fn aliased_composite_joins_use_declared_related_key_order() {
        let rel = RelationshipInfo {
            related_primary_key_fn: || &["code", "tenant"],
            ..RelationshipInfo::new("target", "app.targets", RelationshipKind::ManyToOne)
                .related_fields(composite_related_fields)
                .local_keys(&["target_code", "target_tenant"])
        };
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = build_aliased_join_clause(
                dialect,
                "app.parents",
                &["tenant", "id"],
                &rel,
                EagerJoinAliases {
                    parent: Some("parent_path"),
                    related: Some("target_path"),
                    link: None,
                    ..EagerJoinAliases::default()
                },
            )
            .unwrap();
            let q = |name: &str| dialect.quote_identifier(name);
            assert_eq!(
                sql,
                format!(
                    " LEFT JOIN {} AS {} ON {}.{} = {}.{} AND {}.{} = {}.{}",
                    dialect.quote_table("app.targets"),
                    q("target_path"),
                    q("parent_path"),
                    q("target_code"),
                    q("target_path"),
                    q("code"),
                    q("parent_path"),
                    q("target_tenant"),
                    q("target_path"),
                    q("tenant"),
                )
            );
            assert!(params.is_empty());
        }
    }

    #[test]
    fn composite_eager_many_to_many_joins_both_complete_link_tuples() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let rel = RelationshipInfo::new("targets", "targets", RelationshipKind::ManyToMany)
                .related_fields(composite_related_fields)
                .link_table(sqlmodel_core::LinkTableInfo::composite(
                    "links",
                    &["parent_tenant", "parent_number"],
                    &["target_tenant", "target_code"],
                ));
            let (sql, params) =
                build_join_clause(dialect, "parents", &["tenant", "number"], &rel).unwrap();
            let q = |name: &str| dialect.quote_identifier(name);
            assert_eq!(
                sql,
                format!(
                    " LEFT JOIN {} ON {}.{} = {}.{} AND {}.{} = {}.{} LEFT JOIN {} ON {}.{} = {}.{} AND {}.{} = {}.{}",
                    q("links"),
                    q("parents"),
                    q("tenant"),
                    q("links"),
                    q("parent_tenant"),
                    q("parents"),
                    q("number"),
                    q("links"),
                    q("parent_number"),
                    q("targets"),
                    q("links"),
                    q("target_tenant"),
                    q("targets"),
                    q("tenant"),
                    q("links"),
                    q("target_code"),
                    q("targets"),
                    q("code")
                )
            );
            assert!(params.is_empty());
        }
    }

    #[test]
    fn eager_joins_reject_incomplete_mappings_instead_of_guessing_or_truncating() {
        let direct = RelationshipInfo::new("target", "targets", RelationshipKind::ManyToOne)
            .related_fields(composite_related_fields);
        let many = RelationshipInfo::new("targets", "targets", RelationshipKind::ManyToMany)
            .related_fields(composite_related_fields);
        let link = sqlmodel_core::LinkTableInfo::composite(
            "links",
            &["tenant", "number"],
            &["target_tenant", "target_code"],
        );
        let invalid = [
            direct.local_key("target_id"),
            direct.local_keys(&[]),
            direct.remote_keys(&[]),
            direct.local_keys(&["tenant", ""]),
            direct.local_keys(&["tenant", "tenant"]),
            RelationshipInfo::new("target", "targets", RelationshipKind::ManyToOne),
            many,
            many.link_table(sqlmodel_core::LinkTableInfo::composite(
                "links",
                &[],
                &["a", "b"],
            )),
            many.link_table(sqlmodel_core::LinkTableInfo::new(
                "links", "parent", "target",
            )),
            many.link_table(link).remote_key("id"),
            many.link_table(sqlmodel_core::LinkTableInfo::composite(
                "",
                &["a", "b"],
                &["c", "d"],
            )),
        ];
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for rel in &invalid {
                let error = build_join_clause(dialect, "parents", &["tenant", "number"], rel)
                    .expect_err("invalid key mapping must not produce a join");
                assert!(error.to_string().contains("invalid eager relationship"));
                assert!(error.to_string().contains(rel.name));
            }
        }
    }

    #[test]
    fn joined_eager_keys_use_each_columns_physical_owner() {
        static CHILD: &[FieldInfo] = &[
            FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
            FieldInfo::new("tenant", "tenant", sqlmodel_core::SqlType::BigInt),
        ];
        static BASE: &[FieldInfo] = &[
            FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
            FieldInfo::new("code", "code", sqlmodel_core::SqlType::Text),
        ];
        let aliases = EagerJoinAliases {
            parent: Some("owner_child"),
            related: Some("target_child"),
            link: Some("link_role"),
            parent_fields: CHILD,
            parent_base: Some(EagerJoinBase {
                table: "base_rows",
                alias: Some("owner_base"),
                fields: BASE,
            }),
            joined_base: Some(EagerJoinBase {
                table: "base_rows",
                alias: Some("target_base"),
                fields: BASE,
            }),
        };
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let q = |name: &str| dialect.quote_identifier(name);
            for kind in [
                RelationshipKind::ManyToOne,
                RelationshipKind::OneToOne,
                RelationshipKind::OneToMany,
                RelationshipKind::ManyToMany,
            ] {
                let rel = RelationshipInfo::new("target", "child_rows", kind)
                    .related_fields(|| CHILD)
                    .local_keys(&["tenant", "code"])
                    .remote_keys(&["tenant", "code"])
                    .link_table(sqlmodel_core::LinkTableInfo::composite(
                        "links",
                        &["local_tenant", "local_code"],
                        &["remote_tenant", "remote_code"],
                    ));
                let (sql, params) =
                    build_aliased_join_clause(dialect, "child_rows", &["id"], &rel, aliases)
                        .unwrap();
                assert!(params.is_empty());
                assert!(
                    sql.contains(&format!(
                        "({} AS {} INNER JOIN {} AS {} ON {}.{} = {}.{})",
                        q("child_rows"),
                        q("target_child"),
                        q("base_rows"),
                        q("target_base"),
                        q("target_child"),
                        q("id"),
                        q("target_base"),
                        q("id"),
                    )),
                    "{sql}"
                );
                let expected = match kind {
                    RelationshipKind::OneToMany => format!(
                        "{}.{} = {}.{} AND {}.{} = {}.{}",
                        q("target_child"),
                        q("tenant"),
                        q("owner_child"),
                        q("tenant"),
                        q("target_base"),
                        q("code"),
                        q("owner_base"),
                        q("code"),
                    ),
                    RelationshipKind::ManyToMany => {
                        assert!(
                            sql.contains(&format!(
                                "{}.{} = {}.{} AND {}.{} = {}.{}",
                                q("owner_child"),
                                q("tenant"),
                                q("link_role"),
                                q("local_tenant"),
                                q("owner_base"),
                                q("code"),
                                q("link_role"),
                                q("local_code"),
                            )),
                            "{sql}"
                        );
                        format!(
                            "{}.{} = {}.{} AND {}.{} = {}.{}",
                            q("link_role"),
                            q("remote_tenant"),
                            q("target_child"),
                            q("tenant"),
                            q("link_role"),
                            q("remote_code"),
                            q("target_base"),
                            q("code"),
                        )
                    }
                    _ => format!(
                        "{}.{} = {}.{} AND {}.{} = {}.{}",
                        q("owner_child"),
                        q("tenant"),
                        q("target_child"),
                        q("tenant"),
                        q("owner_base"),
                        q("code"),
                        q("target_base"),
                        q("code"),
                    ),
                };
                assert!(sql.contains(&expected), "{sql}");
                assert!(!sql.contains(&format!("{}.{}", q("owner_child"), q("code"))));
                assert!(!sql.contains(&format!("{}.{}", q("target_child"), q("code"))));
            }
        }
    }

    #[test]
    fn joined_eager_keys_reject_missing_and_ambiguous_fields() {
        static FIELDS: &[FieldInfo] = &[
            FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
            FieldInfo::new("code", "code", sqlmodel_core::SqlType::Text),
        ];
        let aliases = EagerJoinAliases {
            parent_fields: FIELDS,
            parent_base: Some(EagerJoinBase {
                table: "owner_base",
                alias: None,
                fields: FIELDS,
            }),
            joined_base: Some(EagerJoinBase {
                table: "target_base",
                alias: None,
                fields: FIELDS,
            }),
            ..EagerJoinAliases::default()
        };
        let rel = RelationshipInfo::new("target", "targets", RelationshipKind::ManyToOne)
            .related_fields(|| FIELDS)
            .local_key("id")
            .remote_key("id");
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            // A duplicated primary key is safe: the inherited tables are joined on it.
            build_aliased_join_clause(dialect, "owners", &["id"], &rel, aliases).unwrap();
            for (column, message) in [
                ("code", "ambiguous joined key column"),
                ("missing", "unknown joined key column"),
            ] {
                for invalid in [rel.local_key(column), rel.remote_key(column)] {
                    let error =
                        build_aliased_join_clause(dialect, "owners", &["id"], &invalid, aliases)
                            .unwrap_err();
                    assert!(error.to_string().contains(message), "{error}");
                }
            }
        }
    }

    #[test]
    fn test_build_aliased_columns() {
        let result = build_aliased_columns(Dialect::Sqlite, "heroes", &["id", "name", "team_id"]);
        assert!(result.contains("\"heroes\".\"id\" AS \"heroes__id\""));
        assert!(result.contains("\"heroes\".\"name\" AS \"heroes__name\""));
        assert!(result.contains("\"heroes\".\"team_id\" AS \"heroes__team_id\""));
    }

    #[test]
    fn test_eager_loader_default() {
        let loader: EagerLoader<TestHero> = EagerLoader::default();
        assert!(!loader.has_includes());
    }

    #[test]
    fn test_include_path_new() {
        let path = IncludePath::new("team");
        assert_eq!(path.relationship, "team");
        assert!(path.nested.is_empty());
    }

    #[test]
    fn test_include_path_nest() {
        let path = IncludePath::new("team").nest(IncludePath::new("headquarters"));
        assert_eq!(path.nested.len(), 1);
        assert_eq!(path.nested[0].relationship, "headquarters");
    }
}
