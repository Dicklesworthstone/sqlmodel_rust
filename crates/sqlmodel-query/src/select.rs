//! SELECT query builder.

use crate::builder::DmlExecutor;
use crate::clause::{Limit, Offset, OrderBy, RowLock, Where, append_pagination};
use crate::eager::{
    EagerJoinAliases, EagerJoinBase, EagerLoader, IncludePath, build_aliased_column_parts,
    build_aliased_join_clause, build_prefixed_column_parts, related_primary_key,
};
use crate::expr::{Dialect, Expr};
use crate::join::Join;
use crate::subquery::{SelectQuery, default_projection, mapped_projection};
use asupersync::{Cx, Outcome};
use sqlmodel_core::{
    Connection, EagerRelation, Model, RelationshipInfo, Row, Value, hydrate_eager_rows,
};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::marker::PhantomData;

/// The read operations used by typed SELECTs. Connections implement this
/// directly. Use [`TransactionReader`] for a transaction owned by the caller.
pub trait SelectExecutor {
    /// Dialect of the connection on which the SELECT will run.
    fn select_dialect(&self) -> Dialect;

    /// Query all rows through this executor.
    fn select_rows(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, sqlmodel_core::Error>> + Send;

    /// Query the first row through this executor.
    fn select_row(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, sqlmodel_core::Error>> + Send;
}

impl<C: Connection> SelectExecutor for C {
    fn select_dialect(&self) -> Dialect {
        self.dialect()
    }

    fn select_rows(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, sqlmodel_core::Error>> + Send {
        self.query(cx, sql, params)
    }

    fn select_row(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, sqlmodel_core::Error>> + Send {
        self.query_one(cx, sql, params)
    }
}

/// Runs typed SELECTs on a borrowed transaction, including eager loads,
/// projections, cardinality checks, counts, and existence queries.
///
/// ```ignore
/// let dialect = conn.dialect();
/// let tx = conn.begin(cx).await?;
/// let reader = TransactionReader::new(&tx, dialect);
/// let heroes = select!(Hero).all(cx, &reader).await?;
/// tx.commit(cx).await?;
/// ```
pub struct TransactionReader<'a, E> {
    transaction: &'a E,
    dialect: Dialect,
}

impl<'a, E: DmlExecutor> TransactionReader<'a, E> {
    /// Borrow an active transaction and supply the dialect of its connection.
    pub const fn new(transaction: &'a E, dialect: Dialect) -> Self {
        Self {
            transaction,
            dialect,
        }
    }
}

impl<E: DmlExecutor> SelectExecutor for TransactionReader<'_, E> {
    fn select_dialect(&self) -> Dialect {
        self.dialect
    }

    fn select_rows(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, sqlmodel_core::Error>> + Send {
        self.transaction.query_dml(cx, sql, params)
    }

    fn select_row(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, sqlmodel_core::Error>> + Send {
        self.transaction.query_one_dml(cx, sql, params)
    }
}

type ParentFieldsFn = fn() -> &'static [sqlmodel_core::FieldInfo];

/// The implicit `table.discriminator = value` predicate for a single-table
/// inheritance child model, or `None` for base/non-STI models. Applied by
/// SELECT, UPDATE, and DELETE builders so a child model never reads or writes
/// rows of a sibling kind.
pub(crate) fn sti_discriminator_filter<M: Model>() -> Option<Expr> {
    let inh = M::inheritance();
    match (inh.discriminator_column, inh.discriminator_value) {
        (Some(col), Some(val)) => Some(Expr::table_column(M::TABLE_NAME, col).eq(val)),
        _ => None,
    }
}

fn joined_inheritance_parent<M: Model>() -> Option<(&'static str, ParentFieldsFn)> {
    let inh = M::inheritance();
    if inh.strategy != sqlmodel_core::InheritanceStrategy::Joined {
        return None;
    }
    let parent = inh.parent?;
    let parent_fields_fn = inh.parent_fields_fn?;
    Some((parent, parent_fields_fn))
}

fn joined_inheritance_join<M: Model>() -> Option<Join> {
    let (parent_table, _parent_fields_fn) = joined_inheritance_parent::<M>()?;

    // Join child's PK columns to the parent's PK columns (same names).
    let pks = M::PRIMARY_KEY;
    if pks.is_empty() {
        return None;
    }

    let mut on = Expr::table_column(parent_table, pks[0])
        .referenced_key_eq(Expr::table_column(M::TABLE_NAME, pks[0]));
    for pk in &pks[1..] {
        on = on.and(
            Expr::table_column(parent_table, *pk)
                .referenced_key_eq(Expr::table_column(M::TABLE_NAME, *pk)),
        );
    }

    Some(Join::inner(parent_table, on))
}

fn joined_inheritance_select_columns<M: Model>(dialect: Dialect) -> Option<Vec<String>> {
    let (parent_table, parent_fields_fn) = joined_inheritance_parent::<M>()?;

    let child_cols: Vec<&str> = M::fields()
        .iter()
        .filter(|field| !field.computed)
        .map(|field| field.column_name)
        .collect();
    let parent_cols: Vec<&str> = parent_fields_fn()
        .iter()
        .filter(|field| !field.computed)
        .map(|field| field.column_name)
        .collect();

    let mut parts = Vec::new();
    parts.extend(build_aliased_column_parts(
        dialect,
        M::TABLE_NAME,
        &child_cols,
    ));
    parts.extend(build_aliased_column_parts(
        dialect,
        parent_table,
        &parent_cols,
    ));
    Some(parts)
}

/// `(table, column)` pairs for every column of `T`, rendered as quoted
/// `table.column AS table__column` projections once the dialect is known.
fn table_columns<T: Model>() -> Vec<(&'static str, &'static str)> {
    T::fields()
        .iter()
        .filter(|field| !field.computed)
        .map(|f| (T::TABLE_NAME, f.column_name))
        .collect()
}

fn render_aliased_projection(dialect: Dialect, pairs: &[(&'static str, &'static str)]) -> String {
    pairs
        .iter()
        .flat_map(|(table, col)| build_aliased_column_parts(dialect, table, &[col]))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Information about a JOIN for eager loading.
///
/// Used internally to track which relationships are being eagerly loaded
/// and how to hydrate them from the query results.
#[derive(Debug, Clone)]
struct EagerJoinInfo {
    /// Full include path; each path has its own SQL and hydration identity.
    path: String,
    relationship: RelationshipInfo,
    /// Parent node in the preorder plan, or the selected model.
    parent: Option<usize>,
    related_pk: Vec<&'static str>,
    alias: Option<String>,
    link_alias: Option<String>,
    joined_base: Option<JoinedEagerBase>,
}

#[derive(Debug, Clone)]
struct JoinedEagerBase {
    table: &'static str,
    fields: &'static [sqlmodel_core::FieldInfo],
    alias: String,
}

impl JoinedEagerBase {
    fn join_source(&self) -> EagerJoinBase<'_> {
        EagerJoinBase {
            table: self.table,
            alias: Some(&self.alias),
            fields: self.fields,
        }
    }
}

impl EagerJoinInfo {
    fn qualifier(&self) -> &str {
        self.alias
            .as_deref()
            .unwrap_or(self.relationship.related_table)
    }

    fn hydration_tree(plan: &[Self], parent: Option<usize>) -> Vec<EagerRelation> {
        plan.iter()
            .enumerate()
            .filter(|(_, node)| node.parent == parent)
            .map(|(index, node)| EagerRelation {
                relationship: node.relationship.name,
                prefix: node.qualifier().to_string(),
                nested: Self::hydration_tree(plan, Some(index)),
            })
            .collect()
    }
}

fn merge_eager_includes(target: &mut Vec<IncludePath>, source: &[IncludePath]) {
    for include in source {
        if let Some(existing) = target
            .iter_mut()
            .find(|existing| existing.relationship == include.relationship)
        {
            merge_eager_includes(&mut existing.nested, &include.nested);
        } else {
            let mut merged = IncludePath::new(include.relationship);
            merge_eager_includes(&mut merged.nested, &include.nested);
            target.push(merged);
        }
    }
}

/// SQLite can enforce a primary key with a different collation from its
/// column. Compare stored keys exactly when identifying a returned model.
fn stored_identity_column(dialect: Dialect, table: &str, column: &str) -> Expr {
    if dialect == Dialect::Sqlite {
        Expr::raw(format!(
            "{}.{} COLLATE BINARY",
            dialect.quote_table(table),
            dialect.quote_identifier(column)
        ))
    } else {
        Expr::table_column(table, column)
    }
}

fn eager_namespace_name(table: &str) -> String {
    table
        .rsplit('.')
        .next()
        .unwrap_or(table)
        .to_ascii_lowercase()
}

fn eager_prefixes_overlap(left: &str, right: &str) -> bool {
    left.eq_ignore_ascii_case(right)
        || left
            .to_ascii_lowercase()
            .starts_with(&format!("{}__", right.to_ascii_lowercase()))
        || right
            .to_ascii_lowercase()
            .starts_with(&format!("{}__", left.to_ascii_lowercase()))
}

fn allocate_eager_alias(
    next: &mut usize,
    used: &mut HashSet<String>,
    prefixes: &mut Vec<String>,
) -> String {
    loop {
        let alias = format!("__sqlmodel_eager_{}", *next);
        *next += 1;
        if !used.contains(&alias)
            && !prefixes
                .iter()
                .any(|prefix| eager_prefixes_overlap(prefix, &alias))
        {
            used.insert(alias.clone());
            prefixes.push(alias.clone());
            return alias;
        }
    }
}

/// A model query embedded as a scalar value or a parent-identity existence check.
/// The outer statement supplies its dialect when it renders the expression.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct ModelSubquery {
    query: SelectQuery,
    includes: Vec<IncludePath>,
    value: Option<Expr>,
    render: fn(&Self, Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)>,
}

impl ModelSubquery {
    #[allow(clippy::result_large_err)]
    pub(crate) fn validate_for_query(&self, dialect: Dialect) -> sqlmodel_core::Result<()> {
        self.query.validate_for_query(dialect)?;
        if let Some(value) = &self.value {
            value.validate_for_query(dialect)?;
            if dialect == Dialect::Postgres && self.query.row_lock.is_some() {
                value.validate_locking_projection()?;
            }
        }
        if self.query.row_lock.is_some_and(RowLock::skips_locked)
            && !self.includes.is_empty()
            && (dialect == Dialect::Mysql
                || self.query.limit.is_some()
                || self.query.offset.is_some())
        {
            return Err(sqlmodel_core::Error::Custom(
                "SKIP LOCKED cannot safely hydrate these eager relationships; claim root models first, then load their relationships in the same transaction".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn value_arity(&self) -> Option<usize> {
        self.value.as_ref().map_or(Some(1), Expr::value_arity)
    }

    pub(crate) fn build(&self, dialect: Dialect) -> (String, Vec<Value>) {
        (self.render)(self, dialect).expect("invalid eager-loading metadata in model subquery")
    }

    #[allow(clippy::result_large_err)]
    fn render_model<M: Model>(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let q = &self.query;
        let select = Select::<M> {
            columns: q.columns.clone(),
            aliased_projection: Vec::new(),
            where_clause: q.where_clause.clone(),
            order_by: q.order_by.clone(),
            joins: q.joins.clone(),
            limit: q.limit,
            offset: q.offset,
            group_by: q.group_by.clone(),
            having: q.having.clone(),
            distinct: q.distinct,
            row_lock: q.row_lock,
            lock_root_only: q.lock_root_only,
            eager_loader: Some(EagerLoader::from_paths(self.includes.clone())),
            _marker: PhantomData,
        };
        if let Some(expr) = &self.value {
            let _ = expr.value_arity();
            if let Some(fields) = expr.tuple_fields() {
                // A row subquery projects separate columns. SELECT (a, b)
                // creates one composite value on PostgreSQL and is invalid
                // on SQLite/MySQL, so keep its fields in projection order.
                ProjectedSelect {
                    select,
                    items: fields
                        .iter()
                        .enumerate()
                        .map(|(index, field)| (format!("__value_{index}"), field.clone()))
                        .collect(),
                }
                .build_with_dialect(dialect)
            } else {
                select
                    .project("__value", expr.clone())
                    .build_with_dialect(dialect)
            }
        } else {
            select.eager_exists_sql(dialect)
        }
    }
}

/// A SELECT query builder.
///
/// Provides a fluent API for building SELECT queries with
/// type-safe column references and conditions.
#[derive(Debug, Clone)]
pub struct Select<M: Model> {
    /// Columns to select (empty = all)
    columns: Vec<String>,
    /// `(table, column)` pairs projected as quoted `table.column AS table__column`
    /// at build time (polymorphic joined selects); empty otherwise.
    aliased_projection: Vec<(&'static str, &'static str)>,
    /// WHERE clause conditions
    where_clause: Option<Where>,
    /// ORDER BY clauses
    order_by: Vec<OrderBy>,
    /// JOIN clauses
    joins: Vec<Join>,
    /// LIMIT clause
    limit: Option<Limit>,
    /// OFFSET clause
    offset: Option<Offset>,
    /// GROUP BY columns
    group_by: Vec<String>,
    /// HAVING clause
    having: Option<Where>,
    /// DISTINCT flag
    distinct: bool,
    /// Row lock strength and waiting policy.
    row_lock: Option<RowLock>,
    /// Generated outer joins must lock the root identity, not nullable children.
    lock_root_only: bool,
    /// Eager loading configuration
    eager_loader: Option<EagerLoader<M>>,
    /// Model type marker
    _marker: PhantomData<M>,
}

/// A page of complete models in database primary-key order.
#[derive(Debug, Clone)]
pub struct KeysetPage<M> {
    /// Models in the requested scan direction.
    pub items: Vec<M>,
    /// Stored primary key of the last returned model when another page exists.
    pub next_key: Option<Vec<Value>>,
}

/// A typed statement compiled for one dialect. Its hydration metadata stays
/// with the SQL so callers can validate a query before acquiring a row lock
/// or flushing pending writes.
pub struct ModelSelectPlan<M: Model> {
    sql: String,
    params: Vec<Value>,
    includes: Vec<EagerRelation>,
    prefixed_roots: bool,
    row_lock: Option<RowLock>,
    _marker: PhantomData<M>,
}

impl<M: Model> ModelSelectPlan<M> {
    /// SQL and ordered bind values for the selected dialect.
    pub fn statement(&self) -> (&str, &[Value]) {
        (&self.sql, &self.params)
    }

    /// Whether the statement requests row locks.
    pub fn locks_rows(&self) -> bool {
        self.row_lock.is_some()
    }

    /// Whether relationship joins will be hydrated into the root models.
    pub fn loads_relationships(&self) -> bool {
        !self.includes.is_empty()
    }

    /// Decode the complete result, preserving the builder's eager grouping.
    #[allow(clippy::result_large_err)]
    pub fn decode(&self, rows: &[Row]) -> sqlmodel_core::Result<Vec<M>> {
        if self.prefixed_roots {
            let rows: Vec<_> = rows.iter().collect();
            hydrate_eager_rows::<M>(&rows, M::TABLE_NAME, &self.includes)
        } else {
            rows.iter().map(M::from_row).collect()
        }
    }

    #[allow(clippy::result_large_err)]
    fn decode_keyset_page(
        &self,
        rows: &[Row],
        size: usize,
    ) -> sqlmodel_core::Result<KeysetPage<M>> {
        // Read cursor values before model conversion. An application decoder
        // can normalize a stored key (e.g. decimal or timestamp text).
        let qualified = self.prefixed_roots || joined_inheritance_parent::<M>().is_some();
        let names: Vec<_> = M::PRIMARY_KEY
            .iter()
            .map(|&name| {
                if qualified {
                    format!("{}__{name}", M::TABLE_NAME)
                } else {
                    name.to_owned()
                }
            })
            .collect();
        let mut previous: Vec<&Value> = Vec::new();
        let mut roots = 0;
        let mut end = rows.len();
        let mut next_key = None;
        for (index, row) in rows.iter().enumerate() {
            let key: Vec<_> = names
                .iter()
                .map(|name| {
                    row.get_by_name(name)
                        .filter(|v| !matches!(v, Value::Null | Value::Default))
                        .ok_or_else(|| {
                            sqlmodel_core::Error::Custom(format!(
                                "missing stored primary-key value for {name}"
                            ))
                        })
                })
                .collect::<sqlmodel_core::Result<_>>()?;
            // Hydration joins repeat the same root for each related row.
            if previous.len() == key.len() && previous.iter().zip(&key).all(|(&a, &b)| {
                a == b || matches!((a, b), (Value::Float(x), Value::Float(y)) if x.is_nan() && y.is_nan())
                    || matches!((a, b), (Value::Double(x), Value::Double(y)) if x.is_nan() && y.is_nan())
            }) {
                continue;
            }
            if roots == size {
                end = index;
                next_key = Some(previous.into_iter().cloned().collect());
                break;
            }
            previous = key;
            roots += 1;
        }
        let items = self.decode(&rows[..end])?;
        if items.len() != roots {
            return Err(sqlmodel_core::Error::Custom(
                "model hydration changed the number of distinct page identities".into(),
            ));
        }
        Ok(KeysetPage { items, next_key })
    }
}

/// Generate one `Select::<Base>::polymorphic_joinedN` entry method: project
/// full base + child columns and `LEFT JOIN` every child table on its primary
/// key, which is what deterministic prefixed hydration requires.
macro_rules! polymorphic_joined_entry {
    ($method_name:ident, $select_name:ident, $op:expr; $( ($child:ident) ),+ $(,)?) => {
        #[doc = concat!(
            "Convert this `Select<M>` into a joined-table inheritance polymorphic query (",
            stringify!($op),
            ")."
        )]
        ///
        /// This LEFT JOINs every child table and returns the matching
        #[doc = concat!("`", stringify!($select_name), "`.")]
        ///
        /// Notes:
        /// - Requires `M` to be a joined-inheritance base model (`inheritance="joined"`).
        /// - Requires every child to be a joined-inheritance child with `inherits="M"`.
        /// - This always projects full base + child columns (ignores custom `columns(...)`),
        ///   since hydration depends on a complete prefixed projection.
        #[must_use]
        pub fn $method_name<$($child: Model),+>(mut self) -> $select_name<M, $($child),+> {
            let inh_base = M::inheritance();
            tracing::debug!(
                target: "sqlmodel_query::inheritance",
                model = %M::TABLE_NAME,
                strategy = ?inh_base.strategy,
                parent = ?inh_base.parent,
                discriminator = ?inh_base.discriminator_column,
                "resolved inheritance mapping"
            );
            $(
                let inh_child = $child::inheritance();
                tracing::debug!(
                    target: "sqlmodel_query::inheritance",
                    model = %$child::TABLE_NAME,
                    strategy = ?inh_child.strategy,
                    parent = ?inh_child.parent,
                    discriminator = ?inh_child.discriminator_column,
                    "resolved inheritance mapping"
                );
            )+
            self.aliased_projection = [table_columns::<M>(), $(table_columns::<$child>()),+].concat();
            self.lock_root_only = true;
            $(
                if let Some(join) = polymorphic_joined_left_join::<M, $child>() {
                    self.joins.push(join);
                }
            )+

            $select_name {
                select: self,
                _marker: PhantomData,
            }
        }
    };
}

impl<M: Model> Select<M> {
    /// Create a new SELECT query for the model's table.
    pub fn new() -> Self {
        let inh = M::inheritance();
        if inh.strategy != sqlmodel_core::InheritanceStrategy::None {
            tracing::debug!(
                target: "sqlmodel_query::inheritance",
                model = %M::TABLE_NAME,
                strategy = ?inh.strategy,
                parent = ?inh.parent,
                discriminator = ?inh.discriminator_column,
                "resolved inheritance mapping"
            );
        }
        Self {
            columns: Vec::new(),
            aliased_projection: Vec::new(),
            where_clause: None,
            order_by: Vec::new(),
            joins: Vec::new(),
            limit: None,
            offset: None,
            group_by: Vec::new(),
            having: None,
            distinct: false,
            row_lock: None,
            lock_root_only: false,
            eager_loader: None,
            _marker: PhantomData,
        }
    }

    /// Select specific columns.
    pub fn columns(mut self, cols: &[&str]) -> Self {
        self.columns = cols.iter().map(|&s| s.to_string()).collect();
        self
    }

    /// Compile a SELECT that can safely populate a Session identity map.
    /// Managed rows require a primary key and the complete mapped projection.
    /// A custom projection on a plain model must name every mapped column.
    #[allow(clippy::result_large_err)]
    pub fn prepare_for_tracking(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<ModelSelectPlan<M>> {
        if M::PRIMARY_KEY.is_empty() {
            return Err(sqlmodel_core::Error::Custom(
                "a tracked SELECT requires a model primary key".into(),
            ));
        }
        if !self.columns.is_empty()
            && !self.has_eager_includes()
            && joined_inheritance_parent::<M>().is_none()
        {
            let mut fields = M::fields().iter().filter(|field| !field.computed);
            if self.columns.len() != fields.clone().count()
                || !fields.all(|field| self.columns.iter().any(|name| name == field.column_name))
            {
                return Err(sqlmodel_core::Error::Custom(
                    "a tracked SELECT requires the complete mapped projection".into(),
                ));
            }
        }
        self.prepare_model_select(dialect, self.has_eager_includes())
    }

    #[allow(clippy::result_large_err)]
    fn prepare_model_select(
        &self,
        dialect: Dialect,
        prefixed_roots: bool,
    ) -> sqlmodel_core::Result<ModelSelectPlan<M>> {
        self.validate_expressions(dialect)?;
        let (sql, params, includes) = if prefixed_roots {
            let (sql, params, joins) = self.build_eager_with_dialect(dialect)?;
            (sql, params, EagerJoinInfo::hydration_tree(&joins, None))
        } else {
            let (sql, params) = self.build_with_dialect(dialect);
            (sql, params, Vec::new())
        };
        Ok(ModelSelectPlan {
            sql,
            params,
            includes,
            prefixed_roots,
            row_lock: self.row_lock,
            _marker: PhantomData,
        })
    }

    /// Return named SQL expressions as result rows. Configure filters, joins,
    /// grouping and pagination on the select before choosing the projection.
    /// Included relationships supply their SQL joins, so each matching joined
    /// row contributes to aggregation and row-level pagination.
    pub fn project(self, alias: impl Into<String>, expression: Expr) -> ProjectedSelect<M> {
        ProjectedSelect {
            select: self,
            items: vec![(alias.into(), expression)],
        }
    }

    /// Add a WHERE condition.
    pub fn filter(mut self, expr: Expr) -> Self {
        self.where_clause = Some(match self.where_clause {
            Some(existing) => existing.and(expr),
            None => Where::new(expr),
        });
        self
    }

    /// Add an OR WHERE condition.
    pub fn or_filter(mut self, expr: Expr) -> Self {
        self.where_clause = Some(match self.where_clause {
            Some(existing) => existing.or(expr),
            None => Where::new(expr),
        });
        self
    }

    /// Add ORDER BY clause.
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.order_by.push(order);
        self
    }

    /// Add a JOIN clause.
    pub fn join(mut self, join: Join) -> Self {
        self.joins.push(join);
        self
    }

    /// Set LIMIT.
    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(Limit(n));
        self
    }

    // Reading at most N rows must not widen an existing page.
    fn capped_limit(self, n: u64) -> Self {
        let limit = self.limit.map_or(n, |limit| limit.0.min(n));
        self.limit(limit)
    }

    /// Set OFFSET.
    pub fn offset(mut self, n: u64) -> Self {
        self.offset = Some(Offset(n));
        self
    }

    /// Add GROUP BY columns.
    pub fn group_by(mut self, cols: &[&str]) -> Self {
        self.group_by.extend(cols.iter().map(|&s| s.to_string()));
        self
    }

    /// Add HAVING condition.
    pub fn having(mut self, expr: Expr) -> Self {
        self.having = Some(match self.having {
            Some(existing) => existing.and(expr),
            None => Where::new(expr),
        });
        self
    }

    /// Make this a DISTINCT query.
    pub fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }

    /// Add a blocking FOR UPDATE lock. Use [`Self::lock_rows`] to choose
    /// `NOWAIT`, `SKIP LOCKED`, or a different lock strength.
    pub fn for_update(self) -> Self {
        self.lock_rows(RowLock::update())
    }

    /// Acquire shared row locks, waiting for incompatible writers.
    pub fn for_share(self) -> Self {
        self.lock_rows(RowLock::share())
    }

    /// Acquire PostgreSQL's weaker update lock, allowing key-share readers.
    pub fn for_no_key_update(self) -> Self {
        self.lock_rows(RowLock::no_key_update())
    }

    /// Protect PostgreSQL keys while allowing updates to non-key columns.
    pub fn for_key_share(self) -> Self {
        self.lock_rows(RowLock::key_share())
    }

    /// Choose the row locks and their waiting policy. Replaces an earlier
    /// lock policy. Execute through an active transaction so the locks remain
    /// held while the application processes or updates the selected rows.
    ///
    /// ```ignore
    /// let reader = TransactionReader::new(&tx, conn.dialect());
    /// let jobs = select!(Job)
    ///     .filter(Expr::col("state").eq("ready"))
    ///     .order_by(Expr::col("id").asc())
    ///     .limit(10)
    ///     .lock_rows(RowLock::update().skip_locked())
    ///     .all(cx, &reader).await?;
    /// ```
    ///
    /// SQLite and unsupported backend policies return an error before query
    /// execution. `SKIP LOCKED` is refused with eager pagination, and with any
    /// MySQL/MariaDB eager loading: a skipped relationship row could otherwise
    /// appear to be absent from a loaded collection.
    /// Claim the root models first, then load their relationships within the
    /// same transaction. Eager loading on PostgreSQL locks only the root table.
    /// Concrete polymorphic unions cannot lock their physical child rows;
    /// lock each concrete child query separately.
    pub fn lock_rows(mut self, lock: RowLock) -> Self {
        self.row_lock = Some(lock);
        self
    }

    /// Load included relationships when fetching models with `all`, `first`,
    /// `one`, `one_or_none`, or `all_eager`. These methods count parent models
    /// when enforcing a limit or checking for multiple matches. Eager loading
    /// projects the full model and each included relationship for hydration.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let heroes = select!(Hero)
    ///     .eager(EagerLoader::new().include("team"))
    ///     .all_eager(cx, &conn)
    ///     .await?;
    /// ```
    pub fn eager(mut self, loader: EagerLoader<M>) -> Self {
        self.eager_loader = Some(loader);
        self
    }

    /// Return the SQL qualifier for an included relationship path.
    ///
    /// Repeated tables and self relationships receive distinct aliases. Use
    /// this qualifier with [`Expr::qualified`] to filter or order one path.
    /// Configure includes and explicit joins before obtaining the qualifier;
    /// changing either can change the aliases assigned by the query planner.
    ///
    /// # Errors
    ///
    /// Returns an error if the path is not included or its metadata is invalid.
    #[allow(clippy::result_large_err)]
    pub fn eager_alias(&self, path: &str) -> sqlmodel_core::Result<String> {
        Ok(self.eager_path(path)?.qualifier().to_string())
    }

    /// Return the qualifier for the embedded base table of an included
    /// joined-inheritance child. Use this for filters and ordering on fields
    /// stored in the base, including when two paths load the same child type.
    #[allow(clippy::result_large_err)]
    pub fn eager_base_alias(&self, path: &str) -> sqlmodel_core::Result<String> {
        self.eager_path(path)?
            .joined_base
            .map(|base| base.alias)
            .ok_or_else(|| {
                sqlmodel_core::Error::Custom(format!(
                    "eager relationship path `{path}` has no joined base"
                ))
            })
    }

    #[allow(clippy::result_large_err)]
    fn eager_path(&self, path: &str) -> sqlmodel_core::Result<EagerJoinInfo> {
        self.plan_eager_joins()?
            .into_iter()
            .find(|node| node.path == path)
            .ok_or_else(|| {
                sqlmodel_core::Error::Custom(format!(
                    "eager relationship path `{path}` is not included"
                ))
            })
    }

    #[allow(clippy::result_large_err)]
    fn append_eager_paths(
        includes: &[IncludePath],
        relationships: &'static [RelationshipInfo],
        parent: Option<usize>,
        plan: &mut Vec<EagerJoinInfo>,
    ) -> sqlmodel_core::Result<()> {
        for include in includes {
            let path = match parent {
                Some(index) => format!("{}.{}", plan[index].path, include.relationship),
                None => include.relationship.to_string(),
            };
            let invalid = |detail| {
                sqlmodel_core::Error::Custom(format!(
                    "invalid eager relationship path `{path}`: {detail}"
                ))
            };
            let relationship = relationships
                .iter()
                .find(|relationship| relationship.name == include.relationship)
                .ok_or_else(|| invalid("unknown relationship"))?;
            if include.relationship.is_empty() || include.relationship.contains('.') {
                return Err(invalid("expected a nonempty relationship name"));
            }
            if relationship.related_table.is_empty() {
                return Err(invalid("related model has an empty table name"));
            }
            if (relationship.related_fields_fn)().is_empty() {
                return Err(invalid("related model has no field metadata"));
            }
            let inheritance = (relationship.related_inheritance_fn)();
            let related_pk = related_primary_key(relationship);
            let joined_base = if let Some(table) = inheritance
                .parent
                .filter(|_| inheritance.strategy.requires_join())
            {
                let fields = inheritance
                    .parent_fields_fn
                    .map(|fields| fields())
                    .unwrap_or_default();
                let child_fields = (relationship.related_fields_fn)();
                if table.is_empty()
                    || eager_prefixes_overlap(table, relationship.related_table)
                    || fields.is_empty()
                    || related_pk.is_empty()
                    || fields.iter().filter(|field| field.primary_key).count() != related_pk.len()
                    || related_pk.iter().any(|key| {
                        !fields
                            .iter()
                            .any(|f| f.primary_key && f.column_name == *key)
                            || !child_fields.iter().any(|f| f.column_name == *key)
                    })
                {
                    return Err(invalid(
                        "joined base and child require distinct projection prefixes and matching primary key columns",
                    ));
                }
                // The embedded parent decoder reserves table__* within the child's row.
                let prefix = format!("{table}__");
                if (relationship.related_fields_fn)()
                    .iter()
                    .any(|f| f.column_name.starts_with(&prefix))
                {
                    return Err(invalid("child column collides with joined base projection"));
                }
                Some(JoinedEagerBase {
                    table,
                    fields,
                    alias: String::new(),
                })
            } else {
                None
            };
            if inheritance.discriminator_value.is_some()
                && inheritance.discriminator_column.is_none_or(str::is_empty)
            {
                return Err(invalid("related subtype has no discriminator column"));
            }
            let index = plan.len();
            plan.push(EagerJoinInfo {
                path,
                relationship: *relationship,
                parent,
                related_pk,
                alias: None,
                link_alias: None,
                joined_base,
            });
            Self::append_eager_paths(
                &include.nested,
                (relationship.related_relationships_fn)(),
                Some(index),
                plan,
            )?;
        }
        Ok(())
    }

    /// Resolve a finite include tree before generating SQL, then give every
    /// repeated table or link table its own namespace and projection prefix.
    #[allow(clippy::result_large_err)]
    fn plan_eager_joins(&self) -> sqlmodel_core::Result<Vec<EagerJoinInfo>> {
        if M::TABLE_NAME.is_empty() {
            return Err(sqlmodel_core::Error::Custom(
                "eager loading requires a nonempty model table name".to_string(),
            ));
        }
        if let Some((parent, _)) = joined_inheritance_parent::<M>()
            && eager_prefixes_overlap(M::TABLE_NAME, parent)
        {
            return Err(sqlmodel_core::Error::Custom(format!(
                "eager loading requires distinct joined-inheritance projection prefixes: `{}` and `{parent}` overlap",
                M::TABLE_NAME,
            )));
        }
        let mut includes = Vec::new();
        if let Some(loader) = &self.eager_loader {
            merge_eager_includes(&mut includes, loader.includes());
        }
        let mut plan = Vec::new();
        Self::append_eager_paths(&includes, M::RELATIONSHIPS, None, &mut plan)?;

        let mut names = HashMap::<String, usize>::new();
        let mut prefixes = vec![M::TABLE_NAME.to_string()];
        *names
            .entry(eager_namespace_name(M::TABLE_NAME))
            .or_default() += 1;
        if let Some((parent, _)) = joined_inheritance_parent::<M>() {
            *names.entry(eager_namespace_name(parent)).or_default() += 1;
            prefixes.push(parent.to_string());
        }
        for join in &self.joins {
            let name = join.alias.as_deref().unwrap_or(&join.table);
            *names.entry(eager_namespace_name(name)).or_default() += 1;
        }
        for node in &plan {
            let table = node.relationship.related_table;
            *names.entry(eager_namespace_name(table)).or_default() += 1;
            prefixes.push(table.to_string());
            if let Some(link) = &node.relationship.link_table {
                *names
                    .entry(eager_namespace_name(link.table_name))
                    .or_default() += 1;
            }
        }
        let mut used: HashSet<_> = names.keys().cloned().collect();
        let mut next_alias = 0;
        for node in &mut plan {
            let table = node.relationship.related_table;
            let collides = names[&eager_namespace_name(table)] > 1
                || prefixes
                    .iter()
                    .any(|prefix| prefix != table && eager_prefixes_overlap(prefix, table));
            // Public eager_alias() values are single SQL identifiers. A
            // physical schema-qualified name cannot serve as that alias.
            if collides || table.contains('.') || table.starts_with(['"', '`']) {
                node.alias = Some(allocate_eager_alias(
                    &mut next_alias,
                    &mut used,
                    &mut prefixes,
                ));
            }
            if let Some(link) = &node.relationship.link_table
                && names[&eager_namespace_name(link.table_name)] > 1
            {
                node.link_alias = Some(allocate_eager_alias(
                    &mut next_alias,
                    &mut used,
                    &mut prefixes,
                ));
            }
            if let Some(base) = &mut node.joined_base {
                base.alias = allocate_eager_alias(&mut next_alias, &mut used, &mut prefixes);
            }
        }
        Ok(plan)
    }

    polymorphic_joined_entry!(polymorphic_joined, PolymorphicJoinedSelect, "polymorphic_joined"; (Child),);

    polymorphic_joined_entry!(polymorphic_joined2, PolymorphicJoinedSelect2, "polymorphic_joined2"; (C1), (C2));

    polymorphic_joined_entry!(polymorphic_joined3, PolymorphicJoinedSelect3, "polymorphic_joined3"; (C1), (C2), (C3));

    polymorphic_joined_entry!(polymorphic_joined4, PolymorphicJoinedSelect4, "polymorphic_joined4"; (C1), (C2), (C3), (C4));

    polymorphic_joined_entry!(polymorphic_joined5, PolymorphicJoinedSelect5, "polymorphic_joined5"; (C1), (C2), (C3), (C4), (C5));

    polymorphic_joined_entry!(polymorphic_joined6, PolymorphicJoinedSelect6, "polymorphic_joined6"; (C1), (C2), (C3), (C4), (C5), (C6));

    polymorphic_joined_entry!(polymorphic_joined7, PolymorphicJoinedSelect7, "polymorphic_joined7"; (C1), (C2), (C3), (C4), (C5), (C6), (C7));

    polymorphic_joined_entry!(polymorphic_joined8, PolymorphicJoinedSelect8, "polymorphic_joined8"; (C1), (C2), (C3), (C4), (C5), (C6), (C7), (C8));

    /// Convert this `Select<M>` into a concrete-table inheritance polymorphic
    /// query over one child table.
    ///
    /// The child tables are combined with `UNION ALL`: every branch projects
    /// the unified column set (typed `CAST(NULL AS ..)` fillers where a branch
    /// lacks a column) plus a `__type` tag naming the branch's table, so each
    /// row hydrates to the right child model in one round trip. Filters, joins,
    /// and ordering can reference these unified columns through the base table name.
    #[must_use]
    pub fn polymorphic_concrete<Child: Model>(self) -> PolymorphicConcreteSelect<M, Child> {
        PolymorphicConcreteSelect {
            select: self,
            _marker: PhantomData,
        }
    }

    /// Concrete-table inheritance polymorphic query over two child tables.
    ///
    /// Returns `PolymorphicConcrete2<M, C1, C2>` rows; see
    /// [`Select::polymorphic_concrete`] for the shape of the generated SQL.
    #[must_use]
    pub fn polymorphic_concrete2<C1: Model, C2: Model>(
        self,
    ) -> PolymorphicConcreteSelect2<M, C1, C2> {
        PolymorphicConcreteSelect2 {
            select: self,
            _marker: PhantomData,
        }
    }

    /// Concrete-table inheritance polymorphic query over three child tables.
    ///
    /// Returns `PolymorphicConcrete3<M, C1, C2, C3>` rows; see
    /// [`Select::polymorphic_concrete`] for the shape of the generated SQL.
    #[must_use]
    pub fn polymorphic_concrete3<C1: Model, C2: Model, C3: Model>(
        self,
    ) -> PolymorphicConcreteSelect3<M, C1, C2, C3> {
        PolymorphicConcreteSelect3 {
            select: self,
            _marker: PhantomData,
        }
    }

    fn has_eager_includes(&self) -> bool {
        self.eager_loader
            .as_ref()
            .is_some_and(|loader| loader.has_includes())
    }

    fn has_eager_pagination(&self) -> bool {
        self.limit.is_some() || self.offset.is_some()
    }

    fn model_joins_and_filter(&self) -> (Vec<Join>, Option<Where>) {
        Self::model_scope(self.joins.clone(), self.where_clause.clone())
    }

    #[allow(clippy::result_large_err)]
    fn validate_expressions(&self, dialect: Dialect) -> sqlmodel_core::Result<()> {
        if let Some(lock) = self.row_lock {
            lock.validate_select(
                dialect,
                self.distinct,
                !self.group_by.is_empty() || self.having.is_some(),
            )?;
            if lock.skips_locked()
                && self.has_eager_includes()
                && (dialect == Dialect::Mysql || self.has_eager_pagination())
            {
                return Err(sqlmodel_core::Error::Custom(
                    "SKIP LOCKED cannot safely hydrate these eager relationships; claim root models first, then load their relationships in the same transaction".into(),
                ));
            }
            if dialect == Dialect::Postgres {
                for order in &self.order_by {
                    order.expr.validate_locking_projection()?;
                }
            }
        }
        for predicate in [&self.where_clause, &self.having].into_iter().flatten() {
            predicate.expression().validate_for_query(dialect)?;
        }
        for order in &self.order_by {
            order.expr.validate_for_query(dialect)?;
        }
        for join in &self.joins {
            join.validate_for_query(dialect)?;
        }
        Ok(())
    }

    fn model_scope(
        mut joins: Vec<Join>,
        mut where_clause: Option<Where>,
    ) -> (Vec<Join>, Option<Where>) {
        // Single-table inheritance child models should be implicitly filtered by their discriminator.
        if let Some(expr) = sti_discriminator_filter::<M>() {
            where_clause = Some(match where_clause {
                Some(existing) => existing.and_guard(expr),
                None => Where::new(expr),
            });
        }

        if let Some(join) = joined_inheritance_join::<M>() {
            joins.insert(0, join);
        }

        (joins, where_clause)
    }

    /// The filtering scope is shared by ordinary eager queries and the
    /// candidate rows of a paginated eager query. In the latter, these joins
    /// qualify parents; a second set of joins loads their complete collections.
    #[allow(clippy::result_large_err)]
    fn build_eager_selection(
        &self,
        dialect: Dialect,
        plan: &[EagerJoinInfo],
        joins: &[Join],
        where_clause: Option<&Where>,
        params: &mut Vec<Value>,
    ) -> sqlmodel_core::Result<String> {
        let mut sql = format!(" FROM {}", dialect.quote_table(M::TABLE_NAME));
        // Relationships declared by a joined child may use keys stored in its
        // base. Bring that base into scope before any dependent LEFT JOIN.
        let joins = if joined_inheritance_parent::<M>().is_some() {
            if M::PRIMARY_KEY.is_empty() {
                return Err(sqlmodel_core::Error::Custom(
                    "joined eager loading requires a primary key for the base join".to_string(),
                ));
            }
            let (base, rest) = joins.split_first().ok_or_else(|| {
                sqlmodel_core::Error::Custom(
                    "joined eager loading is missing its base join".to_string(),
                )
            })?;
            sql.push_str(&base.build_with_dialect(dialect, params, 0));
            rest
        } else {
            joins
        };
        Self::append_eager_joins(&mut sql, dialect, plan, params)?;
        self.append_relational_clauses(&mut sql, dialect, joins, where_clause, params);
        Ok(sql)
    }

    fn append_relational_clauses(
        &self,
        sql: &mut String,
        dialect: Dialect,
        joins: &[Join],
        where_clause: Option<&Where>,
        params: &mut Vec<Value>,
    ) {
        for join in joins {
            sql.push_str(&join.build_with_dialect(dialect, params, 0));
        }
        if let Some(where_clause) = where_clause {
            let (where_sql, where_params) = where_clause.build_with_dialect(dialect, params.len());
            sql.push_str(" WHERE ");
            sql.push_str(&where_sql);
            params.extend(where_params);
        }
        if !self.group_by.is_empty() {
            sql.push_str(" GROUP BY ");
            sql.push_str(&self.group_by.join(", "));
        }
        if let Some(having) = &self.having {
            let (having_sql, having_params) = having.build_with_dialect(dialect, params.len());
            sql.push_str(" HAVING ");
            sql.push_str(&having_sql);
            params.extend(having_params);
        }
    }

    #[allow(clippy::result_large_err)]
    fn append_eager_joins(
        sql: &mut String,
        dialect: Dialect,
        plan: &[EagerJoinInfo],
        params: &mut Vec<Value>,
    ) -> sqlmodel_core::Result<()> {
        for node in plan {
            let (parent_table, parent_key, parent_alias, parent_fields, parent_base) =
                match node.parent {
                    Some(index) => {
                        let parent = &plan[index];
                        (
                            parent.relationship.related_table,
                            parent.related_pk.as_slice(),
                            parent.alias.as_deref(),
                            (parent.relationship.related_fields_fn)(),
                            parent
                                .joined_base
                                .as_ref()
                                .map(JoinedEagerBase::join_source),
                        )
                    }
                    None => (
                        M::TABLE_NAME,
                        M::PRIMARY_KEY,
                        None,
                        M::fields(),
                        joined_inheritance_parent::<M>().map(|(table, fields)| EagerJoinBase {
                            table,
                            alias: None,
                            fields: fields(),
                        }),
                    ),
                };
            let (join_sql, join_params) = build_aliased_join_clause(
                dialect,
                parent_table,
                parent_key,
                &node.relationship,
                EagerJoinAliases {
                    parent: parent_alias,
                    related: node.alias.as_deref(),
                    link: node.link_alias.as_deref(),
                    parent_fields,
                    parent_base,
                    joined_base: node.joined_base.as_ref().map(JoinedEagerBase::join_source),
                },
            )?;
            sql.push_str(&join_sql);
            params.extend(join_params);
            let inheritance = (node.relationship.related_inheritance_fn)();
            if let (Some(column), Some(value)) = (
                inheritance.discriminator_column,
                inheritance.discriminator_value,
            ) {
                // Keep subtype filtering inside ON so a missing or differently
                // typed related row does not remove the parent of a LEFT JOIN.
                sql.push_str(" AND ");
                sql.push_str(
                    &Expr::qualified(node.qualifier(), column)
                        .eq(value)
                        .build_with_dialect(dialect, params, 0),
                );
            }
        }
        Ok(())
    }

    /// Select one row per parent before applying LIMIT/OFFSET. Sorting keys
    /// are projected once, so bound expressions retain their parameter order
    /// and expressions over explicitly joined tables remain in scope.
    ///
    /// Ranking also handles a qualifying join that has several rows per
    /// parent: its first row in the requested order determines that parent's
    /// position, just as deduplicating an ordered eager result would.
    #[allow(clippy::result_large_err)]
    fn build_eager_page(
        &self,
        dialect: Dialect,
        plan: &[EagerJoinInfo],
        joins: &[Join],
        where_clause: Option<&Where>,
        page_alias: &str,
        params: &mut Vec<Value>,
    ) -> sqlmodel_core::Result<(String, String, String)> {
        if M::PRIMARY_KEY.is_empty() {
            return Err(sqlmodel_core::Error::Custom(
                "paginated eager loading requires a model primary key".to_string(),
            ));
        }
        let key_aliases: Vec<_> = (0..M::PRIMARY_KEY.len())
            .map(|i| format!("__eager_key_{i}"))
            .collect();
        let mut projection: Vec<_> = M::PRIMARY_KEY
            .iter()
            .zip(&key_aliases)
            .map(|(column, alias)| {
                format!(
                    "{} AS {}",
                    stored_identity_column(dialect, M::TABLE_NAME, column)
                        .build_with_dialect(dialect, params, 0),
                    dialect.quote_identifier(alias)
                )
            })
            .collect();
        let mut ordering = Vec::with_capacity(self.order_by.len() + key_aliases.len());
        for (i, order) in self.order_by.iter().enumerate() {
            let alias = format!("__eager_order_{i}");
            let expr = order.expr.build_with_dialect(dialect, params, 0);
            projection.push(format!("{expr} AS {}", dialect.quote_identifier(&alias)));
            ordering.push(OrderBy {
                expr: Expr::col(alias),
                direction: order.direction,
                nulls: order.nulls,
            });
        }
        // Make ties deterministic and provide an order for offset-only pages.
        ordering.extend(key_aliases.iter().map(|key| OrderBy::asc(Expr::col(key))));
        let order_sql = ordering
            .iter()
            .map(|order| order.build(dialect, &mut Vec::new(), 0))
            .collect::<Vec<_>>()
            .join(", ");
        let keys_sql = key_aliases
            .iter()
            .map(|key| dialect.quote_identifier(key))
            .collect::<Vec<_>>()
            .join(", ");
        let unordered_unbounded = !self.has_eager_pagination() && self.order_by.is_empty();
        let distinct = if self.distinct || unordered_unbounded {
            "DISTINCT "
        } else {
            ""
        };
        let candidates = format!(
            "SELECT {distinct}{}{}",
            projection.join(", "),
            self.build_eager_selection(dialect, plan, joins, where_clause, params)?
        );
        let mut page = if unordered_unbounded {
            candidates
        } else {
            let candidates_alias = dialect.quote_identifier("__eager_candidates");
            let ranked_alias = dialect.quote_identifier("__eager_ranked");
            let rank_column = dialect.quote_identifier("__eager_rank");
            format!(
                "SELECT * FROM (SELECT {candidates_alias}.*, ROW_NUMBER() OVER \
                 (PARTITION BY {keys_sql} ORDER BY {order_sql}) AS {rank_column} \
                 FROM ({candidates}) AS {candidates_alias}) AS {ranked_alias} \
                 WHERE {rank_column} = 1 ORDER BY {order_sql}"
            )
        };
        append_pagination(&mut page, dialect, self.limit, self.offset);

        let on = M::PRIMARY_KEY
            .iter()
            .zip(&key_aliases)
            .map(|(column, key)| {
                stored_identity_column(dialect, M::TABLE_NAME, column)
                    .is_not_distinct_from(Expr::qualified(page_alias, key))
                    .build_with_dialect(dialect, &mut Vec::new(), 0)
            })
            .collect::<Vec<_>>()
            .join(" AND ");
        let outer_order = ordering
            .into_iter()
            .map(|mut order| {
                if let Expr::Column { table, .. } = &mut order.expr {
                    *table = Some(page_alias.to_string());
                }
                order.build(dialect, &mut Vec::new(), 0)
            })
            .collect::<Vec<_>>()
            .join(", ");
        Ok((page, on, outer_order))
    }

    /// Keep the page alias out of the namespace occupied by hydration joins.
    fn eager_page_alias(&self, plan: &[EagerJoinInfo]) -> String {
        let mut tables = vec![M::TABLE_NAME];
        if let Some((parent, _)) = joined_inheritance_parent::<M>() {
            tables.push(parent);
        }
        for node in plan {
            tables.push(node.qualifier());
            if let Some(link) = &node.relationship.link_table {
                tables.push(node.link_alias.as_deref().unwrap_or(link.table_name));
            }
            if let Some(base) = &node.joined_base {
                tables.push(&base.alias);
            }
        }
        for join in &self.joins {
            tables.push(join.alias.as_deref().unwrap_or(&join.table));
        }
        let mut alias = "__sqlmodel_eager_page".to_string();
        while tables.iter().any(|table| {
            table
                .rsplit('.')
                .next()
                .is_some_and(|name| name.eq_ignore_ascii_case(&alias))
        }) {
            alias.push('_');
        }
        alias
    }

    /// Build SQL for eager loading with JOINs using a specific dialect.
    ///
    /// Generates SELECT with aliased columns and LEFT JOINs for included relationships.
    #[tracing::instrument(level = "trace", skip(self))]
    #[allow(clippy::result_large_err)]
    fn build_eager_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>, Vec<EagerJoinInfo>)> {
        self.validate_expressions(dialect)?;
        let mut sql = String::new();
        let mut params = Vec::new();
        let join_info = self.plan_eager_joins()?;
        let (joins, where_clause) = self.model_joins_and_filter();

        // Collect parent table columns (database column names).
        let parent_cols: Vec<&str> = M::fields()
            .iter()
            .filter(|field| !field.computed)
            .map(|field| field.column_name)
            .collect();

        let has_collection = join_info.iter().any(|node| {
            matches!(
                node.relationship.kind,
                sqlmodel_core::RelationshipKind::OneToMany
                    | sqlmodel_core::RelationshipKind::ManyToMany
            )
        });
        // Qualify keyed parents before hydration if filters could remove child
        // rows or grouping could collapse the joined rows of a collection.
        let select_parents = self.has_eager_pagination()
            || (!M::PRIMARY_KEY.is_empty()
                && (!self.group_by.is_empty()
                    || self.having.is_some()
                    || (has_collection
                        && (self.where_clause.is_some() || !self.joins.is_empty()))));

        sql.push_str("SELECT ");
        if self.distinct && !select_parents {
            sql.push_str("DISTINCT ");
        }

        // Build column list with model's table aliased
        let mut col_parts = build_aliased_column_parts(dialect, M::TABLE_NAME, &parent_cols);

        // For joined inheritance, also project parent-table columns so `#[sqlmodel(parent)]`
        // hydration can build the embedded parent model from `row.subset_by_prefix(parent_table)`.
        if let Some((parent_table, parent_fields_fn)) = joined_inheritance_parent::<M>() {
            let parent_cols: Vec<&str> = parent_fields_fn()
                .iter()
                .filter(|field| !field.computed)
                .map(|field| field.column_name)
                .collect();
            col_parts.extend(build_aliased_column_parts(
                dialect,
                parent_table,
                &parent_cols,
            ));
        }

        // Add columns for each eagerly loaded relationship
        for node in &join_info {
            let related_cols: Vec<&str> = (node.relationship.related_fields_fn)()
                .iter()
                .filter(|field| !field.computed)
                .map(|field| field.column_name)
                .collect();
            col_parts.extend(build_aliased_column_parts(
                dialect,
                node.qualifier(),
                &related_cols,
            ));
            if let Some(base) = &node.joined_base {
                let columns: Vec<_> = base
                    .fields
                    .iter()
                    .filter(|field| !field.computed)
                    .map(|field| field.column_name)
                    .collect();
                col_parts.extend(build_prefixed_column_parts(
                    dialect,
                    &base.alias,
                    &format!("{}__{}", node.qualifier(), base.table),
                    &columns,
                ));
            }
        }

        sql.push_str(&col_parts.join(", "));

        if select_parents {
            let page_alias = self.eager_page_alias(&join_info);
            let (page, on, order) = self.build_eager_page(
                dialect,
                &join_info,
                &joins,
                where_clause.as_ref(),
                &page_alias,
                &mut params,
            )?;
            sql.push_str(&format!(
                " FROM {} INNER JOIN ({page}) AS {} ON {on}",
                dialect.quote_table(M::TABLE_NAME),
                dialect.quote_identifier(&page_alias)
            ));
            if let Some(join) = joined_inheritance_join::<M>() {
                sql.push_str(&join.build_with_dialect(dialect, &mut params, 0));
            }
            Self::append_eager_joins(&mut sql, dialect, &join_info, &mut params)?;
            if self.has_eager_pagination() || !self.order_by.is_empty() {
                sql.push_str(" ORDER BY ");
                sql.push_str(&order);
            }
            self.append_eager_lock(&mut sql, dialect)?;
            return Ok((sql, params, join_info));
        }

        sql.push_str(&self.build_eager_selection(
            dialect,
            &join_info,
            &joins,
            where_clause.as_ref(),
            &mut params,
        )?);

        // ORDER BY
        if !self.order_by.is_empty() {
            sql.push_str(" ORDER BY ");
            let order_strs: Vec<_> = self
                .order_by
                .iter()
                .map(|o| o.build(dialect, &mut params, 0))
                .collect();
            sql.push_str(&order_strs.join(", "));
        }

        append_pagination(&mut sql, dialect, self.limit, self.offset);

        self.append_eager_lock(&mut sql, dialect)?;
        Ok((sql, params, join_info))
    }

    #[allow(clippy::result_large_err)]
    fn append_eager_lock(&self, sql: &mut String, dialect: Dialect) -> sqlmodel_core::Result<()> {
        if let Some(lock) = self.row_lock {
            lock.append(sql, dialect, Some(M::TABLE_NAME))?;
        }
        Ok(())
    }

    /// Execute the query with eager loading and return hydrated models.
    ///
    /// This method fetches the parent models along with their eagerly loaded
    /// relationships in a single query using JOINs. Results are deduplicated
    /// by primary key at each included depth to handle collection JOINs.
    /// Nested paths and shared prefixes are merged and hydrated recursively;
    /// repeated tables, including self relationships, receive distinct aliases.
    /// Use [`Self::eager_alias`] when filtering or ordering a particular path.
    ///
    /// LIMIT and OFFSET select distinct parent identities before loading
    /// their relationships, so a page never truncates a child's collection.
    /// For keyed models, qualifying JOINs and filters select which parents
    /// match while every included collection loads in full. GROUP BY and
    /// HAVING also qualify parents before their relationships are hydrated.
    /// When ordering by a to-many row, the first matching row in that order
    /// determines the parent's position. Primary keys break ordering ties.
    /// Paginated eager queries require a primary key. Ranking parents for
    /// pagination or ordering over qualifying joins uses window functions.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let heroes = select!(Hero)
    ///     .eager(EagerLoader::new().include("team"))
    ///     .all_eager(cx, &conn)
    ///     .await?;
    /// ```
    #[tracing::instrument(level = "debug", skip(self, cx, conn))]
    pub async fn all_eager<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<M>, sqlmodel_core::Error> {
        self.all(cx, conn).await
    }

    /// Build the SQL query and parameters.
    pub fn build(&self) -> (String, Vec<Value>) {
        self.build_with_dialect(Dialect::default())
    }

    /// The statement [`Self::all_eager`] runs for `dialect`: every column of
    /// this model and of each included relationship aliased with a unique
    /// projection prefix, joined with `LEFT JOIN`s. Falls back to
    /// [`Self::build_with_dialect`] when nothing is included.
    ///
    /// # Panics
    ///
    /// Panics for invalid include paths, unsupported related inheritance,
    /// invalid relationship key metadata, or pagination without a primary key.
    /// [`Self::all_eager`] returns an error for these configurations before SQL.
    pub fn build_eager_sql_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        if !self.has_eager_includes() {
            return self.build_with_dialect(dialect);
        }
        let (sql, params, _) = self
            .build_eager_with_dialect(dialect)
            .expect("invalid eager-loading metadata");
        (sql, params)
    }

    /// Build the SQL query and parameters with a specific dialect.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        self.validate_expressions(dialect)
            .expect("invalid SELECT query");
        self.build_model_select(dialect, false)
    }

    /// Build a SELECT and report unsupported row locks or invalid embedded
    /// typed queries before SQL. Structured aggregate/window projections and
    /// ordering are checked in their own SELECT scope; raw SQL fragments remain
    /// subject to native database validation.
    #[allow(clippy::result_large_err)]
    pub fn try_build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.validate_expressions(dialect)?;
        Ok(self.build_model_select(dialect, false))
    }

    fn build_model_select(&self, dialect: Dialect, enumerate_model: bool) -> (String, Vec<Value>) {
        let mut sql = String::new();
        let mut params = Vec::new();
        let (joins, where_clause) = self.model_joins_and_filter();

        // SELECT
        sql.push_str("SELECT ");
        if self.distinct {
            sql.push_str("DISTINCT ");
        }

        if let Some(cols) = joined_inheritance_select_columns::<M>(dialect) {
            sql.push_str(&cols.join(", "));
        } else if !self.aliased_projection.is_empty() {
            // Polymorphic joined selects: full base + child projections, quoted
            // for the dialect now that it is known.
            sql.push_str(&render_aliased_projection(
                dialect,
                &self.aliased_projection,
            ));
        } else if enumerate_model {
            sql.push_str(&mapped_projection(
                dialect,
                &dialect.quote_table(M::TABLE_NAME),
                M::fields(),
            ));
        } else if self.columns.is_empty() {
            sql.push_str(&default_projection(
                dialect,
                M::TABLE_NAME,
                Some(M::fields()),
                !joins.is_empty(),
            ));
        } else {
            sql.push_str(&self.columns.join(", "));
        }

        // FROM
        sql.push_str(" FROM ");
        sql.push_str(&dialect.quote_table(M::TABLE_NAME));

        self.append_relational_clauses(
            &mut sql,
            dialect,
            &joins,
            where_clause.as_ref(),
            &mut params,
        );
        self.append_order_and_page(&mut sql, dialect, &mut params);
        (sql, params)
    }

    fn append_order_and_page(&self, sql: &mut String, dialect: Dialect, params: &mut Vec<Value>) {
        // ORDER BY
        if !self.order_by.is_empty() {
            sql.push_str(" ORDER BY ");
            let order_strs: Vec<_> = self
                .order_by
                .iter()
                .map(|o| o.build(dialect, params, 0))
                .collect();
            sql.push_str(&order_strs.join(", "));
        }

        append_pagination(sql, dialect, self.limit, self.offset);

        if let Some(lock) = self.row_lock {
            lock.append(
                sql,
                dialect,
                (self.lock_root_only || self.has_eager_includes()).then_some(M::TABLE_NAME),
            )
            .expect("invalid SELECT row-lock policy");
        }
    }

    /// Convert this SELECT query to an EXISTS expression.
    ///
    /// Creates an `Expr::Exists` that can be used in WHERE clauses of other queries.
    /// Plain SELECT * queries use SELECT 1. Explicit projections, DISTINCT,
    /// and pagination are preserved because they can change row cardinality.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Find customers who have at least one order
    /// let has_orders = Select::<Order>::new()
    ///     .filter(Expr::raw("orders.customer_id = customers.id"))
    ///     .into_exists();
    ///
    /// let customers = Select::<Customer>::new()
    ///     .filter(has_orders)
    ///     .all(cx, &conn)
    ///     .await?;
    ///
    /// // Generates: SELECT * FROM customers WHERE EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = customers.id)
    /// ```
    pub fn into_exists(self) -> Expr {
        self.exists_expression(false)
    }

    /// Convert this SELECT query to an EXISTS expression using a specific dialect.
    ///
    /// Use this when embedding the EXISTS in a query for a non-default dialect.
    pub fn into_exists_with_dialect(self, dialect: Dialect) -> Expr {
        let (sql, params) = self
            .exists_sql(dialect)
            .expect("invalid eager-loading metadata in model subquery");
        Expr::exists(sql, params)
    }

    /// Convert this SELECT query to a NOT EXISTS expression.
    ///
    /// Creates an `Expr::Exists` (negated) that can be used in WHERE clauses.
    /// Plain SELECT * queries use SELECT 1 while retaining row cardinality.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Find customers with no orders
    /// let has_no_orders = Select::<Order>::new()
    ///     .filter(Expr::raw("orders.customer_id = customers.id"))
    ///     .into_not_exists();
    ///
    /// let customers = Select::<Customer>::new()
    ///     .filter(has_no_orders)
    ///     .all(cx, &conn)
    ///     .await?;
    ///
    /// // Generates: SELECT * FROM customers WHERE NOT EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = customers.id)
    /// ```
    pub fn into_not_exists(self) -> Expr {
        self.exists_expression(true)
    }

    /// Convert this SELECT query to a NOT EXISTS expression using a specific dialect.
    pub fn into_not_exists_with_dialect(self, dialect: Dialect) -> Expr {
        let (sql, params) = self
            .exists_sql(dialect)
            .expect("invalid eager-loading metadata in model subquery");
        Expr::not_exists(sql, params)
    }

    fn exists_expression(self, negated: bool) -> Expr {
        if self.has_eager_includes() {
            return Expr::EagerExists {
                subquery: Box::new(self.model_subquery(None)),
                negated,
            };
        }
        Expr::ExistsQuery {
            subquery: Box::new(self.into_query()),
            negated,
        }
    }

    /// Embed a SELECT as a scalar or row expression. Use an aggregate
    /// or a unique predicate, or apply an ordered LIMIT 1, to select one row.
    /// An empty result is SQL NULL. Filters, included relationship joins and
    /// expression parameters use the dialect of the enclosing statement.
    /// Passing [`Expr::tuple`] projects its fields as separate columns for
    /// comparison with another tuple of the same width.
    ///
    /// # Panics
    ///
    /// Rendering the expression panics for invalid relationship metadata.
    pub fn into_scalar(self, expression: Expr) -> Expr {
        Expr::ModelScalar(Box::new(self.model_subquery(Some(expression))))
    }

    pub(crate) fn model_subquery(self, value: Option<Expr>) -> ModelSubquery {
        let includes = self
            .eager_loader
            .as_ref()
            .map_or_else(Vec::new, |loader| loader.includes().to_vec());
        ModelSubquery {
            includes,
            value,
            query: self.into_unscoped_query(),
            render: ModelSubquery::render_model::<M>,
        }
    }

    /// Convert this SELECT into a LATERAL JOIN.
    ///
    /// Creates a `Join` with `lateral: true` that can be added to another query.
    /// The subquery can reference columns from the outer query.
    ///
    /// Supported by PostgreSQL (9.3+) and MySQL (8.0.14+). Not supported by SQLite.
    ///
    /// # Arguments
    ///
    /// * `alias` - Required alias for the lateral subquery
    /// * `join_type` - The join type (typically `Left` or `Inner`)
    /// * `on` - ON condition (use `Expr::raw("TRUE")` for implicit TRUE)
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Get top 3 recent orders per customer
    /// let recent_orders = Select::<Order>::new()
    ///     .filter(Expr::raw("orders.customer_id = customers.id"))
    ///     .order_by(OrderBy::desc("date"))
    ///     .limit(3)
    ///     .into_lateral_join("recent_orders", JoinType::Left, Expr::raw("TRUE"));
    ///
    /// let query = Select::<Customer>::new().join(recent_orders);
    /// ```
    pub fn into_lateral_join(
        self,
        alias: impl Into<String>,
        join_type: crate::JoinType,
        on: Expr,
    ) -> crate::Join {
        crate::Join::lateral_query(join_type, self.into_query(), alias, on)
    }

    /// Convert this SELECT into a LATERAL JOIN using a specific dialect.
    pub fn into_lateral_join_with_dialect(
        self,
        alias: impl Into<String>,
        join_type: crate::JoinType,
        on: Expr,
        dialect: Dialect,
    ) -> crate::Join {
        let (sql, params) = self.into_query().build_with_dialect(dialect);
        crate::Join::lateral(join_type, sql, alias, on, params)
    }

    /// Convert this SELECT into a dialect-independent subquery for embedding
    /// in another statement (`Expr::in_query`, `Expr::exists_query`, lateral
    /// joins). The subquery is rendered when the enclosing statement is.
    pub fn into_query(self) -> SelectQuery {
        let mut query = self.into_unscoped_query();
        (query.joins, query.where_clause) = Self::model_scope(query.joins, query.where_clause);
        query
    }

    fn into_unscoped_query(self) -> SelectQuery {
        let lock_root_only = self.lock_root_only || self.has_eager_includes();
        let Select {
            columns,
            // Polymorphic projections are not meaningful inside a subquery.
            aliased_projection: _,
            where_clause,
            order_by,
            joins,
            limit,
            offset,
            group_by,
            having,
            distinct,
            row_lock,
            lock_root_only: _,
            eager_loader: _,
            _marker: _,
        } = self;

        SelectQuery {
            table: M::TABLE_NAME.to_string(),
            columns,
            model_fields: Some(M::fields()),
            where_clause,
            order_by,
            joins,
            limit,
            offset,
            group_by,
            having,
            distinct,
            row_lock,
            lock_root_only,
        }
    }

    /// Execute the query and return all matching rows as models.
    pub async fn all<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<M>, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let plan = match self.prepare_model_select(conn.select_dialect(), self.has_eager_includes())
        {
            Ok(plan) => plan,
            Err(error) => return Outcome::Err(error),
        };
        let (sql, params) = plan.statement();
        tracing::trace!(sql, "Executing model SELECT");
        conn.select_rows(cx, sql, params)
            .await
            .and_then(|rows| match plan.decode(&rows) {
                Ok(models) => Outcome::Ok(models),
                Err(error) => Outcome::Err(error),
            })
    }

    /// Read at most `size` root models in complete primary-key order.
    /// Pass the previous page's `next_key.as_deref()` to resume the same
    /// query and direction. Deleting the cursor row does not affect resumption.
    /// Use a transaction with snapshot isolation for a stable multi-page view.
    /// SQLite compares text keys in binary order so distinct stored spellings
    /// remain reachable even when the column declares a different collation.
    ///
    /// Filters, joins, inheritance and eager collections are supported. This
    /// scan supplies its own ordering and limit and requires complete, non-NULL
    /// stored identities. Grouping, projections and row locks change the unit
    /// being paged or locked.
    pub async fn page_by_primary_key(
        self,
        cx: &Cx,
        conn: &impl SelectExecutor,
        size: usize,
        after: Option<&[Value]>,
        direction: crate::clause::OrderDirection,
    ) -> Outcome<KeysetPage<M>, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let dialect = conn.select_dialect();
        let query = match self.primary_key_page_query(size, after, direction, dialect) {
            Ok(query) => query,
            Err(error) => return Outcome::Err(error),
        };
        let plan = match query.prepare_model_select(
            dialect,
            query.has_eager_includes() || !query.joins.is_empty(),
        ) {
            Ok(plan) => plan,
            Err(error) => return Outcome::Err(error),
        };
        let (sql, params) = plan.statement();
        conn.select_rows(cx, sql, params)
            .await
            .and_then(|rows| Outcome::from(plan.decode_keyset_page(&rows, size)))
    }

    #[allow(clippy::result_large_err)]
    fn primary_key_page_query(
        mut self,
        size: usize,
        after: Option<&[Value]>,
        direction: crate::clause::OrderDirection,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<Self> {
        use crate::clause::OrderDirection;
        use sqlmodel_core::Error;

        let lookahead = u64::try_from(size).ok().and_then(|n| n.checked_add(1));
        let Some(limit) = lookahead.filter(|&n| n > 1 && i64::try_from(n).is_ok()) else {
            return Err(Error::Custom(
                "primary-key page size must be positive and allow one lookahead row".into(),
            ));
        };
        if M::PRIMARY_KEY.is_empty() {
            return Err(Error::Custom(
                "a primary-key scan requires a model primary key".into(),
            ));
        }
        if !self.order_by.is_empty()
            || self.limit.is_some()
            || self.offset.is_some()
            || !self.group_by.is_empty()
            || self.having.is_some()
            || !self.columns.is_empty()
            || self.row_lock.is_some()
        {
            return Err(Error::Custom(
                "primary-key paging requires an unpaged, unordered, full-model SELECT without grouping or row locks".into(),
            ));
        }
        if let Some(key) = after
            && (key.len() != M::PRIMARY_KEY.len()
                || key
                    .iter()
                    .any(|v| matches!(v, Value::Null | Value::Default)))
        {
            return Err(Error::Custom(
                "a page cursor must contain every non-NULL primary-key component".into(),
            ));
        }

        let columns = || {
            M::PRIMARY_KEY
                .iter()
                .map(|&name| stored_identity_column(dialect, M::TABLE_NAME, name))
        };
        if let Some(cursor) = after {
            let key = if M::PRIMARY_KEY.len() == 1 {
                stored_identity_column(dialect, M::TABLE_NAME, M::PRIMARY_KEY[0])
            } else {
                Expr::tuple(columns())
            };
            let bound = if cursor.len() == 1 {
                Expr::lit(cursor[0].clone())
            } else {
                Expr::tuple(cursor.iter().cloned().map(Expr::lit))
            };
            let seek = match direction {
                OrderDirection::Asc => key.gt(bound),
                OrderDirection::Desc => key.lt(bound),
            };
            self.where_clause = Some(match self.where_clause {
                Some(filter) => filter.and_guard(seek),
                None => Where::new(seek),
            });
        }
        self.order_by = columns()
            .map(|column| {
                let order = match direction {
                    OrderDirection::Asc => column.asc(),
                    OrderDirection::Desc => column.desc(),
                };
                if dialect == Dialect::Sqlite {
                    order.nulls_first()
                } else {
                    order
                }
            })
            .collect();
        Ok(self.limit(limit))
    }

    /// Execute the query and return the first matching row.
    pub async fn first<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Option<M>, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let query = self.capped_limit(1);
        if query.has_eager_includes() {
            return query
                .all(cx, conn)
                .await
                .map(|models| models.into_iter().next());
        }
        let (sql, params) = match query.try_build_with_dialect(conn.select_dialect()) {
            Ok(statement) => statement,
            Err(error) => return Outcome::Err(error),
        };
        let row = conn.select_row(cx, &sql, &params).await;

        row.and_then(|opt_row| match opt_row {
            Some(row) => match M::from_row(&row) {
                Ok(model) => Outcome::Ok(Some(model)),
                Err(e) => Outcome::Err(e),
            },
            None => Outcome::Ok(None),
        })
    }

    /// Execute the query and return exactly one row, or error.
    pub async fn one<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<M, sqlmodel_core::Error> {
        match self.one_or_none(cx, conn).await {
            Outcome::Ok(Some(model)) => Outcome::Ok(model),
            Outcome::Ok(None) => Outcome::Err(sqlmodel_core::Error::Custom(
                "Expected one row, found none".to_string(),
            )),
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    /// Execute the query and return zero or one row, or error on multiple rows.
    pub async fn one_or_none<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Option<M>, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        // Fetch up to two rows so we can enforce exact-one semantics without
        // scanning the full result set.
        let query = self.capped_limit(2);
        if query.has_eager_includes() {
            return query
                .all(cx, conn)
                .await
                .and_then(|mut models| match models.len() {
                    0 | 1 => Outcome::Ok(models.pop()),
                    n => Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "Expected zero or one row, found {n}"
                    ))),
                });
        }
        let (sql, params) = match query.try_build_with_dialect(conn.select_dialect()) {
            Ok(statement) => statement,
            Err(error) => return Outcome::Err(error),
        };
        let rows = conn.select_rows(cx, &sql, &params).await;

        rows.and_then(|rows| match rows.len() {
            0 => Outcome::Ok(None),
            1 => match M::from_row(&rows[0]) {
                Ok(model) => Outcome::Ok(Some(model)),
                Err(e) => Outcome::Err(e),
            },
            n => Outcome::Err(sqlmodel_core::Error::Custom(format!(
                "Expected zero or one row, found {n}"
            ))),
        })
    }

    // Count the same distinct root identities as the eager model decoder.
    // Sorting cannot change how many identities survive LIMIT and OFFSET.
    #[allow(clippy::result_large_err)]
    fn eager_identity_select(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let keyless = M::PRIMARY_KEY.is_empty();
        if keyless && self.has_eager_pagination() {
            return Err(sqlmodel_core::Error::Custom(
                "paginated eager loading requires a model primary key".to_string(),
            ));
        }

        if self.row_lock.is_some() || keyless {
            // Keep row locks on the original ordered page. Keyless hydration
            // groups by mapped values and skips all-NULL root projections.
            let (query, params, _) = self.build_eager_with_dialect(dialect)?;
            let keys = if keyless {
                M::fields()
                    .iter()
                    .filter(|field| !field.computed)
                    .map(|field| field.column_name)
                    .collect()
            } else {
                M::PRIMARY_KEY.to_vec()
            };
            let columns: Vec<_> = keys
                .iter()
                .map(|key| dialect.quote_identifier(&format!("{}__{key}", M::TABLE_NAME)))
                .collect();
            let mut sql = format!(
                "SELECT DISTINCT {} FROM ({query}) AS eager_rows",
                columns.join(", ")
            );
            if keyless {
                let present = columns
                    .iter()
                    .map(|column| format!("{column} IS NOT NULL"))
                    .collect::<Vec<_>>();
                sql.push_str(" WHERE ");
                sql.push_str(&present.join(" OR "));
            }
            return Ok((sql, params));
        }

        let plan = self.plan_eager_joins()?;
        let (joins, filter) = self.model_joins_and_filter();
        let mut params = Vec::new();
        let columns = M::PRIMARY_KEY
            .iter()
            .map(|key| {
                stored_identity_column(dialect, M::TABLE_NAME, key).build_with_dialect(
                    dialect,
                    &mut params,
                    0,
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let scope =
            self.build_eager_selection(dialect, &plan, &joins, filter.as_ref(), &mut params)?;
        let mut sql = format!("SELECT DISTINCT {columns}{scope}");
        append_pagination(&mut sql, dialect, self.limit, self.offset);
        Ok((sql, params))
    }

    /// Count result rows before LIMIT and OFFSET, including the effects of
    /// DISTINCT, grouping, and aggregate projections. With eager includes,
    /// counts distinct parent models matching the relationship joins and filters.
    pub async fn count<C: SelectExecutor>(
        mut self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        self.order_by.clear();
        self.limit = None;
        self.offset = None;
        self.count_page(cx, conn).await
    }

    /// Count the rows returned by this SELECT, including LIMIT and OFFSET.
    pub async fn count_page<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if let Err(error) = self.validate_expressions(conn.select_dialect()) {
            return Outcome::Err(error);
        }
        let (select, params) = if self.has_eager_includes() {
            match self.eager_identity_select(conn.select_dialect()) {
                Ok(query) => query,
                Err(error) => return Outcome::Err(error),
            }
        } else {
            self.build_with_dialect(conn.select_dialect())
        };
        let sql = format!("SELECT COUNT(*) FROM ({select}) AS counted_rows");
        let row = conn.select_row(cx, &sql, &params).await;
        row.and_then(|row| match row {
            Some(row) => match row.get_as::<u64>(0) {
                Ok(count) => Outcome::Ok(count),
                Err(e) => Outcome::Err(e),
            },
            None => Outcome::Ok(0),
        })
    }

    #[allow(clippy::result_large_err)]
    fn eager_exists_sql(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let (select, params) = self.eager_identity_select(dialect)?;
        if self.offset.is_some() {
            // Keep DISTINCT below EXISTS: SQLite otherwise applies OFFSET to duplicate join rows.
            Ok((format!("SELECT 1 FROM ({select}) AS exists_rows"), params))
        } else {
            Ok((select, params))
        }
    }

    #[allow(clippy::result_large_err)]
    fn exists_sql(self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.validate_expressions(dialect)?;
        if self.has_eager_includes() {
            self.eager_exists_sql(dialect)
        } else {
            Ok(self
                .into_query()
                .build_exists_subquery_with_dialect(dialect))
        }
    }

    /// Check whether this SELECT returns a row, including LIMIT and OFFSET.
    pub async fn exists<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<bool, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        let (select, params) = match self.exists_sql(conn.select_dialect()) {
            Ok(query) => query,
            Err(error) => return Outcome::Err(error),
        };
        let sql = format!("SELECT EXISTS ({select})");
        let row = conn.select_row(cx, &sql, &params).await;
        row.and_then(|row| match row {
            Some(row) => match row.get_as::<bool>(0) {
                Ok(exists) => Outcome::Ok(exists),
                Err(e) => Outcome::Err(e),
            },
            None => Outcome::Ok(false),
        })
    }
}

/// A row-oriented SELECT with a nonempty list of named expressions.
#[derive(Debug, Clone)]
pub struct ProjectedSelect<M: Model> {
    select: Select<M>,
    items: Vec<(String, Expr)>,
}

impl<M: Model> ProjectedSelect<M> {
    /// Append an expression to the result. Aliases are quoted as identifiers.
    pub fn project(mut self, alias: impl Into<String>, expression: Expr) -> Self {
        self.items.push((alias.into(), expression));
        self
    }

    /// Render projection parameters first, followed by the parameters in
    /// joins, predicates, grouping conditions and ordering.
    #[allow(clippy::result_large_err)]
    pub fn build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.select.validate_expressions(dialect)?;
        for (_, expression) in &self.items {
            expression.validate_for_query(dialect)?;
            if dialect == Dialect::Postgres && self.select.row_lock.is_some() {
                expression.validate_locking_projection()?;
            }
        }
        let plan = if self.select.has_eager_includes() {
            self.select.plan_eager_joins()?
        } else {
            Vec::new()
        };
        let (joins, filter) = self.select.model_joins_and_filter();
        let mut params = Vec::new();
        let columns = render_named_projection(&self.items, dialect, &mut params);
        let distinct = if self.select.distinct {
            "DISTINCT "
        } else {
            ""
        };
        let mut sql = format!("SELECT {distinct}{columns}");
        sql.push_str(&self.select.build_eager_selection(
            dialect,
            &plan,
            &joins,
            filter.as_ref(),
            &mut params,
        )?);
        self.select
            .append_order_and_page(&mut sql, dialect, &mut params);
        Ok((sql, params))
    }

    /// Execute the projection and return the named columns without model hydration.
    pub async fn all(
        self,
        cx: &Cx,
        conn: &impl SelectExecutor,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        match self.build_with_dialect(conn.select_dialect()) {
            Ok((sql, params)) => conn.select_rows(cx, &sql, &params).await,
            Err(error) => Outcome::Err(error),
        }
    }

    /// Execute a one-column projection and decode its value in each row.
    /// An empty result yields an empty vector. A SQL NULL can be read as `Option<T>`.
    pub async fn values<T: sqlmodel_core::row::FromValue>(
        self,
        cx: &Cx,
        conn: &impl SelectExecutor,
    ) -> Outcome<Vec<T>, sqlmodel_core::Error> {
        if self.items.len() != 1 {
            return Outcome::Err(sqlmodel_core::Error::Custom(
                "values() requires exactly one projected expression".to_string(),
            ));
        }
        self.all(cx, conn).await.and_then(decode_projected_values)
    }
}

pub(crate) fn render_named_projection(
    items: &[(String, Expr)],
    dialect: Dialect,
    params: &mut Vec<Value>,
) -> String {
    items
        .iter()
        .map(|(alias, expr)| {
            let expr = expr.build_with_dialect(dialect, params, 0);
            format!("{expr} AS {}", dialect.quote_identifier(alias))
        })
        .collect::<Vec<_>>()
        .join(", ")
}

pub(crate) fn decode_projected_values<T: sqlmodel_core::row::FromValue>(
    rows: Vec<Row>,
) -> Outcome<Vec<T>, sqlmodel_core::Error> {
    match rows
        .iter()
        .map(|row| row.get_as(0))
        .collect::<sqlmodel_core::Result<_>>()
    {
        Ok(values) => Outcome::Ok(values),
        Err(error) => Outcome::Err(error),
    }
}

impl<M: Model + 'static> crate::SetQuery for Select<M> {
    type Output = M;

    fn locks_rows_in_scope(&self) -> bool {
        self.row_lock.is_some()
    }

    fn requires_subquery_scope(&self, exists: bool) -> bool {
        if exists {
            self.distinct && self.offset.is_some()
        } else {
            self.limit.is_some() || self.offset.is_some()
        }
    }

    fn render_operand(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.validate_expressions(dialect)?;
        if self.has_eager_includes() {
            return Err(sqlmodel_core::Error::Custom(
                "compound model queries cannot hydrate eager relationships; project the required columns to combine relationship rows".to_string(),
            ));
        }
        if !self.columns.is_empty() {
            return Err(sqlmodel_core::Error::Custom(
                "compound model queries require the full mapped model; use project() for a custom result shape".to_string(),
            ));
        }
        Ok(self.build_model_select(dialect, true))
    }

    fn render_row_cap(
        &mut self,
        dialect: Dialect,
        cap: u64,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.limit = Some(Limit(self.limit.map_or(cap, |n| n.0.min(cap))));
        self.render_operand(dialect)
    }

    fn decode_operand_row(&self, row: Row) -> sqlmodel_core::Result<M> {
        M::from_row(&row)
    }

    fn projection_labels(&self) -> Option<Vec<String>> {
        let labels: Vec<String> =
            if let Some((parent, parent_fields)) = joined_inheritance_parent::<M>() {
                M::fields()
                    .iter()
                    .filter(|field| !field.computed)
                    .map(|field| format!("{}__{}", M::TABLE_NAME, field.column_name))
                    .chain(
                        parent_fields()
                            .iter()
                            .filter(|field| !field.computed)
                            .map(|field| format!("{parent}__{}", field.column_name)),
                    )
                    .collect()
            } else if !self.aliased_projection.is_empty() {
                self.aliased_projection
                    .iter()
                    .map(|(table, column)| format!("{table}__{column}"))
                    .collect()
            } else {
                M::fields()
                    .iter()
                    .filter(|field| !field.computed)
                    .map(|field| field.column_name.to_owned())
                    .collect()
            };
        // The computed-only model fallback SELECT 1 has an engine-dependent
        // label, so it must not advertise a fabricated portable column name.
        (!labels.is_empty()).then_some(labels)
    }
}

impl<M: Model + 'static> crate::SetQuery for ProjectedSelect<M> {
    type Output = Row;

    fn locks_rows_in_scope(&self) -> bool {
        self.select.row_lock.is_some()
    }

    fn requires_subquery_scope(&self, exists: bool) -> bool {
        crate::SetQuery::requires_subquery_scope(&self.select, exists)
    }

    fn render_operand(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.build_with_dialect(dialect)
    }

    fn render_row_cap(
        &mut self,
        dialect: Dialect,
        cap: u64,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.select.limit = Some(Limit(self.select.limit.map_or(cap, |n| n.0.min(cap))));
        self.render_operand(dialect)
    }

    fn decode_operand_row(&self, row: Row) -> sqlmodel_core::Result<Row> {
        Ok(row)
    }

    fn projection_width(&self) -> Option<usize> {
        Some(self.items.len())
    }

    fn projection_labels(&self) -> Option<Vec<String>> {
        Some(self.items.iter().map(|(alias, _)| alias.clone()).collect())
    }
}

impl<M: Model> Default for Select<M> {
    fn default() -> Self {
        Self::new()
    }
}

fn polymorphic_joined_left_join<Base: Model, Child: Model>() -> Option<Join> {
    // Must have a PK to join on.
    let pks = Base::PRIMARY_KEY;
    if pks.is_empty() {
        return None;
    }

    let mut on = Expr::table_column(Base::TABLE_NAME, pks[0])
        .referenced_key_eq(Expr::table_column(Child::TABLE_NAME, pks[0]));
    for pk in &pks[1..] {
        on = on.and(
            Expr::table_column(Base::TABLE_NAME, *pk)
                .referenced_key_eq(Expr::table_column(Child::TABLE_NAME, *pk)),
        );
    }

    Some(Join::left(Child::TABLE_NAME, on))
}

// ==================== Joined-table inheritance polymorphic selects ====================
//
// One definition generates the arity family (N = 1..8). The public names of
// the original hand-written arities (`PolymorphicJoined{,2,3}` /
// `PolymorphicJoinedSelect{,2,3}` / `Select::polymorphic_joined{,2,3}`) are
// kept as generated instances.

/// The ambiguity guard shared by every arity: errors when more than one
/// child prefix is non-NULL. Returning cleanly means hydration may proceed
/// with "first non-NULL child, else base" semantics.
#[allow(clippy::result_large_err)]
fn joined_row_guard(
    row: &Row,
    child_tables: &[&'static str],
    op: &str,
) -> Result<(), sqlmodel_core::Error> {
    let non_null: Vec<&'static str> = child_tables
        .iter()
        .filter(|table| !row.prefix_is_all_null(table))
        .copied()
        .collect();
    if non_null.len() > 1 {
        tracing::warn!(
            target: "sqlmodel_query::inheritance",
            op = op,
            prefixes = ?non_null,
            "ambiguous row in polymorphic hydration: multiple child prefixes are non-NULL"
        );
        return Err(sqlmodel_core::Error::Custom(format!(
            "{op} ambiguous row: multiple child prefixes are non-NULL: {}",
            non_null.join(", ")
        )));
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn joined_base_check<Base: Model>(op: &str) -> Result<(), sqlmodel_core::Error> {
    let inh_base = Base::inheritance();
    if inh_base.strategy != sqlmodel_core::InheritanceStrategy::Joined || inh_base.parent.is_some()
    {
        return Err(sqlmodel_core::Error::Custom(format!(
            "{op} requires a joined-inheritance base model; got strategy={:?}, parent={:?} for {}",
            inh_base.strategy,
            inh_base.parent,
            Base::TABLE_NAME
        )));
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn joined_child_check<Base: Model, Child: Model>(op: &str) -> Result<(), sqlmodel_core::Error> {
    let inh_child = Child::inheritance();
    if inh_child.strategy != sqlmodel_core::InheritanceStrategy::Joined
        || inh_child.parent != Some(Base::TABLE_NAME)
    {
        return Err(sqlmodel_core::Error::Custom(format!(
            "{op} requires a joined-inheritance child with parent={}; got strategy={:?}, parent={:?} for {}",
            Base::TABLE_NAME,
            inh_child.strategy,
            inh_child.parent,
            Child::TABLE_NAME
        )));
    }
    Ok(())
}

/// Generate one joined-table polymorphic arity: the result enum, the select
/// wrapper, and its `all()` execution. The `(variant, child)` pairs pair each
/// enum variant name with the child model type.
macro_rules! define_polymorphic_joined {
    (
        $(#[$enum_meta:meta])*
        enum $enum_name:ident, select $select_name:ident,
        method $method_name:ident = $op:expr,
        base $base:ident, children [ $( ($variant:ident, $child:ident) ),+ $(,)? ]
    ) => {
        $(#[$enum_meta])*
        #[derive(Debug, Clone, PartialEq)]
        pub enum $enum_name<Base: Model, $($child: Model),+> {
            Base(Base),
            $($variant($child),)+
        }

        /// A polymorphic SELECT for joined-table inheritance: the base plus
        /// every child type, one `LEFT JOIN` per child.
        #[derive(Debug, Clone)]
        pub struct $select_name<Base: Model, $($child: Model),+> {
            select: Select<Base>,
            _marker: PhantomData<($($child,)+)>,
        }

        impl<Base: Model, $($child: Model),+> $select_name<Base, $($child),+> {
            /// Add a WHERE condition (delegates to the underlying base select).
            #[must_use]
            pub fn filter(mut self, expr: Expr) -> Self {
                self.select = self.select.filter(expr);
                self
            }

            /// Add ORDER BY clause (delegates to the underlying base select).
            #[must_use]
            pub fn order_by(mut self, order: OrderBy) -> Self {
                self.select = self.select.order_by(order);
                self
            }

            /// Set LIMIT (delegates to the underlying base select).
            #[must_use]
            pub fn limit(mut self, n: u64) -> Self {
                self.select = self.select.limit(n);
                self
            }

            /// Set OFFSET (delegates to the underlying base select).
            #[must_use]
            pub fn offset(mut self, n: u64) -> Self {
                self.select = self.select.offset(n);
                self
            }

            /// Lock matching identities using the requested strength and wait policy.
            /// On PostgreSQL this locks the base rows only: nullable child rows
            /// cannot be locking targets. Use the same transaction when updating
            /// a claimed object; independent child-only updates are not blocked.
            #[must_use]
            pub fn lock_rows(mut self, lock: RowLock) -> Self {
                self.select = self.select.lock_rows(lock);
                self
            }

            /// Validate the lock policy and build SQL without executing a query.
            #[allow(clippy::result_large_err)]
            pub fn try_build_with_dialect(
                &self,
                dialect: Dialect,
            ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
                self.select.validate_expressions(dialect)?;
                Ok(self.build_with_dialect(dialect))
            }

            /// Build the SQL query and parameters.
            pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
                let (sql, params) = self.select.build_with_dialect(dialect);
                let prefixes: &[&str] = &[$($child::TABLE_NAME),+];
                tracing::trace!(
                    target: "sqlmodel_query::polymorphic",
                    dialect = ?dialect,
                    sql = %sql,
                    params = ?params,
                    children = ?prefixes,
                    "polymorphic select"
                );
                (sql, params)
            }

            /// Execute the polymorphic query and hydrate the base or a child
            /// per row: exactly one non-NULL child prefix selects the child,
            /// all-NULL selects the base, and more than one is an error.
            #[tracing::instrument(level = "debug", skip(self, cx, conn))]
            pub async fn all<C: SelectExecutor>(
                self,
                cx: &Cx,
                conn: &C,
            ) -> Outcome<Vec<$enum_name<Base, $($child),+>>, sqlmodel_core::Error> {
                if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                    return Outcome::Cancelled(reason);
                }
                if let Err(e) = joined_base_check::<Base>($op) {
                    return Outcome::Err(e);
                }
                $(
                    if let Err(e) = joined_child_check::<Base, $child>($op) {
                        return Outcome::Err(e);
                    }
                )+

                if Base::PRIMARY_KEY.is_empty() {
                    return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "{} requires base model {} to have a primary key",
                        $op,
                        Base::TABLE_NAME
                    )));
                }

                if let Err(error) = self.select.validate_expressions(conn.select_dialect()) {
                    return Outcome::Err(error);
                }
                let (sql, params) = self.build_with_dialect(conn.select_dialect());
                tracing::debug!(
                    sql = %sql,
                    base = Base::TABLE_NAME,
                    $($child = $child::TABLE_NAME,)+
                    "Executing polymorphic joined SELECT"
                );

                let rows = conn.select_rows(cx, &sql, &params).await;
                rows.and_then(|rows| {
                    let mut out = Vec::with_capacity(rows.len());
                    for row in rows {
                        if let Err(e) =
                            joined_row_guard(&row, &[$($child::TABLE_NAME),+], $op)
                        {
                            return Outcome::Err(e);
                        }
                        let mut hydrated: Option<
                            sqlmodel_core::Result<$enum_name<Base, $($child),+>>,
                        > = None;
                        $(
                            if hydrated.is_none()
                                && !row.prefix_is_all_null($child::TABLE_NAME)
                            {
                                hydrated = Some(
                                    $child::from_row(&row).map(|c| $enum_name::$variant(c))
                                );
                            }
                        )+
                        let hydrated = match hydrated {
                            Some(h) => h,
                            // No child prefix matched: a base-only row.
                            None => Base::from_row(&row).map($enum_name::Base),
                        };
                        out.push(match hydrated {
                            Ok(v) => v,
                            Err(e) => return Outcome::Err(e),
                        });
                    }
                    Outcome::Ok(out)
                })
            }
        }
    };
}

define_polymorphic_joined!(
    /// Output of a joined-table inheritance polymorphic query with a single child type.
    enum PolymorphicJoined, select PolymorphicJoinedSelect,
    method polymorphic_joined = "polymorphic_joined",
    base Base, children [(Child, Child)]
);

define_polymorphic_joined!(
    /// Output of a joined-table inheritance polymorphic query with two child types.
    enum PolymorphicJoined2, select PolymorphicJoinedSelect2,
    method polymorphic_joined2 = "polymorphic_joined2",
    base Base, children [(C1, C1), (C2, C2)]
);

define_polymorphic_joined!(
    /// Output of a joined-table inheritance polymorphic query with three child types.
    enum PolymorphicJoined3, select PolymorphicJoinedSelect3,
    method polymorphic_joined3 = "polymorphic_joined3",
    base Base, children [(C1, C1), (C2, C2), (C3, C3)]
);

define_polymorphic_joined!(
    /// Output of a joined-table inheritance polymorphic query with four child types.
    enum PolymorphicJoined4, select PolymorphicJoinedSelect4,
    method polymorphic_joined4 = "polymorphic_joined4",
    base Base, children [(C1, C1), (C2, C2), (C3, C3), (C4, C4)]
);

define_polymorphic_joined!(
    /// Output of a joined-table inheritance polymorphic query with five child types.
    enum PolymorphicJoined5, select PolymorphicJoinedSelect5,
    method polymorphic_joined5 = "polymorphic_joined5",
    base Base, children [(C1, C1), (C2, C2), (C3, C3), (C4, C4), (C5, C5)]
);

define_polymorphic_joined!(
    /// Output of a joined-table inheritance polymorphic query with six child types.
    enum PolymorphicJoined6, select PolymorphicJoinedSelect6,
    method polymorphic_joined6 = "polymorphic_joined6",
    base Base, children [(C1, C1), (C2, C2), (C3, C3), (C4, C4), (C5, C5), (C6, C6)]
);

define_polymorphic_joined!(
    /// Output of a joined-table inheritance polymorphic query with seven child types.
    enum PolymorphicJoined7, select PolymorphicJoinedSelect7,
    method polymorphic_joined7 = "polymorphic_joined7",
    base Base, children [(C1, C1), (C2, C2), (C3, C3), (C4, C4), (C5, C5), (C6, C6), (C7, C7)]
);

define_polymorphic_joined!(
    /// Output of a joined-table inheritance polymorphic query with eight child types.
    enum PolymorphicJoined8, select PolymorphicJoinedSelect8,
    method polymorphic_joined8 = "polymorphic_joined8",
    base Base,
    children [(C1, C1), (C2, C2), (C3, C3), (C4, C4), (C5, C5), (C6, C6), (C7, C7), (C8, C8)]
);

// ==================== Concrete-table inheritance polymorphic selects ====================

/// The variant tag column appended to every branch of a concrete-table union.
/// Its value is the branch child's `TABLE_NAME`, so hydration is
/// self-describing and independent of branch order.
const CONCRETE_TYPE_COLUMN: &str = "__type";

/// Ordered union of the children's columns. The first child declaring a name
/// fixes the unified column's position and type; later children sharing the
/// name must be type-compatible (the union's branch types must unify).
fn concrete_union_columns(
    children: &[&'static [sqlmodel_core::FieldInfo]],
) -> Vec<(&'static str, &'static sqlmodel_core::FieldInfo)> {
    let mut unified: Vec<(&'static str, &'static sqlmodel_core::FieldInfo)> = Vec::new();
    for fields in children {
        for field in *fields {
            if !field.computed && !unified.iter().any(|(name, _)| *name == field.column_name) {
                unified.push((field.column_name, field));
            }
        }
    }
    unified
}

/// The `CAST(NULL AS T)` filler for a unified column a branch does not have.
///
/// SQLite and PostgreSQL accept the dialect's full type names. MySQL's CAST
/// only supports a small target set (`SIGNED`, `DOUBLE`, `DECIMAL(p, s)`,
/// `CHAR(n)`, `DATE`, `TIME`, `DATETIME`, `BINARY`, `JSON`), so those are
/// mapped explicitly.
fn concrete_null_filler(field: &sqlmodel_core::FieldInfo, dialect: Dialect) -> String {
    use sqlmodel_core::SqlType;
    match dialect {
        Dialect::Mysql => {
            let target = match field.sql_type {
                SqlType::TinyInt
                | SqlType::SmallInt
                | SqlType::Integer
                | SqlType::BigInt
                | SqlType::Boolean => "SIGNED".to_string(),
                SqlType::Real | SqlType::Double => "DOUBLE".to_string(),
                SqlType::Date => "DATE".to_string(),
                SqlType::Time => "TIME".to_string(),
                SqlType::DateTime | SqlType::Timestamp | SqlType::TimestampTz => {
                    "DATETIME".to_string()
                }
                SqlType::Json | SqlType::JsonB | SqlType::Array(_) => "JSON".to_string(),
                SqlType::Binary(len) | SqlType::VarBinary(len) => format!("BINARY({len})"),
                SqlType::Blob | SqlType::Uuid => "BINARY".to_string(),
                SqlType::Char(len) | SqlType::VarChar(len) => format!("CHAR({len})"),
                SqlType::Text | SqlType::Enum(_) | SqlType::Custom(_) => "CHAR".to_string(),
                // DECIMAL(p, s) / NUMERIC(p, s) pass straight through.
                SqlType::Numeric { .. } | SqlType::Decimal { .. } => {
                    return format!("CAST(NULL AS {})", field.effective_sql_type_for(dialect));
                }
            };
            format!("CAST(NULL AS {target})")
        }
        _ => format!("CAST(NULL AS {})", field.effective_sql_type_for(dialect)),
    }
}

/// The invariant checks shared by every concrete-table polymorphic entry
/// point: the base is a concrete-table base, each child is a concrete-table
/// child of that base, and the base has a primary key.
#[allow(clippy::result_large_err)]
fn concrete_hierarchy_check<Base: Model>(
    op: &str,
    child_tables: &[&'static str],
) -> Result<(), sqlmodel_core::Error> {
    let inh_base = Base::inheritance();
    if inh_base.strategy != sqlmodel_core::InheritanceStrategy::Concrete
        || inh_base.parent.is_some()
    {
        return Err(sqlmodel_core::Error::Custom(format!(
            "{op} requires a concrete-inheritance base model; got strategy={:?}, parent={:?} for {}",
            inh_base.strategy,
            inh_base.parent,
            Base::TABLE_NAME
        )));
    }
    for table in child_tables {
        if Base::PRIMARY_KEY.is_empty() {
            return Err(sqlmodel_core::Error::Custom(format!(
                "{op} requires base model {} to have a primary key",
                Base::TABLE_NAME
            )));
        }
        let _ = table;
    }
    Ok(())
}

/// The per-child half of [`concrete_hierarchy_check`].
#[allow(clippy::result_large_err)]
fn concrete_child_check<Base: Model, Child: Model>(op: &str) -> Result<(), sqlmodel_core::Error> {
    let inh_child = Child::inheritance();
    if inh_child.strategy != sqlmodel_core::InheritanceStrategy::Concrete
        || inh_child.parent != Some(Base::TABLE_NAME)
    {
        return Err(sqlmodel_core::Error::Custom(format!(
            "{op} requires a concrete-inheritance child with parent={}; got strategy={:?}, parent={:?} for {}",
            Base::TABLE_NAME,
            inh_child.strategy,
            inh_child.parent,
            Child::TABLE_NAME
        )));
    }
    Ok(())
}

/// Expose the normalized child rows as the logical base relation. All query
/// clauses can then reference the base, the variant tag, and typed NULL
/// fillers for columns a particular child does not declare.
fn build_concrete_union_sql<Base: Model>(
    select: &Select<Base>,
    dialect: Dialect,
    branches: &[(&'static str, &'static [sqlmodel_core::FieldInfo])],
) -> (String, Vec<Value>) {
    validate_concrete_select(select, dialect).expect("invalid concrete polymorphic SELECT");
    let unified = concrete_union_columns(&branches.iter().map(|(_, f)| *f).collect::<Vec<_>>());
    let tag_alias = dialect.quote_identifier(CONCRETE_TYPE_COLUMN);

    let mut sql = String::new();
    let mut params: Vec<Value> = Vec::new();

    for (index, (table, fields)) in branches.iter().enumerate() {
        if index > 0 {
            sql.push_str(" UNION ALL ");
        }
        sql.push_str("SELECT ");
        let mut projections: Vec<String> = Vec::with_capacity(unified.len() + 1);
        for (name, first_field) in &unified {
            let alias = dialect.quote_identifier(name);
            let projection = match fields
                .iter()
                .find(|f| !f.computed && f.column_name == *name)
            {
                Some(_) => format!(
                    "{}.{} AS {alias}",
                    dialect.quote_table(table),
                    dialect.quote_identifier(name)
                ),
                // A column this branch lacks: typed NULL keeps every branch's
                // projection shape identical without materializing values.
                None => format!("{} AS {alias}", concrete_null_filler(first_field, dialect)),
            };
            projections.push(projection);
        }
        params.push(Value::Text((*table).to_owned()));
        projections.push(format!(
            "{} AS {tag_alias}",
            dialect.placeholder(params.len())
        ));
        sql.push_str(&projections.join(", "));

        sql.push_str(" FROM ");
        sql.push_str(&dialect.quote_table(table));
    }

    let base = dialect.quote_identifier(Base::TABLE_NAME);
    let distinct = if select.distinct { "DISTINCT " } else { "" };
    let mut sql = format!("SELECT {distinct}{base}.* FROM ({sql}) AS {base}");
    select.append_relational_clauses(
        &mut sql,
        dialect,
        &select.joins,
        select.where_clause.as_ref(),
        &mut params,
    );
    select.append_order_and_page(&mut sql, dialect, &mut params);
    (sql, params)
}

#[allow(clippy::result_large_err)]
fn validate_concrete_select<Base: Model>(
    select: &Select<Base>,
    dialect: Dialect,
) -> sqlmodel_core::Result<()> {
    select.validate_expressions(dialect)?;
    if select.row_lock.is_some() {
        return Err(sqlmodel_core::Error::Custom(
            "row locks cannot lock a concrete polymorphic union; lock concrete child queries individually".into(),
        ));
    }
    Ok(())
}

/// Hydrate one union row by its variant tag.
#[allow(clippy::result_large_err)]
fn concrete_tag(row: &Row) -> Result<String, sqlmodel_core::Error> {
    row.get_named(CONCRETE_TYPE_COLUMN)
}

/// Output of a concrete-table inheritance polymorphic query with a single child type.
#[derive(Debug, Clone, PartialEq)]
pub enum PolymorphicConcrete<Child: Model> {
    Child(Child),
}

/// A concrete-table polymorphic SELECT over base + one child table.
///
/// Construct via `select!(Base).polymorphic_concrete::<Child>()`.
#[derive(Debug, Clone)]
pub struct PolymorphicConcreteSelect<Base: Model, Child: Model> {
    select: Select<Base>,
    _marker: PhantomData<Child>,
}

impl<Base: Model, Child: Model> PolymorphicConcreteSelect<Base, Child> {
    /// Filter normalized rows of the concrete hierarchy.
    #[must_use]
    pub fn filter(mut self, expr: Expr) -> Self {
        self.select = self.select.filter(expr);
        self
    }

    /// Add ORDER BY (applied to the union).
    #[must_use]
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.select = self.select.order_by(order);
        self
    }

    /// Set LIMIT (applied to the union).
    #[must_use]
    pub fn limit(mut self, n: u64) -> Self {
        self.select = self.select.limit(n);
        self
    }

    /// Set OFFSET (applied to the union).
    #[must_use]
    pub fn offset(mut self, n: u64) -> Self {
        self.select = self.select.offset(n);
        self
    }

    /// Build the SQL query and parameters.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        let (sql, params) = build_concrete_union_sql(
            &self.select,
            dialect,
            &[(Child::TABLE_NAME, Child::fields())],
        );
        let prefixes: &[&str] = &[Child::TABLE_NAME];
        tracing::trace!(
            target: "sqlmodel_query::polymorphic",
            dialect = ?dialect,
            sql = %sql,
            params = ?params,
            children = ?prefixes,
            "polymorphic select"
        );
        (sql, params)
    }

    /// Execute the query and hydrate every row as `Child`.
    #[tracing::instrument(level = "debug", skip(self, cx, conn))]
    pub async fn all<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<PolymorphicConcrete<Child>>, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if let Err(e) =
            concrete_hierarchy_check::<Base>("polymorphic_concrete", &[Child::TABLE_NAME])
        {
            return Outcome::Err(e);
        }
        if let Err(e) = concrete_child_check::<Base, Child>("polymorphic_concrete") {
            return Outcome::Err(e);
        }
        if let Err(error) = validate_concrete_select(&self.select, conn.select_dialect()) {
            return Outcome::Err(error);
        }

        let (sql, params) = self.build_with_dialect(conn.select_dialect());
        let rows = conn.select_rows(cx, &sql, &params).await;
        rows.and_then(|rows| {
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let tag = match concrete_tag(&row) {
                    Ok(t) => t,
                    Err(e) => return Outcome::Err(e),
                };
                if tag != Child::TABLE_NAME {
                    return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "polymorphic_concrete: unknown {} tag {tag:?} for base {}",
                        CONCRETE_TYPE_COLUMN,
                        Base::TABLE_NAME
                    )));
                }
                match Child::from_row(&row) {
                    Ok(c) => out.push(PolymorphicConcrete::Child(c)),
                    Err(e) => return Outcome::Err(e),
                }
            }
            Outcome::Ok(out)
        })
    }
}

/// Output of a concrete-table inheritance polymorphic query with two child types.
#[derive(Debug, Clone, PartialEq)]
pub enum PolymorphicConcrete2<C1: Model, C2: Model> {
    C1(C1),
    C2(C2),
}

/// A concrete-table polymorphic SELECT over two child tables.
///
/// Construct via `select!(Base).polymorphic_concrete2::<C1, C2>()`.
#[derive(Debug, Clone)]
pub struct PolymorphicConcreteSelect2<Base: Model, C1: Model, C2: Model> {
    select: Select<Base>,
    _marker: PhantomData<(C1, C2)>,
}

impl<Base: Model, C1: Model, C2: Model> PolymorphicConcreteSelect2<Base, C1, C2> {
    /// Filter normalized rows of the concrete hierarchy.
    #[must_use]
    pub fn filter(mut self, expr: Expr) -> Self {
        self.select = self.select.filter(expr);
        self
    }

    /// Add ORDER BY (applied to the union).
    #[must_use]
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.select = self.select.order_by(order);
        self
    }

    /// Set LIMIT (applied to the union).
    #[must_use]
    pub fn limit(mut self, n: u64) -> Self {
        self.select = self.select.limit(n);
        self
    }

    /// Set OFFSET (applied to the union).
    #[must_use]
    pub fn offset(mut self, n: u64) -> Self {
        self.select = self.select.offset(n);
        self
    }

    /// Build the SQL query and parameters.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        let (sql, params) = build_concrete_union_sql(
            &self.select,
            dialect,
            &[
                (C1::TABLE_NAME, C1::fields()),
                (C2::TABLE_NAME, C2::fields()),
            ],
        );
        let prefixes: &[&str] = &[C1::TABLE_NAME, C2::TABLE_NAME];
        tracing::trace!(
            target: "sqlmodel_query::polymorphic",
            dialect = ?dialect,
            sql = %sql,
            params = ?params,
            children = ?prefixes,
            "polymorphic select"
        );
        (sql, params)
    }

    /// Execute the query and hydrate `C1` or `C2` per row via the variant tag.
    #[tracing::instrument(level = "debug", skip(self, cx, conn))]
    pub async fn all<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<PolymorphicConcrete2<C1, C2>>, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if let Err(e) = concrete_hierarchy_check::<Base>(
            "polymorphic_concrete2",
            &[C1::TABLE_NAME, C2::TABLE_NAME],
        ) {
            return Outcome::Err(e);
        }
        if let Err(e) = concrete_child_check::<Base, C1>("polymorphic_concrete2") {
            return Outcome::Err(e);
        }
        if let Err(e) = concrete_child_check::<Base, C2>("polymorphic_concrete2") {
            return Outcome::Err(e);
        }
        if let Err(error) = validate_concrete_select(&self.select, conn.select_dialect()) {
            return Outcome::Err(error);
        }

        let (sql, params) = self.build_with_dialect(conn.select_dialect());
        let rows = conn.select_rows(cx, &sql, &params).await;
        rows.and_then(|rows| {
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let tag = match concrete_tag(&row) {
                    Ok(t) => t,
                    Err(e) => return Outcome::Err(e),
                };
                let hydrated = if tag == C1::TABLE_NAME {
                    C1::from_row(&row).map(PolymorphicConcrete2::C1)
                } else if tag == C2::TABLE_NAME {
                    C2::from_row(&row).map(PolymorphicConcrete2::C2)
                } else {
                    return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "polymorphic_concrete2: unknown {} tag {tag:?} for base {}",
                        CONCRETE_TYPE_COLUMN,
                        Base::TABLE_NAME
                    )));
                };
                out.push(match hydrated {
                    Ok(v) => v,
                    Err(e) => return Outcome::Err(e),
                });
            }
            Outcome::Ok(out)
        })
    }
}

/// Output of a concrete-table inheritance polymorphic query with three child types.
#[derive(Debug, Clone, PartialEq)]
pub enum PolymorphicConcrete3<C1: Model, C2: Model, C3: Model> {
    C1(C1),
    C2(C2),
    C3(C3),
}

/// A concrete-table polymorphic SELECT over three child tables.
///
/// Construct via `select!(Base).polymorphic_concrete3::<C1, C2, C3>()`.
#[derive(Debug, Clone)]
pub struct PolymorphicConcreteSelect3<Base: Model, C1: Model, C2: Model, C3: Model> {
    select: Select<Base>,
    _marker: PhantomData<(C1, C2, C3)>,
}

impl<Base: Model, C1: Model, C2: Model, C3: Model> PolymorphicConcreteSelect3<Base, C1, C2, C3> {
    /// Filter normalized rows of the concrete hierarchy.
    #[must_use]
    pub fn filter(mut self, expr: Expr) -> Self {
        self.select = self.select.filter(expr);
        self
    }

    /// Add ORDER BY (applied to the union).
    #[must_use]
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.select = self.select.order_by(order);
        self
    }

    /// Set LIMIT (applied to the union).
    #[must_use]
    pub fn limit(mut self, n: u64) -> Self {
        self.select = self.select.limit(n);
        self
    }

    /// Set OFFSET (applied to the union).
    #[must_use]
    pub fn offset(mut self, n: u64) -> Self {
        self.select = self.select.offset(n);
        self
    }

    /// Build the SQL query and parameters.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        let (sql, params) = build_concrete_union_sql(
            &self.select,
            dialect,
            &[
                (C1::TABLE_NAME, C1::fields()),
                (C2::TABLE_NAME, C2::fields()),
                (C3::TABLE_NAME, C3::fields()),
            ],
        );
        let prefixes: &[&str] = &[C1::TABLE_NAME, C2::TABLE_NAME, C3::TABLE_NAME];
        tracing::trace!(
            target: "sqlmodel_query::polymorphic",
            dialect = ?dialect,
            sql = %sql,
            params = ?params,
            children = ?prefixes,
            "polymorphic select"
        );
        (sql, params)
    }

    /// Execute the query and hydrate `C1`/`C2`/`C3` per row via the variant tag.
    #[tracing::instrument(level = "debug", skip(self, cx, conn))]
    pub async fn all<C: SelectExecutor>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<PolymorphicConcrete3<C1, C2, C3>>, sqlmodel_core::Error> {
        if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
            return Outcome::Cancelled(reason);
        }
        if let Err(e) = concrete_hierarchy_check::<Base>(
            "polymorphic_concrete3",
            &[C1::TABLE_NAME, C2::TABLE_NAME, C3::TABLE_NAME],
        ) {
            return Outcome::Err(e);
        }
        if let Err(e) = concrete_child_check::<Base, C1>("polymorphic_concrete3") {
            return Outcome::Err(e);
        }
        if let Err(e) = concrete_child_check::<Base, C2>("polymorphic_concrete3") {
            return Outcome::Err(e);
        }
        if let Err(e) = concrete_child_check::<Base, C3>("polymorphic_concrete3") {
            return Outcome::Err(e);
        }
        if let Err(error) = validate_concrete_select(&self.select, conn.select_dialect()) {
            return Outcome::Err(error);
        }

        let (sql, params) = self.build_with_dialect(conn.select_dialect());
        let rows = conn.select_rows(cx, &sql, &params).await;
        rows.and_then(|rows| {
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let tag = match concrete_tag(&row) {
                    Ok(t) => t,
                    Err(e) => return Outcome::Err(e),
                };
                let hydrated = if tag == C1::TABLE_NAME {
                    C1::from_row(&row).map(PolymorphicConcrete3::C1)
                } else if tag == C2::TABLE_NAME {
                    C2::from_row(&row).map(PolymorphicConcrete3::C2)
                } else if tag == C3::TABLE_NAME {
                    C3::from_row(&row).map(PolymorphicConcrete3::C3)
                } else {
                    return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "polymorphic_concrete3: unknown {} tag {tag:?} for base {}",
                        CONCRETE_TYPE_COLUMN,
                        Base::TABLE_NAME
                    )));
                };
                out.push(match hydrated {
                    Ok(v) => v,
                    Err(e) => return Outcome::Err(e),
                });
            }
            Outcome::Ok(out)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::JoinType;
    use sqlmodel_core::{
        Error, FieldInfo, InheritanceInfo, InheritanceStrategy, RelationshipKind, Result, Row,
        Value,
    };

    fn foreign_key_column(dialect: Dialect, table: &str, column: &str) -> String {
        let column = format!(
            "{}.{}",
            dialect.quote_identifier(table),
            dialect.quote_identifier(column)
        );
        match dialect {
            Dialect::Sqlite => format!("+({column})"),
            _ => column,
        }
    }

    #[derive(Debug, Clone)]
    struct Hero;

    impl Model for Hero {
        const TABLE_NAME: &'static str = "heroes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[derive(Debug, Clone)]
    struct StiManager;

    impl Model for StiManager {
        // STI child shares the physical table.
        const TABLE_NAME: &'static str = "employees";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }

        fn inheritance() -> InheritanceInfo {
            InheritanceInfo {
                strategy: InheritanceStrategy::None,
                parent: Some("employees"),
                parent_fields_fn: None,
                discriminator_column: Some("type_"),
                discriminator_value: Some("manager"),
            }
        }
    }

    #[test]
    fn tuple_model_membership_flattens_fields_and_rebases_inherited_bindings() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for negated in [false, true] {
                let source = Select::<StiManager>::new().filter(Expr::col("name").eq("Ada"));
                let values = Expr::tuple([Expr::col("id").add(1), Expr::col("name").concat("!")]);
                let key = Expr::tuple([Expr::lit(3), Expr::lit("Ada!")]);
                let expression = if negated {
                    key.not_in_select(source, values)
                } else {
                    key.in_select(source, values)
                };
                let mut params = vec![Value::Int(99)];
                let sql = expression.build_with_dialect(dialect, &mut params, 4);
                let q = |name| dialect.quote_identifier(name);
                let p = |index| dialect.placeholder(index);
                let not = if negated { "NOT " } else { "" };
                assert!(
                    sql.starts_with(&format!("({}, {}) {not}IN (SELECT ", p(6), p(7))),
                    "{sql}"
                );
                assert!(
                    sql.contains(&format!("{} + {} AS {}", q("id"), p(8), q("__value_0"))),
                    "{sql}"
                );
                let name = if dialect == Dialect::Mysql {
                    format!("CONCAT({}, {})", q("name"), p(9))
                } else {
                    format!("{} || {}", q("name"), p(9))
                };
                assert!(
                    sql.contains(&format!("{name} AS {}", q("__value_1"))),
                    "{sql}"
                );
                assert!(
                    sql.contains(&format!("{}.{} = {}", q("employees"), q("type_"), p(11))),
                    "{sql}"
                );
                assert_eq!(
                    params,
                    vec![
                        Value::Int(99),
                        Value::Int(3),
                        Value::Text("Ada!".into()),
                        Value::Int(1),
                        Value::Text("!".into()),
                        Value::Text("Ada".into()),
                        Value::Text("manager".into()),
                    ]
                );
            }
        }
    }

    #[test]
    fn tuple_row_subqueries_keep_eager_joins_and_comparison_shape() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let source = Select::<EagerHero>::new().eager(EagerLoader::new().include("team"));
            let team = source.eager_alias("team").unwrap();
            let value = source
                .filter(Expr::qualified(&team, "name").eq("Red"))
                .limit(1)
                .into_scalar(Expr::tuple([
                    Expr::qualified("heroes", "id"),
                    Expr::qualified(&team, "id"),
                ]));
            assert_eq!(value.value_arity(), Some(2));
            let mut params = Vec::new();
            let sql = Expr::tuple([Expr::lit(7), Expr::lit(9)])
                .eq(value)
                .build_with_dialect(dialect, &mut params, 0);
            let q = |name| dialect.quote_identifier(name);
            assert!(sql.contains(&format!("LEFT JOIN {}", q("teams"))), "{sql}");
            assert!(
                sql.contains(&format!(
                    "SELECT {}.{} AS {}, {}.{} AS {}",
                    q("heroes"),
                    q("id"),
                    q("__value_0"),
                    q(&team),
                    q("id"),
                    q("__value_1")
                )),
                "{sql}"
            );
            assert!(sql.ends_with(" LIMIT 1)"), "{sql}");
            assert_eq!(
                params,
                vec![Value::Int(7), Value::Int(9), Value::Text("Red".into())]
            );
        }
    }

    #[test]
    fn tuple_model_subqueries_refuse_mismatched_projection_widths() {
        let pair = || Expr::tuple([Expr::col("tenant"), Expr::col("id")]);
        let expressions = [
            Expr::lit(1).in_select(Select::<Hero>::new(), pair()),
            pair().not_in_select(Select::<Hero>::new(), Expr::col("id")),
            Expr::tuple([Expr::lit(1), Expr::lit(2), Expr::lit(3)])
                .eq(Select::<Hero>::new().into_scalar(pair())),
        ];
        for expression in expressions {
            let mut params = vec![Value::Int(99)];
            let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                expression.build_with_dialect(Dialect::Sqlite, &mut params, 0)
            }));
            assert!(failure.is_err(), "{expression:?}");
            assert_eq!(params, vec![Value::Int(99)]);
        }
    }

    #[test]
    fn tuple_row_subquery_null_checks_refuse_before_binding() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for parenthesized in [false, true] {
                for negated in [false, true] {
                    let value = Select::<Hero>::new()
                        .filter(Expr::col("name").eq("held"))
                        .into_scalar(Expr::tuple([Expr::col("tenant"), Expr::col("id").add(1)]));
                    let value = if parenthesized { value.paren() } else { value };
                    let expression = if negated {
                        value.is_not_null()
                    } else {
                        value.is_null()
                    };
                    let mut params = vec![Value::Int(99)];
                    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        expression.build_with_dialect(dialect, &mut params, 0)
                    }));
                    assert!(failure.is_err(), "{dialect:?}: {expression:?}");
                    assert_eq!(params, vec![Value::Int(99)]);
                }
            }
        }
    }

    #[test]
    fn build_collects_params_across_joins_where_having() {
        let query = Select::<Hero>::new()
            .join(Join::inner(
                "teams",
                Expr::qualified("teams", "active").eq(true),
            ))
            .filter(Expr::col("age").gt(18))
            .group_by(&["team_id"])
            .having(Expr::col("count").gt(1));

        let (sql, params) = query.build();

        // With a JOIN the model's own columns are projected (`"heroes".*`), so a
        // same-named column on the joined table cannot shadow them.
        assert_eq!(
            sql,
            "SELECT \"heroes\".* FROM \"heroes\" INNER JOIN \"teams\" ON \"teams\".\"active\" = $1 WHERE \"age\" > $2 GROUP BY team_id HAVING \"count\" > $3"
        );
        assert_eq!(
            params,
            vec![Value::Bool(true), Value::Int(18), Value::Int(1)]
        );
    }

    #[test]
    fn test_select_all_columns() {
        let query = Select::<Hero>::new();
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT * FROM \"heroes\"");
        assert!(params.is_empty());
    }

    #[test]
    fn test_sti_child_select_adds_discriminator_filter() {
        let query = Select::<StiManager>::new();
        let (sql, params) = query.build();
        assert_eq!(
            sql,
            "SELECT * FROM \"employees\" WHERE \"employees\".\"type_\" = $1"
        );
        assert_eq!(params, vec![Value::Text("manager".to_string())]);
    }

    #[test]
    fn test_sti_child_select_ands_discriminator_with_user_filter() {
        let query = Select::<StiManager>::new().filter(Expr::col("active").eq(true));
        let (sql, params) = query.build();
        assert_eq!(
            sql,
            "SELECT * FROM \"employees\" WHERE (\"active\" = $1) AND \"employees\".\"type_\" = $2"
        );
        assert_eq!(
            params,
            vec![Value::Bool(true), Value::Text("manager".to_string())]
        );
    }

    #[derive(Debug, Clone)]
    struct JoinedParent;

    impl Model for JoinedParent {
        const TABLE_NAME: &'static str = "persons";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[derive(Debug, Clone)]
    struct JoinedChild;

    impl Model for JoinedChild {
        const TABLE_NAME: &'static str = "employees";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] =
            &[
                RelationshipInfo::new("named_team", "teams", RelationshipKind::ManyToOne)
                    .related_model::<EagerTeam>()
                    .local_key("name")
                    .remote_key("name"),
            ];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
                FieldInfo::new("dept", "department", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }

        fn inheritance() -> InheritanceInfo {
            InheritanceInfo {
                strategy: InheritanceStrategy::Joined,
                parent: Some("persons"),
                parent_fields_fn: Some(<JoinedParent as Model>::fields),
                discriminator_column: None,
                discriminator_value: None,
            }
        }
    }

    #[test]
    fn test_joined_inheritance_child_select_projects_parent_and_joins() {
        let query = Select::<JoinedChild>::new();
        let (sql, params) = query.build();

        assert!(params.is_empty());
        assert!(sql.starts_with("SELECT "));
        assert!(sql.contains("\"employees\".\"id\" AS \"employees__id\""));
        assert!(sql.contains("\"employees\".\"department\" AS \"employees__department\""));
        assert!(sql.contains("\"persons\".\"id\" AS \"persons__id\""));
        assert!(sql.contains("\"persons\".\"name\" AS \"persons__name\""));
        assert!(sql.contains(
            "FROM \"employees\" INNER JOIN \"persons\" ON \"persons\".\"id\" = \"employees\".\"id\""
        ));
    }

    #[test]
    fn joined_key_comparisons_keep_the_rendering_dialect_in_deferred_queries() {
        let query = Select::<JoinedChild>::new().filter(Expr::col("department").eq("Research"));
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = query.build_with_dialect(dialect);
            let (deferred, deferred_params) =
                query.clone().into_query().build_with_dialect(dialect);
            let q = |name: &str| dialect.quote_identifier(name);
            let predicate = format!(
                "{}.{} = {}",
                q("persons"),
                q("id"),
                foreign_key_column(dialect, "employees", "id")
            );
            assert!(sql.contains(&predicate), "{sql}");
            assert!(deferred.contains(&predicate), "{deferred}");
            assert_eq!(params, [Value::Text("Research".to_string())]);
            assert_eq!(deferred_params, params);
            let polymorphic = polymorphic_joined_left_join::<JoinedParent, JoinedChild>()
                .unwrap()
                .build_with_dialect(dialect, &mut Vec::new(), 0);
            assert!(polymorphic.contains(&predicate), "{polymorphic}");
        }
    }

    #[test]
    fn joined_inheritance_select_omits_nonstored_computed_fields() {
        #[derive(Clone)]
        struct ComputedJoinedChild;

        impl Model for ComputedJoinedChild {
            const TABLE_NAME: &'static str = JoinedChild::TABLE_NAME;
            const PRIMARY_KEY: &'static [&'static str] = JoinedChild::PRIMARY_KEY;
            const RELATIONSHIPS: &'static [RelationshipInfo] = JoinedChild::RELATIONSHIPS;

            fn fields() -> &'static [FieldInfo] {
                static FIELDS: &[FieldInfo] = &[
                    FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
                    FieldInfo::new("department", "department", sqlmodel_core::SqlType::Text),
                    FieldInfo::new(
                        "computed_child",
                        "computed_child",
                        sqlmodel_core::SqlType::Text,
                    )
                    .computed(true),
                ];
                FIELDS
            }

            fn to_row(&self) -> Vec<(&'static str, Value)> {
                Vec::new()
            }

            fn from_row(_: &Row) -> Result<Self> {
                Err(Error::Custom("SQL construction fixture".into()))
            }

            fn primary_key_value(&self) -> Vec<Value> {
                Vec::new()
            }

            fn is_new(&self) -> bool {
                true
            }

            fn inheritance() -> InheritanceInfo {
                fn parent_fields() -> &'static [FieldInfo] {
                    static FIELDS: &[FieldInfo] = &[
                        FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                            .primary_key(true),
                        FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
                        FieldInfo::new(
                            "computed_parent",
                            "computed_parent",
                            sqlmodel_core::SqlType::Text,
                        )
                        .computed(true),
                    ];
                    FIELDS
                }
                InheritanceInfo {
                    parent_fields_fn: Some(parent_fields),
                    ..JoinedChild::inheritance()
                }
            }
        }

        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let (sql, params) = Select::<ComputedJoinedChild>::new().build_with_dialect(dialect);
            assert!(!sql.contains("computed_child"), "{sql}");
            assert!(!sql.contains("computed_parent"), "{sql}");
            assert!(sql.contains("employees__department"), "{sql}");
            assert!(sql.contains("persons__name"), "{sql}");
            assert!(sql.contains("INNER JOIN"), "{sql}");
            assert!(params.is_empty());

            for paginated in [false, true] {
                let mut query = Select::<ComputedJoinedChild>::new()
                    .eager(EagerLoader::new().include("named_team"));
                if paginated {
                    query = query.limit(2);
                }
                let (sql, params) = query.build_eager_sql_with_dialect(dialect);
                assert!(!sql.contains("computed_child"), "{sql}");
                assert!(!sql.contains("computed_parent"), "{sql}");
                assert!(sql.contains("employees__department"), "{sql}");
                assert!(sql.contains("persons__name"), "{sql}");
                assert!(sql.contains("LEFT JOIN"), "{sql}");
                assert!(params.is_empty());
            }

            let (sql, params) = Select::<JoinedParent>::new()
                .polymorphic_joined::<ComputedJoinedChild>()
                .build_with_dialect(dialect);
            assert!(!sql.contains("computed_child"), "{sql}");
            assert!(sql.contains("employees__department"), "{sql}");
            assert!(params.is_empty());
        }
    }

    #[test]
    fn test_select_specific_columns() {
        let query = Select::<Hero>::new().columns(&["id", "name", "power"]);
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT id, name, power FROM \"heroes\"");
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_distinct() {
        let query = Select::<Hero>::new().columns(&["team_id"]).distinct();
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT DISTINCT team_id FROM \"heroes\"");
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_with_simple_filter() {
        let query = Select::<Hero>::new().filter(Expr::col("active").eq(true));
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT * FROM \"heroes\" WHERE \"active\" = $1");
        assert_eq!(params, vec![Value::Bool(true)]);
    }

    #[test]
    fn test_select_with_multiple_and_filters() {
        let query = Select::<Hero>::new()
            .filter(Expr::col("active").eq(true))
            .filter(Expr::col("age").gt(18));
        let (sql, params) = query.build();

        assert_eq!(
            sql,
            "SELECT * FROM \"heroes\" WHERE \"active\" = $1 AND \"age\" > $2"
        );
        assert_eq!(params, vec![Value::Bool(true), Value::Int(18)]);
    }

    #[test]
    fn test_select_with_or_filter() {
        let query = Select::<Hero>::new()
            .filter(Expr::col("role").eq("warrior"))
            .or_filter(Expr::col("role").eq("mage"));
        let (sql, params) = query.build();

        assert_eq!(
            sql,
            "SELECT * FROM \"heroes\" WHERE \"role\" = $1 OR \"role\" = $2"
        );
        assert_eq!(
            params,
            vec![
                Value::Text("warrior".to_string()),
                Value::Text("mage".to_string())
            ]
        );
    }

    #[test]
    fn test_select_with_order_by_asc() {
        let query = Select::<Hero>::new().order_by(OrderBy::asc(Expr::col("name")));
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT * FROM \"heroes\" ORDER BY \"name\" ASC");
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_with_order_by_desc() {
        let query = Select::<Hero>::new().order_by(OrderBy::desc(Expr::col("created_at")));
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT * FROM \"heroes\" ORDER BY \"created_at\" DESC");
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_with_multiple_order_by() {
        let query = Select::<Hero>::new()
            .order_by(OrderBy::asc(Expr::col("team_id")))
            .order_by(OrderBy::asc(Expr::col("name")));
        let (sql, params) = query.build();

        assert_eq!(
            sql,
            "SELECT * FROM \"heroes\" ORDER BY \"team_id\" ASC, \"name\" ASC"
        );
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_with_limit() {
        let query = Select::<Hero>::new().limit(10);
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT * FROM \"heroes\" LIMIT 10");
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_with_offset() {
        let query = Select::<Hero>::new().offset(20);
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT * FROM \"heroes\" OFFSET 20");
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_with_limit_and_offset() {
        let query = Select::<Hero>::new().limit(10).offset(20);
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT * FROM \"heroes\" LIMIT 10 OFFSET 20");
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_with_group_by() {
        let query = Select::<Hero>::new()
            .columns(&["team_id", "COUNT(*) as count"])
            .group_by(&["team_id"]);
        let (sql, params) = query.build();

        assert_eq!(
            sql,
            "SELECT team_id, COUNT(*) as count FROM \"heroes\" GROUP BY team_id"
        );
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_with_multiple_group_by() {
        let query = Select::<Hero>::new()
            .columns(&["team_id", "role", "COUNT(*) as count"])
            .group_by(&["team_id", "role"]);
        let (sql, params) = query.build();

        assert_eq!(
            sql,
            "SELECT team_id, role, COUNT(*) as count FROM \"heroes\" GROUP BY team_id, role"
        );
        assert!(params.is_empty());
    }

    #[test]
    fn test_select_with_for_update() {
        let query = Select::<Hero>::new()
            .filter(Expr::col("id").eq(1))
            .for_update();
        let (sql, params) = query.build();

        assert_eq!(sql, "SELECT * FROM \"heroes\" WHERE \"id\" = $1 FOR UPDATE");
        assert_eq!(params, vec![Value::Int(1)]);
    }

    #[test]
    fn row_lock_policy_follows_pagination_projection_and_deferred_queries() {
        use crate::SetQuery;

        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let query = Select::<Hero>::new()
                .filter(Expr::col("id").gt(7_i64))
                .order_by(Expr::col("id").asc())
                .limit(2)
                .lock_rows(RowLock::update().skip_locked());
            let (sql, params) = query.try_build_with_dialect(dialect).unwrap();
            assert!(sql.ends_with(" LIMIT 2 FOR UPDATE SKIP LOCKED"), "{sql}");
            assert_eq!(params, [Value::BigInt(7)]);
            let (deferred, deferred_params) =
                query.clone().into_query().build_with_dialect(dialect);
            assert_eq!((deferred, deferred_params), (sql, params));

            let projected = query.project("id", Expr::col("id").add(3_i64));
            let (sql, params) = projected.build_with_dialect(dialect).unwrap();
            assert!(sql.ends_with(" LIMIT 2 FOR UPDATE SKIP LOCKED"), "{sql}");
            assert_eq!(params, [Value::BigInt(3), Value::BigInt(7)]);
            let cte = projected.cte("claimed");
            let (sql, params) = cte.render_operand(dialect).unwrap();
            assert!(sql.contains("LIMIT 2 FOR UPDATE SKIP LOCKED)"), "{sql}");
            assert_eq!(params, [Value::BigInt(3), Value::BigInt(7)]);
            let nested = cte.into_scalar();
            let mut params = vec![Value::Int(99)];
            let sql = nested
                .try_build_with_dialect(dialect, &mut params, 0)
                .unwrap();
            assert!(sql.contains("FOR UPDATE SKIP LOCKED"), "{sql}");
            assert_eq!(params, [Value::Int(99), Value::BigInt(3), Value::BigInt(7)]);
        }
        for query in [
            Select::<Hero>::new().for_share(),
            Select::<Hero>::new().for_no_key_update(),
            Select::<Hero>::new().for_key_share(),
        ] {
            assert!(
                query
                    .prepare_for_tracking(Dialect::Postgres)
                    .unwrap()
                    .locks_rows()
            );
        }
        assert!(
            !Select::<Hero>::new()
                .prepare_for_tracking(Dialect::Postgres)
                .unwrap()
                .locks_rows()
        );
    }

    #[test]
    fn row_locks_reject_unsupported_shapes_and_nested_dialects() {
        use crate::SetQuery;

        let locked = || Select::<Hero>::new().lock_rows(RowLock::update().nowait());
        assert!(locked().try_build_with_dialect(Dialect::Sqlite).is_err());
        for query in [
            locked().distinct(),
            locked().group_by(&["id"]),
            locked().having(Expr::col("id").gt(0_i64)),
        ] {
            assert!(query.try_build_with_dialect(Dialect::Postgres).is_err());
        }
        for expression in [
            locked().into_exists(),
            locked().into_scalar(Expr::col("id")),
            Expr::col("id").in_query(locked().columns(&["id"]).into_query()),
            Expr::col("id").in_select(locked(), Expr::col("id")),
            locked()
                .project("id", Expr::col("id"))
                .cte("locked")
                .into_scalar(),
            locked()
                .project("id", Expr::col("id"))
                .derived("locked")
                .into_exists(),
        ] {
            let mut params = vec![Value::Int(99)];
            let error = expression
                .try_build_with_dialect(Dialect::Sqlite, &mut params, 0)
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("SQLite does not support SELECT row locks"),
                "{error}"
            );
            assert_eq!(params, [Value::Int(99)]);
        }
        let join = Join::lateral_query(
            JoinType::Inner,
            locked().into_query(),
            "claimed",
            Expr::lit(true),
        );
        assert!(
            Select::<Hero>::new()
                .join(join.clone())
                .try_build_with_dialect(Dialect::Sqlite)
                .is_err()
        );
        assert!(
            Select::<Hero>::new()
                .project("id", Expr::col("id"))
                .derived("base")
                .join(join)
                .build_with_dialect(Dialect::Sqlite)
                .is_err()
        );
    }

    #[test]
    fn eager_row_locks_target_roots_and_refuse_skipped_relationships() {
        let query = || Select::<EagerHero>::new().eager(EagerLoader::new().include("team"));
        let (sql, _, _) = query()
            .lock_rows(RowLock::share().nowait())
            .build_eager_with_dialect(Dialect::Postgres)
            .unwrap();
        assert!(sql.ends_with(" FOR SHARE OF \"heroes\" NOWAIT"), "{sql}");
        let (sql, _) = query()
            .for_key_share()
            .project("id", Expr::qualified("heroes", "id"))
            .build_with_dialect(Dialect::Postgres)
            .unwrap();
        assert!(sql.ends_with(" FOR KEY SHARE OF \"heroes\""), "{sql}");
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            for page in [query(), query().limit(1), query().offset(1)] {
                let safe = dialect == Dialect::Postgres && !page.has_eager_pagination();
                let result = page
                    .lock_rows(RowLock::update().skip_locked())
                    .build_eager_with_dialect(dialect);
                if safe {
                    assert!(
                        result
                            .unwrap()
                            .0
                            .ends_with(" FOR UPDATE OF \"heroes\" SKIP LOCKED")
                    );
                } else {
                    let error = result.unwrap_err();
                    assert!(
                        error.to_string().contains("claim root models first"),
                        "{error}"
                    );
                }
            }
            let value = query()
                .lock_rows(RowLock::update().skip_locked())
                .into_scalar(Expr::qualified("heroes", "id"));
            let mut params = vec![Value::Int(99)];
            assert_eq!(
                value
                    .try_build_with_dialect(dialect, &mut params, 0)
                    .is_ok(),
                dialect == Dialect::Postgres
            );
            assert_eq!(params, [Value::Int(99)]);
            assert!(
                query()
                    .limit(1)
                    .lock_rows(RowLock::update().nowait())
                    .build_eager_with_dialect(dialect)
                    .is_ok()
            );
        }
    }

    #[test]
    fn locked_projection_validation_stops_at_nested_select_scopes() {
        use crate::SetQuery;

        for expression in [
            Expr::count_star(),
            Expr::col("id").count_distinct(),
            Expr::function("coalesce", vec![Expr::col("id").max(), Expr::lit(0)]),
            Expr::case()
                .when(Expr::col("id").gt(0), Expr::col("id").sum())
                .otherwise(0),
            Expr::row_number()
                .over()
                .order_by(Expr::col("id").asc())
                .build(),
        ] {
            let query = Select::<Hero>::new()
                .for_update()
                .project("value", expression.clone());
            let error = query.build_with_dialect(Dialect::Postgres).unwrap_err();
            assert!(error.to_string().contains("aggregate or window"), "{error}");
            let value = Select::<Hero>::new().for_update().into_scalar(expression);
            let mut params = vec![Value::Int(99)];
            assert!(
                value
                    .try_build_with_dialect(Dialect::Postgres, &mut params, 0)
                    .is_err()
            );
            assert_eq!(params, [Value::Int(99)]);
        }
        let order = Select::<Hero>::new()
            .for_share()
            .order_by(Expr::col("id").max().asc());
        assert!(order.try_build_with_dialect(Dialect::Postgres).is_err());
        assert!(
            order
                .into_query()
                .try_build_with_dialect(Dialect::Postgres)
                .is_err()
        );

        // A measure in another SELECT does not obscure the outer row identity.
        let measure = Select::<Hero>::new()
            .project("maximum", Expr::col("id").max())
            .into_scalar();
        let query = Select::<Hero>::new()
            .order_by(measure.clone().asc())
            .lock_rows(RowLock::update().nowait())
            .project("maximum", measure);
        let (sql, params) = query.build_with_dialect(Dialect::Postgres).unwrap();
        assert_eq!(sql.matches("SELECT MAX(").count(), 2, "{sql}");
        assert!(sql.ends_with(" FOR UPDATE NOWAIT"), "{sql}");
        assert!(params.is_empty());
    }

    #[test]
    fn postgres_compounds_preserve_lock_scope_boundaries() {
        use crate::{SetOpType, SetQuery};

        let plain = || Select::<Hero>::new().project("id", Expr::col("id"));
        let locked = || {
            Select::<Hero>::new()
                .for_update()
                .project("id", Expr::col("id"))
        };
        for op in [
            SetOpType::Union,
            SetOpType::UnionAll,
            SetOpType::Intersect,
            SetOpType::IntersectAll,
            SetOpType::Except,
            SetOpType::ExceptAll,
        ] {
            for query in [locked().combine(op, plain()), plain().combine(op, locked())] {
                let error = query.build_with_dialect(Dialect::Postgres).unwrap_err();
                assert!(
                    error.to_string().contains("set-operation operands"),
                    "{error}"
                );
            }
        }
        for query in [
            locked().into_compound().limit(1).union_all(plain()),
            locked()
                .with_cte(plain().cte("metadata"))
                .union_all(plain()),
        ] {
            assert!(query.build_with_dialect(Dialect::Postgres).is_err());
            let mut params = vec![Value::Int(99)];
            assert!(
                query
                    .into_exists()
                    .try_build_with_dialect(Dialect::Postgres, &mut params, 0)
                    .is_err()
            );
            assert_eq!(params, [Value::Int(99)]);
        }
        // Parentheses alone do not create another SELECT scope; a derived
        // relation and a CTE do. Keep source row locks inside those relations.
        for query in [
            locked().derived("claimed").union_all(plain()),
            locked().cte("claimed").select().union_all(plain()),
        ] {
            let (sql, _) = query.build_with_dialect(Dialect::Postgres).unwrap();
            assert_eq!(sql.matches("FOR UPDATE").count(), 1, "{sql}");
            assert!(sql.contains("FOR UPDATE)"), "{sql}");
        }
        assert!(
            locked()
                .into_compound()
                .limit(1)
                .build_with_dialect(Dialect::Postgres)
                .is_ok()
        );
        assert!(
            locked()
                .union_all(plain())
                .build_with_dialect(Dialect::Mysql)
                .is_ok()
        );
    }

    struct NoIoReader(Dialect);

    impl SelectExecutor for NoIoReader {
        fn select_dialect(&self) -> Dialect {
            self.0
        }

        async fn select_rows(
            &self,
            _cx: &Cx,
            _sql: &str,
            _params: &[Value],
        ) -> Outcome<Vec<Row>, Error> {
            panic!("a rejected or cancelled query must not reach the executor")
        }

        async fn select_row(
            &self,
            _cx: &Cx,
            _sql: &str,
            _params: &[Value],
        ) -> Outcome<Option<Row>, Error> {
            panic!("a rejected or cancelled query must not reach the executor")
        }
    }

    fn ready<T>(future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match future.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(value) => value,
            std::task::Poll::Pending => panic!("preflight must complete without I/O"),
        }
    }

    #[test]
    fn unsafe_lock_shapes_are_rejected_before_executor_access() {
        use crate::SetQuery;

        let cx = Cx::for_testing();
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let reader = NoIoReader(dialect);
            let source = || Select::<ConcreteBase>::new().lock_rows(RowLock::update().nowait());
            assert!(
                matches!(ready(source().polymorphic_concrete::<ConcreteManager>().all(&cx, &reader)),
                Outcome::Err(Error::Custom(message)) if message.contains("concrete polymorphic union"))
            );
            assert!(
                matches!(ready(source().polymorphic_concrete2::<ConcreteManager, ConcreteEngineer>().all(&cx, &reader)),
                Outcome::Err(Error::Custom(message)) if message.contains("concrete polymorphic union"))
            );
            assert!(
                matches!(ready(source().polymorphic_concrete3::<ConcreteManager, ConcreteEngineer, ConcreteManager>().all(&cx, &reader)),
                Outcome::Err(Error::Custom(message)) if message.contains("concrete polymorphic union"))
            );
            let eager = Select::<EagerHero>::new()
                .eager(EagerLoader::new().include("team"))
                .limit(1)
                .lock_rows(RowLock::update().skip_locked());
            assert!(matches!(ready(eager.all(&cx, &reader)), Outcome::Err(_)));
        }
        let eager = Select::<EagerHero>::new()
            .eager(EagerLoader::new().include("team"))
            .lock_rows(RowLock::update().skip_locked());
        assert!(matches!(
            ready(eager.all(&cx, &NoIoReader(Dialect::Mysql))),
            Outcome::Err(_)
        ));
        let reader = NoIoReader(Dialect::Postgres);
        let compound = Select::<Hero>::new()
            .for_update()
            .union_all(Select::<Hero>::new());
        assert!(matches!(ready(compound.all(&cx, &reader)), Outcome::Err(_)));
        let projected = Select::<Hero>::new()
            .for_update()
            .project("n", Expr::count_star());
        assert!(matches!(
            ready(projected.all(&cx, &reader)),
            Outcome::Err(_)
        ));
    }

    #[test]
    fn pre_cancelled_select_terminals_never_acquire_row_locks() {
        use crate::SetQuery;

        let cx = Cx::for_testing();
        cx.set_cancel_requested(true);
        let reader = NoIoReader(Dialect::Postgres);
        let source = || Select::<Hero>::new().lock_rows(RowLock::update().skip_locked());
        assert!(matches!(
            ready(source().all(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(source().first(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(source().one_or_none(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(source().count_page(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(source().exists(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(source().project("id", Expr::col("id")).all(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        let derived = || source().project("id", Expr::col("id")).derived("claimed");
        assert!(matches!(
            ready(derived().first(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(derived().one_or_none(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(derived().count_page(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(derived().exists(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        let cte = source()
            .project("id", Expr::col("id"))
            .cte("claimed")
            .select();
        assert!(matches!(
            ready(cte.first(&cx, &reader)),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(
                Select::<ConcreteBase>::new()
                    .for_update()
                    .polymorphic_concrete::<ConcreteManager>()
                    .all(&cx, &reader)
            ),
            Outcome::Cancelled(_)
        ));
        assert!(matches!(
            ready(
                Select::<JoinedParent>::new()
                    .for_update()
                    .polymorphic_joined::<JoinedChild>()
                    .all(&cx, &reader)
            ),
            Outcome::Cancelled(_)
        ));
    }

    #[test]
    fn polymorphic_row_locks_claim_base_identities_and_keep_their_scope() {
        use crate::SetQuery;

        let query = || {
            Select::<JoinedParent>::new()
                .polymorphic_joined::<JoinedChild>()
                .filter(Expr::qualified("persons", "name").eq("ready"))
                .order_by(Expr::qualified("persons", "id").asc())
                .limit(2)
                .lock_rows(RowLock::update().skip_locked())
        };
        let (sql, params) = query().try_build_with_dialect(Dialect::Postgres).unwrap();
        assert!(sql.contains("LEFT JOIN \"employees\""), "{sql}");
        assert!(
            sql.ends_with(" LIMIT 2 FOR UPDATE OF \"persons\" SKIP LOCKED"),
            "{sql}"
        );
        assert_eq!(params, [Value::Text("ready".into())]);
        assert!(query().try_build_with_dialect(Dialect::Sqlite).is_err());
        let (mysql, _) = query().try_build_with_dialect(Dialect::Mysql).unwrap();
        assert!(
            mysql.ends_with(" LIMIT 2 FOR UPDATE SKIP LOCKED"),
            "{mysql}"
        );

        // Scope is explicit query metadata, independent of the prefixed
        // polymorphic projection that conversion to a subquery discards.
        let deferred = query().select.into_query();
        let (sql, params) = deferred.try_build_with_dialect(Dialect::Postgres).unwrap();
        assert!(
            sql.ends_with(" FOR UPDATE OF \"persons\" SKIP LOCKED"),
            "{sql}"
        );
        assert_eq!(params, [Value::Text("ready".into())]);
        for expression in [
            query().select.into_exists(),
            query().select.into_scalar(Expr::qualified("persons", "id")),
            query()
                .select
                .project("id", Expr::qualified("persons", "id"))
                .cte("claimed")
                .into_scalar(),
            query()
                .select
                .project("id", Expr::qualified("persons", "id"))
                .derived("claimed")
                .into_exists(),
        ] {
            let mut params = vec![Value::Int(99)];
            let sql = expression
                .try_build_with_dialect(Dialect::Postgres, &mut params, 0)
                .unwrap();
            assert!(
                sql.contains(" FOR UPDATE OF \"persons\" SKIP LOCKED"),
                "{sql}"
            );
            assert_eq!(params, [Value::Int(99), Value::Text("ready".into())]);
        }
    }

    #[test]
    fn every_polymorphic_arity_uses_root_only_postgres_lock_strengths() {
        for (lock, suffix) in [
            (
                RowLock::update().nowait(),
                "FOR UPDATE OF \"persons\" NOWAIT",
            ),
            (RowLock::share(), "FOR SHARE OF \"persons\""),
            (RowLock::no_key_update(), "FOR NO KEY UPDATE OF \"persons\""),
            (RowLock::key_share(), "FOR KEY SHARE OF \"persons\""),
        ] {
            let query = Select::<JoinedParent>::new()
                .polymorphic_joined8::<
                    JoinedChildA,
                    JoinedChildB,
                    JoinedChildC,
                    JoinedChildD,
                    JoinedChildE,
                    JoinedChildF,
                    JoinedChildG,
                    JoinedChildH,
                >()
                .lock_rows(lock);
            let (sql, params) = query.try_build_with_dialect(Dialect::Postgres).unwrap();
            assert_eq!(sql.matches("LEFT JOIN").count(), 8);
            assert!(sql.ends_with(suffix), "{sql}");
            assert!(params.is_empty());
        }
    }

    #[test]
    fn test_select_inner_join() {
        let query = Select::<Hero>::new().join(Join::inner(
            "teams",
            Expr::qualified("heroes", "team_id").eq(Expr::qualified("teams", "id")),
        ));
        let (sql, _) = query.build();

        assert!(sql.contains("INNER JOIN \"teams\" ON"));
    }

    #[test]
    fn test_select_left_join() {
        let query = Select::<Hero>::new().join(Join::left(
            "teams",
            Expr::qualified("heroes", "team_id").eq(Expr::qualified("teams", "id")),
        ));
        let (sql, _) = query.build();

        assert!(sql.contains("LEFT JOIN \"teams\" ON"));
    }

    #[test]
    fn test_select_right_join() {
        let query = Select::<Hero>::new().join(Join::right(
            "teams",
            Expr::qualified("heroes", "team_id").eq(Expr::qualified("teams", "id")),
        ));
        let (sql, _) = query.build();

        assert!(sql.contains("RIGHT JOIN \"teams\" ON"));
    }

    #[test]
    fn test_select_multiple_joins() {
        let query = Select::<Hero>::new()
            .join(Join::inner(
                "teams",
                Expr::qualified("heroes", "team_id").eq(Expr::qualified("teams", "id")),
            ))
            .join(Join::left(
                "powers",
                Expr::qualified("heroes", "id").eq(Expr::qualified("powers", "hero_id")),
            ));
        let (sql, _) = query.build();

        assert!(sql.contains("INNER JOIN \"teams\" ON"));
        assert!(sql.contains("LEFT JOIN \"powers\" ON"));
    }

    #[test]
    fn test_select_complex_query() {
        let query = Select::<Hero>::new()
            .columns(&["heroes.id", "heroes.name", "teams.name as team_name"])
            .distinct()
            .join(Join::inner(
                "teams",
                Expr::qualified("heroes", "team_id").eq(Expr::qualified("teams", "id")),
            ))
            .filter(Expr::col("active").eq(true))
            .filter(Expr::col("level").gt(10))
            .group_by(&["heroes.id", "heroes.name", "teams.name"])
            .having(Expr::col("score").gt(100))
            .order_by(OrderBy::desc(Expr::col("level")))
            .limit(50)
            .offset(0);
        let (sql, params) = query.build();

        assert!(sql.starts_with(
            "SELECT DISTINCT heroes.id, heroes.name, teams.name as team_name FROM \"heroes\""
        ));
        assert!(sql.contains("INNER JOIN \"teams\" ON"));
        assert!(sql.contains("WHERE"));
        assert!(sql.contains("GROUP BY"));
        assert!(sql.contains("HAVING"));
        assert!(sql.contains("ORDER BY"));
        assert!(sql.contains("LIMIT 50"));
        assert!(sql.contains("OFFSET 0"));

        // Params: true (active), 10 (level), 100 (score)
        // Note: join condition uses column comparison, not value param
        assert_eq!(params.len(), 3);
    }

    #[test]
    fn test_select_default() {
        let query = Select::<Hero>::default();
        let (sql, _) = query.build();
        assert_eq!(sql, "SELECT * FROM \"heroes\"");
    }

    #[test]
    fn test_select_clone() {
        let query = Select::<Hero>::new()
            .filter(Expr::col("id").eq(1))
            .limit(10);
        let cloned = query.clone();

        let (sql1, params1) = query.build();
        let (sql2, params2) = cloned.build();

        assert_eq!(sql1, sql2);
        assert_eq!(params1, params2);
    }

    // ========================================================================
    // Eager Loading Tests
    // ========================================================================

    use sqlmodel_core::RelationshipInfo;

    /// A test team model for eager loading column projection.
    #[derive(Debug, Clone)]
    struct EagerTeam;

    impl Model for EagerTeam {
        const TABLE_NAME: &'static str = "teams";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    /// A test hero model with relationships defined.
    #[derive(Debug, Clone)]
    struct EagerHero;

    impl Model for EagerHero {
        const TABLE_NAME: &'static str = "heroes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] =
            &[
                RelationshipInfo::new("team", "teams", RelationshipKind::ManyToOne)
                    .related_fields(EagerTeam::fields)
                    .local_key("team_id"),
            ];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt),
                FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
                FieldInfo::new("team_id", "team_id", sqlmodel_core::SqlType::BigInt),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn test_select_with_eager_loader() {
        let loader = EagerLoader::<EagerHero>::new().include("team");
        let query = Select::<EagerHero>::new().eager(loader);

        // Verify eager_loader is set
        assert!(query.eager_loader.is_some());
        assert!(query.eager_loader.as_ref().unwrap().has_includes());
    }

    #[test]
    fn eager_join_uses_the_issued_alias_for_matching_filtering_and_hydration() {
        // An explicit lookup occupies the physical table name. The eager
        // relationship needs its own qualifier for both the SQL and its decoder.
        let query = Select::<EagerHero>::new()
            .eager(EagerLoader::new().include("team"))
            .join(Join::inner("teams", Expr::qualified("teams", "id").eq(7)));
        let team = query.eager_alias("team").unwrap();
        assert_ne!(team, "teams");
        let query = query.filter(Expr::qualified(&team, "name").eq("Blue"));

        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let (sql, params, plan) = query.build_eager_with_dialect(dialect).unwrap();
            let q = |name: &str| dialect.quote_identifier(name);
            assert_eq!(plan.len(), 1);
            assert_eq!(plan[0].qualifier(), team);
            assert!(
                sql.contains(&format!(
                    "LEFT JOIN {} AS {} ON {}.{} = {}",
                    q("teams"),
                    q(&team),
                    q(&team),
                    q("id"),
                    foreign_key_column(dialect, "heroes", "team_id"),
                )),
                "{sql}"
            );
            assert!(
                sql.contains(&format!(
                    "INNER JOIN {} ON {}.{} = {}",
                    q("teams"),
                    q("teams"),
                    q("id"),
                    dialect.placeholder(1),
                )),
                "{sql}"
            );
            assert!(
                sql.contains(&format!(
                    "WHERE {}.{} = {}",
                    q(&team),
                    q("name"),
                    dialect.placeholder(2),
                )),
                "{sql}"
            );
            assert_eq!(params, [Value::Int(7), Value::from("Blue")]);
            for (qualifier, fields) in [
                ("heroes", &["id", "name", "team_id"][..]),
                (team.as_str(), &["id", "name"][..]),
            ] {
                for field in fields {
                    assert!(
                        sql.contains(&format!(
                            "{}.{} AS {}",
                            q(qualifier),
                            q(field),
                            q(&format!("{qualifier}__{field}")),
                        )),
                        "{sql}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_select_eager_with_filter() {
        let loader = EagerLoader::<EagerHero>::new().include("team");
        let query = Select::<EagerHero>::new()
            .eager(loader)
            .filter(Expr::col("active").eq(true));

        let (sql, params, _) = query.build_eager_with_dialect(Dialect::default()).unwrap();

        assert!(sql.contains("LEFT JOIN \"teams\""));
        assert!(sql.contains("WHERE"));
        assert!(sql.contains("\"active\" = $1"));
        assert_eq!(params, vec![Value::Bool(true)]);
    }

    #[test]
    fn test_select_eager_with_order_and_limit() {
        let loader = EagerLoader::<EagerHero>::new().include("team");
        let query = Select::<EagerHero>::new()
            .eager(loader)
            .order_by(OrderBy::asc(Expr::col("name")))
            .limit(10)
            .offset(5);

        let (sql, _, _) = query.build_eager_with_dialect(Dialect::default()).unwrap();

        assert!(sql.contains("LEFT JOIN \"teams\""));
        assert!(sql.contains("ORDER BY"));
        assert!(sql.contains("LIMIT 10"));
        assert!(sql.contains("OFFSET 5"));
    }

    #[test]
    fn eager_pagination_keeps_qualifying_joins_and_bindings_inside_the_page() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let hero = dialect.quote_table("heroes");
            let team = dialect.quote_table("teams");
            let scores = dialect.quote_table("scores");
            let id = dialect.quote_identifier("id");
            let name = dialect.quote_identifier("name");
            let grouped_columns = [format!("{hero}.{id}"), format!("{hero}.{name}")];
            let query = Select::<EagerHero>::new()
                .eager(EagerLoader::new().include("team"))
                .join(Join::inner(
                    "scores",
                    Expr::qualified("heroes", "id")
                        .eq(Expr::qualified("scores", "hero_id"))
                        .and(Expr::qualified("scores", "points").ge(7)),
                ))
                .filter(Expr::qualified("heroes", "id").gt(10))
                .group_by(&[&grouped_columns[0], &grouped_columns[1]])
                .having(Expr::count_star().gt(3))
                .distinct()
                .order_by(Expr::qualified("heroes", "name").eq("priority").desc())
                .limit(2)
                .offset(1);
            let (sql, params) = query.build_eager_sql_with_dialect(dialect);

            // The ordering expression precedes FROM in the candidate SELECT.
            // Repeated ordering of aliases must not add duplicate bindings.
            assert_eq!(
                params,
                vec![
                    Value::from("priority"),
                    Value::Int(7),
                    Value::Int(10),
                    Value::Int(3)
                ]
            );
            assert_eq!(sql.matches(&format!("{hero}.{name} =")).count(), 1);
            assert!(sql.contains(&format!("{hero}.{name} = {}", dialect.placeholder(1))));
            assert!(sql.contains(&format!(
                "{}.{} >= {}",
                scores,
                dialect.quote_identifier("points"),
                dialect.placeholder(2)
            )));
            assert!(sql.contains(&format!("WHERE {hero}.{id} > {}", dialect.placeholder(3))));
            assert!(sql.contains(&format!("HAVING COUNT(*) > {}", dialect.placeholder(4))));
            let collation = if dialect == Dialect::Sqlite {
                " COLLATE BINARY"
            } else {
                ""
            };
            assert!(sql.contains(&format!("SELECT DISTINCT {hero}.{id}{collation} AS")));
            assert!(sql.contains(&format!("GROUP BY {hero}.{id}, {hero}.{name}")));
            assert_eq!(sql.matches(&format!("INNER JOIN {scores}")).count(), 1);
            assert_eq!(sql.matches(&format!("LEFT JOIN {team}")).count(), 2);
            let page_end = sql.find("LIMIT 2 OFFSET 1").unwrap();
            let hydration_join = sql.rfind(&format!("LEFT JOIN {team}")).unwrap();
            assert!(page_end < hydration_join);
            assert!(sql.ends_with(&format!(
                "ORDER BY {}.{} DESC, {}.{} ASC",
                dialect.quote_identifier("__sqlmodel_eager_page"),
                dialect.quote_identifier("__eager_order_0"),
                dialect.quote_identifier("__sqlmodel_eager_page"),
                dialect.quote_identifier("__eager_key_0")
            )));
        }
    }

    #[derive(Debug, Clone)]
    struct EagerComposite;

    impl Model for EagerComposite {
        // Also exercise a table colliding with the preferred page alias.
        const TABLE_NAME: &'static str = "__sqlmodel_eager_page";
        const PRIMARY_KEY: &'static [&'static str] = &["tenant", "local_id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] = EagerHero::RELATIONSHIPS;

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("tenant", "tenant", sqlmodel_core::SqlType::BigInt),
                FieldInfo::new("local_id", "local_id", sqlmodel_core::SqlType::BigInt),
                FieldInfo::new("team_id", "team_id", sqlmodel_core::SqlType::BigInt),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn eager_pagination_keeps_the_complete_parent_key_and_avoids_alias_collisions() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = Select::<EagerComposite>::new()
                .eager(EagerLoader::new().include("team"))
                .limit(0)
                .build_eager_sql_with_dialect(dialect);
            let table = dialect.quote_table(EagerComposite::TABLE_NAME);
            let alias = dialect.quote_identifier("__sqlmodel_eager_page_");
            let key0 = dialect.quote_identifier("__eager_key_0");
            let key1 = dialect.quote_identifier("__eager_key_1");
            assert!(sql.contains(&format!("PARTITION BY {key0}, {key1}")));
            assert!(sql.contains("LIMIT 0) AS"));
            for (column, key) in [("tenant", &key0), ("local_id", &key1)] {
                let column = dialect.quote_identifier(column);
                let comparison = match dialect {
                    Dialect::Mysql => format!("(({table}.{column}) <=> ({alias}.{key}))"),
                    Dialect::Postgres => {
                        format!("{table}.{column} IS NOT DISTINCT FROM {alias}.{key}")
                    }
                    Dialect::Sqlite => format!(
                        "{table}.{column} COLLATE BINARY IS NOT DISTINCT FROM {alias}.{key}"
                    ),
                };
                assert!(sql.contains(&comparison), "{sql}");
            }
            assert!(sql.ends_with(&format!("ORDER BY {alias}.{key0} ASC, {alias}.{key1} ASC")));
            assert!(params.is_empty());
        }
    }

    #[test]
    fn test_select_eager_no_includes_fallback() {
        // Eager loader with no includes
        let loader = EagerLoader::<EagerHero>::new();
        let query = Select::<EagerHero>::new().eager(loader);

        // all_eager should fall back to regular all() when no includes
        // We can't test async execution here, but we can verify the state
        assert!(query.eager_loader.is_some());
        assert!(!query.eager_loader.as_ref().unwrap().has_includes());
    }

    #[test]
    fn test_select_eager_distinct() {
        let loader = EagerLoader::<EagerHero>::new().include("team");
        let query = Select::<EagerHero>::new().eager(loader).distinct();

        let (sql, _, _) = query.build_eager_with_dialect(Dialect::default()).unwrap();

        assert!(sql.starts_with("SELECT DISTINCT"));
    }

    #[derive(Debug, Clone)]
    struct EagerEmployee;

    impl Model for EagerEmployee {
        const TABLE_NAME: &'static str = "employees";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const RELATIONSHIPS: &'static [RelationshipInfo] = &[
            RelationshipInfo::new("manager", "employees", RelationshipKind::ManyToOne)
                .related_model::<Self>()
                .local_key("manager_id"),
            RelationshipInfo::new("mentor", "employees", RelationshipKind::ManyToOne)
                .related_model::<Self>()
                .local_key("mentor_id"),
            RelationshipInfo::new("reports", "employees", RelationshipKind::OneToMany)
                .related_model::<Self>()
                .remote_key("manager_id"),
            RelationshipInfo::new("archive", "employees__archive", RelationshipKind::ManyToOne)
                .related_fields(EagerTeam::fields)
                .local_key("id"),
            RelationshipInfo::new("peers", "employees", RelationshipKind::ManyToMany)
                .related_model::<Self>()
                .link_table(sqlmodel_core::LinkTableInfo::new(
                    "employee_links",
                    "employee_id",
                    "peer_id",
                )),
            RelationshipInfo {
                related_inheritance_fn: StiManager::inheritance,
                ..RelationshipInfo::new("supervisor", "employees", RelationshipKind::ManyToOne)
                    .related_model::<Self>()
                    .local_key("manager_id")
            },
            RelationshipInfo::new(
                "joined_child",
                "joined_children",
                RelationshipKind::ManyToOne,
            )
            .related_model::<JoinedChild>()
            .local_key("manager_id"),
        ];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                // Declared primary keys must work even without a field flag.
                FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt),
                FieldInfo::new("manager_id", "manager_id", sqlmodel_core::SqlType::BigInt),
                FieldInfo::new("mentor_id", "mentor_id", sqlmodel_core::SqlType::BigInt),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("SQL generation only".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    #[test]
    fn eager_nested_self_paths_merge_and_have_distinct_table_and_link_aliases() {
        let query = Select::<EagerEmployee>::new().eager(
            EagerLoader::new()
                .include("manager")
                .include_nested("manager.manager")
                .include_nested("manager.reports")
                .include("mentor")
                .include_nested("peers.peers")
                .include_nested("peers.manager")
                .include_nested("manager.manager"),
        );
        let paths = [
            "manager",
            "manager.manager",
            "manager.reports",
            "mentor",
            "peers",
            "peers.peers",
            "peers.manager",
        ];
        let qualifiers: Vec<_> = paths
            .iter()
            .map(|path| query.eager_alias(path).unwrap())
            .collect();
        assert_eq!(qualifiers.iter().collect::<HashSet<_>>().len(), paths.len());
        assert!(qualifiers.iter().all(|alias| alias != "employees"));

        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params, plan) = query.build_eager_with_dialect(dialect).unwrap();
            assert!(params.is_empty());
            assert_eq!(plan.len(), paths.len());
            assert_eq!(
                sql.matches(&format!(
                    "LEFT JOIN {} AS",
                    dialect.quote_table("employees")
                ))
                .count(),
                paths.len()
            );
            let q = |name: &str| dialect.quote_identifier(name);
            for alias in &qualifiers {
                assert!(
                    sql.contains(&format!(
                        "{}.{} AS {}",
                        q(alias),
                        q("id"),
                        q(&format!("{alias}__id"))
                    )),
                    "{sql}"
                );
            }
            // The second hop must join to the first hop, not back to the root.
            assert!(
                sql.contains(&format!(
                    "{}.{} = {}",
                    q(&qualifiers[1]),
                    q("id"),
                    foreign_key_column(dialect, &qualifiers[0], "manager_id")
                )),
                "{sql}"
            );
            assert!(
                sql.contains(&format!(
                    "{}.{} = {}",
                    q(&qualifiers[0]),
                    q("id"),
                    foreign_key_column(dialect, &qualifiers[2], "manager_id")
                )),
                "{sql}"
            );
            let link_aliases: Vec<_> = plan
                .iter()
                .filter_map(|node| node.link_alias.as_deref())
                .collect();
            assert_eq!(link_aliases.len(), 2);
            assert_ne!(link_aliases[0], link_aliases[1]);
            for alias in link_aliases {
                assert!(sql.contains(&format!(
                    "LEFT JOIN {} AS {}",
                    q("employee_links"),
                    q(alias)
                )));
            }
            let tree = EagerJoinInfo::hydration_tree(&plan, None);
            assert_eq!(tree.len(), 3);
            assert_eq!(tree[0].relationship, "manager");
            assert_eq!(tree[0].nested.len(), 2);
            assert_eq!(tree[2].relationship, "peers");
            assert_eq!(tree[2].nested.len(), 2);
        }
    }

    #[test]
    fn eager_alias_filters_and_nested_pagination_share_the_same_plan() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let query = Select::<EagerEmployee>::new()
                .eager(EagerLoader::new().include_nested("reports.manager"));
            let manager = query.eager_alias("reports.manager").unwrap();
            let reports = query.eager_alias("reports").unwrap();
            let query = query
                .filter(Expr::qualified(&manager, "id").gt(7))
                .order_by(Expr::qualified("employees", "id").eq(11).desc())
                .limit(2)
                .offset(1);
            let (sql, params, plan) = query.build_eager_with_dialect(dialect).unwrap();
            assert_eq!(params, vec![Value::Int(11), Value::Int(7)]);
            assert_eq!(plan.len(), 2);
            for alias in [&reports, &manager] {
                assert_eq!(
                    sql.matches(&format!(
                        "LEFT JOIN {} AS {}",
                        dialect.quote_table("employees"),
                        dialect.quote_identifier(alias)
                    ))
                    .count(),
                    2,
                    "{sql}"
                );
            }
            assert!(sql.contains(&format!(
                "WHERE {}.{} > {}",
                dialect.quote_identifier(&manager),
                dialect.quote_identifier("id"),
                dialect.placeholder(2)
            )));
            assert!(sql.contains("LIMIT 2 OFFSET 1"));
        }
    }

    #[test]
    fn eager_namespaces_avoid_explicit_joins_page_aliases_and_projection_prefixes() {
        let query = Select::<EagerEmployee>::new()
            .eager(EagerLoader::new().include("manager").include("archive"))
            .join(
                Join::inner(
                    "audit",
                    Expr::qualified("employees", "id")
                        .eq(Expr::qualified("__sqlmodel_eager_0", "employee_id")),
                )
                .alias("__sqlmodel_eager_0"),
            )
            .join(
                Join::inner(
                    "labels",
                    Expr::qualified("employees", "id")
                        .eq(Expr::qualified("__sqlmodel_eager_page", "employee_id")),
                )
                .alias("__sqlmodel_eager_page"),
            )
            .limit(1);
        let manager = query.eager_alias("manager").unwrap();
        let archive = query.eager_alias("archive").unwrap();
        assert_ne!(manager, "__sqlmodel_eager_0");
        assert_ne!(archive, "employees__archive");
        assert_ne!(archive, manager);
        let row = Row::new(
            vec!["employees__id".to_string(), format!("{archive}__id")],
            vec![Value::Int(1), Value::Int(2)],
        );
        let parent = row.subset_by_prefix("employees");
        assert_eq!(parent.values().collect::<Vec<_>>(), vec![&Value::Int(1)]);
        assert_eq!(
            row.subset_by_prefix(&archive).get_by_name("id"),
            Some(&Value::Int(2))
        );
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, _, _) = query.build_eager_with_dialect(dialect).unwrap();
            assert!(
                sql.contains(&format!(
                    "LIMIT 1) AS {} ON",
                    dialect.quote_identifier("__sqlmodel_eager_page_")
                )),
                "{sql}"
            );
            assert_eq!(
                sql.matches(&format!(
                    "LEFT JOIN {} AS {}",
                    dialect.quote_table("employees"),
                    dialect.quote_identifier(&manager)
                ))
                .count(),
                2
            );
            assert_eq!(
                sql.matches(&format!(
                    "LEFT JOIN {} AS {}",
                    dialect.quote_table("employees__archive"),
                    dialect.quote_identifier(&archive)
                ))
                .count(),
                2
            );
        }
    }

    #[test]
    fn nested_joined_children_scope_base_columns_to_the_relationship() {
        let query = Select::<EagerEmployee>::new().eager(
            EagerLoader::new()
                .include("joined_child")
                .include_nested("manager.joined_child"),
        );
        for dialect in [Dialect::Postgres, Dialect::Mysql, Dialect::Sqlite] {
            let (sql, params, plan) = query.build_eager_with_dialect(dialect).unwrap();
            assert!(params.is_empty());
            let mut base_aliases = HashSet::new();
            for node in plan
                .iter()
                .filter(|n| n.relationship.name == "joined_child")
            {
                let base = node.joined_base.as_ref().unwrap();
                assert_eq!(query.eager_base_alias(&node.path).unwrap(), base.alias);
                let field = |name: &str| dialect.quote_identifier(name);
                let projection = field(&format!("{}__persons__name", node.qualifier()));
                assert!(
                    sql.contains(&format!(
                        "{}.{} AS {projection}",
                        field(&base.alias),
                        field("name")
                    )),
                    "{sql}"
                );
                assert!(
                    sql.contains(&format!(
                        "INNER JOIN {} AS {} ON {}.{} = {}",
                        field("persons"),
                        field(&base.alias),
                        field(&base.alias),
                        field("id"),
                        foreign_key_column(dialect, node.qualifier(), "id")
                    )),
                    "{sql}"
                );
                base_aliases.insert(&base.alias);
            }
            assert_eq!(base_aliases.len(), 2);
        }
    }

    #[test]
    fn eager_inherited_local_keys_keep_bases_in_scope_at_every_depth() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let q = |name: &str| dialect.quote_identifier(name);
            for paginated in [false, true] {
                let mut root =
                    Select::<JoinedChild>::new().eager(EagerLoader::new().include("named_team"));
                let mut nested = Select::<EagerEmployee>::new()
                    .eager(EagerLoader::new().include_nested("joined_child.named_team"));
                if paginated {
                    root = root.limit(1);
                    nested = nested.limit(1);
                }
                let (sql, params, _) = root.build_eager_with_dialect(dialect).unwrap();
                assert!(params.is_empty());
                let base_join = format!("INNER JOIN {} ON", q("persons"));
                let team_join = format!(
                    "LEFT JOIN {} ON {}.{} = {}",
                    q("teams"),
                    q("teams"),
                    q("name"),
                    foreign_key_column(dialect, "persons", "name"),
                );
                assert!(sql.contains(&team_join), "{sql}");
                assert!(
                    sql.find(&base_join).unwrap() < sql.find(&team_join).unwrap(),
                    "{sql}"
                );
                if paginated {
                    // The root base also precedes the outer hydration join.
                    assert!(
                        sql.rfind(&base_join).unwrap() < sql.rfind(&team_join).unwrap(),
                        "{sql}"
                    );
                }

                let base = nested.eager_base_alias("joined_child").unwrap();
                let team = nested.eager_alias("joined_child.named_team").unwrap();
                let (sql, _, _) = nested.build_eager_with_dialect(dialect).unwrap();
                let predicate = format!(
                    "{}.{} = {}",
                    q(&team),
                    q("name"),
                    foreign_key_column(dialect, &base, "name"),
                );
                assert_eq!(
                    sql.matches(&predicate).count(),
                    if paginated { 2 } else { 1 },
                    "{sql}"
                );
            }
        }
    }

    #[test]
    fn eager_paths_reject_unknown_and_malformed_targets() {
        for path in [
            "missing",
            "manager.missing",
            "manager..reports",
            ".manager",
            "manager.",
        ] {
            let query =
                Select::<EagerEmployee>::new().eager(EagerLoader::new().include_nested(path));
            assert!(
                query.build_eager_with_dialect(Dialect::Sqlite).is_err(),
                "{path}"
            );
            assert!(query.eager_alias(path).is_err(), "{path}");
        }
        let query = Select::<EagerEmployee>::new().eager(EagerLoader::new().include("manager"));
        assert!(
            query
                .eager_alias("mentor")
                .unwrap_err()
                .to_string()
                .contains("not included")
        );
    }

    #[test]
    fn eager_subtype_filter_stays_in_on_and_pagination_rebinds_it_in_sql_order() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for paginated in [false, true] {
                let mut query = Select::<EagerEmployee>::new()
                    .eager(EagerLoader::new().include("supervisor"))
                    .filter(Expr::qualified("employees", "id").gt(7));
                if paginated {
                    query = query.limit(2);
                }
                let alias = query.eager_alias("supervisor").unwrap();
                let (sql, params, _) = query.build_eager_with_dialect(dialect).unwrap();
                let mut expected = vec![Value::from("manager"), Value::Int(7)];
                if paginated {
                    expected.push(Value::from("manager"));
                }
                assert_eq!(params, expected);
                assert!(
                    sql.contains(&format!(
                        " AND {}.{} = {}",
                        dialect.quote_identifier(&alias),
                        dialect.quote_identifier("type_"),
                        dialect.placeholder(1)
                    )),
                    "{sql}"
                );
                assert!(
                    sql.contains(&format!(
                        "WHERE {}.{} > {}",
                        dialect.quote_table("employees"),
                        dialect.quote_identifier("id"),
                        dialect.placeholder(2)
                    )),
                    "{sql}"
                );
                if paginated {
                    assert!(
                        sql.contains(&format!(
                            " AND {}.{} = {}",
                            dialect.quote_identifier(&alias),
                            dialect.quote_identifier("type_"),
                            dialect.placeholder(3)
                        )),
                        "{sql}"
                    );
                }
            }
        }
    }

    #[test]
    fn in_query_embeds_a_typed_subquery_with_renumbered_params() {
        let red_teams = Select::<EagerTeam>::new()
            .columns(&["id"])
            .filter(Expr::col("name").eq("red"))
            .into_query();
        let (sql, params) = Select::<EagerHero>::new()
            .filter(Expr::col("name").ne("ghost"))
            .filter(Expr::col("team_id").in_query(red_teams))
            .build_with_dialect(Dialect::Postgres);
        assert_eq!(
            sql,
            "SELECT * FROM \"heroes\" WHERE \"name\" <> $1 AND \"team_id\" IN \
             (SELECT id FROM \"teams\" WHERE \"name\" = $2)"
        );
        assert_eq!(params, vec![Value::from("ghost"), Value::from("red")]);

        let (mysql, _) = Select::<EagerHero>::new()
            .filter(
                Expr::col("team_id").not_in_query(
                    Select::<EagerTeam>::new()
                        .columns(&["id"])
                        .filter(Expr::col("name").eq("red"))
                        .into_query(),
                ),
            )
            .build_with_dialect(Dialect::Mysql);
        assert_eq!(
            mysql,
            "SELECT * FROM `heroes` WHERE `team_id` NOT IN (SELECT id FROM `teams` WHERE `name` = ?)"
        );
    }

    // ==================== EXISTS Tests ====================

    #[test]
    fn test_select_into_exists() {
        // Convert a SELECT query into an EXISTS expression
        let exists_expr = Select::<Hero>::new()
            .filter(Expr::raw("orders.customer_id = customers.id"))
            .into_exists();

        let mut params = Vec::new();
        let sql = exists_expr.build(&mut params, 0);

        // Should generate EXISTS (SELECT 1 FROM \"heroes\" WHERE ...)
        assert_eq!(
            sql,
            "EXISTS (SELECT 1 FROM \"heroes\" WHERE orders.customer_id = customers.id)"
        );
    }

    #[test]
    fn test_select_into_not_exists() {
        // Convert a SELECT query into a NOT EXISTS expression
        let not_exists_expr = Select::<Hero>::new()
            .filter(Expr::raw("orders.customer_id = customers.id"))
            .into_not_exists();

        let mut params = Vec::new();
        let sql = not_exists_expr.build(&mut params, 0);

        assert_eq!(
            sql,
            "NOT EXISTS (SELECT 1 FROM \"heroes\" WHERE orders.customer_id = customers.id)"
        );
    }

    #[test]
    fn test_select_into_exists_with_params() {
        // EXISTS subquery with bound parameters
        let exists_expr = Select::<Hero>::new()
            .filter(Expr::col("status").eq("active"))
            .into_exists();

        let mut params = Vec::new();
        let sql = exists_expr.build(&mut params, 0);

        assert_eq!(
            sql,
            "EXISTS (SELECT 1 FROM \"heroes\" WHERE \"status\" = $1)"
        );
        assert_eq!(params.len(), 1);
        assert_eq!(params[0], Value::Text("active".to_string()));
    }

    #[test]
    fn test_select_into_exists_propagates_dialect_mysql() {
        let exists_expr = Select::<Hero>::new()
            .filter(Expr::col("status").eq("active"))
            .into_exists();

        let mut params = Vec::new();
        let sql = exists_expr.build_with_dialect(Dialect::Mysql, &mut params, 0);

        assert_eq!(sql, "EXISTS (SELECT 1 FROM `heroes` WHERE `status` = ?)");
        assert_eq!(params, vec![Value::Text("active".to_string())]);
    }

    #[test]
    fn test_select_into_exists_with_join() {
        // EXISTS subquery with JOIN
        let exists_expr = Select::<Hero>::new()
            .join(Join::inner(
                "teams",
                Expr::qualified("heroes", "team_id").eq(Expr::qualified("teams", "id")),
            ))
            .filter(Expr::col("active").eq(true))
            .into_exists();

        let mut params = Vec::new();
        let sql = exists_expr.build(&mut params, 0);

        assert!(sql.starts_with("EXISTS (SELECT 1 FROM \"heroes\""));
        assert!(sql.contains("INNER JOIN \"teams\" ON"));
        assert!(sql.contains("WHERE"));
    }

    #[test]
    fn test_select_into_exists_preserves_pagination() {
        // Offset can make a nonempty table produce an empty subquery.
        let exists_expr = Select::<Hero>::new()
            .filter(Expr::col("active").eq(true))
            .order_by(OrderBy::asc(Expr::col("name")))
            .limit(10)
            .offset(5)
            .into_exists();

        let mut params = Vec::new();
        let sql = exists_expr.build(&mut params, 0);

        assert_eq!(
            sql,
            "EXISTS (SELECT 1 FROM \"heroes\" WHERE \"active\" = $1 ORDER BY \"name\" ASC LIMIT 10 OFFSET 5)"
        );
    }

    #[test]
    fn exists_preserves_zero_limit_and_aggregate_projections() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let table = dialect.quote_table("heroes");
            let mut params = Vec::new();
            let zero_limit = Select::<Hero>::new().limit(0).into_exists();
            assert_eq!(
                zero_limit.build_with_dialect(dialect, &mut params, 0),
                format!("EXISTS (SELECT 1 FROM {table} LIMIT 0)")
            );
            let aggregate = Select::<Hero>::new().columns(&["COUNT(*)"]).into_exists();
            assert_eq!(
                aggregate.build_with_dialect(dialect, &mut params, 0),
                format!("EXISTS (SELECT COUNT(*) FROM {table})")
            );
            assert!(params.is_empty());
        }
    }

    #[test]
    fn exists_explicit_and_deferred_dialects_preserve_distinct_and_bindings() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for negated in [false, true] {
                let query = Select::<Hero>::new()
                    .columns(&["name"])
                    .distinct()
                    .filter(Expr::col("active").eq(true))
                    .order_by(Expr::col("name").eq("first").desc())
                    .limit(4)
                    .offset(1);
                let deferred = if negated {
                    query.clone().into_not_exists()
                } else {
                    query.clone().into_exists()
                };
                let explicit = if negated {
                    query.into_not_exists_with_dialect(dialect)
                } else {
                    query.into_exists_with_dialect(dialect)
                };
                let mut deferred_params = vec![Value::Int(99)];
                let mut explicit_params = deferred_params.clone();
                let sql = deferred.build_with_dialect(dialect, &mut deferred_params, 0);
                assert_eq!(
                    sql,
                    explicit.build_with_dialect(dialect, &mut explicit_params, 0)
                );
                assert!(sql.contains("SELECT DISTINCT name"));
                assert!(sql.ends_with("LIMIT 4 OFFSET 1) AS exists_rows)"));
                assert!(sql.contains(&format!(
                    "{} = {}",
                    dialect.quote_identifier("active"),
                    dialect.placeholder(2)
                )));
                assert!(sql.contains(&format!(
                    "{} = {} DESC",
                    dialect.quote_identifier("name"),
                    dialect.placeholder(3)
                )));
                assert_eq!(deferred_params, explicit_params);
                assert_eq!(
                    deferred_params,
                    vec![
                        Value::Int(99),
                        Value::Bool(true),
                        Value::Text("first".into())
                    ]
                );
            }
        }
    }

    #[test]
    fn offset_without_limit_is_valid_in_selects_and_subqueries() {
        for (dialect, pagination) in [
            (Dialect::Postgres, " OFFSET 2"),
            (Dialect::Sqlite, " LIMIT -1 OFFSET 2"),
            (Dialect::Mysql, " LIMIT 18446744073709551615 OFFSET 2"),
        ] {
            let query = Select::<Hero>::new().offset(2);
            let table = dialect.quote_table("heroes");
            let expected = format!("SELECT * FROM {table}{pagination}");
            assert_eq!(query.build_with_dialect(dialect).0, expected);
            assert_eq!(
                query.clone().into_query().build_with_dialect(dialect).0,
                expected
            );
            let mut params = Vec::new();
            assert_eq!(
                query
                    .into_exists()
                    .build_with_dialect(dialect, &mut params, 0),
                format!("EXISTS (SELECT 1 FROM {table}{pagination})")
            );
            assert!(params.is_empty());
        }
    }

    #[test]
    fn eager_and_concrete_selects_share_dialect_pagination() {
        for (dialect, pagination) in [
            (Dialect::Postgres, " OFFSET 2"),
            (Dialect::Sqlite, " LIMIT -1 OFFSET 2"),
            (Dialect::Mysql, " LIMIT 18446744073709551615 OFFSET 2"),
        ] {
            let eager = Select::<EagerHero>::new()
                .eager(EagerLoader::new().include("team"))
                .offset(2)
                .build_eager_sql_with_dialect(dialect);
            assert!(eager.0.contains("LEFT JOIN"));
            assert!(eager.0.contains(&format!("{pagination}) AS")));
            assert!(eager.0.ends_with(&format!(
                "ORDER BY {}.{} ASC",
                dialect.quote_identifier("__sqlmodel_eager_page"),
                dialect.quote_identifier("__eager_key_0")
            )));
            assert!(eager.1.is_empty());

            let concrete = Select::<ConcreteBase>::new()
                .polymorphic_concrete2::<ConcreteManager, ConcreteEngineer>()
                .offset(2)
                .build_with_dialect(dialect);
            assert!(concrete.0.contains("UNION ALL"));
            assert!(concrete.0.ends_with(pagination));
            assert_eq!(
                concrete.1,
                [
                    Value::Text("managers".into()),
                    Value::Text("engineers".into())
                ]
            );
        }
    }

    #[test]
    fn test_exists_in_outer_query() {
        // Use EXISTS expression in a WHERE clause of another query
        let has_heroes = Select::<Hero>::new()
            .filter(Expr::raw("heroes.team_id = teams.id"))
            .into_exists();

        let query = Select::<EagerTeam>::new().filter(Expr::col("active").eq(true).and(has_heroes));
        let (sql, params) = query.build_with_dialect(Dialect::default());

        assert_eq!(
            sql,
            "SELECT * FROM \"teams\" WHERE \"active\" = $1 AND EXISTS (SELECT 1 FROM \"heroes\" WHERE heroes.team_id = teams.id)"
        );
        assert_eq!(params, vec![Value::Bool(true)]);
    }

    #[test]
    fn test_lateral_join_propagates_dialect_sqlite() {
        let lateral = Select::<Hero>::new()
            .filter(Expr::col("status").eq("active"))
            .into_lateral_join("recent", JoinType::Left, Expr::raw("TRUE"));

        let query = Select::<Hero>::new()
            .filter(Expr::col("active").eq(true))
            .join(lateral);

        let (sql, params) = query.build_with_dialect(Dialect::Sqlite);

        assert!(sql.contains(
            "LEFT JOIN LATERAL (SELECT * FROM \"heroes\" WHERE \"status\" = ?1) AS recent ON TRUE"
        ));
        assert!(sql.contains("WHERE \"active\" = ?2"));
        assert_eq!(params.len(), 2);
        assert_eq!(params[0], Value::Text("active".to_string()));
        assert_eq!(params[1], Value::Bool(true));
    }

    // ---- Concrete-table inheritance polymorphic selects ----

    #[derive(Debug, Clone)]
    struct ConcreteBase;

    impl Model for ConcreteBase {
        const TABLE_NAME: &'static str = "persons";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            &[]
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }

        fn inheritance() -> InheritanceInfo {
            InheritanceInfo {
                strategy: InheritanceStrategy::Concrete,
                parent: None,
                parent_fields_fn: None,
                discriminator_column: None,
                discriminator_value: None,
            }
        }
    }

    /// Concrete child owning columns id/name/office in table `managers`.
    #[derive(Debug, Clone)]
    struct ConcreteManager;

    impl Model for ConcreteManager {
        const TABLE_NAME: &'static str = "managers";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
                FieldInfo::new("office", "office", sqlmodel_core::SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }

        fn inheritance() -> InheritanceInfo {
            InheritanceInfo {
                strategy: InheritanceStrategy::Concrete,
                parent: Some("persons"),
                parent_fields_fn: None,
                discriminator_column: None,
                discriminator_value: None,
            }
        }
    }

    /// Concrete child owning columns id/name/badge in table `engineers`; it
    /// has no `office` column, so its union branch must fill that column with
    /// a typed NULL.
    #[derive(Debug, Clone)]
    struct ConcreteEngineer;

    impl Model for ConcreteEngineer {
        const TABLE_NAME: &'static str = "engineers";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "name", sqlmodel_core::SqlType::Text),
                FieldInfo::new("badge", "badge", sqlmodel_core::SqlType::BigInt),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            Vec::new()
        }

        fn from_row(_row: &Row) -> Result<Self> {
            Err(Error::Custom("not used in tests".to_string()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            Vec::new()
        }

        fn is_new(&self) -> bool {
            true
        }

        fn inheritance() -> InheritanceInfo {
            InheritanceInfo {
                strategy: InheritanceStrategy::Concrete,
                parent: Some("persons"),
                parent_fields_fn: None,
                discriminator_column: None,
                discriminator_value: None,
            }
        }
    }

    #[test]
    fn test_concrete_polymorphic2_union_fillers_and_dense_placeholders_sqlite() {
        let query = Select::<ConcreteBase>::new()
            .polymorphic_concrete2::<ConcreteManager, ConcreteEngineer>()
            .filter(Expr::col("name").eq("ada"))
            .order_by(OrderBy::asc(Expr::col("id")))
            .limit(10);
        let (sql, params) = query.build_with_dialect(Dialect::Sqlite);

        assert_eq!(
            sql,
            "SELECT \"persons\".* FROM (SELECT \"managers\".\"id\" AS \"id\", \"managers\".\"name\" AS \"name\", \
             \"managers\".\"office\" AS \"office\", CAST(NULL AS BIGINT) AS \"badge\", \
             ?1 AS \"__type\" FROM \"managers\" \
             UNION ALL SELECT \"engineers\".\"id\" AS \"id\", \"engineers\".\"name\" AS \"name\", \
             CAST(NULL AS TEXT) AS \"office\", \"engineers\".\"badge\" AS \"badge\", \
             ?2 AS \"__type\" FROM \"engineers\") AS \"persons\" \
             WHERE \"name\" = ?3 ORDER BY \"id\" ASC LIMIT 10"
        );
        assert_eq!(
            params,
            vec![
                Value::Text("managers".into()),
                Value::Text("engineers".into()),
                Value::Text("ada".into()),
            ]
        );
    }

    #[test]
    fn concrete_union_orders_expressions_with_dense_bindings_in_every_dialect() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let query = Select::<ConcreteBase>::new()
                .polymorphic_concrete2::<ConcreteManager, ConcreteEngineer>()
                .filter(Expr::col("name").like("%a%"))
                .order_by(Expr::col("name").eq("ada").desc())
                .order_by(Expr::col("id").asc())
                .limit(2)
                .offset(1);
            let (sql, params) = query.build_with_dialect(dialect);

            let base = dialect.quote_identifier("persons");
            assert!(
                sql.starts_with(&format!("SELECT {base}.* FROM (SELECT ")),
                "{sql}"
            );
            assert!(
                sql.contains(&format!(
                    ") AS {base} WHERE {name} LIKE {} ORDER BY {name} = {} DESC",
                    dialect.placeholder(3),
                    dialect.placeholder(4),
                    name = dialect.quote_identifier("name"),
                )),
                "{sql}"
            );
            assert!(sql.ends_with("LIMIT 2 OFFSET 1"), "{sql}");
            assert_eq!(
                params,
                vec![
                    Value::Text("managers".into()),
                    Value::Text("engineers".into()),
                    Value::Text("%a%".to_string()),
                    Value::Text("ada".to_string()),
                ]
            );
        }
    }

    #[test]
    fn test_concrete_polymorphic2_postgres_placeholders_and_casts() {
        let query = Select::<ConcreteBase>::new()
            .polymorphic_concrete2::<ConcreteManager, ConcreteEngineer>()
            .filter(Expr::col("name").eq("grace"));
        let (sql, params) = query.build_with_dialect(Dialect::Postgres);

        assert!(sql.contains("CAST(NULL AS BIGINT) AS \"badge\""));
        assert!(sql.contains("CAST(NULL AS TEXT) AS \"office\""));
        assert!(sql.ends_with("AS \"persons\" WHERE \"name\" = $3"));
        assert_eq!(params.len(), 3);
    }

    #[test]
    fn concrete_union_omits_computed_fields_and_fills_only_stored_columns() {
        static STORED: &[FieldInfo] = &[
            FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
            FieldInfo::new("label", "label", sqlmodel_core::SqlType::Text),
            FieldInfo::new(
                "computed_only",
                "computed_only",
                sqlmodel_core::SqlType::Text,
            )
            .computed(true),
        ];
        static COMPUTED: &[FieldInfo] = &[
            FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt).primary_key(true),
            FieldInfo::new("label", "label", sqlmodel_core::SqlType::Text).computed(true),
        ];
        for (dialect, stored, absent) in [
            (
                Dialect::Sqlite,
                "\"app\".\"stored\".\"label\" AS \"label\"",
                "CAST(NULL AS TEXT) AS \"label\"",
            ),
            (
                Dialect::Postgres,
                "\"app\".\"stored\".\"label\" AS \"label\"",
                "CAST(NULL AS TEXT) AS \"label\"",
            ),
            (
                Dialect::Mysql,
                "`app`.`stored`.`label` AS `label`",
                "CAST(NULL AS CHAR) AS `label`",
            ),
        ] {
            let (sql, params) = build_concrete_union_sql::<ConcreteBase>(
                &Select::new(),
                dialect,
                &[("app.stored", STORED), ("app.computed", COMPUTED)],
            );
            assert!(!sql.contains("computed_only"), "{sql}");
            assert!(sql.contains(stored), "{sql}");
            assert!(sql.contains(absent), "{sql}");
            assert_eq!(
                params,
                vec![
                    Value::Text("app.stored".into()),
                    Value::Text("app.computed".into())
                ]
            );
        }
    }

    #[test]
    fn test_concrete_polymorphic2_mysql_cast_targets() {
        let query = Select::<ConcreteBase>::new()
            .polymorphic_concrete2::<ConcreteManager, ConcreteEngineer>();
        let (sql, params) = query.build_with_dialect(Dialect::Mysql);

        // MySQL's CAST accepts neither BIGINT nor TEXT; integers fill with
        // SIGNED and text with CHAR.
        assert!(sql.contains("CAST(NULL AS SIGNED) AS `badge`"));
        assert!(sql.contains("CAST(NULL AS CHAR) AS `office`"));
        assert_eq!(sql.matches("? AS `__type`").count(), 2);
        assert_eq!(
            params,
            vec![
                Value::Text("managers".into()),
                Value::Text("engineers".into())
            ]
        );
    }

    #[test]
    fn test_concrete_polymorphic_single_child_builds_one_branch() {
        let query = Select::<ConcreteBase>::new().polymorphic_concrete::<ConcreteManager>();
        let (sql, params) = query.build_with_dialect(Dialect::Sqlite);

        assert!(!sql.contains("UNION ALL"));
        assert!(sql.contains("?1 AS \"__type\""));
        assert_eq!(params, vec![Value::Text("managers".into())]);
    }

    #[test]
    fn test_concrete_polymorphic3_three_branches_with_renumbering() {
        let query = Select::<ConcreteBase>::new()
            .polymorphic_concrete3::<ConcreteManager, ConcreteEngineer, ConcreteManager>()
            .filter(Expr::col("name").eq("x"));
        let (sql, _) = query.build_with_dialect(Dialect::Sqlite);

        assert_eq!(sql.matches(" UNION ALL ").count(), 2);
        assert_eq!(sql.matches("WHERE ").count(), 1);
        assert!(sql.ends_with("AS \"persons\" WHERE \"name\" = ?4"));
    }

    #[test]
    fn test_joined_row_guard_reports_ambiguity_and_allows_base() {
        // All child prefixes NULL -> base row, guard passes.
        let base_row = Row::new(
            vec!["persons__id".to_string(), "students__id".to_string()],
            vec![Value::Int(1), Value::Null],
        );
        joined_row_guard(&base_row, &["students"], "polymorphic_joined").expect("base row passes");

        // Exactly one non-NULL prefix -> guard passes.
        let student_row = Row::new(
            vec!["persons__id".to_string(), "students__id".to_string()],
            vec![Value::Int(1), Value::Int(1)],
        );
        joined_row_guard(&student_row, &["students"], "polymorphic_joined")
            .expect("single match passes");

        // Two non-NULL prefixes -> the ambiguity error names both prefixes.
        let ambiguous = Row::new(
            vec!["students__id".to_string(), "teachers__id".to_string()],
            vec![Value::Int(1), Value::Int(1)],
        );
        let error = joined_row_guard(&ambiguous, &["students", "teachers"], "polymorphic_joined2")
            .expect_err("ambiguous row errors");
        let Error::Custom(message) = error else {
            panic!("expected Custom error, got {error:?}");
        };
        assert!(
            message.contains("multiple child prefixes are non-NULL: students, teachers"),
            "message names both prefixes: {message}"
        );
    }

    // Eight joined children, macro-generated so the N=8 entry point has real
    // models to join without eight hand-written copies.
    macro_rules! define_test_joined_child {
        ($name:ident, $table:literal) => {
            #[derive(Debug, Clone)]
            struct $name;

            impl Model for $name {
                const TABLE_NAME: &'static str = $table;
                const PRIMARY_KEY: &'static [&'static str] = &["id"];

                fn fields() -> &'static [FieldInfo] {
                    static FIELDS: &[FieldInfo] =
                        &[FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                            .primary_key(true)];
                    FIELDS
                }

                fn to_row(&self) -> Vec<(&'static str, Value)> {
                    Vec::new()
                }

                fn from_row(_row: &Row) -> Result<Self> {
                    Err(Error::Custom("not used in tests".to_string()))
                }

                fn primary_key_value(&self) -> Vec<Value> {
                    Vec::new()
                }

                fn is_new(&self) -> bool {
                    true
                }

                fn inheritance() -> InheritanceInfo {
                    InheritanceInfo {
                        strategy: InheritanceStrategy::Joined,
                        parent: Some(JoinedParent::TABLE_NAME),
                        parent_fields_fn: Some(<JoinedParent as Model>::fields),
                        discriminator_column: None,
                        discriminator_value: None,
                    }
                }
            }
        };
    }

    define_test_joined_child!(JoinedChildA, "jc_a");
    define_test_joined_child!(JoinedChildB, "jc_b");
    define_test_joined_child!(JoinedChildC, "jc_c");
    define_test_joined_child!(JoinedChildD, "jc_d");
    define_test_joined_child!(JoinedChildE, "jc_e");
    define_test_joined_child!(JoinedChildF, "jc_f");
    define_test_joined_child!(JoinedChildG, "jc_g");
    define_test_joined_child!(JoinedChildH, "jc_h");

    #[test]
    fn test_polymorphic_joined8_left_joins_every_child() {
        let query = Select::<JoinedParent>::new().polymorphic_joined8::<
            JoinedChildA,
            JoinedChildB,
            JoinedChildC,
            JoinedChildD,
            JoinedChildE,
            JoinedChildF,
            JoinedChildG,
            JoinedChildH,
        >();
        let (sql, params) = query.build_with_dialect(Dialect::Sqlite);

        for table in [
            "jc_a", "jc_b", "jc_c", "jc_d", "jc_e", "jc_f", "jc_g", "jc_h",
        ] {
            assert!(
                sql.contains(&format!("LEFT JOIN \"{table}\"")),
                "missing join for {table}: {sql}"
            );
            assert!(
                sql.contains(&format!("\"{table}\".\"id\" AS \"{table}__id\"")),
                "missing projection for {table}: {sql}"
            );
        }
        assert_eq!(sql.matches("LEFT JOIN").count(), 8);
        assert!(params.is_empty());
    }
}
