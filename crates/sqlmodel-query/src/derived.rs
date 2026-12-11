//! Query the result columns of a SELECT, set operation or CTE in a new SQL scope.

use crate::clause::{Limit, Offset, OrderBy, Where, append_pagination};
use crate::expr::{Dialect, Expr, adjust_placeholder_indices};
use crate::select::{SelectExecutor, render_named_projection};
use crate::set_ops::fetch_operand_rows;
use crate::{Join, JoinType, SetQuery};
use asupersync::{Cx, Outcome};
use sqlmodel_core::{Error, Row, Value};
use std::sync::Arc;

// Typed JOIN operands need their SQL and exposed names, but not their decoder.
// Keep their fallible rendering separate from the legacy Join representation.
trait DerivedJoinSource: Send + Sync {
    #[allow(clippy::result_large_err)]
    fn render(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)>;
    fn labels(&self) -> Option<Vec<String>>;
}

impl<Q: SetQuery> DerivedJoinSource for Q {
    fn render(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.render_operand(dialect)
    }

    fn labels(&self) -> Option<Vec<String>> {
        self.projection_labels()
    }
}

#[derive(Clone)]
enum DerivedJoin {
    Relation(Join),
    Query {
        kind: JoinType,
        source: Arc<dyn DerivedJoinSource>,
        alias: String,
        on: Expr,
    },
}

/// An outer SELECT over a typed query, including projections, set operations
/// and CTEs. The default projection is `alias.*`, preserving the source's row
/// decoder and column order even when other relations are joined.
///
/// The source retains its own filtering, ordering and pagination. Outer
/// expressions address its output labels through [`Self::col`]. Calling
/// [`Self::project`] selects a new named result shape and returns rows instead
/// of hydrating the source's model. Outer clauses may be added before or after
/// that projection. All SQL is rendered for the reader's dialect at execution.
pub struct DerivedSelect<T: 'static> {
    source: Arc<dyn SetQuery<Output = T>>,
    alias: String,
    joins: Vec<DerivedJoin>,
    filter: Option<Where>,
    groups: Vec<Expr>,
    having: Option<Where>,
    distinct: bool,
    orders: Vec<OrderBy>,
    limit: Option<Limit>,
    offset: Option<Offset>,
}

impl<T: 'static> Clone for DerivedSelect<T> {
    fn clone(&self) -> Self {
        Self {
            source: Arc::clone(&self.source),
            alias: self.alias.clone(),
            joins: self.joins.clone(),
            filter: self.filter.clone(),
            groups: self.groups.clone(),
            having: self.having.clone(),
            distinct: self.distinct,
            orders: self.orders.clone(),
            limit: self.limit,
            offset: self.offset,
        }
    }
}

impl<T: 'static> DerivedSelect<T> {
    pub(crate) fn new(source: impl SetQuery<Output = T>, alias: impl Into<String>) -> Self {
        Self {
            source: Arc::new(source),
            alias: alias.into(),
            joins: Vec::new(),
            filter: None,
            groups: Vec::new(),
            having: None,
            distinct: false,
            orders: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    /// Reference a source output by its column name, qualified by this alias.
    pub fn col(&self, name: impl Into<String>) -> Expr {
        Expr::qualified(&self.alias, name)
    }

    /// Replace the source projection with named outer expressions. Further
    /// calls to `project` append expressions to this new result shape.
    pub fn project(self, alias: impl Into<String>, expression: Expr) -> ProjectedDerivedSelect<T> {
        ProjectedDerivedSelect {
            select: self,
            items: vec![(alias.into(), expression)],
        }
    }

    /// Join a table or legacy subquery in the outer SELECT. An explicit alias
    /// is quoted as a single identifier. Use [`Self::join_query`] for a typed
    /// query whose rendering can report an error.
    pub fn join(mut self, join: Join) -> Self {
        self.joins.push(DerivedJoin::Relation(join));
        self
    }

    /// Join an independently built typed query, preserving its projection,
    /// CTEs, ordering, pagination and dialect-specific bindings. The alias is
    /// one quoted identifier, even when it contains a dot. A CROSS join ignores
    /// `on`; this method does not make the source LATERAL. Select joined columns
    /// with an explicit outer projection.
    pub fn join_query(
        mut self,
        kind: JoinType,
        source: impl SetQuery,
        alias: impl Into<String>,
        on: Expr,
    ) -> Self {
        self.joins.push(DerivedJoin::Query {
            kind,
            source: Arc::new(source),
            alias: alias.into(),
            on,
        });
        self
    }

    /// Join a typed source and decode both sides of each matching row.
    /// Use the two table aliases in `on`, filters and ordering. Each source
    /// keeps its own projection, pagination and row decoder.
    ///
    /// ```ignore
    /// let matches = select!(Employee).derived("employee").inner_join_rows(
    ///     select!(Employee), "manager",
    ///     Expr::qualified("employee", "manager_id").eq(Expr::qualified("manager", "id")),
    /// )?.all(cx, &reader).await?;
    /// ```
    #[allow(clippy::result_large_err)]
    pub fn inner_join_rows<Q: SetQuery>(
        self,
        right: Q,
        alias: impl Into<String>,
        on: Expr,
    ) -> sqlmodel_core::Result<JoinedSelect<T, (T, Q::Output)>> {
        self.join_rows(right, alias.into(), on, JoinType::Inner, |left, right| {
            right
                .map(|right| (left, right))
                .ok_or_else(|| Error::Custom("missing inner join row".into()))
        })
    }

    /// Decode a left outer join into `(left, Option<right>)`. A matching
    /// right row decodes to `Some` even if every selected column is SQL NULL.
    /// Both inputs must expose named columns, as models and named projections do.
    #[allow(clippy::result_large_err)]
    pub fn left_join_rows<Q: SetQuery>(
        self,
        right: Q,
        alias: impl Into<String>,
        on: Expr,
    ) -> sqlmodel_core::Result<JoinedSelect<T, (T, Option<Q::Output>)>> {
        self.join_rows(right, alias.into(), on, JoinType::Left, |left, right| {
            Ok((left, right))
        })
    }

    #[allow(clippy::result_large_err)]
    fn join_rows<Q: SetQuery, O: 'static>(
        mut self,
        right: Q,
        alias: String,
        on: Expr,
        kind: JoinType,
        finish: fn(T, Option<Q::Output>) -> sqlmodel_core::Result<O>,
    ) -> sqlmodel_core::Result<JoinedSelect<T, O>> {
        let named = |labels: Option<Vec<String>>| {
            labels
                .filter(|names| !names.is_empty())
                .ok_or_else(|| Error::Custom("typed row joins require named source columns".into()))
        };
        let left_names = named(self.source.projection_labels())?;
        let right_names = named(right.projection_labels())?;
        let mut items = Vec::new();
        for (side, qualifier, names) in [
            ("left", &self.alias, &left_names),
            ("right", &alias, &right_names),
        ] {
            for (index, name) in names.iter().enumerate() {
                items.push((format!("{side}_{index}"), Expr::qualified(qualifier, name)));
            }
        }
        let marker = (kind == JoinType::Left).then(|| {
            // Keep the marker in the right input, so the outer join itself
            // nulls it for an unmatched row. Never inspect user data as a proxy.
            let mut index = 0;
            loop {
                let name = format!("__sqlmodel_match_{index}");
                if !right_names
                    .iter()
                    .any(|column| column.eq_ignore_ascii_case(&name))
                {
                    break name;
                }
                index += 1;
            }
        });
        if let Some(name) = &marker {
            items.push(("right_present".into(), Expr::qualified(&alias, name)));
        }
        let left = Arc::clone(&self.source);
        let right = Arc::new(right);
        self.joins.push(DerivedJoin::Query {
            kind,
            alias,
            on,
            source: Arc::new(PairJoinSource {
                source: Arc::clone(&right),
                marker,
            }),
        });
        let left_columns = Arc::new(sqlmodel_core::row::ColumnInfo::new(left_names));
        let right_columns = Arc::new(sqlmodel_core::row::ColumnInfo::new(right_names));
        let decode = move |row: Row| {
            let right_end = left_columns.len() + right_columns.len();
            if row.len() != right_end + usize::from(kind == JoinType::Left) {
                return Err(Error::Custom(
                    "unexpected result width for typed row join".into(),
                ));
            }
            let mut values = row.values().cloned();
            let left_row = Row::with_columns(
                Arc::clone(&left_columns),
                values.by_ref().take(left_columns.len()).collect(),
            );
            let left = left.decode_operand_row(left_row)?;
            let right = if kind == JoinType::Left && row.get(right_end) == Some(&Value::Null) {
                None
            } else {
                let right_row = Row::with_columns(
                    Arc::clone(&right_columns),
                    values.take(right_columns.len()).collect(),
                );
                Some(right.decode_operand_row(right_row)?)
            };
            finish(left, right)
        };
        Ok(JoinedSelect {
            query: ProjectedDerivedSelect {
                select: self,
                items,
            },
            decode: Box::new(decode),
        })
    }

    /// Add an outer WHERE predicate. Repeated filters are joined with AND.
    pub fn filter(mut self, expression: Expr) -> Self {
        self.filter = Some(match self.filter {
            Some(previous) => previous.and(expression),
            None => Where::new(expression),
        });
        self
    }

    /// Add an outer WHERE predicate joined with OR.
    pub fn or_filter(mut self, expression: Expr) -> Self {
        self.filter = Some(match self.filter {
            Some(previous) => previous.or(expression),
            None => Where::new(expression),
        });
        self
    }

    /// Append a grouping expression in the outer SELECT.
    pub fn group_by(mut self, expression: Expr) -> Self {
        self.groups.push(expression);
        self
    }

    /// Append several grouping expressions in their supplied order.
    pub fn group_by_many(mut self, expressions: impl IntoIterator<Item = Expr>) -> Self {
        self.groups.extend(expressions);
        self
    }

    /// Add an outer HAVING predicate. Repeated predicates are joined with AND.
    pub fn having(mut self, expression: Expr) -> Self {
        self.having = Some(match self.having {
            Some(previous) => previous.and(expression),
            None => Where::new(expression),
        });
        self
    }

    /// Remove duplicate outer result rows.
    pub fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }

    /// Order the outer result without changing the source query's ordering.
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.orders.push(order);
        self
    }

    /// Limit the outer result without widening an inner page.
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(Limit(limit));
        self
    }

    /// Skip rows in the outer result.
    pub fn offset(mut self, offset: u64) -> Self {
        self.offset = Some(Offset(offset));
        self
    }

    /// Render the source and outer clauses, preserving lexical binding order.
    #[allow(clippy::result_large_err)]
    pub fn build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.build_projection(dialect, None)
    }

    #[allow(clippy::result_large_err)]
    fn build_projection(
        &self,
        dialect: Dialect,
        items: Option<&[(String, Expr)]>,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        validate_identifier(&self.alias, "table alias")?;
        validate_labels(self.source.projection_labels(), dialect)?;
        let mut aliases = vec![self.alias.clone()];
        for join in &self.joins {
            let (alias, kind) = match join {
                DerivedJoin::Relation(join) => {
                    join.visit_expressions(&mut |expr| expr.validate_for_query(dialect))?;
                    if dialect == Dialect::Sqlite && join.lateral {
                        return Err(Error::Custom(
                            "SQLite does not support LATERAL joins".into(),
                        ));
                    }
                    let alias = if let Some(alias) = &join.alias {
                        alias.clone()
                    } else if join.is_subquery || join.subquery.is_some() {
                        return Err(Error::Custom(
                            "derived subquery join requires an alias".into(),
                        ));
                    } else {
                        unaliased_relation_name(&join.table, dialect)
                    };
                    (alias, join.join_type)
                }
                DerivedJoin::Query {
                    kind,
                    source,
                    alias,
                    on,
                } => {
                    if *kind != JoinType::Cross {
                        on.validate_for_query(dialect)?;
                    }
                    validate_labels(source.labels(), dialect)?;
                    (alias.clone(), *kind)
                }
            };
            validate_identifier(&alias, "join alias")?;
            if aliases
                .iter()
                .any(|previous| same_identifier(previous, &alias, dialect))
            {
                return Err(Error::Custom(format!(
                    "duplicate derived table alias {alias:?}"
                )));
            }
            aliases.push(alias);
            if dialect == Dialect::Mysql && kind == JoinType::Full {
                return Err(Error::Custom(
                    "MySQL does not support FULL OUTER JOIN".into(),
                ));
            }
        }
        if let Some(items) = items {
            validate_labels(
                Some(items.iter().map(|(alias, _)| alias.clone()).collect()),
                dialect,
            )?;
            for (_, expression) in items {
                expression.validate_for_query(dialect)?;
            }
        }
        for predicate in [&self.filter, &self.having].into_iter().flatten() {
            predicate.expression().validate_for_query(dialect)?;
        }
        for expression in self
            .groups
            .iter()
            .chain(self.orders.iter().map(|o| &o.expr))
        {
            expression.validate_for_query(dialect)?;
        }

        let mut params = Vec::new();
        let projection = match items {
            Some(items) => render_named_projection(items, dialect, &mut params),
            None => format!("{}.*", dialect.quote_identifier(&self.alias)),
        };
        let distinct = if self.distinct { "DISTINCT " } else { "" };
        let (source_sql, source_params) = self.source.render_operand(dialect)?;
        let source_sql = adjust_placeholder_indices(&source_sql, params.len(), dialect);
        let mut sql = format!(
            "SELECT {distinct}{projection} FROM ({source_sql}) AS {}",
            dialect.quote_identifier(&self.alias),
        );
        params.extend(source_params);

        for join in &self.joins {
            match join {
                DerivedJoin::Relation(join) => {
                    // The legacy renderer emits aliases verbatim. Quote only
                    // this cloned join so the original remains dialect-neutral.
                    let mut join = join.clone();
                    if let Some(alias) = &join.alias {
                        join.alias = Some(dialect.quote_identifier(alias));
                    }
                    sql.push_str(&join.build_with_dialect(dialect, &mut params, 0));
                }
                DerivedJoin::Query {
                    kind,
                    source,
                    alias,
                    on,
                } => {
                    let (join_sql, join_params) = source.render(dialect)?;
                    let join_sql = adjust_placeholder_indices(&join_sql, params.len(), dialect);
                    sql.push_str(&format!(
                        " {} ({join_sql}) AS {}",
                        kind.as_str(),
                        dialect.quote_identifier(alias),
                    ));
                    params.extend(join_params);
                    if *kind != JoinType::Cross {
                        sql.push_str(" ON ");
                        sql.push_str(&on.build_with_dialect(dialect, &mut params, 0));
                    }
                }
            }
        }
        if let Some(filter) = &self.filter {
            sql.push_str(" WHERE ");
            sql.push_str(
                &filter
                    .expression()
                    .build_with_dialect(dialect, &mut params, 0),
            );
        }
        if !self.groups.is_empty() {
            sql.push_str(" GROUP BY ");
            let groups = self
                .groups
                .iter()
                .map(|expression| expression.build_with_dialect(dialect, &mut params, 0))
                .collect::<Vec<_>>();
            sql.push_str(&groups.join(", "));
        }
        if let Some(having) = &self.having {
            sql.push_str(" HAVING ");
            sql.push_str(
                &having
                    .expression()
                    .build_with_dialect(dialect, &mut params, 0),
            );
        }
        if !self.orders.is_empty() {
            sql.push_str(" ORDER BY ");
            let orders = self
                .orders
                .iter()
                .map(|order| order.build(dialect, &mut params, 0))
                .collect::<Vec<_>>();
            sql.push_str(&orders.join(", "));
        }
        append_pagination(&mut sql, dialect, self.limit, self.offset);
        Ok((sql, params))
    }

    /// Execute on a connection or a caller-owned transaction reader, retaining
    /// the source query's row decoder.
    pub async fn all(&self, cx: &Cx, reader: &impl SelectExecutor) -> Outcome<Vec<T>, Error> {
        fetch_operand_rows(self, cx, reader).await
    }
}

impl DerivedSelect<Row> {
    /// Decode every row of a one-column derived result as a scalar value.
    pub async fn values<T: sqlmodel_core::row::FromValue>(
        &self,
        cx: &Cx,
        reader: &impl SelectExecutor,
    ) -> Outcome<Vec<T>, Error> {
        if self.projection_width() != Some(1) {
            return Outcome::Err(Error::Custom(
                "values() requires exactly one projected expression".into(),
            ));
        }
        self.all(cx, reader)
            .await
            .and_then(crate::select::decode_projected_values)
    }
}

impl<T: 'static> SetQuery for DerivedSelect<T> {
    type Output = T;

    fn requires_subquery_scope(&self, exists: bool) -> bool {
        if exists {
            self.distinct && self.offset.is_some()
        } else {
            self.limit.is_some() || self.offset.is_some()
        }
    }

    fn render_operand(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.build_with_dialect(dialect)
    }

    fn render_row_cap(
        &mut self,
        dialect: Dialect,
        cap: u64,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.limit = Some(Limit(self.limit.map_or(cap, |n| n.0.min(cap))));
        self.build_with_dialect(dialect)
    }

    fn decode_operand_row(&self, row: Row) -> sqlmodel_core::Result<T> {
        self.source.decode_operand_row(row)
    }

    fn projection_width(&self) -> Option<usize> {
        self.source.projection_width()
    }

    fn projection_labels(&self) -> Option<Vec<String>> {
        self.source.projection_labels()
    }
}

/// Named expressions selected from a [`DerivedSelect`], returned as rows.
/// Output labels must be nonempty and distinct in the selected dialect.
/// Outer clauses may be added after `project`; this query remains a
/// [`SetQuery`] for further derived tables, joins, CTEs, set operations and
/// `insert_into` statements.
pub struct ProjectedDerivedSelect<T: 'static> {
    select: DerivedSelect<T>,
    items: Vec<(String, Expr)>,
}

impl<T: 'static> Clone for ProjectedDerivedSelect<T> {
    fn clone(&self) -> Self {
        Self {
            select: self.select.clone(),
            items: self.items.clone(),
        }
    }
}

impl<T: 'static> ProjectedDerivedSelect<T> {
    /// Reference an output of the source relation, qualified by its alias.
    /// To address a newly projected label, first enter another `derived` scope.
    pub fn col(&self, name: impl Into<String>) -> Expr {
        self.select.col(name)
    }

    /// Append a named expression to the outer result.
    pub fn project(mut self, alias: impl Into<String>, expression: Expr) -> Self {
        self.items.push((alias.into(), expression));
        self
    }

    /// Join a table or legacy subquery in the outer SELECT.
    pub fn join(mut self, join: Join) -> Self {
        self.select = self.select.join(join);
        self
    }

    /// Join a typed query in the outer SELECT, retaining fallible rendering.
    pub fn join_query(
        mut self,
        kind: JoinType,
        source: impl SetQuery,
        alias: impl Into<String>,
        on: Expr,
    ) -> Self {
        self.select = self.select.join_query(kind, source, alias, on);
        self
    }

    /// Add an outer WHERE predicate. Repeated filters are joined with AND.
    pub fn filter(mut self, expression: Expr) -> Self {
        self.select = self.select.filter(expression);
        self
    }

    /// Add an outer WHERE predicate joined with OR.
    pub fn or_filter(mut self, expression: Expr) -> Self {
        self.select = self.select.or_filter(expression);
        self
    }

    /// Append a grouping expression in the outer SELECT.
    pub fn group_by(mut self, expression: Expr) -> Self {
        self.select = self.select.group_by(expression);
        self
    }

    /// Append several grouping expressions in their supplied order.
    pub fn group_by_many(mut self, expressions: impl IntoIterator<Item = Expr>) -> Self {
        self.select = self.select.group_by_many(expressions);
        self
    }

    /// Add an outer HAVING predicate. Repeated predicates are joined with AND.
    pub fn having(mut self, expression: Expr) -> Self {
        self.select = self.select.having(expression);
        self
    }

    /// Remove duplicate outer result rows.
    pub fn distinct(mut self) -> Self {
        self.select = self.select.distinct();
        self
    }

    /// Append an outer ordering expression.
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.select = self.select.order_by(order);
        self
    }

    /// Limit the outer result without changing the source's page.
    pub fn limit(mut self, limit: u64) -> Self {
        self.select = self.select.limit(limit);
        self
    }

    /// Skip rows in the outer result.
    pub fn offset(mut self, offset: u64) -> Self {
        self.select = self.select.offset(offset);
        self
    }

    /// Render projection bindings before source, join and outer-clause bindings.
    #[allow(clippy::result_large_err)]
    pub fn build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.select.build_projection(dialect, Some(&self.items))
    }

    /// Execute the named projection without model hydration.
    pub async fn all(&self, cx: &Cx, reader: &impl SelectExecutor) -> Outcome<Vec<Row>, Error> {
        match self.build_with_dialect(reader.select_dialect()) {
            Ok((sql, params)) => reader.select_rows(cx, &sql, &params).await,
            Err(error) => Outcome::Err(error),
        }
    }

    /// Decode a one-column projection as scalar values, including nullable types.
    pub async fn values<V: sqlmodel_core::row::FromValue>(
        &self,
        cx: &Cx,
        reader: &impl SelectExecutor,
    ) -> Outcome<Vec<V>, Error> {
        if self.items.len() != 1 {
            return Outcome::Err(Error::Custom(
                "values() requires exactly one projected expression".into(),
            ));
        }
        self.all(cx, reader)
            .await
            .and_then(crate::select::decode_projected_values)
    }
}

impl<T: 'static> SetQuery for ProjectedDerivedSelect<T> {
    type Output = Row;

    fn requires_subquery_scope(&self, exists: bool) -> bool {
        self.select.requires_subquery_scope(exists)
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
        self.build_with_dialect(dialect)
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

struct PairJoinSource<Q> {
    source: Arc<Q>,
    marker: Option<String>,
}

impl<Q: SetQuery> DerivedJoinSource for PairJoinSource<Q> {
    fn render(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let (sql, params) = self.source.render_operand(dialect)?;
        if let Some(marker) = &self.marker {
            Ok((
                format!(
                    "SELECT matched_rows.*, 1 AS {} FROM ({sql}) AS matched_rows",
                    dialect.quote_identifier(marker)
                ),
                params,
            ))
        } else {
            Ok((sql, params))
        }
    }

    fn labels(&self) -> Option<Vec<String>> {
        self.source.projection_labels()
    }
}

/// A joined result with independent left and right row decoders. Its SQL
/// aliases remain available to outer filters and ordering. As a set operand
/// its output labels are `left_0`, `left_1`, …, `right_0`, `right_1`, …
/// in each source's projection order, plus `right_present` for left joins.
pub struct JoinedSelect<L: 'static, O: 'static> {
    query: ProjectedDerivedSelect<L>,
    decode: Box<dyn Fn(Row) -> sqlmodel_core::Result<O> + Send + Sync>,
}

impl<L: 'static, O: 'static> JoinedSelect<L, O> {
    /// Filter the joined rows. A predicate on a right column in a left join
    /// belongs in `on` when unmatched left rows should survive.
    pub fn filter(mut self, predicate: Expr) -> Self {
        self.query = self.query.filter(predicate);
        self
    }

    /// Order joined pairs using either table alias.
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.query = self.query.order_by(order);
        self
    }

    /// Limit the joined result after matching rows.
    pub fn limit(mut self, n: u64) -> Self {
        self.query = self.query.limit(n);
        self
    }

    /// Skip rows of the joined result.
    pub fn offset(mut self, n: u64) -> Self {
        self.query = self.query.offset(n);
        self
    }

    /// Render for the chosen backend.
    #[allow(clippy::result_large_err)]
    pub fn build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.query.build_with_dialect(dialect)
    }

    /// Execute the join and decode each pair using the two source decoders.
    pub async fn all(&self, cx: &Cx, reader: &impl SelectExecutor) -> Outcome<Vec<O>, Error> {
        fetch_operand_rows(self, cx, reader).await
    }
}

impl<L: 'static, O: 'static> SetQuery for JoinedSelect<L, O> {
    type Output = O;

    fn render_operand(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.build_with_dialect(dialect)
    }

    fn render_row_cap(
        &mut self,
        dialect: Dialect,
        cap: u64,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.query.render_row_cap(dialect, cap)
    }

    fn decode_operand_row(&self, row: Row) -> sqlmodel_core::Result<O> {
        (self.decode)(row)
    }

    fn projection_width(&self) -> Option<usize> {
        self.query.projection_width()
    }
    fn projection_labels(&self) -> Option<Vec<String>> {
        self.query.projection_labels()
    }
}

fn same_identifier(left: &str, right: &str, dialect: Dialect) -> bool {
    if dialect == Dialect::Postgres {
        left == right
    } else {
        left.eq_ignore_ascii_case(right)
    }
}

#[allow(clippy::result_large_err)]
fn validate_identifier(identifier: &str, kind: &str) -> sqlmodel_core::Result<()> {
    if identifier.is_empty() || identifier.contains('\0') {
        return Err(Error::Custom(format!(
            "derived {kind} must be nonempty and contain no NUL"
        )));
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn validate_labels(labels: Option<Vec<String>>, dialect: Dialect) -> sqlmodel_core::Result<()> {
    if let Some(labels) = labels {
        for (index, label) in labels.iter().enumerate() {
            validate_identifier(label, "column alias")?;
            if labels[..index]
                .iter()
                .any(|previous| same_identifier(previous, label, dialect))
            {
                return Err(Error::Custom(format!(
                    "derived source has duplicate output column {label:?}; give its expressions distinct aliases"
                )));
            }
        }
    }
    Ok(())
}

// An unaliased physical table exposes its final identifier in the outer scope.
// Work on the renderer's quoted form so literal dots and doubled quotes inside
// a prequoted identifier are not mistaken for qualification separators.
fn unaliased_relation_name(table: &str, dialect: Dialect) -> String {
    let rendered = dialect.quote_table(table);
    let mut chars = rendered.chars().peekable();
    let mut quote = None;
    let mut name = String::new();
    while let Some(character) = chars.next() {
        if let Some(delimiter) = quote {
            if character == delimiter {
                if chars.peek() == Some(&delimiter) {
                    name.push(delimiter);
                    let _ = chars.next();
                } else {
                    quote = None;
                }
            } else {
                name.push(character);
            }
        } else {
            match character {
                '"' | '`' => quote = Some(character),
                '.' => name.clear(),
                whitespace if whitespace.is_ascii_whitespace() => {}
                _ => name.push(character),
            }
        }
    }
    name
}
