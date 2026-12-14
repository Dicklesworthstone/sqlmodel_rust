//! Set operations for combining query results.
//!
//! Provides UNION, UNION ALL, INTERSECT, INTERSECT ALL, EXCEPT, and EXCEPT ALL
//! operations for combining multiple SELECT queries.
//!
//! # Example
//!
//! ```ignore
//! use sqlmodel::prelude::*;
//!
//! // UNION - removes duplicates
//! let admins = select!(User).filter(Expr::col("role").eq("admin"));
//! let managers = select!(User).filter(Expr::col("role").eq("manager"));
//! let query = admins.union(managers);
//!
//! // UNION ALL - keeps duplicates
//! let query = query1.union_all(query2).union_all(query3);
//!
//! // With ORDER BY on final result
//! let query = select!(User)
//!     .filter(Expr::col("active").eq(true))
//!     .union(select!(User).filter(Expr::col("premium").eq(true)))
//!     .order_by(Expr::col("name").asc());
//! ```

use crate::clause::{Limit, Offset, OrderBy, append_pagination};
use crate::cte::{CteDefinition, TypedCte, WithQuery};
use crate::derived::DerivedSelect;
use crate::expr::{Dialect, adjust_placeholder_indices};
use crate::select::SelectExecutor;
use asupersync::{Cx, Outcome};
use sqlmodel_core::{Row, Value};
use std::sync::Arc;

/// Type of set operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOpType {
    /// UNION - combines results, removes duplicates
    Union,
    /// UNION ALL - combines results, keeps duplicates
    UnionAll,
    /// INTERSECT - returns common rows, removes duplicates
    Intersect,
    /// INTERSECT ALL - returns common rows, keeps duplicates
    IntersectAll,
    /// EXCEPT - returns rows in first query not in second, removes duplicates
    Except,
    /// EXCEPT ALL - returns rows in first query not in second, keeps duplicates
    ExceptAll,
}

impl SetOpType {
    /// Get the SQL keyword for this set operation.
    pub const fn as_sql(&self) -> &'static str {
        match self {
            SetOpType::Union => "UNION",
            SetOpType::UnionAll => "UNION ALL",
            SetOpType::Intersect => "INTERSECT",
            SetOpType::IntersectAll => "INTERSECT ALL",
            SetOpType::Except => "EXCEPT",
            SetOpType::ExceptAll => "EXCEPT ALL",
        }
    }

    /// PostgreSQL and MySQL bind INTERSECT more tightly than UNION and EXCEPT.
    const fn precedence(self) -> u8 {
        match self {
            Self::Intersect | Self::IntersectAll => 2,
            _ => 1,
        }
    }
}

/// A set operation combining multiple queries.
///
/// Operations apply to the accumulated result in method-call order. For example,
/// `a.union(b).intersect(c)` means `(a UNION b) INTERSECT c` in every dialect.
#[derive(Debug, Clone)]
pub struct SetOperation {
    /// The queries to combine (in order)
    queries: Vec<(String, Vec<Value>)>,
    /// The type of set operation between consecutive queries
    op_types: Vec<SetOpType>,
    /// Optional ORDER BY on the final result
    order_by: Vec<OrderBy>,
    /// Optional LIMIT on the final result
    limit: Option<u64>,
    /// Optional OFFSET on the final result
    offset: Option<u64>,
}

impl SetOperation {
    /// Create a new set operation from a single query.
    ///
    /// Every query must use the requested output dialect and number its own
    /// parameters starting at one. The builder rebases numbered placeholders
    /// when combining queries, so independently built SELECTs can be composed.
    pub fn new(query_sql: impl Into<String>, params: Vec<Value>) -> Self {
        Self {
            queries: vec![(query_sql.into(), params)],
            op_types: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    /// Add a UNION operation with another query.
    pub fn union(self, query_sql: impl Into<String>, params: Vec<Value>) -> Self {
        self.add_op(SetOpType::Union, query_sql, params)
    }

    /// Add a UNION ALL operation with another query.
    pub fn union_all(self, query_sql: impl Into<String>, params: Vec<Value>) -> Self {
        self.add_op(SetOpType::UnionAll, query_sql, params)
    }

    /// Add an INTERSECT operation with another query.
    pub fn intersect(self, query_sql: impl Into<String>, params: Vec<Value>) -> Self {
        self.add_op(SetOpType::Intersect, query_sql, params)
    }

    /// Add an INTERSECT ALL operation with another query.
    pub fn intersect_all(self, query_sql: impl Into<String>, params: Vec<Value>) -> Self {
        self.add_op(SetOpType::IntersectAll, query_sql, params)
    }

    /// Add an EXCEPT operation with another query.
    pub fn except(self, query_sql: impl Into<String>, params: Vec<Value>) -> Self {
        self.add_op(SetOpType::Except, query_sql, params)
    }

    /// Add an EXCEPT ALL operation with another query.
    pub fn except_all(self, query_sql: impl Into<String>, params: Vec<Value>) -> Self {
        self.add_op(SetOpType::ExceptAll, query_sql, params)
    }

    fn add_op(mut self, op: SetOpType, query_sql: impl Into<String>, params: Vec<Value>) -> Self {
        self.op_types.push(op);
        self.queries.push((query_sql.into(), params));
        self
    }

    /// Add ORDER BY to the final result.
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.order_by.push(order);
        self
    }

    /// Add multiple ORDER BY clauses.
    pub fn order_by_many(mut self, orders: Vec<OrderBy>) -> Self {
        self.order_by.extend(orders);
        self
    }

    /// Set LIMIT on the final result.
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Set OFFSET on the final result.
    pub fn offset(mut self, offset: u64) -> Self {
        self.offset = Some(offset);
        self
    }

    /// Build the SQL query with default dialect (PostgreSQL).
    pub fn build(&self) -> (String, Vec<Value>) {
        self.build_with_dialect(Dialect::Postgres)
    }

    /// Build the SQL query with a specific dialect.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        // A higher-precedence operation must apply to the entire accumulated
        // result. Every grouping starts at the beginning, so open them once
        // and close each before its operator instead of repeatedly copying SQL.
        let grouped_prefixes = if dialect == Dialect::Sqlite {
            // SQLite's compound operators already associate left to right.
            0
        } else {
            self.op_types
                .windows(2)
                .filter(|ops| ops[0].precedence() < ops[1].precedence())
                .count()
        };
        let mut sql = "(".repeat(grouped_prefixes);
        let mut params = Vec::new();

        // Build each query with set operations between them
        for (i, (query_sql, query_params)) in self.queries.iter().enumerate() {
            if i > 0 {
                // Add the set operation before this query
                let op = &self.op_types[i - 1];
                if i > 1
                    && dialect != Dialect::Sqlite
                    && self.op_types[i - 2].precedence() < op.precedence()
                {
                    sql.push(')');
                }
                sql.push(' ');
                sql.push_str(op.as_sql());
                sql.push(' ');
            }

            // SQLite compound SELECT operands cannot be parenthesized directly.
            // A derived table also preserves each operand's local ORDER/LIMIT.
            if dialect == Dialect::Sqlite {
                sql.push_str("SELECT * FROM (");
            } else {
                sql.push('(');
            }
            sql.push_str(&adjust_placeholder_indices(
                query_sql,
                params.len(),
                dialect,
            ));
            sql.push(')');

            params.extend(query_params.clone());
        }

        // ORDER BY on final result
        if !self.order_by.is_empty() {
            // Compound ORDER BY is restricted to result columns on SQLite and
            // PostgreSQL. Sort the completed result so expressions (including
            // MySQL's NULL-order emulation) can use their own bound parameters.
            let expression_order = self.order_by.iter().any(|order| {
                let output_reference = match &order.expr {
                    crate::Expr::Column { table: None, .. } => true,
                    crate::Expr::Raw(sql) => {
                        let ordinal = sql.trim();
                        ordinal.bytes().all(|byte| byte.is_ascii_digit())
                            && ordinal.parse::<usize>().is_ok_and(|n| n > 0)
                    }
                    _ => false,
                };
                let mysql_null_rank = dialect == Dialect::Mysql
                    && matches!(
                        (order.direction, order.nulls),
                        (
                            crate::clause::OrderDirection::Asc,
                            Some(crate::clause::NullsOrder::Last)
                        ) | (
                            crate::clause::OrderDirection::Desc,
                            Some(crate::clause::NullsOrder::First)
                        )
                    );
                !output_reference || mysql_null_rank
            });
            if expression_order {
                sql = format!("SELECT * FROM ({sql}) AS compound_rows");
            }
            sql.push_str(" ORDER BY ");
            let order_strs: Vec<String> = self
                .order_by
                .iter()
                .map(|o| o.build(dialect, &mut params, 0))
                .collect();
            sql.push_str(&order_strs.join(", "));
        }

        append_pagination(
            &mut sql,
            dialect,
            self.limit.map(Limit),
            self.offset.map(Offset),
        );

        (sql, params)
    }
}

/// A SELECT that can participate in a typed SQL set operation.
///
/// Full model queries combine with queries for the same model. Named projections can
/// combine across models and return rows labeled by the first projection. Model
/// operands with eager includes require an explicit projection of the relationship
/// columns. All operands render for the executor's dialect at execution time.
/// SQLite returns an error for INTERSECT ALL and EXCEPT ALL.
///
/// ```ignore
/// use sqlmodel::prelude::*;
/// let users = select!(User).filter(Expr::col("role").eq("admin"))
///     .union(select!(User).filter(Expr::col("on_call").eq(true)))
///     .order_by(Expr::col("id").asc())
///     .all(cx, &reader).await?;
/// ```
pub trait SetQuery: Send + Sync + 'static {
    /// Value returned for each result row.
    type Output: 'static;

    #[doc(hidden)]
    #[allow(clippy::result_large_err)]
    fn render_operand(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)>;

    #[doc(hidden)]
    #[allow(clippy::result_large_err)]
    fn decode_operand_row(&self, row: Row) -> sqlmodel_core::Result<Self::Output>;

    #[doc(hidden)]
    fn projection_width(&self) -> Option<usize> {
        None
    }

    /// Whether this query's own SELECT scope has a row-lock clause. A derived
    /// table or CTE creates another scope and leaves its source locks inside it.
    #[doc(hidden)]
    fn locks_rows_in_scope(&self) -> bool {
        false
    }

    /// Whether a predicate needs a separate result scope to preserve this
    /// query's cardinality. Custom and compound operands default to isolation.
    #[doc(hidden)]
    fn requires_subquery_scope(&self, _exists: bool) -> bool {
        true
    }

    /// Known output labels, used to validate references to a derived table.
    /// Custom operands with an unknown result shape may leave this unspecified.
    #[doc(hidden)]
    fn projection_labels(&self) -> Option<Vec<String>> {
        None
    }

    /// Render a limit on this result, retaining any tighter application limit.
    /// Built-in query types apply the cap in their own ORDER BY scope. The
    /// default keeps a custom operand intact inside a derived table.
    #[doc(hidden)]
    #[allow(clippy::result_large_err)]
    fn render_row_cap(
        &mut self,
        dialect: Dialect,
        cap: u64,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let (sql, params) = self.render_operand(dialect)?;
        Ok((
            format!("SELECT * FROM ({sql}) AS limited_rows LIMIT {cap}"),
            params,
        ))
    }

    /// Return the first row of the completed result using its original decoder.
    fn first(
        mut self,
        cx: &Cx,
        reader: &(impl SelectExecutor + Sync),
    ) -> impl std::future::Future<Output = Outcome<Option<Self::Output>, sqlmodel_core::Error>> + Send
    where
        Self: Sized,
    {
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let (sql, params) = match self.render_row_cap(reader.select_dialect(), 1) {
                Ok(query) => query,
                Err(error) => return Outcome::Err(error),
            };
            reader.select_row(cx, &sql, &params).await.and_then(|row| {
                match row.map(|row| self.decode_operand_row(row)).transpose() {
                    Ok(value) => Outcome::Ok(value),
                    Err(error) => Outcome::Err(error),
                }
            })
        }
    }

    /// Return zero or one decoded row. Two matching rows are an error.
    fn one_or_none(
        mut self,
        cx: &Cx,
        reader: &(impl SelectExecutor + Sync),
    ) -> impl std::future::Future<Output = Outcome<Option<Self::Output>, sqlmodel_core::Error>> + Send
    where
        Self: Sized,
    {
        async move {
            if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                return Outcome::Cancelled(reason);
            }
            let (sql, params) = match self.render_row_cap(reader.select_dialect(), 2) {
                Ok(query) => query,
                Err(error) => return Outcome::Err(error),
            };
            reader
                .select_rows(cx, &sql, &params)
                .await
                .and_then(|mut rows| match rows.len() {
                    0 => Outcome::Ok(None),
                    1 => match self.decode_operand_row(rows.pop().expect("one result row")) {
                        Ok(value) => Outcome::Ok(Some(value)),
                        Err(error) => Outcome::Err(error),
                    },
                    n => Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "Expected zero or one row, found {n}"
                    ))),
                })
        }
    }

    /// Return exactly one decoded row. Empty or multiple results are errors.
    fn one(
        self,
        cx: &Cx,
        reader: &(impl SelectExecutor + Sync),
    ) -> impl std::future::Future<Output = Outcome<Self::Output, sqlmodel_core::Error>> + Send
    where
        Self: Sized,
    {
        async move {
            self.one_or_none(cx, reader)
                .await
                .and_then(|row| match row {
                    Some(value) => Outcome::Ok(value),
                    None => Outcome::Err(sqlmodel_core::Error::Custom(
                        "Expected one row, found none".into(),
                    )),
                })
        }
    }

    /// Count this result on the server, including its LIMIT and OFFSET.
    fn count_page(
        &self,
        cx: &Cx,
        reader: &(impl SelectExecutor + Sync),
    ) -> impl std::future::Future<Output = Outcome<u64, sqlmodel_core::Error>> + Send
    where
        Self: Sized,
    {
        query_cardinality::<Self, u64>(self, cx, reader, false)
    }

    /// Check whether the completed query returns a row, including pagination.
    fn exists(
        &self,
        cx: &Cx,
        reader: &(impl SelectExecutor + Sync),
    ) -> impl std::future::Future<Output = Outcome<bool, sqlmodel_core::Error>> + Send
    where
        Self: Sized,
    {
        query_cardinality::<Self, bool>(self, cx, reader, true)
    }

    /// Embed a one-column query as a scalar expression in a projection,
    /// predicate or UPDATE assignment. An empty result is SQL NULL. Use an
    /// aggregate, a unique filter or an ordered LIMIT 1 to ensure one row.
    /// The enclosing statement supplies the dialect and parameter offsets.
    ///
    /// ```ignore
    /// let highest = select!(Score).project("points", Expr::col("points").max())
    ///     .into_scalar();
    /// let leaders = select!(Score).filter(Expr::col("points").eq(highest));
    /// ```
    fn into_scalar(self) -> crate::Expr
    where
        Self: Sized,
    {
        crate::Expr::SetScalar(crate::subquery::SetSubquery::new(self))
    }

    /// Test whether this completed result has rows, retaining its grouping,
    /// DISTINCT, set operations, LIMIT and OFFSET inside the expression.
    /// MariaDB cannot resolve outer references inside a derived table. Keep
    /// correlated predicates on a plain projection when targeting that engine.
    fn into_exists(self) -> crate::Expr
    where
        Self: Sized,
    {
        crate::Expr::SetExists {
            subquery: crate::subquery::SetSubquery::new(self),
            negated: false,
        }
    }

    /// Test whether the completed result has no rows.
    fn into_not_exists(self) -> crate::Expr
    where
        Self: Sized,
    {
        crate::Expr::SetExists {
            subquery: crate::subquery::SetSubquery::new(self),
            negated: true,
        }
    }

    /// Select from this query in a new SQL scope, retaining its row decoder.
    ///
    /// This makes window results, grouped projections, compound queries and
    /// recursive CTEs available to outer filters, joins and aggregations. The
    /// source keeps its own ordering and pagination. Use `Expr::qualified`
    /// with the alias to address the source's output columns.
    ///
    /// ```ignore
    /// let ranked = select!(Score)
    ///     .project("team", Expr::col("team_id"))
    ///     .project("rank", Expr::row_number().over()
    ///         .partition_by(Expr::col("team_id"))
    ///         .order_by(Expr::col("points").desc()).build());
    /// let winners = ranked.derived("ranked")
    ///     .filter(Expr::qualified("ranked", "rank").eq(1_i64))
    ///     .all(cx, &reader).await?;
    /// ```
    fn derived(self, alias: impl Into<String>) -> DerivedSelect<Self::Output>
    where
        Self: Sized,
    {
        DerivedSelect::new(self, alias)
    }

    /// Insert this projection directly into another model's table.
    ///
    /// ```ignore
    /// let count = select!(User).filter(Expr::col("active").eq(true))
    ///     .project("name", Expr::col("name"))
    ///     .insert_into::<DirectoryEntry>(&["display_name"])
    ///     .execute(cx, &conn).await?;
    /// ```
    fn insert_into<M: sqlmodel_core::Model>(self, columns: &[&str]) -> crate::InsertSelect<M, Self>
    where
        Self: Sized + SetQuery<Output = Row>,
    {
        crate::InsertSelect::new(columns, self)
    }

    /// Give this query a name for use in a WITH clause.
    fn cte(self, name: impl Into<String>) -> TypedCte<Self::Output>
    where
        Self: Sized,
    {
        TypedCte::new(name, self)
    }

    /// Attach a raw or typed CTE to this SELECT. Attach dependencies first.
    fn with_cte(self, definition: impl CteDefinition + 'static) -> CompoundSelect<Self::Output>
    where
        Self: Sized,
    {
        self.into_compound().with_cte(definition)
    }

    /// Start a compound SELECT with this operand.
    fn into_compound(self) -> CompoundSelect<Self::Output>
    where
        Self: Sized,
    {
        CompoundSelect::from_operand(self)
    }

    /// Apply a SQL set operator to this result and another query.
    fn combine(
        self,
        op: SetOpType,
        other: impl SetQuery<Output = Self::Output>,
    ) -> CompoundSelect<Self::Output>
    where
        Self: Sized,
    {
        let mut query = self.into_compound();
        query.rest.push((op, Arc::new(other)));
        query
    }

    /// Combine the distinct rows of both queries.
    fn union(self, other: impl SetQuery<Output = Self::Output>) -> CompoundSelect<Self::Output>
    where
        Self: Sized,
    {
        self.combine(SetOpType::Union, other)
    }

    /// Keep every row from both queries.
    fn union_all(self, other: impl SetQuery<Output = Self::Output>) -> CompoundSelect<Self::Output>
    where
        Self: Sized,
    {
        self.combine(SetOpType::UnionAll, other)
    }

    /// Return the distinct rows shared by both queries.
    fn intersect(self, other: impl SetQuery<Output = Self::Output>) -> CompoundSelect<Self::Output>
    where
        Self: Sized,
    {
        self.combine(SetOpType::Intersect, other)
    }

    /// Keep shared rows with their minimum multiplicity.
    fn intersect_all(
        self,
        other: impl SetQuery<Output = Self::Output>,
    ) -> CompoundSelect<Self::Output>
    where
        Self: Sized,
    {
        self.combine(SetOpType::IntersectAll, other)
    }

    /// Return distinct rows absent from the other query.
    fn except(self, other: impl SetQuery<Output = Self::Output>) -> CompoundSelect<Self::Output>
    where
        Self: Sized,
    {
        self.combine(SetOpType::Except, other)
    }

    /// Subtract row multiplicities.
    fn except_all(self, other: impl SetQuery<Output = Self::Output>) -> CompoundSelect<Self::Output>
    where
        Self: Sized,
    {
        self.combine(SetOpType::ExceptAll, other)
    }
}

// Both terminals need the completed result below an independent SELECT scope:
// SQLite otherwise discards DISTINCT while applying OFFSET inside EXISTS.
async fn query_cardinality<Q: SetQuery, V: sqlmodel_core::row::FromValue + Default>(
    query: &Q,
    cx: &Cx,
    reader: &(impl SelectExecutor + Sync),
    exists: bool,
) -> Outcome<V, sqlmodel_core::Error> {
    if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
        return Outcome::Cancelled(reason);
    }
    let dialect = reader.select_dialect();
    let (sql, params) = match query.render_operand(dialect) {
        Ok(statement) => statement,
        Err(error) => return Outcome::Err(error),
    };
    let projection = if exists { "1" } else { "COUNT(*)" };
    let mut sql = if dialect == Dialect::Mysql
        && let Some(width) = query.projection_width()
        && width > 0
    {
        // MySQL requires unique column names for derived tables. A CTE column
        // list supplies internal names even for valid duplicate output labels.
        let labels = (0..width)
            .map(|i| format!("c{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "WITH cardinality_rows ({labels}) AS ({sql}) SELECT {projection} FROM cardinality_rows"
        )
    } else {
        format!("SELECT {projection} FROM ({sql}) AS cardinality_rows")
    };
    if exists {
        sql = format!("SELECT EXISTS ({sql})");
    }
    reader
        .select_row(cx, &sql, &params)
        .await
        .and_then(|row| match row {
            Some(row) => match row.get_as::<V>(0) {
                Ok(value) => Outcome::Ok(value),
                Err(error) => Outcome::Err(error),
            },
            None => Outcome::Ok(V::default()),
        })
}

/// Execute an operand and decode each result row while the read is active.
pub(crate) async fn fetch_operand_rows<Q: SetQuery>(
    query: &Q,
    cx: &Cx,
    reader: &impl SelectExecutor,
) -> Outcome<Vec<Q::Output>, sqlmodel_core::Error> {
    if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
        return Outcome::Cancelled(reason);
    }
    let (sql, params) = match query.render_operand(reader.select_dialect()) {
        Ok(statement) => statement,
        Err(error) => return Outcome::Err(error),
    };
    reader
        .select_rows(cx, &sql, &params)
        .await
        .and_then(|rows| {
            let mut output = Vec::with_capacity(rows.len());
            let mut rows = rows.into_iter();
            loop {
                if let Some(reason) = sqlmodel_core::cancel_requested(cx) {
                    return Outcome::Cancelled(reason);
                }
                let Some(row) = rows.next() else {
                    return Outcome::Ok(output);
                };
                match query.decode_operand_row(row) {
                    Ok(value) => output.push(value),
                    Err(error) => return Outcome::Err(error),
                }
            }
        })
}

/// A dialect-independent compound SELECT. Operators accumulate from the left.
/// Combining an already ordered or paginated result keeps its clauses local
/// to that operand. A compound right operand always keeps its grouping.
pub struct CompoundSelect<T: 'static> {
    first: Arc<dyn SetQuery<Output = T>>,
    ctes: Vec<Arc<dyn CteDefinition>>,
    rest: Vec<(SetOpType, Arc<dyn SetQuery<Output = T>>)>,
    order_by: Vec<OrderBy>,
    limit: Option<u64>,
    offset: Option<u64>,
}

impl<T: 'static> Clone for CompoundSelect<T> {
    fn clone(&self) -> Self {
        Self {
            first: self.first.clone(),
            ctes: self.ctes.clone(),
            rest: self.rest.clone(),
            order_by: self.order_by.clone(),
            limit: self.limit,
            offset: self.offset,
        }
    }
}

impl<T: 'static> CompoundSelect<T> {
    fn from_operand(first: impl SetQuery<Output = T>) -> Self {
        Self {
            first: Arc::new(first),
            ctes: Vec::new(),
            rest: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    /// Attach a definition to the completed query in WITH-clause order.
    pub fn with_cte(mut self, definition: impl CteDefinition + 'static) -> Self {
        self.ctes.push(Arc::new(definition));
        self
    }

    /// Order the completed result using its output columns.
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.order_by.push(order);
        self
    }

    /// Limit the completed result.
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// Skip rows in the completed result.
    pub fn offset(mut self, offset: u64) -> Self {
        self.offset = Some(offset);
        self
    }

    /// Render each operand in the supplied dialect and combine their bindings.
    #[allow(clippy::result_large_err)]
    pub fn build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let (sql, params) = self.build_body(dialect)?;
        if self.ctes.is_empty() {
            return Ok((sql, params));
        }
        let mut with = WithQuery::new();
        for definition in &self.ctes {
            with = with.with_cte(definition.render_definition(dialect)?);
        }
        Ok(with
            .select_with_params(sql, params)
            .build_with_dialect(dialect))
    }

    #[allow(clippy::result_large_err)]
    fn build_body(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        if dialect == Dialect::Postgres
            && !self.rest.is_empty()
            && (self.first.locks_rows_in_scope()
                || self
                    .rest
                    .iter()
                    .any(|(_, query)| query.locks_rows_in_scope()))
        {
            return Err(sqlmodel_core::Error::Custom(
                "PostgreSQL set-operation operands cannot have row-lock clauses; place the locking SELECT inside a derived table or CTE".into(),
            ));
        }
        for order in &self.order_by {
            order.expr.validate_for_query(dialect)?;
        }
        let (sql, params) = self.first.render_operand(dialect)?;
        if self.rest.is_empty()
            && self.order_by.is_empty()
            && self.limit.is_none()
            && self.offset.is_none()
        {
            return Ok((sql, params));
        }
        let mut compound = SetOperation::new(sql, params);
        let width = self.first.projection_width();
        for (op, rhs) in &self.rest {
            if dialect == Dialect::Sqlite
                && matches!(op, SetOpType::IntersectAll | SetOpType::ExceptAll)
            {
                return Err(sqlmodel_core::Error::Custom(format!(
                    "SQLite does not support {}",
                    op.as_sql()
                )));
            }
            if let (Some(left), Some(right)) = (width, rhs.projection_width())
                && left != right
            {
                return Err(sqlmodel_core::Error::Custom(format!(
                    "{} requires matching projection widths, got {left} and {right}",
                    op.as_sql()
                )));
            }
            let (sql, params) = rhs.render_operand(dialect)?;
            compound = compound.add_op(*op, sql, params);
        }
        compound.order_by.clone_from(&self.order_by);
        compound.limit = self.limit;
        compound.offset = self.offset;
        Ok(compound.build_with_dialect(dialect))
    }

    /// Execute on a connection or transaction reader and decode the result.
    pub async fn all(
        &self,
        cx: &Cx,
        reader: &impl SelectExecutor,
    ) -> Outcome<Vec<T>, sqlmodel_core::Error> {
        fetch_operand_rows(self, cx, reader).await
    }
}

impl CompoundSelect<Row> {
    /// Decode a single projected column from every result row.
    pub async fn values<T: sqlmodel_core::row::FromValue>(
        &self,
        cx: &Cx,
        reader: &impl SelectExecutor,
    ) -> Outcome<Vec<T>, sqlmodel_core::Error> {
        if self.projection_width() != Some(1) {
            return Outcome::Err(sqlmodel_core::Error::Custom(
                "values() requires exactly one projected expression".to_string(),
            ));
        }
        self.all(cx, reader)
            .await
            .and_then(crate::select::decode_projected_values)
    }
}

impl<T: 'static> SetQuery for CompoundSelect<T> {
    type Output = T;

    fn locks_rows_in_scope(&self) -> bool {
        self.rest.is_empty() && self.first.locks_rows_in_scope()
    }

    fn render_operand(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.build_with_dialect(dialect)
    }

    fn render_row_cap(
        &mut self,
        dialect: Dialect,
        cap: u64,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.limit = Some(cap.min(self.limit.unwrap_or(cap)));
        self.build_with_dialect(dialect)
    }

    fn decode_operand_row(&self, row: Row) -> sqlmodel_core::Result<T> {
        self.first.decode_operand_row(row)
    }

    fn projection_width(&self) -> Option<usize> {
        self.first.projection_width()
    }

    fn projection_labels(&self) -> Option<Vec<String>> {
        self.first.projection_labels()
    }

    fn with_cte(self, definition: impl CteDefinition + 'static) -> Self {
        CompoundSelect::with_cte(self, definition)
    }

    fn into_compound(self) -> Self {
        if self.limit.is_some() || self.offset.is_some() || !self.order_by.is_empty() {
            // A new operator follows the previous result's ORDER BY / page.
            // Keep those clauses on that operand and start a fresh result.
            Self::from_operand(self)
        } else {
            self
        }
    }
}

/// Create a UNION of multiple queries.
///
/// Returns `None` if the iterator is empty.
///
/// # Example
///
/// ```ignore
/// let query = union([
///     ("SELECT * FROM users WHERE role = 'admin'", vec![]),
///     ("SELECT * FROM users WHERE role = 'manager'", vec![]),
/// ]).expect("at least one query required");
/// ```
pub fn union<I, S>(queries: I) -> Option<SetOperation>
where
    I: IntoIterator<Item = (S, Vec<Value>)>,
    S: Into<String>,
{
    combine_queries(SetOpType::Union, queries)
}

/// Create a UNION ALL of multiple queries.
///
/// Returns `None` if the iterator is empty.
///
/// # Example
///
/// ```ignore
/// let query = union_all([
///     ("SELECT id FROM table1", vec![]),
///     ("SELECT id FROM table2", vec![]),
///     ("SELECT id FROM table3", vec![]),
/// ]).expect("at least one query required");
/// ```
pub fn union_all<I, S>(queries: I) -> Option<SetOperation>
where
    I: IntoIterator<Item = (S, Vec<Value>)>,
    S: Into<String>,
{
    combine_queries(SetOpType::UnionAll, queries)
}

/// Create an INTERSECT of multiple queries.
///
/// Returns `None` if the iterator is empty.
pub fn intersect<I, S>(queries: I) -> Option<SetOperation>
where
    I: IntoIterator<Item = (S, Vec<Value>)>,
    S: Into<String>,
{
    combine_queries(SetOpType::Intersect, queries)
}

/// Create an INTERSECT ALL of multiple queries.
///
/// Returns `None` if the iterator is empty.
pub fn intersect_all<I, S>(queries: I) -> Option<SetOperation>
where
    I: IntoIterator<Item = (S, Vec<Value>)>,
    S: Into<String>,
{
    combine_queries(SetOpType::IntersectAll, queries)
}

/// Create an EXCEPT of multiple queries.
///
/// Returns `None` if the iterator is empty.
pub fn except<I, S>(queries: I) -> Option<SetOperation>
where
    I: IntoIterator<Item = (S, Vec<Value>)>,
    S: Into<String>,
{
    combine_queries(SetOpType::Except, queries)
}

/// Create an EXCEPT ALL of multiple queries.
///
/// Returns `None` if the iterator is empty.
pub fn except_all<I, S>(queries: I) -> Option<SetOperation>
where
    I: IntoIterator<Item = (S, Vec<Value>)>,
    S: Into<String>,
{
    combine_queries(SetOpType::ExceptAll, queries)
}

fn combine_queries<I, S>(op: SetOpType, queries: I) -> Option<SetOperation>
where
    I: IntoIterator<Item = (S, Vec<Value>)>,
    S: Into<String>,
{
    let mut iter = queries.into_iter();

    // Get the first query, return None if empty
    let (first_sql, first_params) = iter.next()?;

    let mut result = SetOperation::new(first_sql, first_params);

    // Add remaining queries with the set operation
    for (sql, params) in iter {
        result = result.add_op(op, sql, params);
    }

    Some(result)
}

// ==================== Tests ====================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::Expr;
    use crate::{EagerLoader, Join, JoinType, Select};
    use sqlmodel_core::{Error, FieldInfo, InheritanceInfo, InheritanceStrategy, Model, SqlType};

    #[test]
    fn test_union_basic() {
        let query = SetOperation::new("SELECT * FROM users WHERE role = 'admin'", vec![])
            .union("SELECT * FROM users WHERE role = 'manager'", vec![]);

        let (sql, params) = query.build();
        assert_eq!(
            sql,
            "(SELECT * FROM users WHERE role = 'admin') UNION (SELECT * FROM users WHERE role = 'manager')"
        );
        assert!(params.is_empty());
    }

    #[test]
    fn test_union_all_basic() {
        let query = SetOperation::new("SELECT id FROM table1", vec![])
            .union_all("SELECT id FROM table2", vec![]);

        let (sql, _) = query.build();
        assert_eq!(
            sql,
            "(SELECT id FROM table1) UNION ALL (SELECT id FROM table2)"
        );
    }

    #[test]
    fn test_union_with_params() {
        let query = SetOperation::new(
            "SELECT * FROM users WHERE role = $1",
            vec![Value::Text("admin".to_string())],
        )
        .union(
            "SELECT * FROM users WHERE role = $1",
            vec![Value::Text("manager".to_string())],
        );

        let (sql, params) = query.build();
        assert_eq!(params.len(), 2);
        assert_eq!(params[0], Value::Text("admin".to_string()));
        assert_eq!(params[1], Value::Text("manager".to_string()));
        assert!(sql.contains("$1"));
        assert!(sql.contains("$2"));
    }

    #[test]
    fn test_union_function() {
        let query = union([
            ("SELECT * FROM admins", vec![]),
            ("SELECT * FROM managers", vec![]),
            ("SELECT * FROM employees", vec![]),
        ])
        .expect("non-empty iterator");

        let (sql, _) = query.build();
        assert!(sql.contains("UNION"));
        assert!(!sql.contains("UNION ALL"));
        assert!(sql.contains("admins"));
        assert!(sql.contains("managers"));
        assert!(sql.contains("employees"));
    }

    #[test]
    fn test_union_all_function() {
        let query = union_all([
            ("SELECT 1", vec![]),
            ("SELECT 2", vec![]),
            ("SELECT 3", vec![]),
        ])
        .expect("non-empty iterator");

        let (sql, _) = query.build();
        // Should have two UNION ALL operations
        assert_eq!(sql.matches("UNION ALL").count(), 2);
    }

    #[test]
    fn test_union_empty_returns_none() {
        let empty: Vec<(&str, Vec<Value>)> = vec![];
        assert!(union(empty).is_none());
    }

    #[test]
    fn test_union_with_order_by() {
        let query = SetOperation::new("SELECT name FROM users WHERE active = true", vec![])
            .union("SELECT name FROM users WHERE premium = true", vec![])
            .order_by(Expr::col("name").asc());

        let (sql, _) = query.build();
        assert!(sql.ends_with("ORDER BY \"name\" ASC"));
    }

    #[test]
    fn test_union_with_limit_offset() {
        let query = SetOperation::new("SELECT * FROM t1", vec![])
            .union("SELECT * FROM t2", vec![])
            .limit(10)
            .offset(5);

        let (sql, _) = query.build();
        assert!(sql.ends_with("LIMIT 10 OFFSET 5"));
    }

    #[test]
    fn test_intersect() {
        let query = SetOperation::new("SELECT id FROM users WHERE active = true", vec![])
            .intersect("SELECT id FROM users WHERE premium = true", vec![]);

        let (sql, _) = query.build();
        assert!(sql.contains("INTERSECT"));
        assert!(!sql.contains("INTERSECT ALL"));
    }

    #[test]
    fn test_intersect_all() {
        let query = intersect_all([("SELECT id FROM t1", vec![]), ("SELECT id FROM t2", vec![])])
            .expect("non-empty iterator");

        let (sql, _) = query.build();
        assert!(sql.contains("INTERSECT ALL"));
    }

    #[test]
    fn test_except() {
        let query = SetOperation::new("SELECT id FROM all_users", vec![])
            .except("SELECT id FROM banned_users", vec![]);

        let (sql, _) = query.build();
        assert!(sql.contains("EXCEPT"));
        assert!(!sql.contains("EXCEPT ALL"));
    }

    #[test]
    fn test_except_all() {
        let query = except_all([("SELECT id FROM t1", vec![]), ("SELECT id FROM t2", vec![])])
            .expect("non-empty iterator");

        let (sql, _) = query.build();
        assert!(sql.contains("EXCEPT ALL"));
    }

    #[test]
    fn test_chained_operations() {
        let query = SetOperation::new("SELECT id FROM t1", vec![])
            .union("SELECT id FROM t2", vec![])
            .union_all("SELECT id FROM t3", vec![]);

        let (sql, _) = query.build();
        // First should be UNION, second should be UNION ALL
        let union_pos = sql.find("UNION").unwrap();
        let union_all_pos = sql.find("UNION ALL").unwrap();
        assert!(union_pos < union_all_pos);
    }

    #[test]
    fn test_complex_query() {
        let query = SetOperation::new(
            "SELECT name, email FROM users WHERE role = $1",
            vec![Value::Text("admin".to_string())],
        )
        .union_all(
            "SELECT name, email FROM users WHERE department = $1",
            vec![Value::Text("engineering".to_string())],
        )
        .order_by(Expr::col("name").asc())
        .order_by(Expr::col("email").desc())
        .limit(100)
        .offset(0);

        let (sql, params) = query.build();

        assert!(sql.contains("UNION ALL"));
        assert!(sql.contains("ORDER BY"));
        assert!(sql.contains("LIMIT 100"));
        assert!(sql.contains("OFFSET 0"));
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_set_op_type_sql() {
        assert_eq!(SetOpType::Union.as_sql(), "UNION");
        assert_eq!(SetOpType::UnionAll.as_sql(), "UNION ALL");
        assert_eq!(SetOpType::Intersect.as_sql(), "INTERSECT");
        assert_eq!(SetOpType::IntersectAll.as_sql(), "INTERSECT ALL");
        assert_eq!(SetOpType::Except.as_sql(), "EXCEPT");
        assert_eq!(SetOpType::ExceptAll.as_sql(), "EXCEPT ALL");
    }

    #[test]
    fn compound_queries_rebase_independent_parameters() {
        for (dialect, marker) in [(Dialect::Postgres, "$"), (Dialect::Sqlite, "?")] {
            let query = SetOperation::new(
                format!("SELECT {marker}1 AS value WHERE {marker}2 > 0"),
                vec![Value::Int(10), Value::Int(1)],
            )
            .union_all(format!("SELECT {marker}1 AS value"), vec![Value::Int(20)])
            .except(format!("SELECT {marker}1 AS value"), vec![Value::Int(30)]);
            let (sql, params) = query.build_with_dialect(dialect);
            let operand = if dialect == Dialect::Sqlite {
                "SELECT * FROM "
            } else {
                ""
            };
            assert_eq!(
                sql,
                format!(
                    "{operand}(SELECT {marker}1 AS value WHERE {marker}2 > 0) UNION ALL {operand}(SELECT {marker}3 AS value) EXCEPT {operand}(SELECT {marker}4 AS value)"
                )
            );
            assert_eq!(
                params,
                vec![
                    Value::Int(10),
                    Value::Int(1),
                    Value::Int(20),
                    Value::Int(30)
                ]
            );
        }
    }

    #[test]
    fn sqlite_set_operands_preserve_local_pagination() {
        let (sql, params) = SetOperation::new(
            "SELECT value FROM first_values ORDER BY value LIMIT 1",
            vec![],
        )
        .union_all(
            "SELECT value FROM second_values ORDER BY value DESC LIMIT 2 OFFSET 1",
            vec![],
        )
        .order_by(Expr::col("value").asc())
        .limit(2)
        .build_with_dialect(Dialect::Sqlite);
        assert_eq!(
            sql,
            "SELECT * FROM (SELECT value FROM first_values ORDER BY value LIMIT 1) UNION ALL SELECT * FROM (SELECT value FROM second_values ORDER BY value DESC LIMIT 2 OFFSET 1) ORDER BY \"value\" ASC LIMIT 2"
        );
        assert!(params.is_empty());
    }

    #[test]
    fn compound_expression_sorting_preserves_bindings_and_null_order() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = SetOperation::new(
                format!("SELECT {} AS value", dialect.placeholder(1)),
                vec![Value::Int(10)],
            )
            .union_all("SELECT NULL AS value", vec![])
            .order_by(Expr::col("value").add(3).asc().nulls_last())
            .build_with_dialect(dialect);
            assert!(sql.starts_with("SELECT * FROM ("));
            assert!(sql.contains(") AS compound_rows ORDER BY "));
            if dialect == Dialect::Mysql {
                assert_eq!(params, [Value::Int(10), Value::Int(3), Value::Int(3)]);
                assert!(sql.ends_with("(`value` + ?) IS NULL ASC, `value` + ? ASC"));
            } else {
                assert_eq!(params, [Value::Int(10), Value::Int(3)]);
                assert!(sql.ends_with(&format!(
                    "\"value\" + {} ASC NULLS LAST",
                    dialect.placeholder(2)
                )));
            }
        }
    }

    #[test]
    fn compound_ordinal_sorts_do_not_require_unique_output_names() {
        let (sql, params) = SetOperation::new("SELECT 1 AS id, 2 AS id", vec![])
            .union_all("SELECT 3 AS id, 4 AS id", vec![])
            .order_by(Expr::raw("1").asc())
            .build_with_dialect(Dialect::Mysql);
        assert_eq!(
            sql,
            "(SELECT 1 AS id, 2 AS id) UNION ALL (SELECT 3 AS id, 4 AS id) ORDER BY 1 ASC"
        );
        assert!(params.is_empty());
    }

    #[test]
    fn mysql_set_parameters_remain_positional() {
        let (sql, params) = SetOperation::new("SELECT ? AS value", vec![Value::Int(10)])
            .union_all("SELECT ? AS value", vec![Value::Int(20)])
            .build_with_dialect(Dialect::Mysql);
        assert_eq!(sql, "(SELECT ? AS value) UNION ALL (SELECT ? AS value)");
        assert_eq!(params, vec![Value::Int(10), Value::Int(20)]);
    }

    #[test]
    fn set_offset_without_limit_uses_dialect_syntax() {
        for (dialect, suffix) in [
            (Dialect::Postgres, " OFFSET 1"),
            (Dialect::Sqlite, " LIMIT -1 OFFSET 1"),
            (Dialect::Mysql, " LIMIT 18446744073709551615 OFFSET 1"),
        ] {
            let (sql, params) = SetOperation::new("SELECT 10 AS value", vec![])
                .union_all("SELECT 20 AS value", vec![])
                .offset(1)
                .build_with_dialect(dialect);
            assert!(sql.ends_with(suffix));
            assert!(params.is_empty());
        }
    }

    #[test]
    fn mixed_set_operations_group_the_accumulated_result() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let marker = dialect.placeholder(1);
            let (sql, params) =
                SetOperation::new(format!("SELECT {marker} AS id"), vec![Value::Int(1)])
                    .union(format!("SELECT {marker} AS id"), vec![Value::Int(2)])
                    .intersect("SELECT id FROM eligible", vec![])
                    .except("SELECT id FROM blocked", vec![])
                    .intersect_all("SELECT id FROM permitted", vec![])
                    .build_with_dialect(dialect);
            assert_eq!(
                sql,
                format!(
                    "(((SELECT {} AS id) UNION (SELECT {} AS id)) INTERSECT (SELECT id FROM eligible) EXCEPT (SELECT id FROM blocked)) INTERSECT ALL (SELECT id FROM permitted)",
                    dialect.placeholder(1),
                    dialect.placeholder(2)
                )
            );
            assert_eq!(params, [Value::Int(1), Value::Int(2)]);
        }
    }

    #[test]
    fn mixed_compound_ordering_keeps_duplicate_names_and_global_page() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let (sql, _) = SetOperation::new("SELECT 1 AS id, 2 AS id", vec![])
                .union_all("SELECT 3 AS id, 4 AS id", vec![])
                .intersect("SELECT 3, 4", vec![])
                .order_by(Expr::raw("2").desc())
                .limit(1)
                .offset(0)
                .build_with_dialect(dialect);
            assert_eq!(
                sql,
                "((SELECT 1 AS id, 2 AS id) UNION ALL (SELECT 3 AS id, 4 AS id)) INTERSECT (SELECT 3, 4) ORDER BY 2 DESC LIMIT 1 OFFSET 0"
            );
        }
        let (sql, _) = SetOperation::new("SELECT 1 AS id", vec![])
            .union("SELECT 2 AS id", vec![])
            .intersect("SELECT 2 AS id", vec![])
            .build_with_dialect(Dialect::Sqlite);
        assert_eq!(
            sql,
            "SELECT * FROM (SELECT 1 AS id) UNION SELECT * FROM (SELECT 2 AS id) INTERSECT SELECT * FROM (SELECT 2 AS id)"
        );
    }

    #[derive(Debug, PartialEq, Eq)]
    struct DerivedPerson {
        id: i64,
        name: String,
    }

    impl Model for DerivedPerson {
        const TABLE_NAME: &'static str = "derived_people";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "display_name", SqlType::Text),
                FieldInfo::new("rendered", "rendered", SqlType::Text).computed(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.into()),
                ("display_name", self.name.clone().into()),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self {
                id: row.get_named("id")?,
                name: row.get_named("display_name")?,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.into()]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    struct DerivedStaff {
        person: DerivedPerson,
        department: String,
    }

    impl Model for DerivedStaff {
        const TABLE_NAME: &'static str = "derived_staff";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("department", "department", SqlType::Text),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.person.id.into()),
                ("department", self.department.clone().into()),
            ]
        }

        fn from_row(row: &Row) -> sqlmodel_core::Result<Self> {
            let id = row.get_named::<i64>("derived_staff__id")?;
            if id != row.get_named::<i64>("derived_people__id")? {
                return Err(Error::Custom("joined primary keys differ".into()));
            }
            Ok(Self {
                person: DerivedPerson {
                    id,
                    name: row.get_named("derived_people__display_name")?,
                },
                department: row.get_named("derived_staff__department")?,
            })
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.person.id.into()]
        }

        fn is_new(&self) -> bool {
            false
        }

        fn inheritance() -> InheritanceInfo {
            InheritanceInfo {
                strategy: InheritanceStrategy::Joined,
                parent: Some(DerivedPerson::TABLE_NAME),
                parent_fields_fn: Some(DerivedPerson::fields),
                discriminator_column: None,
                discriminator_value: None,
            }
        }
    }

    fn derived_id() -> crate::ProjectedSelect<DerivedPerson> {
        Select::<DerivedPerson>::new().project("id", Expr::col("id"))
    }

    fn assert_operand_error(query: &impl SetQuery, dialect: Dialect, message: &str) {
        let error = query.render_operand(dialect).unwrap_err();
        assert!(error.to_string().contains(message), "{dialect:?}: {error}");
    }

    #[test]
    fn typed_value_subqueries_rebase_every_scope_and_preserve_the_same_page() {
        let branch = |shift, minimum| {
            Select::<DerivedPerson>::new()
                .filter(Expr::col("id").ge(minimum))
                .project("key", Expr::col("id").add(shift))
                .project("name", Expr::col("display_name"))
        };
        let page = branch(10, 20)
            .union_all(branch(30, 40))
            .order_by(Expr::col("key").asc())
            .limit(2)
            .offset(1)
            .cte("key.page");
        let membership =
            Expr::tuple([Expr::col("id").add(5), Expr::col("display_name")]).not_in_set(page);
        let maximum = Select::<DerivedPerson>::new()
            .filter(Expr::col("id").gt(60))
            .project("point", Expr::col("id").add(50))
            .derived("scores")
            .project("best", Expr::qualified("scores", "point").max())
            .into_scalar();
        let expression = membership.and(Expr::col("id").lt(maximum)).and(
            Select::<DerivedPerson>::new()
                .filter(Expr::col("id").eq(70))
                .distinct()
                .offset(1)
                .project("name", Expr::col("display_name"))
                .into_not_exists(),
        );
        for dialect in [
            Dialect::Postgres,
            Dialect::Sqlite,
            Dialect::Mysql,
            Dialect::Sqlite,
        ] {
            for offset in [3, 0] {
                let mut params = vec![Value::Int(1)];
                let sql = expression
                    .try_build_with_dialect(dialect, &mut params, offset)
                    .unwrap();
                assert_eq!(params, [1, 5, 10, 20, 30, 40, 50, 60, 70].map(Value::Int));
                let q = |name| dialect.quote_identifier(name);
                let p = |index| dialect.placeholder(offset + index);
                assert!(
                    sql.starts_with(&format!(
                        "({} + {}, {}) NOT IN (",
                        q("id"),
                        p(2),
                        q("display_name")
                    )),
                    "{sql}"
                );
                assert!(
                    sql.contains(&format!("WITH {} AS (", q("key.page"))),
                    "{sql}"
                );
                assert!(sql.contains("UNION ALL"), "{sql}");
                assert!(sql.contains("LIMIT 2 OFFSET 1"), "{sql}");
                for (shift, minimum) in [(3, 4), (5, 6)] {
                    assert!(
                        sql.contains(&format!(
                            "{} + {} AS {}, {} AS {} FROM {} WHERE {} >= {}",
                            q("id"),
                            p(shift),
                            q("key"),
                            q("display_name"),
                            q("name"),
                            q("derived_people"),
                            q("id"),
                            p(minimum)
                        )),
                        "{sql}"
                    );
                }
                assert!(
                    sql.contains(&format!("{} + {} AS {}", q("id"), p(7), q("point"))),
                    "{sql}"
                );
                assert!(sql.contains(&format!("{} > {}", q("id"), p(8))), "{sql}");
                assert!(
                    sql.contains("NOT EXISTS (SELECT 1 FROM (SELECT DISTINCT"),
                    "{sql}"
                );
                assert!(sql.contains(&format!("{} = {}", q("id"), p(9))), "{sql}");
                if dialect == Dialect::Mysql {
                    assert!(sql.contains("NOT IN (SELECT * FROM (WITH "), "{sql}");
                    assert_eq!(sql.matches('?').count(), params.len() - 1);
                }
            }
        }
    }

    #[test]
    fn mysql_plain_correlated_predicates_keep_outer_columns_in_scope() {
        let correlated = || {
            Select::<DerivedPerson>::new()
                .filter(Expr::col("id").eq(Expr::qualified("outer", "key")))
                .project("id", Expr::col("id"))
        };
        let test = |expression: Expr| {
            expression
                .try_build_with_dialect(Dialect::Mysql, &mut Vec::new(), 0)
                .unwrap()
        };
        let select = "SELECT `id` AS `id` FROM `derived_people` WHERE `id` = `outer`.`key`";
        assert_eq!(
            test(correlated().into_exists()),
            format!("EXISTS ({select})")
        );
        assert_eq!(
            test(Expr::col("id").in_set(correlated())),
            format!("`id` IN ({select})")
        );
        let page = Select::<DerivedPerson>::new()
            .limit(1)
            .project("id", Expr::col("id"));
        assert!(test(Expr::col("id").in_set(page)).contains("LIMIT 1) AS membership_rows"));
    }

    #[test]
    fn embedded_query_errors_propagate_before_select_or_mutation_dispatch() {
        let pair = || derived_id().project("name", Expr::col("display_name"));
        let wrong_scalar = || pair().cte("too_wide").into_scalar();
        let invalid = || derived_id().except_all(derived_id()).into_exists();
        let unsupported = "SQLite does not support EXCEPT ALL";
        for (expression, message) in [
            (wrong_scalar(), "requires 1 projected column"),
            (
                Expr::Tuple(vec![Expr::col("id")])
                    .paren()
                    .in_set(derived_id()),
                "row values require at least two fields",
            ),
            (
                Expr::Tuple(vec![
                    Expr::col("id"),
                    Expr::tuple([Expr::col("a"), Expr::col("b")]),
                ])
                .not_in_set(pair()),
                "row values must contain scalar fields",
            ),
            (
                Expr::col("id").in_set(pair()),
                "requires 1 projected column",
            ),
            (
                Expr::tuple([Expr::col("id"), Expr::col("other")]).not_in_set(derived_id()),
                "requires 2 projected column",
            ),
            (
                Expr::col("id").in_set(Select::<DerivedPerson>::new()),
                "known projection width",
            ),
            (
                derived_id().union(pair()).into_scalar(),
                "matching projection widths",
            ),
            (
                derived_id()
                    .cte("bad")
                    .recursive_union_all(pair())
                    .into_exists(),
                "matching projection widths",
            ),
            (
                derived_id().derived("ok").filter(invalid()).into_scalar(),
                unsupported,
            ),
            (
                derived_id().derived("ok").having(invalid()).into_scalar(),
                unsupported,
            ),
            (
                derived_id()
                    .derived("ok")
                    .order_by(invalid().asc())
                    .into_scalar(),
                unsupported,
            ),
            (
                derived_id().derived("ok").group_by(invalid()).into_scalar(),
                unsupported,
            ),
            (
                derived_id()
                    .derived("ok")
                    .join_query(JoinType::Inner, derived_id(), "other", invalid())
                    .into_scalar(),
                unsupported,
            ),
            (
                Select::<DerivedPerson>::new()
                    .join(Join::inner("other", invalid()))
                    .project("id", Expr::col("id"))
                    .into_exists(),
                unsupported,
            ),
            (
                derived_id()
                    .into_compound()
                    .order_by(invalid().asc())
                    .into_not_exists(),
                unsupported,
            ),
            (
                Select::<DerivedPerson>::new()
                    .project("id", Expr::lit(Value::Default))
                    .cte("bad")
                    .into_scalar(),
                "DEFAULT",
            ),
        ] {
            let expression = Expr::lit(1).eq(1).and(expression);
            let mut params = vec![Value::Int(42)];
            let error = expression
                .try_build_with_dialect(Dialect::Sqlite, &mut params, 3)
                .unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
            assert_eq!(params, [Value::Int(42)]);
            let select = Select::<DerivedPerson>::new().filter(expression.clone());
            assert_operand_error(&select, Dialect::Sqlite, message);
            assert_operand_error(
                &select.project("id", Expr::col("id")),
                Dialect::Sqlite,
                message,
            );
            let update = crate::UpdateBuilder::<DerivedPerson>::empty()
                .set("display_name", "unreachable")
                .filter(expression.clone());
            let delete = crate::DeleteBuilder::<DerivedPerson>::new().filter(expression.clone());
            let assignment = crate::UpdateBuilder::<DerivedPerson>::empty()
                .set_expr("id", Expr::case().when(expression, 1).otherwise(2));
            for statement in [
                update.try_build_with_dialect(Dialect::Sqlite),
                delete.try_build_with_dialect(Dialect::Sqlite),
                assignment.try_build_with_dialect(Dialect::Sqlite),
            ] {
                let error = statement.unwrap_err();
                assert!(error.to_string().contains(message), "{error}");
            }
        }
        // Failing one dialect must not poison the same operand on another.
        let expression = invalid();
        assert!(
            expression
                .try_build_with_dialect(Dialect::Sqlite, &mut Vec::new(), 0)
                .is_err()
        );
        assert!(
            expression
                .try_build_with_dialect(Dialect::Postgres, &mut Vec::new(), 0)
                .unwrap()
                .contains("EXCEPT ALL")
        );
    }

    #[test]
    fn derived_projection_preserves_lexical_bindings_across_every_clause() {
        let query = Select::<DerivedPerson>::new()
            .filter(Expr::col("display_name").eq("source"))
            .order_by(Expr::col("id").desc())
            .limit(3)
            .offset(1)
            .project("id", Expr::col("id").add(10))
            .derived("source")
            .join_query(
                JoinType::Left,
                Select::<DerivedPerson>::new()
                    .filter(Expr::col("id").gt(20))
                    .project("other_id", Expr::col("id").add(30)),
                "lookup",
                Expr::qualified("lookup", "other_id").gt(40),
            )
            .filter(Expr::qualified("source", "id").gt(50))
            .group_by_many([Expr::qualified("source", "id").add(60)])
            .having(Expr::count_star().gt(70))
            .order_by(Expr::count_star().add(80).asc().nulls_last())
            .limit(5)
            .offset(2)
            .distinct()
            .project("total", Expr::count_star().add(1));

        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = query.build_with_dialect(dialect).unwrap();
            let q = |name: &str| dialect.quote_identifier(name);
            let p = |index| dialect.placeholder(index);
            let ordering = if dialect == Dialect::Mysql {
                "(COUNT(*) + ?) IS NULL ASC, COUNT(*) + ? ASC".to_string()
            } else {
                format!("COUNT(*) + {} ASC NULLS LAST", p(10))
            };
            assert_eq!(
                sql,
                format!(
                    "SELECT DISTINCT COUNT(*) + {} AS {} FROM (SELECT {} + {} AS {} FROM {} WHERE {} = {} ORDER BY {} DESC LIMIT 3 OFFSET 1) AS {} LEFT JOIN (SELECT {} + {} AS {} FROM {} WHERE {} > {}) AS {} ON {}.{} > {} WHERE {}.{} > {} GROUP BY {}.{} + {} HAVING COUNT(*) > {} ORDER BY {ordering} LIMIT 5 OFFSET 2",
                    p(1),
                    q("total"),
                    q("id"),
                    p(2),
                    q("id"),
                    q("derived_people"),
                    q("display_name"),
                    p(3),
                    q("id"),
                    q("source"),
                    q("id"),
                    p(4),
                    q("other_id"),
                    q("derived_people"),
                    q("id"),
                    p(5),
                    q("lookup"),
                    q("lookup"),
                    q("other_id"),
                    p(6),
                    q("source"),
                    q("id"),
                    p(7),
                    q("source"),
                    q("id"),
                    p(8),
                    p(9),
                ),
                "{dialect:?}",
            );
            let mut expected = vec![
                Value::Int(1),
                Value::Int(10),
                Value::Text("source".into()),
                Value::Int(30),
                Value::Int(20),
                Value::Int(40),
                Value::Int(50),
                Value::Int(60),
                Value::Int(70),
                Value::Int(80),
            ];
            if dialect == Dialect::Mysql {
                expected.push(Value::Int(80));
            }
            assert_eq!(params, expected, "{dialect:?}");
        }
    }

    #[test]
    fn derived_cross_join_keeps_source_shape_and_never_renders_on() {
        let query = Select::<DerivedPerson>::new()
            .project("id", Expr::lit(10))
            .derived("base")
            .join_query(
                JoinType::Cross,
                Select::<DerivedPerson>::new().project("joined_id", Expr::lit(20)),
                "joined",
                // Rendering this invalid row comparison would both panic and
                // append bindings. CROSS JOIN must ignore it completely.
                Expr::tuple([Expr::lit(700), Expr::lit(701)]).eq(Expr::lit(702)),
            )
            .filter(Expr::qualified("joined", "joined_id").gt(30));

        assert_eq!(query.projection_width(), Some(1));
        assert_eq!(query.projection_labels(), Some(vec!["id".into()]));
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = query.build_with_dialect(dialect).unwrap();
            let q = |name: &str| dialect.quote_identifier(name);
            assert_eq!(
                sql,
                format!(
                    "SELECT {}.* FROM (SELECT {} AS {} FROM {}) AS {} CROSS JOIN (SELECT {} AS {} FROM {}) AS {} WHERE {}.{} > {}",
                    q("base"),
                    dialect.placeholder(1),
                    q("id"),
                    q("derived_people"),
                    q("base"),
                    dialect.placeholder(2),
                    q("joined_id"),
                    q("derived_people"),
                    q("joined"),
                    q("joined"),
                    q("joined_id"),
                    dialect.placeholder(3),
                ),
            );
            assert_eq!(params, [Value::Int(10), Value::Int(20), Value::Int(30)]);
        }
    }

    #[test]
    fn derived_aliases_are_single_quoted_identifiers() {
        let alias = "row.scope\"`";
        let joined_alias = "joined scope\"`";
        let column = "value.label\"`";
        let query = Select::<DerivedPerson>::new()
            .project(column, Expr::col("id"))
            .derived(alias)
            .join_query(
                JoinType::Inner,
                derived_id(),
                joined_alias,
                Expr::qualified(alias, column).eq(Expr::qualified(joined_alias, "id")),
            );
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = query.build_with_dialect(dialect).unwrap();
            let q = |name: &str| dialect.quote_identifier(name);
            assert_eq!(
                sql,
                format!(
                    "SELECT {}.* FROM (SELECT {} AS {} FROM {}) AS {} INNER JOIN (SELECT {} AS {} FROM {}) AS {} ON {}.{} = {}.{}",
                    q(alias),
                    q("id"),
                    q(column),
                    q("derived_people"),
                    q(alias),
                    q("id"),
                    q("id"),
                    q("derived_people"),
                    q(joined_alias),
                    q(alias),
                    q(column),
                    q(joined_alias),
                    q("id"),
                ),
            );
            assert!(params.is_empty());
        }
    }

    #[test]
    fn derived_relations_reject_empty_nul_and_colliding_aliases() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for alias in ["", "bad\0name"] {
                assert_operand_error(&derived_id().derived(alias), dialect, "table alias");
                assert_operand_error(
                    &derived_id().derived("base").join_query(
                        JoinType::Inner,
                        derived_id(),
                        alias,
                        Expr::raw("TRUE"),
                    ),
                    dialect,
                    "join alias",
                );
                assert_operand_error(
                    &Select::<DerivedPerson>::new()
                        .project(alias, Expr::col("id"))
                        .derived("base"),
                    dialect,
                    "column alias",
                );
            }
            assert_operand_error(
                &derived_id().derived("base").join_query(
                    JoinType::Left,
                    derived_id(),
                    "base",
                    Expr::raw("TRUE"),
                ),
                dialect,
                "duplicate derived table alias",
            );
            assert_operand_error(
                &derived_id()
                    .derived("base")
                    .join_query(JoinType::Left, derived_id(), "lookup", Expr::raw("TRUE"))
                    .join_query(JoinType::Inner, derived_id(), "lookup", Expr::raw("TRUE")),
                dialect,
                "duplicate derived table alias",
            );
            let case_distinct = derived_id().derived("Rows").join_query(
                JoinType::Inner,
                derived_id(),
                "rows",
                Expr::raw("TRUE"),
            );
            assert_eq!(
                case_distinct.build_with_dialect(dialect).is_ok(),
                dialect == Dialect::Postgres
            );
        }
    }

    #[test]
    fn derived_output_labels_follow_final_cte_names_and_dialect_case_rules() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let duplicate = || {
                Select::<DerivedPerson>::new()
                    .project("same", Expr::col("id"))
                    .project("same", Expr::col("display_name"))
            };
            assert_operand_error(
                &duplicate().derived("base"),
                dialect,
                "duplicate output column",
            );
            assert_operand_error(
                &derived_id().derived("base").join_query(
                    JoinType::Inner,
                    duplicate(),
                    "lookup",
                    Expr::raw("TRUE"),
                ),
                dialect,
                "duplicate output column",
            );
            assert_operand_error(
                &derived_id()
                    .derived("base")
                    .project("same", Expr::lit(1))
                    .project("same", Expr::lit(2)),
                dialect,
                "duplicate output column",
            );
            let renamed = duplicate()
                .cte("renamed")
                .columns(&["identifier", "name"])
                .derived("base");
            assert!(renamed.build_with_dialect(dialect).is_ok());
            assert_eq!(
                renamed.projection_labels(),
                Some(vec!["identifier".into(), "name".into()])
            );
            assert_eq!(renamed.projection_width(), Some(2));

            let case_distinct = Select::<DerivedPerson>::new()
                .project("ID", Expr::col("id"))
                .project("id", Expr::col("id"))
                .derived("base");
            assert_eq!(
                case_distinct.build_with_dialect(dialect).is_ok(),
                dialect == Dialect::Postgres
            );
        }
    }

    #[test]
    fn derived_queries_propagate_source_errors_through_nested_join_operands() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for (source, message) in [
                (
                    Select::<DerivedPerson>::new().columns(&["id"]),
                    "full mapped model",
                ),
                (
                    Select::<DerivedPerson>::new().eager(EagerLoader::new().include("missing")),
                    "eager relationships",
                ),
            ] {
                let invalid = source.derived("invalid");
                assert_operand_error(&invalid, dialect, message);
                assert_operand_error(
                    &derived_id().derived("base").join_query(
                        JoinType::Inner,
                        invalid,
                        "lookup",
                        Expr::raw("TRUE"),
                    ),
                    dialect,
                    message,
                );
            }
            let mismatched = derived_id()
                .union_all(derived_id().project("extra", Expr::lit(2)))
                .derived("invalid");
            assert_operand_error(&mismatched, dialect, "matching projection widths");
            assert_operand_error(
                &derived_id().derived("base").join_query(
                    JoinType::Inner,
                    mismatched,
                    "lookup",
                    Expr::raw("TRUE"),
                ),
                dialect,
                "matching projection widths",
            );
        }
        for op in [SetOpType::IntersectAll, SetOpType::ExceptAll] {
            let unsupported = derived_id().combine(op, derived_id()).derived("invalid");
            assert_operand_error(&unsupported, Dialect::Sqlite, "SQLite does not support");
            assert_operand_error(
                &derived_id().derived("base").join_query(
                    JoinType::Inner,
                    unsupported,
                    "lookup",
                    Expr::raw("TRUE"),
                ),
                Dialect::Sqlite,
                "SQLite does not support",
            );
        }
        assert_operand_error(
            &derived_id().derived("base").join_query(
                JoinType::Full,
                derived_id(),
                "lookup",
                Expr::raw("TRUE"),
            ),
            Dialect::Mysql,
            "MySQL does not support FULL OUTER JOIN",
        );
    }

    #[test]
    fn derived_cte_and_compound_scopes_preserve_labels_and_binding_order() {
        let query = Select::<DerivedPerson>::new()
            .filter(Expr::col("id").eq(10))
            .project("first_label", Expr::col("id"))
            .union_all(
                Select::<DerivedPerson>::new()
                    .filter(Expr::col("id").eq(20))
                    .project("ignored_label", Expr::col("id")),
            )
            .cte("source_cte")
            .columns(&["renamed"])
            .derived("source")
            .filter(Expr::qualified("source", "renamed").gt(30))
            .project("tag", Expr::lit(40))
            .cte("exported")
            .derived("outer")
            .filter(Expr::qualified("outer", "tag").ne(50));
        assert_eq!(query.projection_labels(), Some(vec!["tag".into()]));
        assert_eq!(query.projection_width(), Some(1));
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = query.build_with_dialect(dialect).unwrap();
            let q = |name: &str| dialect.quote_identifier(name);
            assert_eq!(
                params,
                [
                    Value::Int(40),
                    Value::Int(10),
                    Value::Int(20),
                    Value::Int(30),
                    Value::Int(50)
                ]
            );
            assert!(sql.starts_with(&format!(
                "SELECT {}.* FROM (WITH {} AS (SELECT {} AS {} FROM (WITH {} ({}) AS (",
                q("outer"),
                q("exported"),
                dialect.placeholder(1),
                q("tag"),
                q("source_cte"),
                q("renamed")
            )));
            for index in [2, 3] {
                assert!(sql.contains(&format!(
                    "WHERE {} = {}",
                    q("id"),
                    dialect.placeholder(index)
                )));
            }
            assert!(sql.contains(&format!(
                "WHERE {}.{} > {}",
                q("source"),
                q("renamed"),
                dialect.placeholder(4)
            )));
            assert!(sql.ends_with(&format!(
                "WHERE {}.{} <> {}",
                q("outer"),
                q("tag"),
                dialect.placeholder(5)
            )));
        }
    }

    #[test]
    fn derived_model_decoders_survive_joins_ctes_and_reprojection() {
        // Neither model implements Clone: cloning the query must only clone
        // its shared source, without imposing an unrelated Output bound.
        let ordinary = Select::<DerivedPerson>::new().derived("people");
        let decoded = ordinary
            .clone()
            .cte("named_people")
            .derived("outer")
            .decode_operand_row(Row::new(
                vec!["id".into(), "display_name".into()],
                vec![Value::Int(7), Value::Text("Ada".into())],
            ))
            .unwrap();
        assert_eq!(
            decoded,
            DerivedPerson {
                id: 7,
                name: "Ada".into()
            }
        );

        let joined = Select::<DerivedStaff>::new()
            .derived("staff.view")
            .join_query(JoinType::Left, derived_id(), "other", Expr::raw("TRUE"));
        let labels: Vec<String> = [
            "derived_staff__id",
            "derived_staff__department",
            "derived_people__id",
            "derived_people__display_name",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        assert_eq!(joined.projection_labels(), Some(labels.clone()));
        let row = Row::new(
            labels.clone(),
            vec![
                Value::Int(7),
                Value::Text("Research".into()),
                Value::Int(7),
                Value::Text("Ada".into()),
            ],
        );
        let decoded = joined
            .clone()
            .cte("named_staff")
            .derived("outer")
            .decode_operand_row(row)
            .unwrap();
        assert_eq!(
            decoded,
            DerivedStaff {
                person: DerivedPerson {
                    id: 7,
                    name: "Ada".into()
                },
                department: "Research".into(),
            }
        );
        let error = joined
            .decode_operand_row(Row::new(
                labels,
                vec![
                    Value::Int(7),
                    Value::Text("Research".into()),
                    Value::Int(8),
                    Value::Text("Ada".into()),
                ],
            ))
            .unwrap_err();
        assert!(error.to_string().contains("joined primary keys differ"));
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, _) = joined.build_with_dialect(dialect).unwrap();
            assert!(sql.starts_with(&format!(
                "SELECT {}.* FROM (SELECT ",
                dialect.quote_identifier("staff.view")
            )));
            assert!(sql.contains(&dialect.quote_identifier("derived_staff__id")));
            assert!(sql.contains(&dialect.quote_identifier("derived_people__id")));
            assert!(sql.contains(&dialect.quote_identifier("derived_people__display_name")));
            assert!(!sql.contains("rendered"));
        }
        let projected = ordinary.project("length", Expr::lit(3));
        let row = projected
            .clone()
            .derived("row_result")
            .decode_operand_row(Row::new(vec!["length".into()], vec![Value::Int(3)]))
            .unwrap();
        assert_eq!(row.get_named::<i32>("length").unwrap(), 3);
        assert_eq!(projected.projection_width(), Some(1));
        assert_eq!(projected.projection_labels(), Some(vec!["length".into()]));
    }

    #[test]
    fn derived_projection_keeps_fluent_clauses_and_mixed_join_order() {
        let source = Select::<DerivedPerson>::new()
            .filter(Expr::col("id").gt(2))
            .project("id", Expr::col("id"))
            .derived("base");
        let id = source.col("id");
        let projected = source.project("total", id.clone().sum().add(1));
        let outer_id = projected.col("id");
        let query = projected
            .join(
                Join::inner(
                    "lookup_table",
                    Expr::qualified("lookup.with.dot", "id")
                        .eq(outer_id.clone())
                        .and(Expr::qualified("lookup.with.dot", "enabled").eq(3)),
                )
                .alias("lookup.with.dot"),
            )
            .join_query(
                JoinType::Cross,
                Select::<DerivedPerson>::new().project("score", Expr::lit(4)),
                "typed",
                Expr::lit(900),
            )
            .filter(outer_id.clone().gt(5))
            .group_by(outer_id)
            .group_by_many([Expr::qualified("typed", "score")])
            .having(id.sum().gt(6))
            .order_by(Expr::col("total").asc())
            .distinct()
            .limit(7)
            .offset(1);
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = query.build_with_dialect(dialect).unwrap();
            let q = |name: &str| dialect.quote_identifier(name);
            assert_eq!(params, [1, 2, 3, 4, 5, 6].map(Value::Int));
            assert!(sql.starts_with(&format!(
                "SELECT DISTINCT SUM({}.{}) + {} AS {} FROM (",
                q("base"),
                q("id"),
                dialect.placeholder(1),
                q("total"),
            )));
            let ordinary_join = format!(
                " INNER JOIN {} AS {} ON ",
                q("lookup_table"),
                q("lookup.with.dot")
            );
            let typed_join = format!(
                " CROSS JOIN (SELECT {} AS {}",
                dialect.placeholder(4),
                q("score")
            );
            assert!(sql.find(&ordinary_join).unwrap() < sql.find(&typed_join).unwrap());
            assert!(sql.ends_with(&format!(
                "WHERE {}.{} > {} GROUP BY {}.{}, {}.{} HAVING SUM({}.{}) > {} ORDER BY {} ASC LIMIT 7 OFFSET 1",
                q("base"), q("id"), dialect.placeholder(5), q("base"), q("id"),
                q("typed"), q("score"), q("base"), q("id"), dialect.placeholder(6), q("total"),
            )));
        }
        assert_eq!(query.projection_width(), Some(1));
        assert_eq!(query.projection_labels(), Some(vec!["total".into()]));
    }

    #[test]
    fn derived_plain_joins_validate_explicit_and_implicit_relation_names() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            assert_operand_error(
                &derived_id()
                    .derived("base")
                    .join(Join::inner("lookups", Expr::raw("TRUE")).alias("base")),
                dialect,
                "duplicate derived table alias",
            );
            assert_operand_error(
                &derived_id()
                    .derived("lookups")
                    .join(Join::inner("app.lookups", Expr::raw("TRUE"))),
                dialect,
                "duplicate derived table alias",
            );
            assert_operand_error(
                &derived_id().derived("lookups.with.dot").join(Join::inner(
                    dialect.quote_identifier("lookups.with.dot"),
                    Expr::raw("TRUE"),
                )),
                dialect,
                "duplicate derived table alias",
            );
            for alias in ["", "bad\0name"] {
                assert_operand_error(
                    &derived_id()
                        .derived("base")
                        .join(Join::inner("lookups", Expr::raw("TRUE")).alias(alias)),
                    dialect,
                    "join alias",
                );
            }
        }
        assert_operand_error(
            &derived_id().derived("base").join(Join::lateral_query(
                JoinType::Left,
                Select::<DerivedPerson>::new().into_query(),
                "lookup",
                Expr::raw("TRUE"),
            )),
            Dialect::Sqlite,
            "SQLite does not support LATERAL joins",
        );
    }
}
