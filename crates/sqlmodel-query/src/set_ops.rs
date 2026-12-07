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

    /// Select from the completed query as a named derived table. The outer
    /// query can filter window results, group projected values and join other
    /// tables without changing the source's pagination or set semantics.
    ///
    /// ```ignore
    /// let scores = select!(Score).project("points", Expr::col("points"))
    ///     .union_all(select!(Bonus).project("points", Expr::col("amount")))
    ///     .derived("scores");
    /// let points = scores.col("points");
    /// let totals = scores.filter(points.clone().gt(0)).project("total", points.sum());
    /// ```
    fn derived(self, alias: impl Into<String>) -> crate::DerivedSelect<Self>
    where
        Self: Sized,
    {
        crate::DerivedSelect::new(self, alias.into())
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
        let (sql, params) = match self.build_with_dialect(reader.select_dialect()) {
            Ok(query) => query,
            Err(error) => return Outcome::Err(error),
        };
        reader
            .select_rows(cx, &sql, &params)
            .await
            .and_then(|rows| {
                match rows
                    .into_iter()
                    .map(|row| self.first.decode_operand_row(row))
                    .collect::<sqlmodel_core::Result<_>>()
                {
                    Ok(values) => Outcome::Ok(values),
                    Err(error) => Outcome::Err(error),
                }
            })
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

    fn render_operand(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.build_with_dialect(dialect)
    }

    fn decode_operand_row(&self, row: Row) -> sqlmodel_core::Result<T> {
        self.first.decode_operand_row(row)
    }

    fn projection_width(&self) -> Option<usize> {
        self.first.projection_width()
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
            let (sql, params) = SetOperation::new(
                format!("SELECT {marker} AS id"),
                vec![Value::Int(1)],
            )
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
}
