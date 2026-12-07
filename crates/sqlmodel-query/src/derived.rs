//! Query the result columns of a SELECT, set operation or CTE in a new SQL scope.

use crate::clause::{Limit, Offset, OrderBy, append_pagination};
use crate::expr::{Dialect, Expr, embed_query};
use crate::{Join, SelectExecutor, SetQuery};
use asupersync::{Cx, Outcome};
use sqlmodel_core::{Error, Row, Value};

/// A row-oriented SELECT over a derived table. Expressions in this query can
/// reference named outputs of the source, including aggregates and window
/// functions. The source keeps its own filters, ordering and pagination.
///
/// With no explicit projection, rows contain the source columns in source
/// order. Joins only add columns when requested with [`Self::project`].
#[derive(Clone)]
pub struct DerivedSelect<Q> {
    source: Q,
    alias: String,
    items: Vec<(String, Expr)>,
    joins: Vec<Join>,
    filter: Option<Expr>,
    groups: Vec<Expr>,
    having: Option<Expr>,
    distinct: bool,
    orders: Vec<OrderBy>,
    limit: Option<Limit>,
    offset: Option<Offset>,
}

impl<Q: SetQuery> DerivedSelect<Q> {
    pub(crate) fn new(source: Q, alias: String) -> Self {
        Self {
            source,
            alias,
            items: Vec::new(),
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

    /// Append a named output expression. The first call replaces the wildcard.
    pub fn project(mut self, alias: impl Into<String>, expr: Expr) -> Self {
        self.items.push((alias.into(), expr));
        self
    }

    /// Join a relation to this result in the outer SELECT.
    pub fn join(mut self, join: Join) -> Self {
        self.joins.push(join);
        self
    }

    /// Add a condition on the rows produced by the source. Repeated calls use AND.
    pub fn filter(mut self, expr: Expr) -> Self {
        self.filter = Some(match self.filter {
            Some(existing) => existing.and(expr),
            None => expr,
        });
        self
    }

    /// Append a grouping expression in the outer SELECT.
    pub fn group_by(mut self, expr: Expr) -> Self {
        self.groups.push(expr);
        self
    }

    /// Add a condition on the outer groups. Repeated calls use AND.
    pub fn having(mut self, expr: Expr) -> Self {
        self.having = Some(match self.having {
            Some(existing) => existing.and(expr),
            None => expr,
        });
        self
    }

    /// Keep distinct projected rows.
    pub fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }

    /// Append an ordering expression to the outer SELECT.
    pub fn order_by(mut self, order: OrderBy) -> Self {
        self.orders.push(order);
        self
    }

    /// Limit the result after outer filtering and ordering.
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(Limit(limit));
        self
    }

    /// Skip rows after outer filtering and ordering.
    pub fn offset(mut self, offset: u64) -> Self {
        self.offset = Some(Offset(offset));
        self
    }

    /// Render both scopes and bind values in their order in the SQL statement.
    #[allow(clippy::result_large_err)]
    pub fn build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let alias = dialect.quote_identifier(&self.alias);
        let mut params = Vec::new();
        let columns = if self.items.is_empty() {
            format!("{alias}.*")
        } else {
            crate::select::render_named_projection(&self.items, dialect, &mut params)
        };
        let distinct = if self.distinct { "DISTINCT " } else { "" };
        let source = embed_query(
            self.source.render_operand(dialect)?,
            dialect,
            &mut params,
            0,
        );
        let mut sql = format!("SELECT {distinct}{columns} FROM ({source}) AS {alias}");
        for join in &self.joins {
            sql.push_str(&join.build_with_dialect(dialect, &mut params, 0));
        }
        if let Some(expr) = &self.filter {
            sql.push_str(" WHERE ");
            sql.push_str(&expr.build_with_dialect(dialect, &mut params, 0));
        }
        if !self.groups.is_empty() {
            sql.push_str(" GROUP BY ");
            let groups = self
                .groups
                .iter()
                .map(|e| e.build_with_dialect(dialect, &mut params, 0))
                .collect::<Vec<_>>();
            sql.push_str(&groups.join(", "));
        }
        if let Some(expr) = &self.having {
            sql.push_str(" HAVING ");
            sql.push_str(&expr.build_with_dialect(dialect, &mut params, 0));
        }
        if !self.orders.is_empty() {
            sql.push_str(" ORDER BY ");
            let orders = self
                .orders
                .iter()
                .map(|o| o.build(dialect, &mut params, 0))
                .collect::<Vec<_>>();
            sql.push_str(&orders.join(", "));
        }
        append_pagination(&mut sql, dialect, self.limit, self.offset);
        Ok((sql, params))
    }

    /// Return the selected result rows from a connection or transaction reader.
    pub async fn all(&self, cx: &Cx, reader: &impl SelectExecutor) -> Outcome<Vec<Row>, Error> {
        match self.build_with_dialect(reader.select_dialect()) {
            Ok((sql, params)) => reader.select_rows(cx, &sql, &params).await,
            Err(e) => Outcome::Err(e),
        }
    }

    /// Decode the results of a one-column projection.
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

impl<Q: SetQuery> SetQuery for DerivedSelect<Q> {
    type Output = Row;

    fn render_operand(&self, dialect: Dialect) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.build_with_dialect(dialect)
    }

    fn decode_operand_row(&self, row: Row) -> sqlmodel_core::Result<Row> {
        Ok(row)
    }

    fn projection_width(&self) -> Option<usize> {
        if self.items.is_empty() {
            self.source.projection_width()
        } else {
            Some(self.items.len())
        }
    }
}
