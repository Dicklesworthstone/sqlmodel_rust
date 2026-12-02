//! SQL clause types (WHERE, ORDER BY, LIMIT, etc.)

use crate::expr::{Dialect, Expr};
use sqlmodel_core::Value;

/// WHERE clause.
#[derive(Debug, Clone)]
pub struct Where {
    expr: Expr,
}

impl Where {
    /// Create a new WHERE clause with the given expression.
    pub fn new(expr: Expr) -> Self {
        Self { expr }
    }

    /// Inspect the predicate before rendering a statement that embeds it.
    pub(crate) fn expression(&self) -> &Expr {
        &self.expr
    }

    /// Add an AND condition.
    pub fn and(self, expr: Expr) -> Self {
        Self {
            expr: self.expr.and(expr),
        }
    }

    /// Group a caller-supplied predicate before applying a mandatory model
    /// condition. A raw filter may itself contain an unparenthesized OR.
    pub(crate) fn and_guard(self, guard: Expr) -> Self {
        Self::new(self.expr.paren().and(guard))
    }

    /// Add an OR condition.
    pub fn or(self, expr: Expr) -> Self {
        Self {
            expr: self.expr.or(expr),
        }
    }

    /// Build the WHERE clause SQL and parameters with default dialect (Postgres).
    pub fn build(&self) -> (String, Vec<Value>) {
        self.build_with_dialect(Dialect::default(), 0)
    }

    /// Build the WHERE clause with a parameter offset and default dialect.
    pub fn build_with_offset(&self, offset: usize) -> (String, Vec<Value>) {
        self.build_with_dialect(Dialect::default(), offset)
    }

    /// Build the WHERE clause with a specific dialect and offset.
    pub fn build_with_dialect(&self, dialect: Dialect, offset: usize) -> (String, Vec<Value>) {
        let mut params = Vec::new();
        let sql = self.expr.build_with_dialect(dialect, &mut params, offset);
        (sql, params)
    }
}

/// ORDER BY clause.
#[derive(Debug, Clone)]
pub struct OrderBy {
    pub expr: Expr,
    pub direction: OrderDirection,
    pub nulls: Option<NullsOrder>,
}

/// Sort direction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OrderDirection {
    #[default]
    Asc,
    Desc,
}

/// NULLS FIRST/LAST ordering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullsOrder {
    First,
    Last,
}

impl OrderBy {
    /// Create an ascending order by clause.
    pub fn asc(expr: impl Into<Expr>) -> Self {
        Self {
            expr: expr.into(),
            direction: OrderDirection::Asc,
            nulls: None,
        }
    }

    /// Create a descending order by clause.
    pub fn desc(expr: impl Into<Expr>) -> Self {
        Self {
            expr: expr.into(),
            direction: OrderDirection::Desc,
            nulls: None,
        }
    }

    /// Set NULLS FIRST.
    pub fn nulls_first(mut self) -> Self {
        self.nulls = Some(NullsOrder::First);
        self
    }

    /// Set NULLS LAST.
    pub fn nulls_last(mut self) -> Self {
        self.nulls = Some(NullsOrder::Last);
        self
    }

    /// Build SQL for this ORDER BY clause.
    ///
    /// MySQL uses an explicit null-ranking expression when the requested
    /// placement differs from its native ordering. Bound expressions are
    /// rendered again for the value sort so every positional `?` has a value.
    /// This can evaluate a volatile sort expression twice; select it under an
    /// alias first when a single evaluation is required.
    pub fn build(&self, dialect: Dialect, params: &mut Vec<Value>, offset: usize) -> String {
        let mut sql = self.expr.build_with_dialect(dialect, params, offset);
        let direction = match self.direction {
            OrderDirection::Asc => " ASC",
            OrderDirection::Desc => " DESC",
        };

        if dialect == Dialect::Mysql {
            let native_nulls = match self.direction {
                OrderDirection::Asc => NullsOrder::First,
                OrderDirection::Desc => NullsOrder::Last,
            };
            if let Some(nulls) = self.nulls
                && nulls != native_nulls
            {
                let null_direction = match nulls {
                    NullsOrder::First => "DESC",
                    NullsOrder::Last => "ASC",
                };
                let value_sql = self.expr.build_with_dialect(dialect, params, offset);
                return format!("({sql}) IS NULL {null_direction}, {value_sql}{direction}");
            }
            sql.push_str(direction);
            return sql;
        }

        sql.push_str(direction);

        if let Some(nulls) = self.nulls {
            sql.push_str(match nulls {
                NullsOrder::First => " NULLS FIRST",
                NullsOrder::Last => " NULLS LAST",
            });
        }

        sql
    }
}

/// LIMIT clause.
#[derive(Debug, Clone, Copy)]
pub struct Limit(pub u64);

/// OFFSET clause.
#[derive(Debug, Clone, Copy)]
pub struct Offset(pub u64);

/// Render pagination consistently for SELECTs, subqueries, and set operations.
/// SQLite and MySQL require a LIMIT whenever OFFSET is present.
pub(crate) fn append_pagination(
    sql: &mut String,
    dialect: Dialect,
    limit: Option<Limit>,
    offset: Option<Offset>,
) {
    if let Some(Limit(n)) = limit {
        sql.push_str(&format!(" LIMIT {n}"));
    } else if offset.is_some() {
        match dialect {
            Dialect::Postgres => {}
            Dialect::Sqlite => sql.push_str(" LIMIT -1"),
            Dialect::Mysql => sql.push_str(" LIMIT 18446744073709551615"),
        }
    }
    if let Some(Offset(n)) = offset {
        sql.push_str(&format!(" OFFSET {n}"));
    }
}

/// GROUP BY clause helper.
#[derive(Debug, Clone)]
pub struct GroupBy {
    columns: Vec<String>,
}

impl GroupBy {
    /// Create a new GROUP BY clause.
    pub fn new(columns: &[&str]) -> Self {
        Self {
            columns: columns.iter().map(|&s| s.to_string()).collect(),
        }
    }

    /// Generate SQL for this GROUP BY clause.
    pub fn to_sql(&self) -> String {
        self.columns.join(", ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_null_ordering_preserves_positional_expression_bindings() {
        for (order, expected, copies) in [
            (
                OrderBy::asc(Expr::col("score").add(7)).nulls_first(),
                "`score` + ? ASC",
                1,
            ),
            (
                OrderBy::desc(Expr::col("score").add(7)).nulls_last(),
                "`score` + ? DESC",
                1,
            ),
            (
                OrderBy::asc(Expr::col("score").add(7)).nulls_last(),
                "(`score` + ?) IS NULL ASC, `score` + ? ASC",
                2,
            ),
            (
                OrderBy::desc(Expr::col("score").add(7)).nulls_first(),
                "(`score` + ?) IS NULL DESC, `score` + ? DESC",
                2,
            ),
        ] {
            let mut params = vec![Value::Int(99)];
            assert_eq!(order.build(Dialect::Mysql, &mut params, 3), expected);
            assert_eq!(params[0], Value::Int(99));
            assert_eq!(&params[1..], vec![Value::Int(7); copies]);
        }
    }

    #[test]
    fn native_null_ordering_keeps_one_numbered_binding() {
        for (dialect, marker) in [(Dialect::Postgres, "$5"), (Dialect::Sqlite, "?5")] {
            let mut params = vec![Value::Int(99)];
            let sql = OrderBy::desc(Expr::col("score").add(7))
                .nulls_first()
                .build(dialect, &mut params, 3);
            assert_eq!(sql, format!("\"score\" + {marker} DESC NULLS FIRST"));
            assert_eq!(params, [Value::Int(99), Value::Int(7)]);
        }
    }
}
