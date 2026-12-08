//! DISTINCT and filtered aggregates.

use crate::{Dialect, Expr};
use sqlmodel_core::Value;

/// A single aggregate measure. A filter selects its input rows without
/// removing those rows from other measures in the same group or window.
///
/// ```ignore
/// let paying_users = Aggregate::count(Expr::col("user_id"))
///     .distinct()
///     .filter(Expr::col("paid").eq(true))
///     .build();
/// ```
#[derive(Debug, Clone)]
pub struct Aggregate {
    function: &'static str,
    argument: Option<Expr>,
    distinct: bool,
    filter: Option<Expr>,
}

impl Aggregate {
    fn new(function: &'static str, argument: Option<Expr>) -> Self {
        Self {
            function,
            argument,
            distinct: false,
            filter: None,
        }
    }

    /// Count non-NULL argument values.
    pub fn count(argument: Expr) -> Self {
        Self::new("COUNT", Some(argument))
    }

    /// Sum the non-NULL argument values.
    pub fn sum(argument: Expr) -> Self {
        Self::new("SUM", Some(argument))
    }

    /// Average the non-NULL argument values.
    pub fn avg(argument: Expr) -> Self {
        Self::new("AVG", Some(argument))
    }

    /// Find the smallest qualifying non-NULL value.
    pub fn min(argument: Expr) -> Self {
        Self::new("MIN", Some(argument))
    }

    /// Find the largest qualifying non-NULL value.
    pub fn max(argument: Expr) -> Self {
        Self::new("MAX", Some(argument))
    }

    /// Aggregate each distinct argument value once. The supported dialects
    /// allow this modifier on grouped aggregates. Use a grouped subquery
    /// when distinct values must be computed before a window. Rendering a
    /// window directly over a DISTINCT measure panics.
    pub fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }

    /// Keep input rows for which the predicate is true. Repeated calls use AND.
    pub fn filter(mut self, predicate: Expr) -> Self {
        self.filter = Some(match self.filter {
            Some(previous) => previous.paren().and(predicate.paren()),
            None => predicate,
        });
        self
    }

    /// Finish the measure for projection, HAVING, ordering or a window.
    pub fn build(self) -> Expr {
        Expr::Aggregate(Box::new(self))
    }

    pub(crate) fn count_where(predicate: Expr) -> Expr {
        Self::new("COUNT", None).filter(predicate).build()
    }

    pub(crate) fn operands(&self) -> impl Iterator<Item = &Expr> {
        self.argument.iter().chain(&self.filter)
    }

    pub(crate) fn is_distinct(&self) -> bool {
        self.distinct
    }

    pub(crate) fn render(
        &self,
        dialect: Dialect,
        params: &mut Vec<Value>,
        offset: usize,
    ) -> String {
        let distinct = if self.distinct { "DISTINCT " } else { "" };
        if dialect == Dialect::Mysql
            && let Some(predicate) = &self.filter
        {
            // CASE evaluates the predicate before the argument. Bind them in
            // that order for MySQL's positional markers. COUNT(*) counts a
            // matching row even if all its columns are NULL.
            let condition = predicate.build_with_dialect(dialect, params, offset);
            let value = self.argument.as_ref().map_or_else(
                || "1".to_owned(),
                |expr| expr.build_with_dialect(dialect, params, offset),
            );
            return format!(
                "{}({distinct}CASE WHEN {condition} THEN {value} END)",
                self.function
            );
        }

        let value = self.argument.as_ref().map_or_else(
            || "*".to_owned(),
            |expr| expr.build_with_dialect(dialect, params, offset),
        );
        let mut sql = format!("{}({distinct}{value})", self.function);
        if let Some(predicate) = &self.filter {
            let condition = predicate.build_with_dialect(dialect, params, offset);
            sql.push_str(&format!(" FILTER (WHERE {condition})"));
        }
        sql
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filtered_distinct_bindings_follow_each_dialects_sql_order() {
        let measure = Aggregate::sum(Expr::col("amount").add(7_i64))
            .distinct()
            .filter(Expr::col("paid").eq(true))
            .build();
        for (dialect, expected, bound) in [
            (
                Dialect::Postgres,
                "SUM(DISTINCT \"amount\" + $5) FILTER (WHERE \"paid\" = $6)",
                [Value::BigInt(7), Value::Bool(true)],
            ),
            (
                Dialect::Sqlite,
                "SUM(DISTINCT \"amount\" + ?5) FILTER (WHERE \"paid\" = ?6)",
                [Value::BigInt(7), Value::Bool(true)],
            ),
            (
                Dialect::Mysql,
                "SUM(DISTINCT CASE WHEN `paid` = ? THEN `amount` + ? END)",
                [Value::Bool(true), Value::BigInt(7)],
            ),
        ] {
            let mut params = vec![Value::Int(99)];
            assert_eq!(measure.build_with_dialect(dialect, &mut params, 3), expected);
            assert_eq!(&params[1..], &bound);
        }
    }

    #[test]
    fn filtered_row_counts_and_multiple_filters_keep_sql_semantics() {
        let rows = Expr::count_where(Expr::col("x").is_null());
        assert_eq!(
            rows.build(&mut Vec::new(), 0),
            "COUNT(*) FILTER (WHERE \"x\" IS NULL)"
        );
        assert_eq!(
            rows.build_with_dialect(Dialect::Mysql, &mut Vec::new(), 0),
            "COUNT(CASE WHEN `x` IS NULL THEN 1 END)"
        );
        let filtered = Aggregate::max(Expr::col("x"))
            .filter(Expr::raw("a OR b"))
            .filter(Expr::raw("c OR d"))
            .build();
        assert_eq!(
            filtered.build(&mut Vec::new(), 0),
            "MAX(\"x\") FILTER (WHERE (a OR b) AND (c OR d))"
        );
        assert_eq!(
            Expr::col("x").count_distinct().build(&mut Vec::new(), 0),
            "COUNT(DISTINCT \"x\")"
        );
    }

    #[test]
    fn reject_distinct_windows_before_collecting_their_binds() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let expr = Aggregate::avg(Expr::col("x").add(1_i64))
                .distinct()
                .build()
                .over()
                .build();
            let mut params = vec![Value::Int(2)];
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                expr.build_with_dialect(dialect, &mut params, 0)
            }));
            assert!(result.is_err());
            assert_eq!(params, [Value::Int(2)]);
        }
    }
}
