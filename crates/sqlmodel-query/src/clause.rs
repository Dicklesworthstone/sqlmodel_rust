//! SQL clause types (WHERE, ORDER BY, LIMIT, etc.)

use crate::expr::{Dialect, Expr};
use sqlmodel_core::Value;

/// The locks acquired by a SELECT and how it handles rows locked elsewhere.
///
/// Execute locking reads inside a transaction, for example through
/// [`crate::TransactionReader`], and keep that transaction open while updating
/// the claimed rows. `SKIP LOCKED` is useful for competing queue workers; it
/// deliberately omits unavailable rows and does not provide a complete snapshot.
///
/// Update locks support `NOWAIT` and `SKIP LOCKED` on PostgreSQL, MySQL 8+ and
/// MariaDB 10.6+. Shared locks use `FOR SHARE` on PostgreSQL and the portable
/// `LOCK IN SHARE MODE` on MySQL/MariaDB. Nonblocking shared locks are PostgreSQL
/// only because MySQL and MariaDB require different syntax for them. SQLite
/// does not support these row locks and is rejected before query execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowLock {
    strength: RowLockStrength,
    wait: RowLockWait,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowLockStrength {
    Update,
    NoKeyUpdate,
    Share,
    KeyShare,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowLockWait {
    Wait,
    NoWait,
    SkipLocked,
}

impl RowLock {
    /// Lock selected rows against concurrent updates and other locking reads.
    pub const fn update() -> Self {
        Self {
            strength: RowLockStrength::Update,
            wait: RowLockWait::Wait,
        }
    }

    /// Protect rows from changes while allowing other shared locking reads.
    pub const fn share() -> Self {
        Self {
            strength: RowLockStrength::Share,
            wait: RowLockWait::Wait,
        }
    }

    /// PostgreSQL update locks that still allow foreign-key key-share locks.
    pub const fn no_key_update() -> Self {
        Self {
            strength: RowLockStrength::NoKeyUpdate,
            wait: RowLockWait::Wait,
        }
    }

    /// PostgreSQL locks protecting a referenced key while allowing non-key updates.
    pub const fn key_share() -> Self {
        Self {
            strength: RowLockStrength::KeyShare,
            wait: RowLockWait::Wait,
        }
    }

    /// Fail immediately if another transaction holds an incompatible row lock.
    /// Replaces an earlier `skip_locked` or `wait` policy.
    pub const fn nowait(mut self) -> Self {
        self.wait = RowLockWait::NoWait;
        self
    }

    /// Omit rows with incompatible locks instead of waiting for them.
    /// Replaces an earlier `nowait` or `wait` policy.
    pub const fn skip_locked(mut self) -> Self {
        self.wait = RowLockWait::SkipLocked;
        self
    }

    /// Wait for incompatible locks, restoring the default policy.
    pub const fn wait(mut self) -> Self {
        self.wait = RowLockWait::Wait;
        self
    }

    pub(crate) const fn skips_locked(self) -> bool {
        matches!(self.wait, RowLockWait::SkipLocked)
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn validate(self, dialect: Dialect) -> sqlmodel_core::Result<()> {
        use sqlmodel_core::Error;
        if dialect == Dialect::Sqlite {
            return Err(Error::Custom(
                "SQLite does not support SELECT row locks".into(),
            ));
        }
        if dialect == Dialect::Mysql {
            if matches!(
                self.strength,
                RowLockStrength::NoKeyUpdate | RowLockStrength::KeyShare
            ) {
                return Err(Error::Custom(
                    "NO KEY UPDATE and KEY SHARE locks require PostgreSQL".into(),
                ));
            }
            if self.strength == RowLockStrength::Share && self.wait != RowLockWait::Wait {
                return Err(Error::Custom(
                    "nonblocking shared locks require PostgreSQL; MySQL and MariaDB use different shared-lock syntax".into(),
                ));
            }
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn validate_select(
        self,
        dialect: Dialect,
        distinct: bool,
        grouped: bool,
    ) -> sqlmodel_core::Result<()> {
        self.validate(dialect)?;
        if dialect == Dialect::Postgres && (distinct || grouped) {
            return Err(sqlmodel_core::Error::Custom(
                "PostgreSQL row locks cannot be combined with DISTINCT, GROUP BY or HAVING".into(),
            ));
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn append(
        self,
        sql: &mut String,
        dialect: Dialect,
        eager_root: Option<&str>,
    ) -> sqlmodel_core::Result<()> {
        self.validate(dialect)?;
        sql.push_str(match (self.strength, dialect) {
            (RowLockStrength::Update, _) => " FOR UPDATE",
            (RowLockStrength::NoKeyUpdate, _) => " FOR NO KEY UPDATE",
            (RowLockStrength::Share, Dialect::Mysql) => " LOCK IN SHARE MODE",
            (RowLockStrength::Share, _) => " FOR SHARE",
            (RowLockStrength::KeyShare, _) => " FOR KEY SHARE",
        });
        // PostgreSQL cannot lock the nullable sides of eager LEFT JOINs.
        if dialect == Dialect::Postgres
            && let Some(table) = eager_root
        {
            sql.push_str(" OF ");
            // PostgreSQL requires an unqualified relation here even when
            // FROM names its schema. Reuse the identifier-aware splitter:
            // dots and escaped quotes inside the final identifier are data.
            let relation = sqlmodel_core::field::split_foreign_key_reference(table)
                .map_or(table.trim(), |(_, relation)| relation);
            sql.push_str(&dialect.quote_table(relation));
        }
        sql.push_str(match self.wait {
            RowLockWait::Wait => "",
            RowLockWait::NoWait => " NOWAIT",
            RowLockWait::SkipLocked => " SKIP LOCKED",
        });
        Ok(())
    }
}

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
    fn row_locks_render_backend_strengths_and_exclusive_wait_policies() {
        for (dialect, lock, expected) in [
            (Dialect::Postgres, RowLock::update(), " FOR UPDATE"),
            (
                Dialect::Postgres,
                RowLock::update().skip_locked(),
                " FOR UPDATE SKIP LOCKED",
            ),
            (
                Dialect::Postgres,
                RowLock::share().nowait(),
                " FOR SHARE NOWAIT",
            ),
            (
                Dialect::Postgres,
                RowLock::no_key_update().skip_locked(),
                " FOR NO KEY UPDATE SKIP LOCKED",
            ),
            (
                Dialect::Postgres,
                RowLock::key_share().nowait(),
                " FOR KEY SHARE NOWAIT",
            ),
            (
                Dialect::Mysql,
                RowLock::update().nowait(),
                " FOR UPDATE NOWAIT",
            ),
            (
                Dialect::Mysql,
                RowLock::update().skip_locked(),
                " FOR UPDATE SKIP LOCKED",
            ),
            (Dialect::Mysql, RowLock::share(), " LOCK IN SHARE MODE"),
        ] {
            let mut sql = String::from("SELECT 1");
            lock.append(&mut sql, dialect, None).unwrap();
            assert_eq!(sql, format!("SELECT 1{expected}"));
        }
        let mut sql = String::new();
        RowLock::update()
            .nowait()
            .skip_locked()
            .append(&mut sql, Dialect::Postgres, Some("tenant.order"))
            .unwrap();
        assert_eq!(sql, " FOR UPDATE OF \"order\" SKIP LOCKED");
        let mut sql = String::new();
        RowLock::share()
            .skip_locked()
            .nowait()
            .wait()
            .append(&mut sql, Dialect::Mysql, None)
            .unwrap();
        assert_eq!(sql, " LOCK IN SHARE MODE");
    }

    #[test]
    fn postgres_eager_lock_targets_preserve_quoted_dots_and_escaped_quotes() {
        for (table, target) in [
            ("tenant.order", "\"order\""),
            (r#""tenant.one"."order.queue""#, r#""order.queue""#),
            (r#""tenant"."or""der.queue""#, r#""or""der.queue""#),
            (r#""order.queue""#, r#""order.queue""#),
            (r#" "tenant" . "order.queue" "#, r#""order.queue""#),
        ] {
            let mut sql = String::new();
            RowLock::share()
                .nowait()
                .append(&mut sql, Dialect::Postgres, Some(table))
                .unwrap();
            assert_eq!(sql, format!(" FOR SHARE OF {target} NOWAIT"));
        }
    }

    #[test]
    fn unsupported_row_locks_fail_before_appending_any_sql() {
        for dialect in [Dialect::Sqlite, Dialect::Mysql] {
            for lock in [
                RowLock::update(),
                RowLock::share(),
                RowLock::share().nowait(),
                RowLock::share().skip_locked(),
                RowLock::no_key_update(),
                RowLock::key_share(),
            ] {
                if dialect == Dialect::Mysql
                    && [RowLock::update(), RowLock::share()].contains(&lock)
                {
                    continue;
                }
                let mut sql = String::from("before");
                assert!(lock.append(&mut sql, dialect, None).is_err());
                assert_eq!(sql, "before");
            }
        }
    }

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
