//! Dialect-aware subquery builders.

use crate::clause::{Limit, Offset, OrderBy, RowLock, Where, append_pagination};
use crate::expr::{Dialect, Expr};
use crate::join::Join;
use sqlmodel_core::{FieldInfo, Value};
use std::sync::{Arc, OnceLock};

type RenderedQuery = (String, Vec<Value>);

/// A completed typed SELECT embedded in an expression. Its row decoder is
/// irrelevant here, but its result width and fallible dialect renderer are not.
#[doc(hidden)]
pub struct SetSubquery {
    width: Option<usize>,
    pub(crate) exists_scope: bool,
    pub(crate) membership_scope: bool,
    render: Box<dyn Fn(Dialect) -> sqlmodel_core::Result<RenderedQuery> + Send + Sync>,
    // The same immutable expression can be validated and rendered repeatedly,
    // or shared by queries on different backends. Cache the unshifted SQL only.
    rendered: [OnceLock<RenderedQuery>; 3],
}

impl std::fmt::Debug for SetSubquery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SetSubquery")
            .field("width", &self.width)
            .finish_non_exhaustive()
    }
}

impl SetSubquery {
    pub(crate) fn new(query: impl crate::SetQuery) -> Arc<Self> {
        Arc::new(Self {
            width: query.projection_width(),
            exists_scope: query.requires_subquery_scope(true),
            membership_scope: query.requires_subquery_scope(false),
            render: Box::new(move |dialect| query.render_operand(dialect)),
            rendered: std::array::from_fn(|_| OnceLock::new()),
        })
    }

    /// A value subquery must have a known width. EXISTS accepts any projection.
    #[allow(clippy::result_large_err)]
    pub(crate) fn prepare(
        &self,
        dialect: Dialect,
        required_width: Option<usize>,
    ) -> sqlmodel_core::Result<&RenderedQuery> {
        if let Some(expected) = required_width {
            match self.width {
                Some(actual) if actual == expected && expected > 0 => {}
                Some(actual) => {
                    return Err(sqlmodel_core::Error::Custom(format!(
                        "subquery requires {expected} projected column(s), got {actual}"
                    )));
                }
                None => {
                    return Err(sqlmodel_core::Error::Custom(
                        "value subqueries require a known projection width; use project()".into(),
                    ));
                }
            }
        }
        let slot = &self.rendered[match dialect {
            Dialect::Postgres => 0,
            Dialect::Sqlite => 1,
            Dialect::Mysql => 2,
        }];
        if let Some(rendered) = slot.get() {
            return Ok(rendered);
        }
        let rendered = (self.render)(dialect)?;
        if rendered
            .1
            .iter()
            .any(|value| matches!(value, Value::Default))
        {
            return Err(sqlmodel_core::Error::Custom(
                "DEFAULT cannot be bound as a subquery parameter".into(),
            ));
        }
        Ok(slot.get_or_init(|| rendered))
    }
}

/// Non-generic SELECT representation for subqueries.
///
/// This is used to defer SQL generation until a specific dialect is known.
#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct SelectQuery {
    /// Table name for FROM clause
    pub table: String,
    /// Columns to select (empty = all)
    pub columns: Vec<String>,
    /// Fields available for a default joined projection of a schema-qualified SQLite table.
    /// `Select::into_query` supplies the model's fields. For a manually constructed query,
    /// use `None` to keep the raw wildcard or supply `Some(ModelType::fields())`.
    pub model_fields: Option<&'static [FieldInfo]>,
    /// WHERE clause conditions
    pub where_clause: Option<Where>,
    /// ORDER BY clauses
    pub order_by: Vec<OrderBy>,
    /// JOIN clauses
    pub joins: Vec<Join>,
    /// LIMIT clause
    pub limit: Option<Limit>,
    /// OFFSET clause
    pub offset: Option<Offset>,
    /// GROUP BY columns
    pub group_by: Vec<String>,
    /// HAVING clause
    pub having: Option<Where>,
    /// DISTINCT flag
    pub distinct: bool,
    /// Row lock strength and waiting policy.
    pub row_lock: Option<RowLock>,
    /// Restrict PostgreSQL locks to the FROM relation when generated joins
    /// contain nullable children. Preserve this when composing model queries.
    pub lock_root_only: bool,
}

/// SQLite accepts `schema.table.column` but rejects `schema.table.*`. Using
/// `table.*` instead can expand multiple tables with the same basename.
pub(crate) fn default_projection(
    dialect: Dialect,
    table: &str,
    fields: Option<&[FieldInfo]>,
    joined: bool,
) -> String {
    if !joined {
        return "*".to_owned();
    }
    let source = dialect.quote_table(table);
    if dialect == Dialect::Sqlite
        && table.contains('.')
        && let Some(fields) = fields
    {
        return mapped_projection(dialect, &source, fields);
    }
    format!("{source}.*")
}

/// Enumerate the mapped columns in model order with stable result labels.
pub(crate) fn mapped_projection(dialect: Dialect, source: &str, fields: &[FieldInfo]) -> String {
    let columns: Vec<_> = fields
        .iter()
        .filter(|field| !field.computed)
        .map(|field| {
            let column = dialect.quote_identifier(field.column_name);
            format!("{source}.{column} AS {column}")
        })
        .collect();
    // A model can consist entirely of serialization-only fields.
    if columns.is_empty() {
        return "1".to_owned();
    }
    columns.join(", ")
}

impl SelectQuery {
    /// Preflight query policies and recursively nested expressions and JOINs.
    #[allow(clippy::result_large_err)]
    pub(crate) fn validate_for_query(&self, dialect: Dialect) -> sqlmodel_core::Result<()> {
        if let Some(lock) = self.row_lock {
            lock.validate_select(
                dialect,
                self.distinct,
                !self.group_by.is_empty() || self.having.is_some(),
            )?;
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

    /// Build the SQL query and parameters with a specific dialect.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        self.build_query(dialect, false)
    }

    /// Preflight row-lock policies and nested queries before rendering SQL.
    #[allow(clippy::result_large_err)]
    pub fn try_build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.validate_for_query(dialect)?;
        Ok(self.build_with_dialect(dialect))
    }

    fn build_query(&self, dialect: Dialect, for_exists: bool) -> (String, Vec<Value>) {
        self.validate_for_query(dialect)
            .expect("invalid SELECT subquery");
        let mut sql = String::new();
        let mut params = Vec::new();

        // SELECT
        sql.push_str("SELECT ");
        if self.distinct {
            sql.push_str("DISTINCT ");
        }

        if for_exists && self.columns.is_empty() && !self.distinct {
            sql.push('1');
        } else if self.columns.is_empty() {
            sql.push_str(&default_projection(
                dialect,
                &self.table,
                self.model_fields,
                !self.joins.is_empty(),
            ));
        } else {
            sql.push_str(&self.columns.join(", "));
        }

        // FROM
        sql.push_str(" FROM ");
        sql.push_str(&dialect.quote_table(&self.table));

        // JOINs
        for join in &self.joins {
            sql.push_str(&join.build_with_dialect(dialect, &mut params, 0));
        }

        // WHERE
        if let Some(where_clause) = &self.where_clause {
            let (where_sql, where_params) = where_clause.build_with_dialect(dialect, params.len());
            sql.push_str(" WHERE ");
            sql.push_str(&where_sql);
            params.extend(where_params);
        }

        // GROUP BY
        if !self.group_by.is_empty() {
            sql.push_str(" GROUP BY ");
            sql.push_str(&self.group_by.join(", "));
        }

        // HAVING
        if let Some(having) = &self.having {
            let (having_sql, having_params) = having.build_with_dialect(dialect, params.len());
            sql.push_str(" HAVING ");
            sql.push_str(&having_sql);
            params.extend(having_params);
        }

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

        if let Some(lock) = self.row_lock {
            lock.append(
                &mut sql,
                dialect,
                self.lock_root_only.then_some(self.table.as_str()),
            )
            .expect("invalid SELECT row-lock policy");
        }

        (sql, params)
    }

    /// Build an EXISTS subquery without changing the number of selected rows.
    ///
    /// A plain SELECT * can use SELECT 1. Explicit projections may contain
    /// aggregates, and DISTINCT plus OFFSET depends on the projected values,
    /// so those projections and pagination must be retained.
    pub fn build_exists_subquery_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        // GROUP BY and ORDER BY can address result columns by position. A
        // constant projection would turn GROUP BY 1 into a single group and
        // make ORDER BY 2 out of range. Keep the original SELECT in its own
        // scope so an engine optimizing EXISTS cannot discard its projection.
        let positional = self.columns.is_empty()
            && (self
                .group_by
                .iter()
                .any(|term| could_use_ordinal(term, dialect))
                || self
                    .order_by
                    .iter()
                    .any(|order| ordinal_order(&order.expr, dialect)));
        let (sql, params) = self.build_query(dialect, !positional);
        // Some engines discard DISTINCT directly inside EXISTS. With OFFSET
        // that can turn one distinct row into multiple rows before skipping.
        if positional || (self.distinct && self.offset.is_some()) {
            (format!("SELECT 1 FROM ({sql}) AS exists_rows"), params)
        } else {
            (sql, params)
        }
    }
}

// A position is a standalone integer term, possibly parenthesized. Numeric
// arguments inside functions and operators are ordinary expressions. Promoting
// those to SELECT * can invalidate GROUP BY on PostgreSQL and strict MySQL.
fn could_use_ordinal(sql: &str, dialect: Dialect) -> bool {
    if !sql.bytes().any(|b| b.is_ascii_digit()) {
        return false;
    }
    let bytes = sql.as_bytes();
    let mut term = String::with_capacity(sql.len());
    let mut i = 0;
    while i < bytes.len() {
        if let Some(end) = crate::expr::opaque_sql_token_end(sql, i, dialect) {
            // A comment separates tokens. Quoted strings/identifiers are one
            // nonnumeric token regardless of the punctuation in their body.
            let comment = matches!(bytes[i], b'/' | b'-' | b'#');
            term.push(if comment { ' ' } else { 'x' });
            i = end;
            continue;
        }
        term.push(char::from(bytes[i]));
        i += 1;
    }
    ordinal_list(&term)
}

// Quotes and comments have already been replaced, so only grouping
// parentheses can carry commas across terms at this point.
fn ordinal_list(sql: &str) -> bool {
    let mut depth = 0_u32;
    sql.split(|c| {
        match c {
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' => return depth == 0,
            _ => {}
        }
        false
    })
    .any(is_ordinal)
}

fn is_ordinal(sql: &str) -> bool {
    // SQLite permits COLLATE on a positional reference. Quoted collation
    // names have already been reduced to a single token.
    let mut sql = sql.trim();
    loop {
        if let Some(inner) = sql.strip_prefix('(').and_then(|s| s.strip_suffix(')')) {
            sql = inner.trim();
            if sql.contains(',') {
                return ordinal_list(sql);
            }
        } else if let Some(rest) = sql.strip_prefix('+') {
            sql = rest.trim_start();
        } else if let Some((prefix, direction)) = sql.rsplit_once(char::is_whitespace)
            && (direction.eq_ignore_ascii_case("asc") || direction.eq_ignore_ascii_case("desc"))
        {
            sql = prefix.trim_end();
        } else if let Some((prefix, argument)) = sql.rsplit_once(char::is_whitespace)
            && let Some((expr, keyword)) = prefix.trim_end().rsplit_once(char::is_whitespace)
            && (keyword.eq_ignore_ascii_case("collate")
                || (keyword.eq_ignore_ascii_case("nulls")
                    && (argument.eq_ignore_ascii_case("first")
                        || argument.eq_ignore_ascii_case("last"))))
        {
            sql = expr.trim_end();
        } else {
            break;
        }
    }
    // Unlike a function argument, an element of ROLLUP, CUBE or GROUPING
    // SETS can itself be a positional grouping term.
    if let Some((name, args)) = sql.split_once('(')
        && let Some(arguments) = args.strip_suffix(')')
    {
        let mut words = name.split_ascii_whitespace();
        let grouping = match (words.next(), words.next(), words.next()) {
            (Some(op), None, None) => {
                op.eq_ignore_ascii_case("rollup") || op.eq_ignore_ascii_case("cube")
            }
            (Some(op), Some(sets), None) => {
                op.eq_ignore_ascii_case("grouping") && sets.eq_ignore_ascii_case("sets")
            }
            _ => false,
        };
        return grouping && ordinal_list(arguments);
    }
    if let Some(hex) = sql.strip_prefix("0x").or_else(|| sql.strip_prefix("0X")) {
        !hex.is_empty() && hex.bytes().all(|b| b.is_ascii_hexdigit() || b == b'_')
    } else {
        sql.starts_with(|c: char| c.is_ascii_digit())
            && sql.bytes().all(|b| b.is_ascii_digit() || b == b'_')
    }
}

fn ordinal_order(expr: &Expr, dialect: Dialect) -> bool {
    match expr {
        Expr::Raw(term) => could_use_ordinal(term, dialect),
        Expr::Paren(inner) => ordinal_order(inner, dialect),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguish_result_positions_from_numeric_sql_expressions() {
        for dialect in [Dialect::Sqlite, Dialect::Mysql, Dialect::Postgres] {
            for term in [
                "1",
                "(+2)",
                "category, /* position */ 2",
                "2 DESC NULLS LAST, name",
            ] {
                assert!(could_use_ordinal(term, dialect), "{term}");
            }
            for term in [
                "substr(name, 1, 2)",
                "2 * price",
                "coalesce(name, '1,2')",
                "col2",
            ] {
                assert!(!could_use_ordinal(term, dialect), "{term}");
            }
        }
        for term in ["ROLLUP(1)", "CUBE((2))", "GROUPING SETS ((1, 2), ())"] {
            assert!(could_use_ordinal(term, Dialect::Postgres), "{term}");
        }
        assert!(!could_use_ordinal(
            "ROLLUP(substr(name,1,2))",
            Dialect::Postgres
        ));
        assert!(could_use_ordinal("2 COLLATE nocase", Dialect::Sqlite));
    }
}
