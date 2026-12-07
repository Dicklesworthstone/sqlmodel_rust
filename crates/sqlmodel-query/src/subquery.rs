//! Dialect-aware subquery builders.

use crate::clause::{Limit, Offset, OrderBy, Where, append_pagination};
use crate::expr::{Dialect, Expr};
use crate::join::Join;
use sqlmodel_core::{FieldInfo, Value};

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
    /// FOR UPDATE flag
    pub for_update: bool,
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
    /// Visit structured expressions, including recursively deferred JOINs.
    /// Raw SQL projections and fragments have no expression tree to inspect.
    pub(crate) fn visit_expressions<E>(
        &self,
        visit: &mut impl FnMut(&Expr) -> Result<(), E>,
    ) -> Result<(), E> {
        for predicate in [&self.where_clause, &self.having].into_iter().flatten() {
            visit(predicate.expression())?;
        }
        for order in &self.order_by {
            visit(&order.expr)?;
        }
        for join in &self.joins {
            visit(&join.on)?;
            if let Some(subquery) = &join.subquery {
                subquery.visit_expressions(visit)?;
            }
        }
        Ok(())
    }

    /// Build the SQL query and parameters with a specific dialect.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        self.build_query(dialect, false)
    }

    fn build_query(&self, dialect: Dialect, for_exists: bool) -> (String, Vec<Value>) {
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

        // FOR UPDATE
        if self.for_update {
            sql.push_str(" FOR UPDATE");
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
            && (self.group_by.iter().any(|term| could_use_ordinal(term))
                || self.order_by.iter().any(|order| ordinal_order(&order.expr)));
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

// A position must contain a numeric token. Named columns, including quoted
// names, and SQL fragments without digits do not depend on the result width.
// Preserve opaque fragments conservatively (including lists and comments).
fn could_use_ordinal(term: &str) -> bool {
    let term = term.trim();
    term.bytes().any(|b| b.is_ascii_digit())
        && !term.split('.').all(|part| {
            let mut bytes = part.bytes();
            bytes.next().is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
                && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
}

fn ordinal_order(expr: &Expr) -> bool {
    match expr {
        Expr::Raw(term) => could_use_ordinal(term),
        Expr::Paren(inner) => ordinal_order(inner),
        _ => false,
    }
}
