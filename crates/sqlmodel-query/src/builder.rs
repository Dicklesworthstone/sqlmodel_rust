//! Query builders for INSERT, UPDATE, DELETE operations.
//!
//! This module provides fluent builders for CRUD operations with support for:
//! - RETURNING clause (PostgreSQL)
//! - Bulk inserts
//! - UPSERT (ON CONFLICT)
//! - Explicit column SET for updates
//! - Model-based deletes

use crate::clause::Where;
use crate::expr::{Dialect, Expr};
use asupersync::{Cx, Outcome};
use sqlmodel_core::{
    Connection, FieldInfo, InheritanceStrategy, Model, Row, TransactionOps, Value,
};
use std::collections::HashSet;
use std::future::Future;
use std::marker::PhantomData;

/// Statement execution inside a transaction owned by the caller.
///
/// This interface deliberately has no transaction lifecycle operations. Typed
/// transactions implement it automatically. Owners of a transaction begun
/// through a connection (such as a Session) can provide a borrowing executor
/// that enforces their budget and forwards statements without committing.
///
/// The caller must roll back its transaction after a failed or cancelled DML
/// operation; this interface neither starts a transaction nor owns its cleanup.
pub trait DmlExecutor {
    /// Execute a statement and return its affected-row count.
    fn execute_dml(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, sqlmodel_core::Error>> + Send;

    /// Execute a query and return its first row.
    fn query_one_dml(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, sqlmodel_core::Error>> + Send;
}

impl<Tx: TransactionOps> DmlExecutor for Tx {
    fn execute_dml(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<u64, sqlmodel_core::Error>> + Send {
        TransactionOps::execute(self, cx, sql, params)
    }

    fn query_one_dml(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Option<Row>, sqlmodel_core::Error>> + Send {
        TransactionOps::query_one(self, cx, sql, params)
    }
}

fn is_joined_inheritance_child<M: Model>() -> bool {
    let inh = M::inheritance();
    inh.strategy == InheritanceStrategy::Joined && inh.parent.is_some()
}

fn log_inheritance_mapping<M: Model>() {
    let inh = M::inheritance();
    if inh.strategy != InheritanceStrategy::None {
        tracing::debug!(
            target: "sqlmodel_query::inheritance",
            model = %M::TABLE_NAME,
            strategy = ?inh.strategy,
            parent = ?inh.parent,
            discriminator = ?inh.discriminator_column,
            "resolved inheritance mapping"
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinedTableTarget {
    Parent,
    Child,
}

type JoinedSetPairs = Vec<(&'static str, Value)>;

#[allow(clippy::result_large_err)]
fn joined_parent_meta<M: Model>()
-> Result<(&'static str, &'static [FieldInfo]), sqlmodel_core::Error> {
    let inh = M::inheritance();
    let Some(parent_table) = inh.parent else {
        return Err(sqlmodel_core::Error::Custom(
            "joined-table inheritance child missing parent table metadata".to_string(),
        ));
    };
    let Some(parent_fields_fn) = inh.parent_fields_fn else {
        return Err(sqlmodel_core::Error::Custom(
            "joined-table inheritance child missing parent_fields_fn metadata".to_string(),
        ));
    };
    Ok((parent_table, parent_fields_fn()))
}

#[allow(clippy::result_large_err)]
fn classify_joined_column<M: Model>(
    column: &str,
    parent_table: &'static str,
    parent_fields: &'static [FieldInfo],
) -> Result<(JoinedTableTarget, &'static str), sqlmodel_core::Error> {
    let child_fields = M::fields();

    let child_lookup = |name: &str| -> Option<&'static str> {
        child_fields
            .iter()
            .find(|f| f.column_name == name)
            .map(|f| f.column_name)
    };
    let parent_lookup = |name: &str| -> Option<&'static str> {
        parent_fields
            .iter()
            .find(|f| f.column_name == name)
            .map(|f| f.column_name)
    };

    if let Some((table, col)) = column.split_once('.') {
        if table == parent_table {
            return parent_lookup(col)
                .map(|c| (JoinedTableTarget::Parent, c))
                .ok_or_else(|| {
                    sqlmodel_core::Error::Custom(format!(
                        "unknown parent column '{col}' for joined-table inheritance child"
                    ))
                });
        }
        if table == M::TABLE_NAME {
            return child_lookup(col)
                .map(|c| (JoinedTableTarget::Child, c))
                .ok_or_else(|| {
                    sqlmodel_core::Error::Custom(format!(
                        "unknown child column '{col}' for joined-table inheritance child"
                    ))
                });
        }
        return Err(sqlmodel_core::Error::Custom(format!(
            "unknown table qualifier '{table}' for joined-table inheritance DML; expected '{}' or '{}'",
            parent_table,
            M::TABLE_NAME
        )));
    }

    let in_parent = parent_lookup(column);
    let in_child = child_lookup(column);
    match (in_parent, in_child) {
        (Some(c), None) => Ok((JoinedTableTarget::Parent, c)),
        (None, Some(c)) => Ok((JoinedTableTarget::Child, c)),
        (Some(_), Some(_)) => Err(sqlmodel_core::Error::Custom(format!(
            "ambiguous joined-table inheritance column '{column}' exists in both parent and child tables; qualify as '{parent_table}.{column}' or '{}.{column}'",
            M::TABLE_NAME
        ))),
        (None, None) => Err(sqlmodel_core::Error::Custom(format!(
            "unknown joined-table inheritance column '{column}'"
        ))),
    }
}

#[allow(clippy::result_large_err)]
fn build_joined_pk_select_sql<M: Model>(
    dialect: Dialect,
    where_clause: Option<&Where>,
    param_offset: usize,
) -> Result<(String, Vec<Value>), sqlmodel_core::Error> {
    let (parent_table, _parent_fields) = joined_parent_meta::<M>()?;
    let pk_cols = M::PRIMARY_KEY;
    if pk_cols.is_empty() {
        return Err(sqlmodel_core::Error::Custom(
            "joined-table inheritance DML requires a primary key".to_string(),
        ));
    }

    let child_q = dialect.quote_table(M::TABLE_NAME);
    let parent_q = dialect.quote_table(parent_table);
    let mut sql = String::new();
    sql.push_str("SELECT ");
    // Always select PK columns from the child table to avoid ambiguity.
    sql.push_str(
        &pk_cols
            .iter()
            .map(|c| format!("{child_q}.{}", dialect.quote_identifier(c)))
            .collect::<Vec<_>>()
            .join(", "),
    );
    sql.push_str(" FROM ");
    sql.push_str(&child_q);
    sql.push_str(" JOIN ");
    sql.push_str(&parent_q);
    sql.push_str(" ON ");
    sql.push_str(
        &pk_cols
            .iter()
            .map(|c| {
                let c = dialect.quote_identifier(c);
                format!("{child_q}.{c} = {parent_q}.{c}")
            })
            .collect::<Vec<_>>()
            .join(" AND "),
    );

    let mut params = Vec::new();
    if let Some(w) = where_clause {
        let (where_sql, where_params) = w.build_with_dialect(dialect, param_offset);
        sql.push_str(" WHERE ");
        sql.push_str(&where_sql);
        params.extend(where_params);
    }

    if dialect != Dialect::Sqlite {
        sql.push_str(" FOR UPDATE");
    }
    Ok((sql, params))
}

#[allow(clippy::result_large_err)]
fn extract_pk_values_from_rows(
    rows: Vec<Row>,
    pk_col_count: usize,
) -> Result<Vec<Vec<Value>>, sqlmodel_core::Error> {
    let mut pk_values = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() < pk_col_count {
            return Err(sqlmodel_core::Error::Custom(format!(
                "primary-key lookup returned {} columns; expected at least {}",
                row.len(),
                pk_col_count
            )));
        }
        let mut vals = Vec::with_capacity(pk_col_count);
        for i in 0..pk_col_count {
            let Some(v) = row.get(i) else {
                return Err(sqlmodel_core::Error::Custom(format!(
                    "primary-key lookup missing column index {i}"
                )));
            };
            vals.push(v.clone());
        }
        pk_values.push(vals);
    }
    Ok(pk_values)
}

async fn select_joined_pk_values_in_tx<Tx: TransactionOps, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    where_clause: Option<&Where>,
) -> Outcome<Vec<Vec<Value>>, sqlmodel_core::Error> {
    let pk_cols = M::PRIMARY_KEY;
    let (pk_sql, pk_params) = match build_joined_pk_select_sql::<M>(dialect, where_clause, 0) {
        Ok(v) => v,
        Err(e) => return Outcome::Err(e),
    };
    match tx.query(cx, &pk_sql, &pk_params).await {
        Outcome::Ok(rows) => match extract_pk_values_from_rows(rows, pk_cols.len()) {
            Ok(vals) => Outcome::Ok(vals),
            Err(e) => Outcome::Err(e),
        },
        Outcome::Err(e) => Outcome::Err(e),
        Outcome::Cancelled(r) => Outcome::Cancelled(r),
        Outcome::Panicked(p) => Outcome::Panicked(p),
    }
}

#[allow(clippy::result_large_err)]
fn split_explicit_joined_sets<M: Model>(
    explicit_sets: &[SetClause],
    parent_table: &'static str,
    parent_fields: &'static [FieldInfo],
) -> Result<(JoinedSetPairs, JoinedSetPairs), sqlmodel_core::Error> {
    let mut parent_sets = Vec::new();
    let mut child_sets = Vec::new();

    for set in explicit_sets {
        let (target, col) = classify_joined_column::<M>(&set.column, parent_table, parent_fields)?;
        if M::PRIMARY_KEY.contains(&col) {
            return Err(sqlmodel_core::Error::Custom(format!(
                "joined-table inheritance update does not support setting primary key column '{col}'"
            )));
        }
        match target {
            JoinedTableTarget::Parent => parent_sets.push((col, set.value.clone())),
            JoinedTableTarget::Child => child_sets.push((col, set.value.clone())),
        }
    }

    Ok((parent_sets, child_sets))
}

/// Match exactly one complete model identity. The public SQL builders are
/// infallible, so an instance without a usable identity must match zero rows.
fn model_key_predicate(
    columns: &[&str],
    values: Vec<Value>,
    table: Option<(&str, Dialect)>,
) -> Expr {
    if columns.len() != values.len()
        || values
            .iter()
            .any(|v| matches!(v, Value::Null | Value::Default))
    {
        return Expr::raw("1 = 0");
    }
    columns
        .iter()
        .zip(values)
        .map(|(&column, value)| {
            let expr = match table {
                // Model table names may include a schema. The expression API's
                // qualifier is a single name (including aliases with dots).
                Some((table, dialect)) => Expr::raw(format!(
                    "{}.{}",
                    dialect.quote_table(table),
                    dialect.quote_identifier(column)
                )),
                None => Expr::col(column),
            };
            expr.eq(value)
        })
        .reduce(Expr::and)
        .unwrap_or_else(|| Expr::raw("1 = 0"))
}

/// The WHERE fragment (without the keyword) an UPDATE or DELETE uses: the
/// explicit filter with any single-table-inheritance discriminator folded in,
/// or, for a model instance, its primary key (plus the discriminator). Shared
/// by the statement builders and the MySQL RETURNING fallback, which must read
/// the affected rows with exactly the predicate the statement used.
fn dml_where_fragment<M: Model>(
    dialect: Dialect,
    where_clause: Option<&Where>,
    model: Option<&M>,
    param_offset: usize,
) -> (String, Vec<Value>) {
    let where_clause = where_clause.cloned().or_else(|| {
        model.map(|m| {
            Where::new(model_key_predicate(
                M::PRIMARY_KEY,
                m.primary_key_value(),
                None,
            ))
        })
    });
    let predicate = match (where_clause, crate::select::sti_discriminator_filter::<M>()) {
        (Some(w), Some(d)) => Some(w.and(d)),
        (None, Some(d)) => Some(Where::new(d)),
        (w, None) => w,
    };
    predicate.map_or_else(Default::default, |w| {
        w.build_with_dialect(dialect, param_offset)
    })
}

/// Freeze the rows represented by a MySQL RETURNING operation. A consistent
/// (nonlocking) read is not sufficient: InnoDB UPDATE and DELETE use current
/// reads and can otherwise mutate a different set than the preceding SELECT.
#[allow(clippy::result_large_err)]
fn mysql_returning_target<M: Model>(
    where_clause: Option<&Where>,
    model: Option<&M>,
    full_rows: bool,
) -> Result<(String, Vec<Value>), sqlmodel_core::Error> {
    let keys = M::PRIMARY_KEY;
    if keys.is_empty() {
        return Err(sqlmodel_core::Error::Custom(
            "MySQL UPDATE/DELETE RETURNING requires a primary key".into(),
        ));
    }
    let dialect = Dialect::Mysql;
    let columns = quoted_list(dialect, keys);
    let projection = if full_rows { "*" } else { &columns };
    let mut sql = format!(
        "SELECT {projection} FROM {}",
        dialect.quote_table(M::TABLE_NAME)
    );
    let (predicate, params) = dml_where_fragment::<M>(dialect, where_clause, model, 0);
    if !predicate.is_empty() {
        sql.push_str(" WHERE ");
        sql.push_str(&predicate);
    }
    sql.push_str(&format!(" ORDER BY {columns} FOR UPDATE"));
    Ok((sql, params))
}

/// Extract whole key tuples by column name, including from DELETE's full-row
/// snapshot, before any mutation is dispatched.
#[allow(clippy::result_large_err)]
fn mysql_returning_keys<M: Model>(rows: &[Row]) -> Result<Vec<Vec<Value>>, sqlmodel_core::Error> {
    rows.iter()
        .map(|row| {
            M::PRIMARY_KEY
                .iter()
                .map(|&column| match row.get_by_name(column) {
                    Some(value) if !matches!(value, Value::Null | Value::Default) => {
                        Ok(value.clone())
                    }
                    _ => Err(sqlmodel_core::Error::Custom(format!(
                        "MySQL RETURNING target has no complete primary key column {column}"
                    ))),
                })
                .collect()
        })
        .collect()
}

fn mysql_returning_readback<M: Model>(
    keys: &[Vec<Value>],
    full_rows: bool,
) -> (String, Vec<Value>) {
    let dialect = Dialect::Mysql;
    let (predicate, params) = build_pk_in_where(dialect, M::PRIMARY_KEY, keys, 0);
    let columns = quoted_list(dialect, M::PRIMARY_KEY);
    let projection = if full_rows { "*" } else { &columns };
    (
        format!(
            "SELECT {projection} FROM {} WHERE {predicate} ORDER BY {columns} FOR UPDATE",
            dialect.quote_table(M::TABLE_NAME)
        ),
        params,
    )
}

fn bind_limit(dialect: Dialect) -> usize {
    match dialect {
        Dialect::Sqlite => 32_766,
        Dialect::Postgres | Dialect::Mysql => usize::from(u16::MAX),
    }
}

/// Each key tuple is indivisible. UPDATE assignments occupy the first bind slots.
#[allow(clippy::result_large_err)]
fn keys_per_statement(
    dialect: Dialect,
    key_width: usize,
    reserved: usize,
) -> Result<usize, sqlmodel_core::Error> {
    bind_limit(dialect)
        .saturating_sub(reserved)
        .checked_div(key_width)
        .filter(|&count| count > 0)
        .ok_or_else(|| {
            sqlmodel_core::Error::Custom(
                "no complete primary key fits in the statement's bind parameter budget".into(),
            )
        })
}

fn build_pk_in_where(
    dialect: Dialect,
    pk_cols: &[&'static str],
    pk_values: &[Vec<Value>],
    param_offset: usize,
) -> (String, Vec<Value>) {
    let mut params: Vec<Value> = Vec::new();

    if pk_cols.is_empty() || pk_values.is_empty() {
        return (String::new(), params);
    }

    if pk_cols.len() == 1 {
        let col = dialect.quote_identifier(pk_cols[0]);
        let mut placeholders = Vec::new();
        for vals in pk_values {
            if vals.len() != 1 {
                continue;
            }
            params.push(vals[0].clone());
            placeholders.push(dialect.placeholder(param_offset + params.len()));
        }
        return (format!("{col} IN ({})", placeholders.join(", ")), params);
    }

    // Composite PK: (a,b) IN ((..),(..))
    let cols_tuple = format!("({})", quoted_list(dialect, pk_cols));
    let mut groups = Vec::new();
    for vals in pk_values {
        if vals.len() != pk_cols.len() {
            continue;
        }
        let mut ph = Vec::new();
        for v in vals {
            params.push(v.clone());
            ph.push(dialect.placeholder(param_offset + params.len()));
        }
        groups.push(format!("({})", ph.join(", ")));
    }

    (format!("{cols_tuple} IN ({})", groups.join(", ")), params)
}

fn build_pk_in_where_qualified(
    dialect: Dialect,
    table: &str,
    pk_cols: &[&'static str],
    pk_values: &[Vec<Value>],
    param_offset: usize,
) -> (String, Vec<Value>) {
    let table_q = dialect.quote_table(table);
    let qualified_cols: Vec<String> = pk_cols
        .iter()
        .map(|c| format!("{table_q}.{}", dialect.quote_identifier(c)))
        .collect();

    let mut params: Vec<Value> = Vec::new();
    if qualified_cols.is_empty() || pk_values.is_empty() {
        return (String::new(), params);
    }

    if qualified_cols.len() == 1 {
        let col = &qualified_cols[0];
        let mut placeholders = Vec::new();
        for vals in pk_values {
            if vals.len() != 1 {
                continue;
            }
            params.push(vals[0].clone());
            placeholders.push(dialect.placeholder(param_offset + params.len()));
        }
        return (format!("{col} IN ({})", placeholders.join(", ")), params);
    }

    let cols_tuple = format!("({})", qualified_cols.join(", "));
    let mut groups = Vec::new();
    for vals in pk_values {
        if vals.len() != qualified_cols.len() {
            continue;
        }
        let mut ph = Vec::new();
        for v in vals {
            params.push(v.clone());
            ph.push(dialect.placeholder(param_offset + params.len()));
        }
        groups.push(format!("({})", ph.join(", ")));
    }

    (format!("{cols_tuple} IN ({})", groups.join(", ")), params)
}

fn build_update_sql_for_table_pk_in(
    dialect: Dialect,
    table: &str,
    pk_cols: &[&'static str],
    pk_values: &[Vec<Value>],
    set_pairs: &[(&'static str, Value)],
) -> (String, Vec<Value>) {
    let mut params = Vec::new();
    let mut set_clauses = Vec::new();
    for (col, value) in set_pairs {
        set_clauses.push(format!(
            "{} = {}",
            dialect.quote_identifier(col),
            dialect.placeholder(params.len() + 1)
        ));
        params.push(value.clone());
    }
    if set_clauses.is_empty() {
        return (String::new(), Vec::new());
    }

    let (pk_where, pk_params) = build_pk_in_where(dialect, pk_cols, pk_values, params.len());
    if pk_where.is_empty() {
        return (String::new(), Vec::new());
    }

    let sql = format!(
        "UPDATE {} SET {} WHERE {}",
        dialect.quote_table(table),
        set_clauses.join(", "),
        pk_where
    );
    params.extend(pk_params);
    (sql, params)
}

fn build_delete_sql_for_table_pk_in(
    dialect: Dialect,
    table: &str,
    pk_cols: &[&'static str],
    pk_values: &[Vec<Value>],
) -> (String, Vec<Value>) {
    let (pk_where, pk_params) = build_pk_in_where(dialect, pk_cols, pk_values, 0);
    if pk_where.is_empty() {
        return (String::new(), Vec::new());
    }
    (
        format!(
            "DELETE FROM {} WHERE {pk_where}",
            dialect.quote_table(table)
        ),
        pk_params,
    )
}

#[allow(clippy::result_large_err)]
fn build_joined_child_select_sql_by_pk_in<M: Model>(
    dialect: Dialect,
    pk_cols: &[&'static str],
    pk_values: &[Vec<Value>],
) -> Result<(String, Vec<Value>), sqlmodel_core::Error> {
    let (parent_table, parent_fields) = joined_parent_meta::<M>()?;
    if pk_cols.is_empty() {
        return Err(sqlmodel_core::Error::Custom(
            "joined-table inheritance returning requires a primary key".to_string(),
        ));
    }

    let child_cols: Vec<&'static str> = M::fields().iter().map(|f| f.column_name).collect();
    let parent_cols: Vec<&'static str> = parent_fields.iter().map(|f| f.column_name).collect();

    let child_q = dialect.quote_table(M::TABLE_NAME);
    let parent_q = dialect.quote_table(parent_table);
    let mut col_parts = Vec::new();
    for col in &child_cols {
        col_parts.push(format!(
            "{child_q}.{} AS {}",
            dialect.quote_identifier(col),
            dialect.quote_identifier(&format!("{}__{col}", M::TABLE_NAME))
        ));
    }
    for col in &parent_cols {
        col_parts.push(format!(
            "{parent_q}.{} AS {}",
            dialect.quote_identifier(col),
            dialect.quote_identifier(&format!("{parent_table}__{col}"))
        ));
    }

    let mut sql = String::new();
    sql.push_str("SELECT ");
    sql.push_str(&col_parts.join(", "));
    sql.push_str(" FROM ");
    sql.push_str(&child_q);
    sql.push_str(" JOIN ");
    sql.push_str(&parent_q);
    sql.push_str(" ON ");
    sql.push_str(
        &pk_cols
            .iter()
            .map(|c| {
                let c = dialect.quote_identifier(c);
                format!("{child_q}.{c} = {parent_q}.{c}")
            })
            .collect::<Vec<_>>()
            .join(" AND "),
    );

    let (pk_where, pk_params) =
        build_pk_in_where_qualified(dialect, M::TABLE_NAME, pk_cols, pk_values, 0);
    if pk_where.is_empty() {
        return Ok((String::new(), Vec::new()));
    }
    sql.push_str(" WHERE ");
    sql.push_str(&pk_where);

    Ok((sql, pk_params))
}

async fn read_joined_rows<Tx: TransactionOps, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    keys: &[Vec<Value>],
) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
    let size = match keys_per_statement(dialect, M::PRIMARY_KEY.len(), 0) {
        Ok(size) => size,
        Err(error) => return Outcome::Err(error),
    };
    let mut rows = Vec::with_capacity(keys.len());
    for batch in keys.chunks(size) {
        let (sql, params) =
            match build_joined_child_select_sql_by_pk_in::<M>(dialect, M::PRIMARY_KEY, batch) {
                Ok(statement) => statement,
                Err(error) => return Outcome::Err(error),
            };
        match tx.query(cx, &sql, &params).await {
            Outcome::Ok(mut found) => rows.append(&mut found),
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
    }
    Outcome::Ok(rows)
}

enum JoinedWrite<'a> {
    Update(&'a [(&'static str, Value)]),
    Delete,
}

/// Execute all batches for one physical table before starting the other.
/// Callers pass parents first for UPDATE and children first for DELETE.
async fn write_joined_rows<Tx: TransactionOps, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    keys: &[Vec<Value>],
    writes: [(&str, JoinedWrite<'_>); 2],
) -> Outcome<u64, sqlmodel_core::Error> {
    if keys.is_empty() {
        return Outcome::Ok(0);
    }
    let mut total = 0_u64;
    for (table, write) in writes {
        let (reserved, operation) = match write {
            JoinedWrite::Update(sets) if sets.is_empty() => continue,
            JoinedWrite::Update(sets) => (sets.len(), "update"),
            JoinedWrite::Delete => (0, "delete"),
        };
        let size = match keys_per_statement(dialect, M::PRIMARY_KEY.len(), reserved) {
            Ok(size) => size,
            Err(error) => return Outcome::Err(error),
        };
        for batch in keys.chunks(size) {
            let (sql, params) = match write {
                JoinedWrite::Update(sets) => {
                    build_update_sql_for_table_pk_in(dialect, table, M::PRIMARY_KEY, batch, sets)
                }
                JoinedWrite::Delete => {
                    build_delete_sql_for_table_pk_in(dialect, table, M::PRIMARY_KEY, batch)
                }
            };
            tracing::debug!(
                target: "sqlmodel_query::inheritance",
                table, op = operation, pk_values = ?batch,
                "joined DML statement"
            );
            match tx.execute(cx, &sql, &params).await {
                Outcome::Ok(count) => total = total.saturating_add(count),
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }
        }
    }
    Outcome::Ok(total)
}

fn default_insert(dialect: Dialect, table: &str) -> String {
    if dialect == Dialect::Mysql {
        format!("INSERT INTO {table} () VALUES ()")
    } else {
        format!("INSERT INTO {table} DEFAULT VALUES")
    }
}

struct MysqlReturningInsert {
    sql: String,
    params: Vec<Value>,
    lookup: String,
    explicit_key: Vec<Value>,
    generated: bool,
}

impl MysqlReturningInsert {
    #[allow(clippy::result_large_err)]
    fn plan<M: Model>(
        model: &M,
        conflict: Option<&OnConflict>,
    ) -> Result<Self, sqlmodel_core::Error> {
        let row = model.to_row();
        let builder = InsertBuilder {
            model,
            returning: false,
            on_conflict: conflict.cloned(),
        };
        let statement = builder.build_from_row(Dialect::Mysql, &row);
        Self::for_table(M::TABLE_NAME, M::fields(), M::PRIMARY_KEY, &row, statement)
    }

    #[allow(clippy::result_large_err)]
    fn for_table(
        table: &str,
        fields: &[FieldInfo],
        keys: &[&str],
        row: &[(&str, Value)],
        (sql, params): (String, Vec<Value>),
    ) -> Result<Self, sqlmodel_core::Error> {
        let dialect = Dialect::Mysql;
        let mut explicit_key = Vec::with_capacity(keys.len());
        let mut terms = Vec::with_capacity(keys.len());
        let mut generated = false;
        for &key in keys {
            let field = fields
                .iter()
                .find(|f| f.column_name == key)
                .ok_or_else(|| {
                    sqlmodel_core::Error::Custom(format!("unknown primary key column {key}"))
                })?;
            let value = row
                .iter()
                .find(|(name, _)| *name == key && !field.skip_insert)
                .map(|(_, v)| v);
            let supplied = value.filter(|v| !matches!(v, Value::Default | Value::Null));
            let col = dialect.quote_identifier(key);
            // MySQL treats an explicit AUTO_INCREMENT zero as generated unless
            // NO_AUTO_VALUE_ON_ZERO is set. The connection-local register
            // handles either SQL mode.
            let zero = matches!(
                supplied,
                Some(Value::TinyInt(0) | Value::SmallInt(0) | Value::Int(0) | Value::BigInt(0))
            );
            if keys.len() == 1 && field.auto_increment && (supplied.is_none() || zero) {
                generated = true;
                terms.push(format!("{col} = LAST_INSERT_ID()"));
            } else if supplied.is_some() {
                terms.push(format!("{col} = ?"));
            } else {
                return Err(sqlmodel_core::Error::Custom(format!(
                    "MySQL INSERT RETURNING cannot identify missing primary key {key}"
                )));
            }
            if let Some(v) = supplied {
                explicit_key.push(v.clone());
            }
        }
        if keys.is_empty() {
            return Err(sqlmodel_core::Error::Custom(
                "MySQL INSERT RETURNING requires a primary key".into(),
            ));
        }
        let lookup = format!(
            "SELECT * FROM {} WHERE {}",
            dialect.quote_table(table),
            terms.join(" AND ")
        );
        Ok(Self {
            sql,
            params,
            lookup,
            explicit_key,
            generated,
        })
    }

    async fn run<Tx: DmlExecutor>(
        &self,
        cx: &Cx,
        tx: &Tx,
        skip_duplicate: bool,
    ) -> Outcome<Option<Row>, sqlmodel_core::Error> {
        if self.generated {
            // A BEFORE INSERT trigger may assign a key without updating the
            // register. Clear it so a prior insert can never supply this ID.
            match tx.query_one_dml(cx, "SELECT LAST_INSERT_ID(0)", &[]).await {
                Outcome::Ok(Some(_)) => {}
                Outcome::Ok(None) => {
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "could not initialize MySQL insert key".into(),
                    ));
                }
                failure => return failure,
            }
        }
        let mut lookup = self.lookup.clone();
        let params = if self.generated {
            &[][..]
        } else {
            self.explicit_key.as_slice()
        };
        // A trigger can redirect an explicit key to another row. When the
        // requested key already existed, returning it after a successful
        // INSERT would report someone else's row.
        let existed = if self.explicit_key.is_empty() {
            false
        } else {
            let check = format!("{lookup} FOR UPDATE");
            match tx.query_one_dml(cx, &check, params).await {
                Outcome::Ok(row) => row.is_some(),
                failure => return failure,
            }
        };
        match tx.execute_dml(cx, &self.sql, &self.params).await {
            Outcome::Ok(0) => return Outcome::Ok(None),
            Outcome::Ok(_) => {}
            Outcome::Err(sqlmodel_core::Error::Query(error))
                if skip_duplicate && error.is_unique_violation() =>
            {
                return Outcome::Ok(None);
            }
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
        if self.generated && (self.explicit_key.is_empty() || existed) {
            lookup.push_str(" AND LAST_INSERT_ID() <> 0");
        } else if existed {
            return Outcome::Err(sqlmodel_core::Error::Custom(
                "MySQL insert wrote a row with a different primary key".into(),
            ));
        }
        lookup.push_str(" FOR UPDATE");
        match tx.query_one_dml(cx, &lookup, params).await {
            Outcome::Ok(None) => Outcome::Err(sqlmodel_core::Error::Custom(
                "MySQL INSERT RETURNING could not re-read the written row".into(),
            )),
            result => result,
        }
    }
}

async fn mysql_insert_returning<C: Connection, M: Model>(
    cx: &Cx,
    conn: &C,
    models: &[M],
    conflict: Option<&OnConflict>,
) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
    if models.is_empty() {
        return Outcome::Ok(Vec::new());
    }
    if matches!(conflict, Some(OnConflict::DoUpdate { .. })) {
        return Outcome::Err(sqlmodel_core::Error::Custom(
            "MySQL bulk INSERT RETURNING cannot identify the surviving row of ON DUPLICATE KEY UPDATE".into()
        ));
    }
    let plans = match models
        .iter()
        .map(|m| MysqlReturningInsert::plan(m, conflict))
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(plans) => plans,
        Err(error) => return Outcome::Err(error),
    };
    // On InnoDB, a locking read of an absent explicit key must protect
    // the gap until the INSERT and its readback finish.
    let tx = match conn
        .begin_with(cx, sqlmodel_core::IsolationLevel::RepeatableRead)
        .await
    {
        Outcome::Ok(tx) => tx,
        Outcome::Err(error) => return Outcome::Err(error),
        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
        Outcome::Panicked(info) => return Outcome::Panicked(info),
    };
    let result = async {
        let mut rows = Vec::with_capacity(models.len());
        for plan in plans {
            match plan.run(cx, &tx, false).await {
                Outcome::Ok(Some(row)) => rows.push(row),
                Outcome::Ok(None) => {}
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }
        }
        Outcome::Ok(rows)
    }
    .await;
    finish_dml_transaction(tx, cx, result).await
}

fn rewrite_insert_as_ignore(sql: &mut String) {
    if let Some(rest) = sql.strip_prefix("INSERT INTO ") {
        *sql = format!("INSERT IGNORE INTO {rest}");
    }
}

/// Render a column list with every name quoted for `dialect`.
fn quoted_list(dialect: Dialect, columns: &[&str]) -> String {
    columns
        .iter()
        .map(|c| dialect.quote_identifier(c))
        .collect::<Vec<_>>()
        .join(", ")
}

fn append_on_conflict_clause(
    dialect: Dialect,
    sql: &mut String,
    pk_cols: &[&'static str],
    insert_columns: &[&'static str],
    on_conflict: &OnConflict,
) {
    if dialect == Dialect::Mysql {
        match on_conflict {
            OnConflict::DoNothing => {
                rewrite_insert_as_ignore(sql);
                return;
            }
            OnConflict::DoUpdate { columns, .. } => {
                let update_cols: Vec<String> = if columns.is_empty() {
                    insert_columns
                        .iter()
                        .filter(|c| !pk_cols.contains(c))
                        .map(|c| (*c).to_string())
                        .collect()
                } else {
                    columns.clone()
                };

                if update_cols.is_empty() {
                    rewrite_insert_as_ignore(sql);
                    return;
                }

                sql.push_str(" ON DUPLICATE KEY UPDATE ");
                sql.push_str(
                    &update_cols
                        .iter()
                        .map(|c| {
                            let q = dialect.quote_identifier(c);
                            format!("{q} = VALUES({q})")
                        })
                        .collect::<Vec<_>>()
                        .join(", "),
                );
                return;
            }
        }
    }

    match on_conflict {
        OnConflict::DoNothing => {
            sql.push_str(" ON CONFLICT DO NOTHING");
        }
        OnConflict::DoUpdate { columns, target } => {
            sql.push_str(" ON CONFLICT");

            let effective_target: Vec<String> = if target.is_empty() {
                pk_cols.iter().map(|c| (*c).to_string()).collect()
            } else {
                target.clone()
            };

            if effective_target.is_empty() {
                sql.push_str(" DO NOTHING");
                return;
            }

            sql.push_str(" (");
            sql.push_str(
                &effective_target
                    .iter()
                    .map(|c| dialect.quote_identifier(c))
                    .collect::<Vec<_>>()
                    .join(", "),
            );
            sql.push(')');

            let update_cols: Vec<String> = if columns.is_empty() {
                insert_columns
                    .iter()
                    .filter(|c| !pk_cols.contains(c))
                    .map(|c| (*c).to_string())
                    .collect()
            } else {
                columns.clone()
            };

            if update_cols.is_empty() {
                sql.push_str(" DO NOTHING");
                return;
            }

            sql.push_str(" DO UPDATE SET ");
            sql.push_str(
                &update_cols
                    .iter()
                    .map(|c| {
                        let q = dialect.quote_identifier(c);
                        format!("{q} = EXCLUDED.{q}")
                    })
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }
    }
}

/// How the surviving parent key can be learned after a joined-table parent
/// upsert with a generated (auto-increment) key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParentUpsertIdSource {
    /// The statement itself RETURNINGs the key (PostgreSQL, SQLite).
    Returning,
    /// MySQL: the `pk = LAST_INSERT_ID(pk)` clause makes a follow-up
    /// `SELECT LAST_INSERT_ID()` report the surviving key.
    LastInsertId,
    /// The conflict action reports no key (`INSERT IGNORE` / DO NOTHING).
    Unavailable,
}

/// Assemble the parent half of a joined-table upsert with a generated key:
/// the plain `insert_sql` (key column omitted, `DEFAULT` applied) plus the
/// dialect's conflict clause and, where supported, its key-return mechanism.
fn assemble_parent_upsert(
    dialect: Dialect,
    table_q: &str,
    insert_sql: &str,
    pk_col: &str,
    action: &OnConflict,
) -> (String, ParentUpsertIdSource) {
    tracing::debug!(
        target: "sqlmodel_query::inheritance",
        table = table_q,
        op = "assemble_parent_upsert",
        "assembled parent upsert statement"
    );
    let pk_q = dialect.quote_identifier(pk_col);
    match dialect {
        Dialect::Mysql => match action {
            OnConflict::DoNothing => {
                let mut sql = insert_sql.to_string();
                rewrite_insert_as_ignore(&mut sql);
                (sql, ParentUpsertIdSource::Unavailable)
            }
            OnConflict::DoUpdate { columns, .. } => {
                let mut sql = insert_sql.to_string();
                sql.push_str(" ON DUPLICATE KEY UPDATE ");
                let mut parts = vec![format!("{pk_q} = LAST_INSERT_ID({pk_q})")];
                parts.extend(columns.iter().map(|c| {
                    let q = dialect.quote_identifier(c);
                    format!("{q} = VALUES({q})")
                }));
                sql.push_str(&parts.join(", "));
                (sql, ParentUpsertIdSource::LastInsertId)
            }
        },
        Dialect::Postgres | Dialect::Sqlite => {
            let mut sql = insert_sql.to_string();
            match action {
                OnConflict::DoNothing => {
                    sql.push_str(" ON CONFLICT DO NOTHING");
                    (sql, ParentUpsertIdSource::Unavailable)
                }
                OnConflict::DoUpdate { columns, target } => {
                    sql.push_str(" ON CONFLICT (");
                    let effective: Vec<String> = if target.is_empty() {
                        vec![pk_col.to_string()]
                    } else {
                        target.clone()
                    };
                    sql.push_str(
                        &effective
                            .iter()
                            .map(|c| dialect.quote_identifier(c))
                            .collect::<Vec<_>>()
                            .join(", "),
                    );
                    sql.push_str(") DO UPDATE SET ");
                    let mut parts: Vec<String> = columns
                        .iter()
                        .map(|c| {
                            let q = dialect.quote_identifier(c);
                            format!("{q} = EXCLUDED.{q}")
                        })
                        .collect();
                    if parts.is_empty() {
                        // No parent columns to update: a no-op self assignment
                        // keeps the statement an upsert so RETURNING still
                        // reports the surviving key.
                        parts.push(format!("{pk_q} = {table_q}.{pk_q}"));
                    }
                    sql.push_str(&parts.join(", "));
                    sql.push_str(" RETURNING ");
                    sql.push_str(&pk_q);
                    (sql, ParentUpsertIdSource::Returning)
                }
            }
        }
    }
}

fn build_insert_sql_for_table_with_columns(
    dialect: Dialect,
    table: &str,
    fields: &[FieldInfo],
    row: &[(&'static str, Value)],
    returning: Option<&str>,
) -> (String, Vec<Value>, Vec<&'static str>) {
    let insert_fields: Vec<_> = row
        .iter()
        .filter_map(|(name, value)| {
            let field = fields.iter().find(|f| f.column_name == *name);
            // `skip_insert` columns are the database's to fill.
            if field.is_some_and(|f| f.skip_insert) {
                return None;
            }
            if let Some(f) = field
                && f.auto_increment
                && matches!(value, Value::Null)
            {
                return Some((*name, Value::Default));
            }
            Some((*name, value.clone()))
        })
        .collect();

    let mut columns = Vec::new();
    let mut placeholders = Vec::new();
    let mut params = Vec::new();

    for (name, value) in insert_fields {
        if matches!(value, Value::Default) && dialect == Dialect::Sqlite {
            // SQLite doesn't allow DEFAULT in VALUES; omit the column to trigger defaults.
            continue;
        }

        columns.push(name);

        if matches!(value, Value::Default) {
            placeholders.push("DEFAULT".to_string());
        } else {
            params.push(value);
            placeholders.push(dialect.placeholder(params.len()));
        }
    }

    let table_q = dialect.quote_table(table);
    let mut sql = if columns.is_empty() {
        default_insert(dialect, &table_q)
    } else {
        format!(
            "INSERT INTO {table_q} ({}) VALUES ({})",
            quoted_list(dialect, &columns),
            placeholders.join(", ")
        )
    };

    if let Some(ret) = returning {
        sql.push_str(" RETURNING ");
        sql.push_str(ret);
    }

    (sql, params, columns)
}

fn build_update_sql_for_table(
    dialect: Dialect,
    table: &str,
    pk_cols: &[&'static str],
    pk_vals: &[Value],
    set_pairs: &[(&'static str, Value)],
) -> (String, Vec<Value>) {
    let mut params = Vec::new();
    let mut set_clauses = Vec::new();
    for (col, value) in set_pairs {
        set_clauses.push(format!(
            "{} = {}",
            dialect.quote_identifier(col),
            dialect.placeholder(params.len() + 1)
        ));
        params.push(value.clone());
    }

    if set_clauses.is_empty() {
        return (String::new(), Vec::new());
    }

    let (predicate, key_params) = Where::new(model_key_predicate(pk_cols, pk_vals.to_vec(), None))
        .build_with_dialect(dialect, params.len());
    let sql = format!(
        "UPDATE {} SET {} WHERE {predicate}",
        dialect.quote_table(table),
        set_clauses.join(", ")
    );
    params.extend(key_params);

    (sql, params)
}

fn extract_single_pk_i64(pk_vals: &[Value]) -> Option<i64> {
    if pk_vals.len() != 1 {
        return None;
    }
    match &pk_vals[0] {
        Value::BigInt(v) => Some(*v),
        Value::Int(v) => Some(i64::from(*v)),
        _ => None,
    }
}

/// Add a conflict action for one physical table. An empty selection for
/// this half means preserve its values, even when the other half is updated.
/// A no-op assignment on the parent lets RETURNING identify the survivor.
fn append_joined_update(
    sql: &mut String,
    dialect: Dialect,
    keys: &[&str],
    target: &[String],
    columns: &[&str],
    parent_table: Option<&str>,
) {
    let target = if target.is_empty() {
        quoted_list(dialect, keys)
    } else {
        quoted_list(
            dialect,
            &target.iter().map(String::as_str).collect::<Vec<_>>(),
        )
    };
    sql.push_str(&format!(" ON CONFLICT ({target})"));
    if columns.is_empty() && parent_table.is_none() {
        sql.push_str(" DO NOTHING");
    } else {
        sql.push_str(" DO UPDATE SET ");
        if let Some(parent) = parent_table.filter(|_| columns.is_empty()) {
            // The parent conflict target can differ from the key supplied by
            // this model. Preserve the stored key, never copy EXCLUDED's key.
            let col = dialect.quote_identifier(keys[0]);
            sql.push_str(&format!("{col} = {}.{col}", dialect.quote_table(parent)));
        } else {
            sql.push_str(
                &columns
                    .iter()
                    .map(|c| {
                        let col = dialect.quote_identifier(c);
                        format!("{col} = EXCLUDED.{col}")
                    })
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }
    }
}

/// Write only the row with this exact key. MySQL's ON DUPLICATE KEY UPDATE
/// also matches unrelated unique indexes, which can redirect a joined write.
async fn mysql_write_joined_by_key<Tx: DmlExecutor>(
    tx: &Tx,
    cx: &Cx,
    table: &'static str,
    fields: &[FieldInfo],
    keys: &[&'static str],
    key_values: &[Value],
    row: &[(&'static str, Value)],
    update_columns: &[&str],
    insert_only: bool,
) -> Outcome<(), sqlmodel_core::Error> {
    let dialect = Dialect::Mysql;
    let (predicate, params) = Where::new(model_key_predicate(keys, key_values.to_vec(), None))
        .build_with_dialect(dialect, 0);
    let table_q = dialect.quote_table(table);
    let lookup = format!("SELECT 1 FROM {table_q} WHERE {predicate} FOR UPDATE");
    let exists = match tx.query_one_dml(cx, &lookup, &params).await {
        Outcome::Ok(row) => row.is_some(),
        Outcome::Err(e) => return Outcome::Err(e),
        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
        Outcome::Panicked(p) => return Outcome::Panicked(p),
    };
    if exists && insert_only {
        return Outcome::Err(sqlmodel_core::Error::Custom(
            "MySQL joined upsert primary key belongs to a different conflict target".into(),
        ));
    }
    let (sql, bindings) = if exists {
        if update_columns.is_empty() {
            return Outcome::Ok(());
        }
        let mut sets = Vec::with_capacity(update_columns.len());
        let mut values = Vec::new();
        for (col, value) in row {
            if update_columns.contains(col) {
                let lhs = dialect.quote_identifier(col);
                if matches!(value, Value::Default) {
                    sets.push(format!("{lhs} = DEFAULT"));
                } else {
                    sets.push(format!("{lhs} = ?"));
                    values.push(value.clone());
                }
            }
        }
        values.extend_from_slice(&params);
        (
            format!("UPDATE {table_q} SET {} WHERE {predicate}", sets.join(", ")),
            values,
        )
    } else {
        let (sql, values, _) =
            build_insert_sql_for_table_with_columns(dialect, table, fields, row, None);
        (sql, values)
    };
    match tx.execute_dml(cx, &sql, &bindings).await {
        Outcome::Ok(_) => {}
        Outcome::Err(e) => return Outcome::Err(e),
        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
        Outcome::Panicked(p) => return Outcome::Panicked(p),
    }
    match tx.query_one_dml(cx, &lookup, &params).await {
        Outcome::Ok(Some(_)) => Outcome::Ok(()),
        Outcome::Ok(None) => Outcome::Err(sqlmodel_core::Error::Custom(
            "MySQL joined upsert wrote a different primary key".into(),
        )),
        Outcome::Err(e) => Outcome::Err(e),
        Outcome::Cancelled(r) => Outcome::Cancelled(r),
        Outcome::Panicked(p) => Outcome::Panicked(p),
    }
}

async fn mysql_upsert_joined_parent<Tx: DmlExecutor>(
    tx: &Tx,
    cx: &Cx,
    table: &'static str,
    fields: &'static [FieldInfo],
    keys: &[&'static str],
    row: &[(&'static str, Value)],
    target: &[String],
    columns: &[&str],
) -> Outcome<Vec<Value>, sqlmodel_core::Error> {
    let dialect = Dialect::Mysql;
    let explicit = keys
        .iter()
        .map(|key| {
            row.iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.clone())
                .filter(|v| !matches!(v, Value::Null | Value::Default))
        })
        .collect::<Option<Vec<_>>>();
    let auto_key = keys.len() == 1
        && fields
            .iter()
            .any(|f| f.column_name == keys[0] && f.auto_increment);
    if explicit.is_none() && !auto_key {
        return Outcome::Err(sqlmodel_core::Error::Custom(
            "incomplete MySQL joined upsert primary key".into(),
        ));
    }
    if auto_key && explicit.as_ref().is_some_and(|v| v[0].as_i64() == Some(0)) {
        return Outcome::Err(sqlmodel_core::Error::Custom(
            "use NULL to generate a MySQL joined upsert key, or supply a nonzero key".into(),
        ));
    }
    let target_is_pk = target.is_empty()
        || (target.len() == keys.len()
            && keys.iter().all(|k| target.iter().any(|t| t.as_str() == *k)));
    if !target_is_pk {
        if target.len() != 1
            || !fields
                .iter()
                .any(|f| f.unique && f.column_name == target[0])
        {
            return Outcome::Err(sqlmodel_core::Error::Custom(
                "MySQL joined upsert requires a primary key or a declared unique parent field"
                    .into(),
            ));
        }
        let name = &target[0];
        let value = row
            .iter()
            .find(|(col, _)| *col == name.as_str())
            .map(|(_, v)| v);
        if let Some(value) = value.filter(|v| !matches!(v, Value::Default | Value::Null)) {
            let sql = format!(
                "SELECT {} FROM {} WHERE {} = ? FOR UPDATE",
                quoted_list(dialect, keys),
                dialect.quote_table(table),
                dialect.quote_identifier(name)
            );
            match tx
                .query_one_dml(cx, &sql, std::slice::from_ref(value))
                .await
            {
                Outcome::Ok(Some(survivor)) => {
                    let Some(found) = (0..keys.len())
                        .map(|i| survivor.get(i).filter(|v| !v.is_null()).cloned())
                        .collect::<Option<Vec<_>>>()
                    else {
                        return Outcome::Err(sqlmodel_core::Error::Custom(
                            "incomplete MySQL parent key".into(),
                        ));
                    };
                    return mysql_write_joined_by_key(
                        tx, cx, table, fields, keys, &found, row, columns, false,
                    )
                    .await
                    .map(|()| found);
                }
                Outcome::Ok(None) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }
    }
    if let Some(values) = explicit {
        return mysql_write_joined_by_key(
            tx,
            cx,
            table,
            fields,
            keys,
            &values,
            row,
            columns,
            !target_is_pk,
        )
        .await
        .map(|()| values);
    }
    // A trigger can assign an ID without updating LAST_INSERT_ID(). Clear the
    // register before the write so a prior insert can never identify this parent.
    match tx.query_one_dml(cx, "SELECT LAST_INSERT_ID(0)", &[]).await {
        Outcome::Ok(Some(_)) => {}
        Outcome::Ok(None) => {
            return Outcome::Err(sqlmodel_core::Error::Custom(
                "could not initialize MySQL parent key".into(),
            ));
        }
        Outcome::Err(e) => return Outcome::Err(e),
        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
        Outcome::Panicked(p) => return Outcome::Panicked(p),
    }
    // Nothing matched the requested target. A collision on *any other*
    // unique index is an error, including when this input needs a generated ID.
    let (sql, params, _) =
        build_insert_sql_for_table_with_columns(dialect, table, fields, row, None);
    match tx.execute_dml(cx, &sql, &params).await {
        Outcome::Ok(_) => {}
        Outcome::Err(e) => return Outcome::Err(e),
        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
        Outcome::Panicked(p) => return Outcome::Panicked(p),
    }
    let pk = dialect.quote_identifier(keys[0]);
    let lookup = format!(
        "SELECT {pk} FROM {} WHERE {pk} = LAST_INSERT_ID() AND LAST_INSERT_ID() <> 0 FOR UPDATE",
        dialect.quote_table(table)
    );
    match tx.query_one_dml(cx, &lookup, &[]).await {
        Outcome::Ok(row) => match row.as_ref().and_then(|r| r.get(0)) {
            Some(key) => Outcome::Ok(vec![key.clone()]),
            None => Outcome::Err(sqlmodel_core::Error::Custom(
                "could not identify MySQL upserted parent".into(),
            )),
        },
        Outcome::Err(e) => Outcome::Err(e),
        Outcome::Cancelled(r) => Outcome::Cancelled(r),
        Outcome::Panicked(p) => Outcome::Panicked(p),
    }
}

async fn upsert_joined_model_in_tx<Tx: DmlExecutor, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    model: &M,
    parent_table: &'static str,
    parent_fields: &'static [FieldInfo],
    conflict: &OnConflict,
) -> Outcome<(u64, Option<Vec<Value>>), sqlmodel_core::Error> {
    let keys = M::PRIMARY_KEY;
    if keys.is_empty() {
        return Outcome::Err(sqlmodel_core::Error::Custom(
            "joined upsert requires a primary key".into(),
        ));
    }
    let Some(parent) = model.joined_parent_row() else {
        return Outcome::Err(sqlmodel_core::Error::Custom(
            "joined-table inheritance child missing joined_parent_row() implementation".into(),
        ));
    };
    let (mut parent_sql, parent_params, parent_cols) = build_insert_sql_for_table_with_columns(
        dialect,
        parent_table,
        parent_fields,
        &parent,
        None,
    );
    // SQLite rejects an UPSERT after DEFAULT VALUES. A NULL INTEGER PRIMARY
    // KEY asks SQLite to generate exactly the same rowid.
    if dialect == Dialect::Sqlite
        && parent_cols.is_empty()
        && keys.len() == 1
        && parent_fields
            .iter()
            .any(|f| f.column_name == keys[0] && f.auto_increment)
    {
        parent_sql = format!(
            "INSERT INTO {} ({}) VALUES (NULL)",
            dialect.quote_table(parent_table),
            dialect.quote_identifier(keys[0])
        );
    }
    let select_columns = |fields: &[FieldInfo], included: &[&'static str], requested: &[String]| {
        included
            .iter()
            .copied()
            .filter(|name| {
                !keys.contains(name)
                    && fields
                        .iter()
                        .any(|f| f.column_name == *name && !f.skip_update)
                    && (requested.is_empty() || requested.iter().any(|c| c == name))
            })
            .collect::<Vec<_>>()
    };
    let mut mysql_parent = None;
    match conflict {
        OnConflict::DoNothing if dialect == Dialect::Mysql => {
            let plan = match MysqlReturningInsert::for_table(
                parent_table,
                parent_fields,
                keys,
                &parent,
                (parent_sql.clone(), parent_params.clone()),
            ) {
                Ok(plan) => plan,
                Err(e) => return Outcome::Err(e),
            };
            // Plain INSERT preserves truncation, FK and CHECK failures. A
            // duplicate in the parent returns before touching the child.
            mysql_parent = Some(match plan.run(cx, tx, true).await {
                Outcome::Ok(Some(row)) => match keys
                    .iter()
                    .map(|key| row.get_by_name(key).filter(|v| !v.is_null()).cloned())
                    .collect::<Option<Vec<_>>>()
                {
                    Some(key) => Outcome::Ok(key),
                    None => {
                        return Outcome::Err(sqlmodel_core::Error::Custom(
                            "incomplete MySQL parent key".into(),
                        ));
                    }
                },
                Outcome::Ok(None) => return Outcome::Ok((0, None)),
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            });
        }
        OnConflict::DoNothing => parent_sql.push_str(" ON CONFLICT DO NOTHING"),
        OnConflict::DoUpdate { columns, target } => {
            for name in target {
                if !parent_fields.iter().any(|f| f.column_name == name) {
                    let reason = if M::fields().iter().any(|f| f.column_name == name) {
                        format!(
                            "'{name}' is a child-table column; child uniqueness cannot be resolved before the parent id is known"
                        )
                    } else {
                        format!("unknown parent column '{name}'")
                    };
                    return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "invalid joined-table inheritance ON CONFLICT target: {reason}"
                    )));
                }
            }
            for name in columns {
                if !parent_fields.iter().chain(M::fields()).any(|f| {
                    f.column_name == name && !f.primary_key && !f.skip_insert && !f.skip_update
                }) {
                    return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "unknown or unwritable joined-table inheritance ON CONFLICT update column '{name}'"
                    )));
                }
            }
            let selected = select_columns(parent_fields, &parent_cols, columns);
            if dialect == Dialect::Mysql {
                mysql_parent = Some(
                    mysql_upsert_joined_parent(
                        tx,
                        cx,
                        parent_table,
                        parent_fields,
                        keys,
                        &parent,
                        target,
                        &selected,
                    )
                    .await,
                );
            } else {
                append_joined_update(
                    &mut parent_sql,
                    dialect,
                    keys,
                    target,
                    &selected,
                    Some(parent_table),
                );
            }
        }
    }
    let parent_key = if let Some(result) = mysql_parent {
        match result {
            Outcome::Ok(key) => key,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }
    } else {
        parent_sql.push_str(" RETURNING ");
        parent_sql.push_str(&quoted_list(dialect, keys));
        match tx.query_one_dml(cx, &parent_sql, &parent_params).await {
            Outcome::Ok(Some(row)) => {
                let Some(values) = (0..keys.len())
                    .map(|i| row.get(i).filter(|v| !v.is_null()).cloned())
                    .collect::<Option<Vec<_>>>()
                else {
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined upsert returned an incomplete parent key".into(),
                    ));
                };
                values
            }
            Outcome::Ok(None) if matches!(conflict, OnConflict::DoNothing) => {
                return Outcome::Ok((0, None));
            }
            Outcome::Ok(None) => {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined upsert returned no parent key".into(),
                ));
            }
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }
    };

    let mut child = model.to_row();
    for (&key, stored) in keys.iter().zip(&parent_key) {
        if let Some((_, value)) = child.iter_mut().find(|(name, _)| *name == key) {
            *value = stored.clone();
        } else {
            child.push((key, stored.clone()));
        }
    }
    let (mut child_sql, child_params, child_cols) =
        build_insert_sql_for_table_with_columns(dialect, M::TABLE_NAME, M::fields(), &child, None);
    if let OnConflict::DoUpdate { columns, .. } = conflict {
        let selected = select_columns(M::fields(), &child_cols, columns);
        if dialect == Dialect::Mysql {
            return mysql_write_joined_by_key(
                tx,
                cx,
                M::TABLE_NAME,
                M::fields(),
                keys,
                &parent_key,
                &child,
                &selected,
                false,
            )
            .await
            .map(|()| (1, Some(parent_key)));
        }
        append_joined_update(&mut child_sql, dialect, keys, &[], &selected, None);
    }
    // A conflict on an unrelated child UNIQUE constraint must fail the
    // transaction rather than leave a newly inserted parent without its child.
    tx.execute_dml(cx, &child_sql, &child_params)
        .await
        .map(|_| (1, Some(parent_key)))
}

async fn insert_joined_model_in_tx<Tx: DmlExecutor, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    model: &M,
    parent_table: &'static str,
    parent_fields: &'static [FieldInfo],
    conflict: Option<&OnConflict>,
) -> Outcome<(u64, Option<Vec<Value>>), sqlmodel_core::Error> {
    if let Some(conflict) = conflict {
        return upsert_joined_model_in_tx(
            tx,
            cx,
            dialect,
            model,
            parent_table,
            parent_fields,
            conflict,
        )
        .await;
    }
    let Some(parent_row) = model.joined_parent_row() else {
        return Outcome::Err(sqlmodel_core::Error::Custom(
            "joined-table inheritance child missing joined_parent_row() implementation".to_string(),
        ));
    };

    let pk_cols = M::PRIMARY_KEY;
    if pk_cols.is_empty() {
        return Outcome::Err(sqlmodel_core::Error::Custom(
            "joined-table inheritance insert requires a primary key column".to_string(),
        ));
    }
    let mut effective_pk_vals = model.primary_key_value();
    let pk_col = pk_cols.first().copied();
    let needs_generated_id = pk_col.is_some()
        && effective_pk_vals.len() == 1
        && parent_fields
            .iter()
            .find(|f| f.column_name == pk_col.unwrap_or("") && f.primary_key)
            .is_some_and(|f| f.auto_increment)
        && effective_pk_vals[0].is_null();

    let mut inserted_id: Option<i64> = None;
    if dialect == Dialect::Postgres && needs_generated_id {
        let Some(pk_col) = pk_col else {
            return Outcome::Err(sqlmodel_core::Error::Custom(
                "joined-table inheritance insert requires a primary key column".to_string(),
            ));
        };
        let (sql, params, _cols) = build_insert_sql_for_table_with_columns(
            dialect,
            parent_table,
            parent_fields,
            &parent_row,
            Some(pk_col),
        );
        tracing::debug!(
            target: "sqlmodel_query::inheritance",
            table = parent_table,
            op = "insert",
            pk_values = ?effective_pk_vals,
            "joined DML statement"
        );
        match tx.query_one_dml(cx, &sql, &params).await {
            Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                Ok(v) => inserted_id = Some(v),
                Err(e) => return Outcome::Err(e),
            },
            Outcome::Ok(None) => {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "base insert returned no row".to_string(),
                ));
            }
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }
    } else {
        let (sql, params, _cols) = build_insert_sql_for_table_with_columns(
            dialect,
            parent_table,
            parent_fields,
            &parent_row,
            None,
        );
        tracing::debug!(
            target: "sqlmodel_query::inheritance",
            table = parent_table,
            op = "insert",
            pk_values = ?effective_pk_vals,
            "joined DML statement"
        );
        match tx.execute_dml(cx, &sql, &params).await {
            Outcome::Ok(_) => {}
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }

        if needs_generated_id {
            let id_sql = match dialect {
                Dialect::Sqlite => "SELECT last_insert_rowid()",
                Dialect::Mysql => "SELECT LAST_INSERT_ID()",
                Dialect::Postgres => unreachable!(),
            };
            match tx.query_one_dml(cx, id_sql, &[]).await {
                Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                    Ok(v) => inserted_id = Some(v),
                    Err(e) => return Outcome::Err(e),
                },
                Outcome::Ok(None) => {
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "failed to fetch last insert id".to_string(),
                    ));
                }
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }
    }

    let mut child_row = model.to_row();
    if let (Some(pk_col), Some(id)) = (pk_col, inserted_id) {
        if pk_cols.len() != 1 {
            return Outcome::Err(sqlmodel_core::Error::Custom(
                "joined-table inheritance auto-increment insert currently requires a single-column primary key"
                    .to_string(),
            ));
        }
        for (name, value) in &mut child_row {
            if *name == pk_col && value.is_null() {
                *value = Value::BigInt(id);
            }
        }
        if effective_pk_vals.len() == 1 && effective_pk_vals[0].is_null() {
            effective_pk_vals[0] = Value::BigInt(id);
        }
    }

    let (child_sql, child_params, _cols) = build_insert_sql_for_table_with_columns(
        dialect,
        M::TABLE_NAME,
        M::fields(),
        &child_row,
        None,
    );
    tracing::debug!(
        target: "sqlmodel_query::inheritance",
        table = M::TABLE_NAME,
        op = "insert",
        pk_values = ?effective_pk_vals,
        "joined DML statement"
    );
    match tx.execute_dml(cx, &child_sql, &child_params).await {
        Outcome::Ok(count) => Outcome::Ok((count, Some(effective_pk_vals))),
        Outcome::Err(e) => Outcome::Err(e),
        Outcome::Cancelled(r) => Outcome::Cancelled(r),
        Outcome::Panicked(p) => Outcome::Panicked(p),
    }
}

async fn tx_rollback_best_effort<Tx: TransactionOps>(tx: Tx, cx: &Cx) {
    let _ = tx.rollback(cx).await;
}

/// Conflict resolution strategy for INSERT operations.
///
/// Used with PostgreSQL's ON CONFLICT clause for UPSERT operations.
#[derive(Debug, Clone)]
pub enum OnConflict {
    /// Do nothing on conflict (INSERT ... ON CONFLICT DO NOTHING)
    DoNothing,
    /// Update specified columns on conflict (INSERT ... ON CONFLICT DO UPDATE SET ...)
    DoUpdate {
        /// The columns to update. If empty, all non-primary-key columns are updated.
        columns: Vec<String>,
        /// The conflict target (column names). If empty, uses primary key.
        target: Vec<String>,
    },
}

/// INSERT query builder.
///
/// # Example
///
/// ```ignore
/// // Simple insert
/// let id = insert!(hero).execute(cx, &conn).await?;
///
/// // Insert with RETURNING
/// let row = insert!(hero).returning().execute_returning(cx, &conn).await?;
///
/// // Insert with UPSERT
/// let id = insert!(hero)
///     .on_conflict_do_nothing()
///     .execute(cx, &conn).await?;
/// ```
#[derive(Debug)]
pub struct InsertBuilder<'a, M: Model> {
    model: &'a M,
    returning: bool,
    on_conflict: Option<OnConflict>,
}

impl<'a, M: Model> InsertBuilder<'a, M> {
    /// Create a new INSERT builder for the given model instance.
    pub fn new(model: &'a M) -> Self {
        log_inheritance_mapping::<M>();
        Self {
            model,
            returning: false,
            on_conflict: None,
        }
    }

    /// Add RETURNING * clause to return the inserted row.
    ///
    /// Use with `execute_returning()` to get the inserted row.
    pub fn returning(mut self) -> Self {
        self.returning = true;
        self
    }

    /// Handle conflicts by doing nothing (PostgreSQL ON CONFLICT DO NOTHING).
    ///
    /// This allows the insert to silently succeed even if it would violate
    /// a unique constraint.
    pub fn on_conflict_do_nothing(mut self) -> Self {
        self.on_conflict = Some(OnConflict::DoNothing);
        self
    }

    /// Handle conflicts by updating specified columns (UPSERT).
    ///
    /// If `columns` is empty, all non-primary-key columns are updated.
    /// The conflict target defaults to the primary key.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Update name and age on conflict
    /// insert!(hero)
    ///     .on_conflict_do_update(&["name", "age"])
    ///     .execute(cx, &conn).await?;
    /// ```
    pub fn on_conflict_do_update(mut self, columns: &[&str]) -> Self {
        self.on_conflict = Some(OnConflict::DoUpdate {
            columns: columns.iter().map(|s| s.to_string()).collect(),
            target: Vec::new(), // Default to primary key
        });
        self
    }

    /// Handle conflicts by updating columns with a specific conflict target.
    ///
    /// # Arguments
    ///
    /// * `target` - The columns that form the unique constraint to match
    /// * `columns` - The columns to update on conflict
    pub fn on_conflict_target_do_update(mut self, target: &[&str], columns: &[&str]) -> Self {
        self.on_conflict = Some(OnConflict::DoUpdate {
            columns: columns.iter().map(|s| s.to_string()).collect(),
            target: target.iter().map(|s| s.to_string()).collect(),
        });
        self
    }

    /// Build the INSERT SQL and parameters with default dialect (Postgres).
    pub fn build(&self) -> (String, Vec<Value>) {
        self.build_with_dialect(Dialect::default())
    }

    /// Build the INSERT SQL and parameters with specific dialect.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        self.build_from_row(dialect, &self.model.to_row())
    }

    fn build_from_row(
        &self,
        dialect: Dialect,
        row: &[(&'static str, Value)],
    ) -> (String, Vec<Value>) {
        let fields = M::fields();

        // `skip_insert` columns are left to the database default, exactly as the
        // multi-row and column-list paths above do.
        let insert_fields: Vec<_> = row
            .iter()
            .filter_map(|(name, value)| {
                let field = fields.iter().find(|f| f.column_name == *name);
                if field.is_some_and(|f| f.skip_insert) {
                    return None;
                }
                if let Some(f) = field
                    && f.auto_increment
                    && matches!(value, Value::Null)
                {
                    return Some((*name, Value::Default));
                }
                Some((*name, value.clone()))
            })
            .collect();

        let mut columns = Vec::new();
        let mut placeholders = Vec::new();
        let mut params = Vec::new();

        for (name, value) in insert_fields {
            if matches!(value, Value::Default) && dialect == Dialect::Sqlite {
                // SQLite doesn't allow DEFAULT in VALUES; omit the column to trigger defaults.
                continue;
            }

            columns.push(name);

            if matches!(value, Value::Default) {
                placeholders.push("DEFAULT".to_string());
            } else {
                params.push(value);
                placeholders.push(dialect.placeholder(params.len()));
            }
        }

        // Table and column names are quoted (like `Expr` columns in WHERE) so
        // reserved words such as `order`, `user`, `real`, or `double` work everywhere.
        let table_q = dialect.quote_table(M::TABLE_NAME);
        let mut sql = if columns.is_empty() {
            default_insert(dialect, &table_q)
        } else {
            format!(
                "INSERT INTO {table_q} ({}) VALUES ({})",
                quoted_list(dialect, &columns),
                placeholders.join(", ")
            )
        };

        // Add ON CONFLICT/UPSERT clause if specified
        if let Some(on_conflict) = &self.on_conflict {
            append_on_conflict_clause(dialect, &mut sql, M::PRIMARY_KEY, &columns, on_conflict);
        }

        // Add RETURNING clause if requested
        if self.returning {
            sql.push_str(" RETURNING *");
        }

        (sql, params)
    }

    /// Execute the INSERT and return the inserted ID.
    ///
    /// With a conflict clause the insert may be skipped (`DO NOTHING`) or turn
    /// into an update; the result is then the key of the row that was inserted
    /// or updated where the database reports one (PostgreSQL), else the model's
    /// own key, else 0. SQLite and MySQL report their last-insert-id as usual.
    pub async fn execute<C: Connection>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<i64, sqlmodel_core::Error> {
        if is_joined_inheritance_child::<M>() {
            let dialect = conn.dialect();
            let on_conflict = self.on_conflict.clone();
            let (parent_table, parent_fields) = match joined_parent_meta::<M>() {
                Ok(v) => v,
                Err(e) => return Outcome::Err(e),
            };
            if let Some(conflict) = &on_conflict {
                let start = if dialect == Dialect::Mysql {
                    conn.begin_with(cx, sqlmodel_core::IsolationLevel::RepeatableRead)
                        .await
                } else {
                    conn.begin(cx).await
                };
                let tx = match start {
                    Outcome::Ok(tx) => tx,
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                };
                let result = upsert_joined_model_in_tx(
                    &tx,
                    cx,
                    dialect,
                    self.model,
                    parent_table,
                    parent_fields,
                    conflict,
                )
                .await
                .map(|(_, key)| {
                    extract_single_pk_i64(&key.unwrap_or_else(|| self.model.primary_key_value()))
                        .unwrap_or(0)
                });
                return finish_dml_transaction(tx, cx, result).await;
            }

            let Some(parent_row) = self.model.joined_parent_row() else {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined-table inheritance child missing joined_parent_row() implementation"
                        .to_string(),
                ));
            };

            let pk_vals = self.model.primary_key_value();
            let pk_col = M::PRIMARY_KEY.first().copied();
            let needs_generated_id = pk_col.is_some()
                && pk_vals.len() == 1
                && parent_fields
                    .iter()
                    .find(|f| f.column_name == pk_col.unwrap_or("") && f.primary_key)
                    .is_some_and(|f| f.auto_increment)
                && pk_vals[0].is_null();

            let parent_allowed: HashSet<&'static str> =
                parent_fields.iter().map(|f| f.column_name).collect();
            let child_allowed: HashSet<&'static str> =
                M::fields().iter().map(|f| f.column_name).collect();

            // Conflict-target validation: a joined upsert resolves the parent
            // row first, so the target must be a parent-table column (its
            // primary key or a UNIQUE constraint on the parent). Child-table
            // targets are rejected specifically - child uniqueness cannot be
            // resolved before the parent id is known; the child half of the
            // upsert is instead always keyed by the propagated primary key.
            if let Some(OnConflict::DoUpdate { target, .. }) = &on_conflict {
                for t in target {
                    if parent_allowed.contains(t.as_str()) {
                        continue;
                    }
                    if child_allowed.contains(t.as_str()) {
                        return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                            "joined-table inheritance ON CONFLICT target '{t}' is a child-table column; child uniqueness cannot be resolved before the parent id is known - use a parent-table unique column as the target"
                        )));
                    }
                    return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "unknown joined-table inheritance ON CONFLICT target column '{t}'"
                    )));
                }
            }

            // Composite primary keys must be complete for an upsert; the
            // generated-key flow below covers the single-column auto-
            // increment case.
            if on_conflict.is_some() && !needs_generated_id && pk_vals.iter().any(|v| v.is_null()) {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined-table inheritance insert ON CONFLICT requires complete primary key values for composite primary keys"
                        .to_string(),
                ));
            }

            let child_pk_target: Vec<String> =
                M::PRIMARY_KEY.iter().map(|c| (*c).to_string()).collect();
            let (parent_on_conflict, child_on_conflict) = match &on_conflict {
                None => (None, None),
                Some(OnConflict::DoNothing) => {
                    (Some(OnConflict::DoNothing), Some(OnConflict::DoNothing))
                }
                Some(OnConflict::DoUpdate { columns, target }) => {
                    // Column list can include either parent or child columns; each table gets its own subset.
                    for c in columns {
                        if !parent_allowed.contains(c.as_str())
                            && !child_allowed.contains(c.as_str())
                        {
                            return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                                "unknown joined-table inheritance ON CONFLICT update column '{c}'"
                            )));
                        }
                    }

                    let parent_cols: Vec<String> = columns
                        .iter()
                        .filter(|c| parent_allowed.contains(c.as_str()))
                        .cloned()
                        .collect();
                    let child_cols: Vec<String> = columns
                        .iter()
                        .filter(|c| child_allowed.contains(c.as_str()))
                        .cloned()
                        .collect();

                    (
                        Some(OnConflict::DoUpdate {
                            columns: parent_cols,
                            target: target.clone(),
                        }),
                        Some(OnConflict::DoUpdate {
                            columns: child_cols,
                            // The child is upserted by its propagated primary
                            // key, never by the parent's conflict target.
                            target: child_pk_target.clone(),
                        }),
                    )
                }
            };

            let tx_out = conn.begin(cx).await;
            let tx = match tx_out {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            // 1) Insert or upsert the parent row, learning the surviving key.
            //
            // Auto-increment upsert: the parent statement must report the key
            // of the surviving row even when it already existed. The dialects
            // do that differently (RETURNING on PostgreSQL/SQLite, the
            // `pk = LAST_INSERT_ID(pk)` idiom on MySQL); when the conflict
            // action reports no key (DO NOTHING on an existing row) the
            // statement affected the parent only and the child half is
            // skipped, matching DO NOTHING semantics.
            let mut inserted_id: Option<i64> = None;
            let mut conflict_skipped_child = false;
            if needs_generated_id && on_conflict.is_some() {
                let Some(pk_col) = pk_col else {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined-table inheritance insert requires a primary key column".to_string(),
                    ));
                };
                // The parent half only: parent columns and parent target.
                let action = parent_on_conflict
                    .as_ref()
                    .expect("on_conflict is Some in this branch");
                let (plain_sql, params, _cols) = build_insert_sql_for_table_with_columns(
                    dialect,
                    parent_table,
                    parent_fields,
                    &parent_row,
                    None,
                );
                let (sql, source) = assemble_parent_upsert(
                    dialect,
                    &dialect.quote_table(parent_table),
                    &plain_sql,
                    pk_col,
                    action,
                );
                tracing::debug!(
                    target: "sqlmodel_query::inheritance",
                    table = parent_table,
                    op = "upsert",
                    pk_values = ?pk_vals,
                    "joined DML statement"
                );
                match source {
                    ParentUpsertIdSource::Returning => {
                        match tx.query_one(cx, &sql, &params).await {
                            Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                                Ok(v) => inserted_id = Some(v),
                                Err(e) => {
                                    tx_rollback_best_effort(tx, cx).await;
                                    return Outcome::Err(e);
                                }
                            },
                            // DO NOTHING hit an existing row: no key reported.
                            Outcome::Ok(None) => conflict_skipped_child = true,
                            Outcome::Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                            Outcome::Cancelled(r) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Cancelled(r);
                            }
                            Outcome::Panicked(p) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Panicked(p);
                            }
                        }
                    }
                    ParentUpsertIdSource::LastInsertId => {
                        match tx.execute(cx, &sql, &params).await {
                            Outcome::Ok(_) => {}
                            Outcome::Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                            Outcome::Cancelled(r) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Cancelled(r);
                            }
                            Outcome::Panicked(p) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Panicked(p);
                            }
                        }
                        match tx.query_one(cx, "SELECT LAST_INSERT_ID()", &[]).await {
                            Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                                Ok(v) => inserted_id = Some(v),
                                Err(e) => {
                                    tx_rollback_best_effort(tx, cx).await;
                                    return Outcome::Err(e);
                                }
                            },
                            Outcome::Ok(None) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(sqlmodel_core::Error::Custom(
                                    "failed to read LAST_INSERT_ID() after joined-table upsert"
                                        .to_string(),
                                ));
                            }
                            Outcome::Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                            Outcome::Cancelled(r) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Cancelled(r);
                            }
                            Outcome::Panicked(p) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Panicked(p);
                            }
                        }
                    }
                    ParentUpsertIdSource::Unavailable => {
                        // MySQL INSERT IGNORE does not update LAST_INSERT_ID
                        // on a conflict, so the surviving key is unknowable;
                        // refuse rather than risk patching the child row onto
                        // the wrong parent.
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Err(sqlmodel_core::Error::Custom(
                            "MySQL joined-table inheritance auto-increment upsert with ON CONFLICT DO NOTHING cannot report the surviving key; use DO UPDATE or explicit primary key values"
                                .to_string(),
                        ));
                    }
                }
            } else if dialect == Dialect::Postgres {
                let Some(pk_col) = pk_col else {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined-table inheritance insert requires a primary key column".to_string(),
                    ));
                };

                if needs_generated_id {
                    let (sql, params, _cols) = build_insert_sql_for_table_with_columns(
                        dialect,
                        parent_table,
                        parent_fields,
                        &parent_row,
                        Some(pk_col),
                    );
                    tracing::debug!(
                        target: "sqlmodel_query::inheritance",
                        table = parent_table,
                        op = "insert",
                        pk_values = ?pk_vals,
                        "joined DML statement"
                    );
                    match tx.query_one(cx, &sql, &params).await {
                        Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                            Ok(v) => inserted_id = Some(v),
                            Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                        },
                        Outcome::Ok(None) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Err(sqlmodel_core::Error::Custom(
                                "base insert returned no row".to_string(),
                            ));
                        }
                        Outcome::Err(e) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Err(e);
                        }
                        Outcome::Cancelled(r) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Cancelled(r);
                        }
                        Outcome::Panicked(p) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Panicked(p);
                        }
                    }
                } else {
                    let (mut sql, params, cols) = build_insert_sql_for_table_with_columns(
                        dialect,
                        parent_table,
                        parent_fields,
                        &parent_row,
                        None,
                    );
                    if let Some(oc) = &parent_on_conflict {
                        append_on_conflict_clause(dialect, &mut sql, M::PRIMARY_KEY, &cols, oc);
                    }
                    tracing::debug!(
                        target: "sqlmodel_query::inheritance",
                        table = parent_table,
                        op = if parent_on_conflict.is_some() { "upsert" } else { "insert" },
                        pk_values = ?pk_vals,
                        "joined DML statement"
                    );
                    match tx.execute(cx, &sql, &params).await {
                        Outcome::Ok(affected) => {
                            // DO NOTHING on an existing row affects nothing.
                            if affected == 0 && matches!(on_conflict, Some(OnConflict::DoNothing)) {
                                conflict_skipped_child = true;
                            }
                        }
                        Outcome::Err(e) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Err(e);
                        }
                        Outcome::Cancelled(r) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Cancelled(r);
                        }
                        Outcome::Panicked(p) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Panicked(p);
                        }
                    }
                }
            } else {
                let (mut sql, params, cols) = build_insert_sql_for_table_with_columns(
                    dialect,
                    parent_table,
                    parent_fields,
                    &parent_row,
                    None,
                );
                if let Some(oc) = &parent_on_conflict {
                    append_on_conflict_clause(dialect, &mut sql, M::PRIMARY_KEY, &cols, oc);
                }
                tracing::debug!(
                    target: "sqlmodel_query::inheritance",
                    table = parent_table,
                    op = if parent_on_conflict.is_some() { "upsert" } else { "insert" },
                    pk_values = ?pk_vals,
                    "joined DML statement"
                );
                match tx.execute(cx, &sql, &params).await {
                    Outcome::Ok(affected) => {
                        // INSERT IGNORE on an existing row affects nothing.
                        if affected == 0 && matches!(on_conflict, Some(OnConflict::DoNothing)) {
                            conflict_skipped_child = true;
                        }
                    }
                    Outcome::Err(e) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Err(e);
                    }
                    Outcome::Cancelled(r) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Cancelled(r);
                    }
                    Outcome::Panicked(p) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Panicked(p);
                    }
                }

                if needs_generated_id {
                    let id_sql = match dialect {
                        Dialect::Sqlite => "SELECT last_insert_rowid()",
                        Dialect::Mysql => "SELECT LAST_INSERT_ID()",
                        Dialect::Postgres => unreachable!(),
                    };
                    match tx.query_one(cx, id_sql, &[]).await {
                        Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                            Ok(v) => inserted_id = Some(v),
                            Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                        },
                        Outcome::Ok(None) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Err(sqlmodel_core::Error::Custom(
                                "failed to fetch last insert id".to_string(),
                            ));
                        }
                        Outcome::Err(e) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Err(e);
                        }
                        Outcome::Cancelled(r) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Cancelled(r);
                        }
                        Outcome::Panicked(p) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Panicked(p);
                        }
                    }
                }
            }

            // DO NOTHING hit an existing parent row: the statement affected
            // the parent only, the child half is skipped, and the result is
            // the model's own key (or 0 for a skipped generated key),
            // matching the single-table ON CONFLICT contract.
            if conflict_skipped_child {
                match tx.commit(cx).await {
                    Outcome::Ok(()) => {
                        return Outcome::Ok(extract_single_pk_i64(&pk_vals).unwrap_or(0));
                    }
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                }
            }

            // 2) Insert child row (child table), patching PK if it was generated by base insert.
            let mut child_row = self.model.to_row();
            if let (Some(pk_col), Some(id)) = (pk_col, inserted_id) {
                if M::PRIMARY_KEY.len() != 1 {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined-table inheritance auto-increment insert currently requires a single-column primary key"
                            .to_string(),
                    ));
                }

                for (name, value) in &mut child_row {
                    if *name == pk_col && value.is_null() {
                        *value = Value::BigInt(id);
                    }
                }
            }

            let (mut child_sql, child_params, child_cols) = build_insert_sql_for_table_with_columns(
                dialect,
                M::TABLE_NAME,
                M::fields(),
                &child_row,
                None,
            );
            if let Some(oc) = &child_on_conflict {
                append_on_conflict_clause(dialect, &mut child_sql, M::PRIMARY_KEY, &child_cols, oc);
            }

            let child_pk_vals = if let (Some(_), Some(id)) = (pk_col, inserted_id) {
                let mut vals = pk_vals.clone();
                if vals.len() == 1 && vals[0].is_null() {
                    vals[0] = Value::BigInt(id);
                }
                vals
            } else {
                pk_vals.clone()
            };
            tracing::debug!(
                target: "sqlmodel_query::inheritance",
                table = M::TABLE_NAME,
                op = if child_on_conflict.is_some() { "upsert" } else { "insert" },
                pk_values = ?child_pk_vals,
                "joined DML statement"
            );

            match tx.execute(cx, &child_sql, &child_params).await {
                Outcome::Ok(_) => {}
                Outcome::Err(e) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(e);
                }
                Outcome::Cancelled(r) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Cancelled(r);
                }
                Outcome::Panicked(p) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Panicked(p);
                }
            }

            match tx.commit(cx).await {
                Outcome::Ok(()) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }

            let id = inserted_id
                .or_else(|| extract_single_pk_i64(&pk_vals))
                .unwrap_or(0);
            return Outcome::Ok(id);
        }

        let dialect = conn.dialect();
        let wants_returning = self.returning;
        let (mut sql, params) = self.build_with_dialect(dialect);
        // PostgreSQL has no last-insert-id: the driver reads the id from the first
        // column of the result, so ask for the primary key explicitly. Without this,
        // `insert!(model).execute()` never worked on PostgreSQL (found by the e2e
        // smoke test against a live server).
        if matches!(dialect, Dialect::Postgres) && !wants_returning && M::PRIMARY_KEY.len() == 1 {
            sql.push_str(" RETURNING ");
            sql.push_str(&dialect.quote_identifier(M::PRIMARY_KEY[0]));
            if self.on_conflict.is_some() {
                // A conflict clause may skip the insert (DO NOTHING), and then
                // nothing is returned; that is not an error. Report the key of
                // the inserted or updated row, else the model's own key, else 0.
                return match conn.query(cx, &sql, &params).await {
                    Outcome::Ok(rows) => Outcome::Ok(
                        rows.first()
                            .and_then(|row| row.get(0))
                            .and_then(Value::as_i64)
                            .or_else(|| {
                                self.model
                                    .primary_key_value()
                                    .first()
                                    .and_then(Value::as_i64)
                            })
                            .unwrap_or(0),
                    ),
                    Outcome::Err(e) => Outcome::Err(e),
                    Outcome::Cancelled(r) => Outcome::Cancelled(r),
                    Outcome::Panicked(p) => Outcome::Panicked(p),
                };
            }
        }
        conn.insert(cx, &sql, &params).await
    }

    /// Execute the INSERT with RETURNING and get the inserted row.
    ///
    /// This automatically adds RETURNING * and returns the full row.
    pub async fn execute_returning<C: Connection>(
        mut self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Option<Row>, sqlmodel_core::Error> {
        self.returning = true;
        if is_joined_inheritance_child::<M>() {
            if self.on_conflict.is_some() {
                return InsertManyBuilder {
                    models: std::slice::from_ref(self.model),
                    returning: true,
                    on_conflict: self.on_conflict,
                }
                .execute_returning(cx, conn)
                .await
                .map(|mut rows| rows.pop());
            }
            // ON CONFLICT is supported: the upsert flow below runs both
            // halves in one transaction and then re-reads the surviving row
            // in the joined `parent__*`/`child__*` shape, so RETURNING works
            // uniformly for plain inserts, DO UPDATE, and DO NOTHING.

            let dialect = conn.dialect();
            let inh = M::inheritance();
            let Some(parent_table) = inh.parent else {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined-table inheritance child missing parent table metadata".to_string(),
                ));
            };
            let Some(parent_fields_fn) = inh.parent_fields_fn else {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined-table inheritance child missing parent_fields_fn metadata".to_string(),
                ));
            };
            let parent_fields = parent_fields_fn();

            let Some(parent_row) = self.model.joined_parent_row() else {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined-table inheritance child missing joined_parent_row() implementation"
                        .to_string(),
                ));
            };

            let pk_vals = self.model.primary_key_value();
            let pk_col = M::PRIMARY_KEY.first().copied();
            let needs_generated_id = pk_col.is_some()
                && pk_vals.len() == 1
                && parent_fields
                    .iter()
                    .find(|f| f.column_name == pk_col.unwrap_or("") && f.primary_key)
                    .is_some_and(|f| f.auto_increment)
                && pk_vals[0].is_null();

            let parent_allowed: HashSet<&'static str> =
                parent_fields.iter().map(|f| f.column_name).collect();
            let child_allowed: HashSet<&'static str> =
                M::fields().iter().map(|f| f.column_name).collect();

            // Same conflict-target contract as `execute`: the parent is
            // resolved first, so targets are parent-table columns.
            if let Some(OnConflict::DoUpdate { target, .. }) = &self.on_conflict {
                for t in target {
                    if parent_allowed.contains(t.as_str()) {
                        continue;
                    }
                    if child_allowed.contains(t.as_str()) {
                        return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                            "joined-table inheritance ON CONFLICT target '{t}' is a child-table column; child uniqueness cannot be resolved before the parent id is known - use a parent-table unique column as the target"
                        )));
                    }
                    return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "unknown joined-table inheritance ON CONFLICT target column '{t}'"
                    )));
                }
            }
            if self.on_conflict.is_some()
                && !needs_generated_id
                && pk_vals.iter().any(|v| v.is_null())
            {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined-table inheritance insert ON CONFLICT requires complete primary key values for composite primary keys"
                        .to_string(),
                ));
            }

            let child_pk_target: Vec<String> =
                M::PRIMARY_KEY.iter().map(|c| (*c).to_string()).collect();
            let (parent_on_conflict, child_on_conflict) = match &self.on_conflict {
                None => (None, None),
                Some(OnConflict::DoNothing) => {
                    (Some(OnConflict::DoNothing), Some(OnConflict::DoNothing))
                }
                Some(OnConflict::DoUpdate { columns, target }) => {
                    for c in columns {
                        if !parent_allowed.contains(c.as_str())
                            && !child_allowed.contains(c.as_str())
                        {
                            return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                                "unknown joined-table inheritance ON CONFLICT update column '{c}'"
                            )));
                        }
                    }
                    let parent_cols: Vec<String> = columns
                        .iter()
                        .filter(|c| parent_allowed.contains(c.as_str()))
                        .cloned()
                        .collect();
                    let child_cols: Vec<String> = columns
                        .iter()
                        .filter(|c| child_allowed.contains(c.as_str()))
                        .cloned()
                        .collect();
                    (
                        Some(OnConflict::DoUpdate {
                            columns: parent_cols,
                            target: target.clone(),
                        }),
                        Some(OnConflict::DoUpdate {
                            columns: child_cols,
                            target: child_pk_target.clone(),
                        }),
                    )
                }
            };

            let tx_out = conn.begin(cx).await;
            let tx = match tx_out {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            let mut inserted_id: Option<i64> = None;
            let mut conflict_skipped_child = false;
            if needs_generated_id && self.on_conflict.is_some() {
                let Some(pk_col) = pk_col else {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined-table inheritance insert requires a primary key column".to_string(),
                    ));
                };
                // The parent half only: parent columns and parent target.
                let action = parent_on_conflict
                    .as_ref()
                    .expect("on_conflict is Some in this branch");
                let (plain_sql, params, _cols) = build_insert_sql_for_table_with_columns(
                    dialect,
                    parent_table,
                    parent_fields,
                    &parent_row,
                    None,
                );
                let (sql, source) = assemble_parent_upsert(
                    dialect,
                    &dialect.quote_table(parent_table),
                    &plain_sql,
                    pk_col,
                    action,
                );
                tracing::debug!(
                    target: "sqlmodel_query::inheritance",
                    table = parent_table,
                    op = "upsert",
                    pk_values = ?pk_vals,
                    "joined DML statement"
                );
                match source {
                    ParentUpsertIdSource::Returning => {
                        match tx.query_one(cx, &sql, &params).await {
                            Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                                Ok(v) => inserted_id = Some(v),
                                Err(e) => {
                                    tx_rollback_best_effort(tx, cx).await;
                                    return Outcome::Err(e);
                                }
                            },
                            // DO NOTHING hit an existing row: no key reported.
                            Outcome::Ok(None) => conflict_skipped_child = true,
                            Outcome::Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                            Outcome::Cancelled(r) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Cancelled(r);
                            }
                            Outcome::Panicked(p) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Panicked(p);
                            }
                        }
                    }
                    ParentUpsertIdSource::LastInsertId => {
                        match tx.execute(cx, &sql, &params).await {
                            Outcome::Ok(_) => {}
                            Outcome::Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                            Outcome::Cancelled(r) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Cancelled(r);
                            }
                            Outcome::Panicked(p) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Panicked(p);
                            }
                        }
                        match tx.query_one(cx, "SELECT LAST_INSERT_ID()", &[]).await {
                            Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                                Ok(v) => inserted_id = Some(v),
                                Err(e) => {
                                    tx_rollback_best_effort(tx, cx).await;
                                    return Outcome::Err(e);
                                }
                            },
                            Outcome::Ok(None) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(sqlmodel_core::Error::Custom(
                                    "failed to read LAST_INSERT_ID() after joined-table upsert"
                                        .to_string(),
                                ));
                            }
                            Outcome::Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                            Outcome::Cancelled(r) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Cancelled(r);
                            }
                            Outcome::Panicked(p) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Panicked(p);
                            }
                        }
                    }
                    ParentUpsertIdSource::Unavailable => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Err(sqlmodel_core::Error::Custom(
                            "MySQL joined-table inheritance auto-increment upsert with ON CONFLICT DO NOTHING cannot report the surviving key; use DO UPDATE or explicit primary key values"
                                .to_string(),
                        ));
                    }
                }
            } else if dialect == Dialect::Postgres {
                let Some(pk_col) = pk_col else {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined-table inheritance insert requires a primary key column".to_string(),
                    ));
                };

                let (mut sql, params, cols) = build_insert_sql_for_table_with_columns(
                    dialect,
                    parent_table,
                    parent_fields,
                    &parent_row,
                    None,
                );
                if let Some(oc) = &parent_on_conflict {
                    append_on_conflict_clause(dialect, &mut sql, M::PRIMARY_KEY, &cols, oc);
                }
                sql.push_str(" RETURNING ");
                sql.push_str(&dialect.quote_identifier(pk_col));
                tracing::debug!(
                    target: "sqlmodel_query::inheritance",
                    table = parent_table,
                    op = if parent_on_conflict.is_some() { "upsert" } else { "insert" },
                    pk_values = ?pk_vals,
                    "joined DML statement"
                );
                match tx.query_one(cx, &sql, &params).await {
                    Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                        Ok(v) => inserted_id = Some(v),
                        Err(e) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Err(e);
                        }
                    },
                    // DO NOTHING on an existing row reports no key.
                    Outcome::Ok(None) => conflict_skipped_child = true,
                    Outcome::Err(e) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Err(e);
                    }
                    Outcome::Cancelled(r) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Cancelled(r);
                    }
                    Outcome::Panicked(p) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Panicked(p);
                    }
                }
            } else {
                let (mut sql, params, cols) = build_insert_sql_for_table_with_columns(
                    dialect,
                    parent_table,
                    parent_fields,
                    &parent_row,
                    None,
                );
                if let Some(oc) = &parent_on_conflict {
                    append_on_conflict_clause(dialect, &mut sql, M::PRIMARY_KEY, &cols, oc);
                }
                tracing::debug!(
                    target: "sqlmodel_query::inheritance",
                    table = parent_table,
                    op = if parent_on_conflict.is_some() { "upsert" } else { "insert" },
                    pk_values = ?pk_vals,
                    "joined DML statement"
                );
                match tx.execute(cx, &sql, &params).await {
                    Outcome::Ok(affected) => {
                        // DO NOTHING / INSERT IGNORE on an existing row
                        // affects nothing.
                        if affected == 0 && matches!(self.on_conflict, Some(OnConflict::DoNothing))
                        {
                            conflict_skipped_child = true;
                        }
                    }
                    Outcome::Err(e) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Err(e);
                    }
                    Outcome::Cancelled(r) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Cancelled(r);
                    }
                    Outcome::Panicked(p) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Panicked(p);
                    }
                }

                if needs_generated_id {
                    let id_sql = match dialect {
                        Dialect::Sqlite => "SELECT last_insert_rowid()",
                        Dialect::Mysql => "SELECT LAST_INSERT_ID()",
                        Dialect::Postgres => unreachable!(),
                    };
                    match tx.query_one(cx, id_sql, &[]).await {
                        Outcome::Ok(Some(row)) => match row.get_as::<i64>(0) {
                            Ok(v) => inserted_id = Some(v),
                            Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                        },
                        Outcome::Ok(None) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Err(sqlmodel_core::Error::Custom(
                                "failed to fetch last insert id".to_string(),
                            ));
                        }
                        Outcome::Err(e) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Err(e);
                        }
                        Outcome::Cancelled(r) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Cancelled(r);
                        }
                        Outcome::Panicked(p) => {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Panicked(p);
                        }
                    }
                }
            }

            let mut child_row = self.model.to_row();
            if let (Some(pk_col), Some(id)) = (pk_col, inserted_id) {
                if M::PRIMARY_KEY.len() != 1 {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined-table inheritance auto-increment insert currently requires a single-column primary key"
                            .to_string(),
                    ));
                }

                for (name, value) in &mut child_row {
                    if *name == pk_col && value.is_null() {
                        *value = Value::BigInt(id);
                    }
                }
            }

            // DO NOTHING hit an existing parent row: nothing was inserted,
            // so there is no row to return (matching single-table RETURNING
            // semantics where a skipped insert returns nothing).
            if conflict_skipped_child {
                match tx.commit(cx).await {
                    Outcome::Ok(()) => return Outcome::Ok(None),
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                }
            }

            let (mut child_sql, child_params, child_cols) = build_insert_sql_for_table_with_columns(
                dialect,
                M::TABLE_NAME,
                M::fields(),
                &child_row,
                None,
            );
            if let Some(oc) = &child_on_conflict {
                append_on_conflict_clause(dialect, &mut child_sql, M::PRIMARY_KEY, &child_cols, oc);
            }

            let child_pk_vals = if let (Some(_), Some(id)) = (pk_col, inserted_id) {
                let mut vals = pk_vals.clone();
                if vals.len() == 1 && vals[0].is_null() {
                    vals[0] = Value::BigInt(id);
                }
                vals
            } else {
                pk_vals.clone()
            };
            tracing::debug!(
                target: "sqlmodel_query::inheritance",
                table = M::TABLE_NAME,
                op = if child_on_conflict.is_some() { "upsert" } else { "insert" },
                pk_values = ?child_pk_vals,
                "joined DML statement"
            );

            match tx.execute(cx, &child_sql, &child_params).await {
                Outcome::Ok(_) => {}
                Outcome::Err(e) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(e);
                }
                Outcome::Cancelled(r) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Cancelled(r);
                }
                Outcome::Panicked(p) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Panicked(p);
                }
            }

            // Re-read the surviving row in the joined `parent__*`/`child__*`
            // shape so RETURNING is uniform across dialects (MySQL has no
            // RETURNING) and matches the joined UPDATE returning shape.
            let surviving_pk: Vec<Value> = match (pk_col, inserted_id) {
                (_, Some(id)) => vec![Value::BigInt(id)],
                (Some(_), None) => pk_vals,
                (None, None) => pk_vals,
            };
            let (select_sql, select_params) = match build_joined_child_select_sql_by_pk_in::<M>(
                dialect,
                M::PRIMARY_KEY,
                &[surviving_pk],
            ) {
                Ok(v) => v,
                Err(e) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(e);
                }
            };
            let row_out = match tx.query_one(cx, &select_sql, &select_params).await {
                Outcome::Ok(row) => Outcome::Ok(row),
                Outcome::Err(e) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(e);
                }
                Outcome::Cancelled(r) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Cancelled(r);
                }
                Outcome::Panicked(p) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Panicked(p);
                }
            };

            match tx.commit(cx).await {
                Outcome::Ok(()) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }

            return row_out;
        }

        let dialect = conn.dialect();
        if dialect == Dialect::Mysql
            && !matches!(self.on_conflict, Some(OnConflict::DoUpdate { .. }))
        {
            return mysql_insert_returning(
                cx,
                conn,
                std::slice::from_ref(self.model),
                self.on_conflict.as_ref(),
            )
            .await
            .map(|mut rows| rows.pop());
        }
        if dialect == Dialect::Mysql {
            // MySQL has no RETURNING: insert, then re-read the row by its
            // primary key (the key given, or the generated id of a single
            // auto-increment column).
            self.returning = false;
            let (sql, params) = self.build_with_dialect(dialect);
            let id = match conn.insert(cx, &sql, &params).await {
                Outcome::Ok(id) => id,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };
            let pk_cols = M::PRIMARY_KEY;
            let mut pk_values = self.model.primary_key_value();
            if pk_cols.len() == 1 && pk_values.first().is_none_or(Value::is_null) {
                pk_values = vec![Value::BigInt(id)];
            }
            if pk_cols.is_empty()
                || pk_values.len() != pk_cols.len()
                || pk_values.iter().any(Value::is_null)
            {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "RETURNING on MySQL re-reads the inserted row by primary key; this model has \
                     no usable primary key"
                        .to_string(),
                ));
            }
            let conditions: Vec<String> = pk_cols
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    format!(
                        "{} = {}",
                        dialect.quote_identifier(col),
                        dialect.placeholder(i + 1)
                    )
                })
                .collect();
            let select = format!(
                "SELECT * FROM {} WHERE {}",
                dialect.quote_table(M::TABLE_NAME),
                conditions.join(" AND ")
            );
            return conn.query_one(cx, &select, &pk_values).await;
        }
        let (sql, params) = self.build_with_dialect(dialect);
        conn.query_one(cx, &sql, &params).await
    }
}

/// Bulk INSERT query builder.
///
/// # Example
///
/// ```ignore
/// let heroes = vec![hero1, hero2, hero3];
/// let ids = insert_many!(heroes)
///     .execute(cx, &conn).await?;
/// ```
#[derive(Debug)]
pub struct InsertManyBuilder<'a, M: Model> {
    models: &'a [M],
    returning: bool,
    on_conflict: Option<OnConflict>,
}

impl<'a, M: Model> InsertManyBuilder<'a, M> {
    /// Create a new bulk INSERT builder for the given model instances.
    pub fn new(models: &'a [M]) -> Self {
        log_inheritance_mapping::<M>();
        Self {
            models,
            returning: false,
            on_conflict: None,
        }
    }

    /// Add RETURNING * clause to return the inserted rows.
    pub fn returning(mut self) -> Self {
        self.returning = true;
        self
    }

    /// Handle conflicts by doing nothing.
    pub fn on_conflict_do_nothing(mut self) -> Self {
        self.on_conflict = Some(OnConflict::DoNothing);
        self
    }

    /// Handle conflicts by updating specified columns.
    pub fn on_conflict_do_update(mut self, columns: &[&str]) -> Self {
        self.on_conflict = Some(OnConflict::DoUpdate {
            columns: columns.iter().map(|s| s.to_string()).collect(),
            target: Vec::new(),
        });
        self
    }

    /// Update matching rows using the specified unique key. For joined
    /// models, the target belongs to the parent and updates may span both tables.
    pub fn on_conflict_target_do_update(mut self, target: &[&str], columns: &[&str]) -> Self {
        self.on_conflict = Some(OnConflict::DoUpdate {
            columns: columns.iter().map(|s| s.to_string()).collect(),
            target: target.iter().map(|s| s.to_string()).collect(),
        });
        self
    }

    /// Build the bulk INSERT SQL and parameters with default dialect.
    pub fn build(&self) -> (String, Vec<Value>) {
        self.build_with_dialect(Dialect::default())
    }

    /// Build the bulk INSERT SQL and parameters with specific dialect.
    ///
    /// Returns an empty SQL string when the input needs multiple statements.
    /// Use [`Self::build_batches_with_dialect`] or [`Self::execute`] for those inputs.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        let batches = self.build_batches_with_dialect(dialect);
        match batches.len() {
            0 => (String::new(), Vec::new()),
            1 => batches.into_iter().next().unwrap(),
            _ => {
                tracing::warn!(
                    table = M::TABLE_NAME,
                    "Bulk insert requires multiple statements for this dialect. \
                     Use build_batches_with_dialect or execute() instead of build_with_dialect."
                );
                (String::new(), Vec::new())
            }
        }
    }

    /// Build consecutive bulk INSERT statements in input order. A statement
    /// ends when the writable columns change or its next row would exceed
    /// the database's parameter limit. DEFAULT does not consume a bind slot.
    pub fn build_batches_with_dialect(&self, dialect: Dialect) -> Vec<(String, Vec<Value>)> {
        self.build_batches(dialect, bind_limit(dialect))
    }

    fn build_batches(&self, dialect: Dialect, max_bindings: usize) -> Vec<(String, Vec<Value>)> {
        if self.models.is_empty() {
            return Vec::new();
        }
        if is_joined_inheritance_child::<M>() {
            tracing::warn!(
                table = M::TABLE_NAME,
                "build_batches_with_dialect is not available for joined-table inheritance; use execute()/execute_returning()"
            );
            return Vec::new();
        }

        let fields: Vec<_> = M::fields().iter().filter(|f| !f.skip_insert).collect();
        let mut statements = Vec::new();
        let mut batch_columns = Vec::new();
        let mut batch_rows = Vec::new();
        let mut batch_bindings = 0;
        for model in self.models {
            let mut row = model.to_row();
            let mut columns = Vec::with_capacity(fields.len());
            let mut values = Vec::with_capacity(fields.len());
            let mut bindings = 0;
            for field in &fields {
                // A hand-written model may omit a column on just one row. Match
                // single-row INSERT by leaving that column to the database.
                let Some(index) = row.iter().position(|(name, _)| *name == field.column_name)
                else {
                    continue;
                };
                let (_, mut value) = row.swap_remove(index);
                if field.auto_increment && matches!(value, Value::Null) {
                    value = Value::Default;
                }
                if matches!(value, Value::Default) {
                    if dialect == Dialect::Sqlite {
                        continue;
                    }
                } else {
                    bindings += 1;
                }
                columns.push(field.column_name);
                values.push(value);
            }

            // DEFAULT VALUES is a one-row statement in PostgreSQL and SQLite.
            let single_default = columns.is_empty() && dialect != Dialect::Mysql;
            if !batch_rows.is_empty()
                && (batch_columns != columns
                    || batch_bindings + bindings > max_bindings
                    || single_default)
            {
                statements.push(self.build_values_batch_sql(
                    dialect,
                    &batch_columns,
                    &mut batch_rows,
                ));
                batch_bindings = 0;
            }
            if batch_rows.is_empty() {
                batch_columns = columns;
            }
            batch_rows.push(values);
            batch_bindings += bindings;
        }
        if !batch_rows.is_empty() {
            statements.push(self.build_values_batch_sql(dialect, &batch_columns, &mut batch_rows));
        }
        statements
    }

    fn build_values_batch_sql(
        &self,
        dialect: Dialect,
        columns: &[&'static str],
        rows: &mut Vec<Vec<Value>>,
    ) -> (String, Vec<Value>) {
        let mut params = Vec::new();
        let mut value_groups = Vec::with_capacity(rows.len());
        for row in rows.drain(..) {
            let mut placeholders = Vec::with_capacity(row.len());
            for value in row {
                if matches!(value, Value::Default) {
                    placeholders.push("DEFAULT".to_string());
                } else {
                    params.push(value);
                    placeholders.push(dialect.placeholder(params.len()));
                }
            }
            value_groups.push(format!("({})", placeholders.join(", ")));
        }

        let table_q = dialect.quote_table(M::TABLE_NAME);
        let mut sql = if columns.is_empty() && dialect != Dialect::Mysql {
            default_insert(dialect, &table_q)
        } else {
            format!(
                "INSERT INTO {table_q} ({}) VALUES {}",
                quoted_list(dialect, columns),
                value_groups.join(", ")
            )
        };
        self.append_on_conflict(dialect, &mut sql, columns);
        self.append_returning(&mut sql);
        (sql, params)
    }

    fn append_on_conflict(
        &self,
        dialect: Dialect,
        sql: &mut String,
        insert_columns: &[&'static str],
    ) {
        if let Some(on_conflict) = &self.on_conflict {
            append_on_conflict_clause(dialect, sql, M::PRIMARY_KEY, insert_columns, on_conflict);
        }
    }

    fn append_returning(&self, sql: &mut String) {
        if self.returning {
            sql.push_str(" RETURNING *");
        }
    }

    /// Execute all inserts inside a transaction owned by the caller.
    ///
    /// Supports joined-table inheritance, including propagation of a generated
    /// parent key to its child. The executor must refer to an active transaction
    /// in the supplied dialect. This method never begins, commits, or rolls back
    /// that transaction. After an error or cancellation the owner must roll back
    /// all statements, including those from earlier chunks. MySQL joined upserts
    /// requires a transaction at REPEATABLE READ or SERIALIZABLE so locking
    /// reads protect absent keys through the insert and its verification.
    pub async fn execute_in_transaction<E: DmlExecutor>(
        self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        if self.models.is_empty() {
            return Outcome::Ok(0);
        }

        let mut total = 0_u64;
        if is_joined_inheritance_child::<M>() {
            let (parent_table, parent_fields) = match joined_parent_meta::<M>() {
                Ok(metadata) => metadata,
                Err(error) => return Outcome::Err(error),
            };
            for model in self.models {
                match insert_joined_model_in_tx::<_, M>(
                    executor,
                    cx,
                    dialect,
                    model,
                    parent_table,
                    parent_fields,
                    self.on_conflict.as_ref(),
                )
                .await
                {
                    Outcome::Ok((count, _)) => total += count,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                }
            }
        } else {
            for (sql, params) in self.build_batches_with_dialect(dialect) {
                match executor.execute_dml(cx, &sql, &params).await {
                    Outcome::Ok(count) => total += count,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                }
            }
        }
        Outcome::Ok(total)
    }

    /// Execute the bulk INSERT and return rows affected.
    ///
    /// If column shapes or parameter limits require multiple statements, it executes all
    /// statements in one transaction. A statement failure or cancellation
    /// before commit rolls back the entire batch instead of leaving a prefix
    /// inserted. This path requires a connection without an active transaction.
    pub async fn execute<C: Connection>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        if is_joined_inheritance_child::<M>() {
            let dialect = conn.dialect();
            let tx_out = if dialect == Dialect::Mysql && self.on_conflict.is_some() {
                conn.begin_with(cx, sqlmodel_core::IsolationLevel::RepeatableRead)
                    .await
            } else {
                conn.begin(cx).await
            };
            let tx = match tx_out {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            let result = self.execute_in_transaction(cx, &tx, dialect).await;
            return finish_dml_transaction(tx, cx, result).await;
        }

        let batches = self.build_batches_with_dialect(conn.dialect());
        if batches.is_empty() {
            return Outcome::Ok(0);
        }

        if batches.len() == 1 {
            let (sql, params) = &batches[0];
            return conn.execute(cx, sql, params).await;
        }

        let tx = match conn.begin(cx).await {
            Outcome::Ok(tx) => tx,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let mut total_inserted = 0;
        for (sql, params) in &batches {
            match tx.execute(cx, sql, params).await {
                Outcome::Ok(count) => total_inserted += count,
                Outcome::Err(e) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(e);
                }
                Outcome::Cancelled(r) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Cancelled(r);
                }
                Outcome::Panicked(p) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Panicked(p);
                }
            }
        }
        tx.commit(cx).await.map(|()| total_inserted)
    }

    /// Execute the bulk INSERT with RETURNING and get the inserted rows.
    ///
    /// Multiple statements use one transaction, with the same rollback and
    /// active-transaction requirements as [`Self::execute`]. Returned rows
    /// are published to the caller only after that transaction commits.
    /// MySQL single-table inserts and DO NOTHING re-read successful rows in
    /// input order. Joined DO UPDATE locks and writes each surviving child by
    /// primary key. Joined DO NOTHING skips duplicate parent keys. Single-table
    /// bulk DO UPDATE returns an error when the surviving row cannot be identified.
    pub async fn execute_returning<C: Connection>(
        mut self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        self.returning = true;
        if is_joined_inheritance_child::<M>() {
            let dialect = conn.dialect();
            let (parent_table, parent_fields) = match joined_parent_meta::<M>() {
                Ok(v) => v,
                Err(e) => return Outcome::Err(e),
            };
            let pk_cols = M::PRIMARY_KEY;
            if pk_cols.is_empty() {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined-table inheritance returning requires a primary key".to_string(),
                ));
            }

            let tx_out = if dialect == Dialect::Mysql && self.on_conflict.is_some() {
                conn.begin_with(cx, sqlmodel_core::IsolationLevel::RepeatableRead)
                    .await
            } else {
                conn.begin(cx).await
            };
            let tx = match tx_out {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            let mut rows = Vec::with_capacity(self.models.len());
            for model in self.models {
                match insert_joined_model_in_tx::<_, M>(
                    &tx,
                    cx,
                    dialect,
                    model,
                    parent_table,
                    parent_fields,
                    self.on_conflict.as_ref(),
                )
                .await
                {
                    Outcome::Ok((_, None)) => continue,
                    Outcome::Ok((_, Some(pk_vals))) => {
                        if pk_vals.len() != pk_cols.len() || pk_vals.iter().any(Value::is_null) {
                            tx_rollback_best_effort(tx, cx).await;
                            return Outcome::Err(sqlmodel_core::Error::Custom(
                                "joined-table inheritance bulk insert returning requires non-null primary key values"
                                    .to_string(),
                            ));
                        }
                        // Capture this input's post-image before a later
                        // input can upsert the same key again.
                        let (sql, params) = match build_joined_child_select_sql_by_pk_in::<M>(
                            dialect,
                            pk_cols,
                            std::slice::from_ref(&pk_vals),
                        ) {
                            Ok(statement) => statement,
                            Err(error) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(error);
                            }
                        };
                        match tx.query_one(cx, &sql, &params).await {
                            Outcome::Ok(Some(row)) => rows.push(row),
                            Outcome::Ok(None) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(sqlmodel_core::Error::Custom(
                                    "could not re-read joined insert".into(),
                                ));
                            }
                            Outcome::Err(e) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Err(e);
                            }
                            Outcome::Cancelled(r) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Cancelled(r);
                            }
                            Outcome::Panicked(p) => {
                                tx_rollback_best_effort(tx, cx).await;
                                return Outcome::Panicked(p);
                            }
                        }
                    }
                    Outcome::Err(e) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Err(e);
                    }
                    Outcome::Cancelled(r) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Cancelled(r);
                    }
                    Outcome::Panicked(p) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Panicked(p);
                    }
                }
            }

            return tx.commit(cx).await.map(|()| rows);
        }

        if conn.dialect() == Dialect::Mysql {
            return mysql_insert_returning(cx, conn, self.models, self.on_conflict.as_ref()).await;
        }

        let batches = self.build_batches_with_dialect(conn.dialect());
        if batches.is_empty() {
            return Outcome::Ok(Vec::new());
        }

        if batches.len() == 1 {
            let (sql, params) = &batches[0];
            return conn.query(cx, sql, params).await;
        }

        let tx = match conn.begin(cx).await {
            Outcome::Ok(tx) => tx,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        let mut all_rows = Vec::new();
        for (sql, params) in &batches {
            match tx.query(cx, sql, params).await {
                Outcome::Ok(mut rows) => all_rows.append(&mut rows),
                Outcome::Err(e) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(e);
                }
                Outcome::Cancelled(r) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Cancelled(r);
                }
                Outcome::Panicked(p) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Panicked(p);
                }
            }
        }

        tx.commit(cx).await.map(|()| all_rows)
    }
}

/// A column-value pair for explicit UPDATE SET operations.
#[derive(Debug, Clone)]
pub struct SetClause {
    column: String,
    value: Value,
}

fn build_set_clauses(dialect: Dialect, assignments: &[SetClause]) -> (String, Vec<Value>) {
    let sql = assignments
        .iter()
        .enumerate()
        .map(|(i, set)| {
            format!(
                "{} = {}",
                dialect.quote_identifier(&set.column),
                dialect.placeholder(i + 1)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    (
        sql,
        assignments.iter().map(|set| set.value.clone()).collect(),
    )
}

#[allow(clippy::result_large_err)]
fn mysql_returning_key_updates<M: Model>(
    assignments: &[SetClause],
) -> Result<Vec<Option<Value>>, sqlmodel_core::Error> {
    M::PRIMARY_KEY
        .iter()
        .map(|column| {
            // MySQL applies assignments left to right and column identifiers
            // are case-insensitive. The last explicit assignment determines
            // the key used for readback.
            match assignments.iter().rev().find(|set| set.column.eq_ignore_ascii_case(column)) {
                Some(set) if matches!(set.value, Value::Null | Value::Default) => {
                    Err(sqlmodel_core::Error::Custom(format!(
                        "MySQL UPDATE RETURNING requires an explicit non-null value for primary key {column}"
                    )))
                }
                Some(set) => Ok(Some(set.value.clone())),
                None => Ok(None),
            }
        })
        .collect()
}

/// Mutate exactly the identities captured by the locking read, without
/// reevaluating a potentially volatile or concurrently changing predicate.
async fn mysql_update_returning_rows<Tx: TransactionOps, M: Model>(
    tx: &Tx,
    cx: &Cx,
    keys: &[Vec<Value>],
    assignments: &[SetClause],
    key_updates: &[Option<Value>],
) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
    let dialect = Dialect::Mysql;
    let (set_sql, set_params) = build_set_clauses(dialect, assignments);
    let size = match keys_per_statement(dialect, M::PRIMARY_KEY.len(), set_params.len()) {
        Ok(size) => size,
        Err(error) => return Outcome::Err(error),
    };
    let moves_keys = key_updates.iter().any(Option::is_some);
    // Key-moving updates validate each destination separately: a trigger must
    // never redirect a write while readback reports a pre-existing other row.
    let size = if moves_keys { 1 } else { size };
    let mut returned = Vec::with_capacity(keys.len());
    for batch in keys.chunks(size) {
        let new_keys: Vec<Vec<Value>> = batch
            .iter()
            .map(|key| {
                key.iter()
                    .zip(key_updates)
                    .map(|(old, update)| update.as_ref().unwrap_or(old).clone())
                    .collect()
            })
            .collect();
        if moves_keys {
            let (sql, params) = mysql_returning_readback::<M>(&new_keys, false);
            let existing = match tx.query(cx, &sql, &params).await {
                Outcome::Ok(rows) => match mysql_returning_keys::<M>(&rows) {
                    Ok(keys) => keys,
                    Err(error) => return Outcome::Err(error),
                },
                failure => return failure,
            };
            if !existing.is_empty() && existing.as_slice() != batch {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "MySQL UPDATE RETURNING destination key already belongs to another row".into(),
                ));
            }
        }
        let (predicate, key_params) =
            build_pk_in_where(dialect, M::PRIMARY_KEY, batch, set_params.len());
        let sql = format!(
            "UPDATE {} SET {set_sql} WHERE {predicate}",
            dialect.quote_table(M::TABLE_NAME)
        );
        let mut params = set_params.clone();
        params.extend(key_params);
        match tx.execute(cx, &sql, &params).await {
            // MySQL reports zero changed rows for a no-op update; its matched
            // row must still be returned.
            Outcome::Ok(_) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
        let (sql, params) = mysql_returning_readback::<M>(&new_keys, true);
        match tx.query(cx, &sql, &params).await {
            Outcome::Ok(mut rows) if rows.len() == batch.len() => returned.append(&mut rows),
            Outcome::Ok(_) => {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "MySQL UPDATE RETURNING could not identify every updated row; a trigger may have changed its primary key".into(),
                ));
            }
            failure => return failure,
        }
    }
    Outcome::Ok(returned)
}

/// UPDATE query builder.
///
/// # Example
///
/// ```ignore
/// // Update a model instance (uses primary key for WHERE)
/// update!(hero).execute(cx, &conn).await?;
///
/// // Update with explicit SET
/// UpdateBuilder::<Hero>::empty()
///     .set("age", 26)
///     .set("name", "New Name")
///     .filter(Expr::col("id").eq(42))
///     .execute(cx, &conn).await?;
///
/// // Update with RETURNING
/// let row = update!(hero).returning().execute_returning(cx, &conn).await?;
/// ```
#[derive(Debug)]
pub struct UpdateBuilder<'a, M: Model> {
    model: Option<&'a M>,
    where_clause: Option<Where>,
    set_fields: Option<Vec<&'static str>>,
    explicit_sets: Vec<SetClause>,
    returning: bool,
}

struct JoinedModelUpdate {
    target: (String, Vec<Value>),
    statements: Vec<(String, Vec<Value>)>,
    key: Vec<Value>,
}

impl JoinedModelUpdate {
    /// None means that no fields were writable or the requested child did
    /// not exist. A matching but unchanged MySQL row can yield Some(0).
    async fn apply<E: DmlExecutor>(
        &self,
        cx: &Cx,
        executor: &E,
    ) -> Outcome<Option<u64>, sqlmodel_core::Error> {
        if self.statements.is_empty() {
            return Outcome::Ok(None);
        }
        match executor
            .query_one_dml(cx, &self.target.0, &self.target.1)
            .await
        {
            Outcome::Ok(Some(_)) => {}
            Outcome::Ok(None) => return Outcome::Ok(None),
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }
        let mut total = 0_u64;
        for (sql, params) in &self.statements {
            match executor.execute_dml(cx, sql, params).await {
                Outcome::Ok(count) => total = total.saturating_add(count),
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }
        Outcome::Ok(Some(total))
    }
}

async fn finish_dml_transaction<Tx: TransactionOps, T>(
    tx: Tx,
    cx: &Cx,
    result: Outcome<T, sqlmodel_core::Error>,
) -> Outcome<T, sqlmodel_core::Error> {
    match result {
        Outcome::Ok(value) => tx.commit(cx).await.map(|()| value),
        failure => {
            tx_rollback_best_effort(tx, cx).await;
            failure
        }
    }
}

impl<'a, M: Model> UpdateBuilder<'a, M> {
    /// Create a new UPDATE builder for the given model instance.
    pub fn new(model: &'a M) -> Self {
        log_inheritance_mapping::<M>();
        Self {
            model: Some(model),
            where_clause: None,
            set_fields: None,
            explicit_sets: Vec::new(),
            returning: false,
        }
    }

    /// Create an empty UPDATE builder for explicit SET operations.
    ///
    /// Use this when you want to update specific columns without a model instance.
    pub fn empty() -> Self {
        log_inheritance_mapping::<M>();
        Self {
            model: None,
            where_clause: None,
            set_fields: None,
            explicit_sets: Vec::new(),
            returning: false,
        }
    }

    /// Set a column to a specific value.
    ///
    /// This can be used with or without a model instance.
    /// When used with a model, these explicit sets override the model values.
    pub fn set<V: Into<Value>>(mut self, column: &str, value: V) -> Self {
        self.explicit_sets.push(SetClause {
            column: column.to_string(),
            value: value.into(),
        });
        self
    }

    /// Only update specific fields from the model.
    pub fn set_only(mut self, fields: &[&'static str]) -> Self {
        self.set_fields = Some(fields.to_vec());
        self
    }

    /// Add a WHERE condition (defaults to primary key match).
    pub fn filter(mut self, expr: Expr) -> Self {
        self.where_clause = Some(match self.where_clause {
            Some(existing) => existing.and(expr),
            None => Where::new(expr),
        });
        self
    }

    /// Add RETURNING * clause to return the updated row(s).
    pub fn returning(mut self) -> Self {
        self.returning = true;
        self
    }

    /// Build the UPDATE SQL and parameters with default dialect (Postgres).
    pub fn build(&self) -> (String, Vec<Value>) {
        self.build_with_dialect(Dialect::default())
    }

    /// Resolve explicit assignments and model values once. The MySQL RETURNING
    /// path shares these assignments with ordinary UPDATE, but replaces the
    /// original predicate with locked identities before dispatching writes.
    fn assignments(&self) -> Vec<SetClause> {
        let pk = M::PRIMARY_KEY;
        let mut assignments = self.explicit_sets.clone();

        // Then, add model fields if we have a model
        if let Some(model) = &self.model {
            let row = model.to_row();

            // Determine which fields to update
            let model_fields = M::fields();
            let update_fields: Vec<_> = row
                .iter()
                .filter(|(name, _)| {
                    // Skip primary key fields
                    if pk.contains(name) {
                        return false;
                    }
                    // Skip `skip_update` columns (never written back)
                    if model_fields
                        .iter()
                        .any(|f| f.column_name == *name && f.skip_update)
                    {
                        return false;
                    }
                    // Skip columns that have explicit sets
                    if self.explicit_sets.iter().any(|s| s.column == *name) {
                        return false;
                    }
                    // If set_only specified, only include those fields
                    if let Some(fields) = &self.set_fields {
                        return fields.contains(name);
                    }
                    true
                })
                .collect();

            for (name, value) in update_fields {
                assignments.push(SetClause {
                    column: (*name).to_string(),
                    value: value.clone(),
                });
            }
        }
        assignments
    }

    /// Build the UPDATE SQL and parameters with specific dialect.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        let assignments = self.assignments();
        let (set_clauses, mut params) = build_set_clauses(dialect, &assignments);

        if set_clauses.is_empty() {
            // Nothing to update - return empty SQL
            return (String::new(), Vec::new());
        }

        let mut sql = format!(
            "UPDATE {} SET {}",
            dialect.quote_table(M::TABLE_NAME),
            set_clauses
        );

        // Single-table inheritance child models always carry their implicit
        // discriminator predicate so an UPDATE can never touch sibling kinds;
        // without a filter a model instance is matched by its primary key.
        let (where_sql, where_params) = dml_where_fragment::<M>(
            dialect,
            self.where_clause.as_ref(),
            self.model,
            params.len(),
        );
        if !where_sql.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&where_sql);
            params.extend(where_params);
        }

        // Add RETURNING clause if requested
        if self.returning {
            sql.push_str(" RETURNING *");
        }

        (sql, params)
    }

    #[allow(clippy::result_large_err)]
    fn build_joined_model_update(
        &self,
        dialect: Dialect,
    ) -> Result<JoinedModelUpdate, sqlmodel_core::Error> {
        if self.where_clause.is_some() || !self.explicit_sets.is_empty() {
            return Err(sqlmodel_core::Error::Custom(
                "joined-table inheritance update with a model supports model-based updates only; use UpdateBuilder::empty().set(...).filter(...) for explicit WHERE/SET"
                    .to_string(),
            ));
        }
        let model = self.model.ok_or_else(|| {
            sqlmodel_core::Error::Custom(
                "transactional joined-table update requires a model instance".to_string(),
            )
        })?;
        let (parent_table, parent_fields) = joined_parent_meta::<M>()?;
        let parent_row = model.joined_parent_row().ok_or_else(|| {
            sqlmodel_core::Error::Custom(
                "joined-table inheritance child missing joined_parent_row() implementation"
                    .to_string(),
            )
        })?;
        let pk_cols = M::PRIMARY_KEY;
        let pk_vals = model.primary_key_value();
        if pk_cols.is_empty()
            || pk_cols.len() != pk_vals.len()
            || pk_vals
                .iter()
                .any(|value| matches!(value, Value::Null | Value::Default))
        {
            return Err(sqlmodel_core::Error::Custom(
                "joined-table inheritance update requires complete primary key values".to_string(),
            ));
        }

        let writable = |fields: &[FieldInfo], column: &'static str| {
            !pk_cols.contains(&column)
                && fields.iter().any(|field| {
                    field.column_name == column
                        && !field.primary_key
                        && !field.skip_update
                        && !field.computed
                })
                && self
                    .set_fields
                    .as_ref()
                    .is_none_or(|columns| columns.contains(&column))
        };
        let parent_sets: Vec<_> = parent_row
            .into_iter()
            .filter(|(column, _)| writable(parent_fields, column))
            .collect();
        let child_sets: Vec<_> = model
            .to_row()
            .into_iter()
            .filter(|(column, _)| writable(M::fields(), column))
            .collect();

        let mut statements = Vec::new();
        for (table, sets) in [(parent_table, parent_sets), (M::TABLE_NAME, child_sets)] {
            let (sql, params) =
                build_update_sql_for_table(dialect, table, pk_cols, &pk_vals, &sets);
            if !sql.is_empty() {
                statements.push((sql, params));
            }
        }
        let filter = Where::new(model_key_predicate(
            pk_cols,
            pk_vals.clone(),
            Some((M::TABLE_NAME, dialect)),
        ));
        Ok(JoinedModelUpdate {
            target: build_joined_pk_select_sql::<M>(dialect, Some(&filter), 0)?,
            statements,
            key: pk_vals,
        })
    }

    /// Execute an update inside a transaction owned by the caller.
    ///
    /// Normal models support the same filters and assignments as the builder.
    /// Joined-table models support model-based updates and route writable
    /// columns to both their parent and child tables. For explicit joined
    /// WHERE/SET operations use the transaction-owning execute method.
    ///
    /// The executor must refer to an active transaction in the supplied
    /// dialect. This method has no lifecycle effects; after an error or
    /// cancellation the owner must roll back the transaction.
    pub async fn execute_in_transaction<E: DmlExecutor>(
        self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        if is_joined_inheritance_child::<M>() {
            return match self.build_joined_model_update(dialect) {
                Ok(update) => update
                    .apply(cx, executor)
                    .await
                    .map(Option::unwrap_or_default),
                Err(error) => Outcome::Err(error),
            };
        }
        let (sql, params) = self.build_with_dialect(dialect);
        if sql.is_empty() {
            return Outcome::Ok(0);
        }
        executor.execute_dml(cx, &sql, &params).await
    }

    /// Execute the UPDATE and return rows affected.
    ///
    /// Joined-table inheritance semantics:
    /// - `UpdateBuilder::empty().set(...).filter(...)` routes each `SET` column to parent or child table.
    /// - Unqualified ambiguous columns (e.g. shared PK names) are rejected with a clear error.
    /// - All batches for both tables run in one transaction.
    pub async fn execute<C: Connection>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        if is_joined_inheritance_child::<M>() {
            if self.model.is_none() {
                if self.explicit_sets.is_empty() {
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined-table inheritance explicit update requires at least one SET clause"
                            .to_string(),
                    ));
                }

                let dialect = conn.dialect();
                let (parent_table, parent_fields) = match joined_parent_meta::<M>() {
                    Ok(v) => v,
                    Err(e) => return Outcome::Err(e),
                };
                let (parent_sets, child_sets) = match split_explicit_joined_sets::<M>(
                    &self.explicit_sets,
                    parent_table,
                    parent_fields,
                ) {
                    Ok(v) => v,
                    Err(e) => return Outcome::Err(e),
                };

                let tx_out = conn.begin(cx).await;
                let tx = match tx_out {
                    Outcome::Ok(t) => t,
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                };

                let pk_values = match select_joined_pk_values_in_tx::<_, M>(
                    &tx,
                    cx,
                    dialect,
                    self.where_clause.as_ref(),
                )
                .await
                {
                    Outcome::Ok(v) => v,
                    Outcome::Err(e) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Err(e);
                    }
                    Outcome::Cancelled(r) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Cancelled(r);
                    }
                    Outcome::Panicked(p) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Panicked(p);
                    }
                };

                let result = write_joined_rows::<_, M>(
                    &tx,
                    cx,
                    dialect,
                    &pk_values,
                    [
                        (parent_table, JoinedWrite::Update(&parent_sets)),
                        (M::TABLE_NAME, JoinedWrite::Update(&child_sets)),
                    ],
                )
                .await;
                return finish_dml_transaction(tx, cx, result).await;
            }

            let dialect = conn.dialect();
            let update = match self.build_joined_model_update(dialect) {
                Ok(update) => update,
                Err(error) => return Outcome::Err(error),
            };
            if update.statements.is_empty() {
                return Outcome::Ok(0);
            }
            let tx = match conn.begin(cx).await {
                Outcome::Ok(tx) => tx,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let result = update.apply(cx, &tx).await.map(Option::unwrap_or_default);
            finish_dml_transaction(tx, cx, result).await
        } else {
            let (sql, params) = self.build_with_dialect(conn.dialect());
            if sql.is_empty() {
                return Outcome::Ok(0);
            }
            conn.execute(cx, &sql, &params).await
        }
    }

    /// Execute the UPDATE with RETURNING and get the updated rows.
    ///
    /// MySQL emulates RETURNING in an owned repeatable-read transaction: it
    /// locks matching primary keys, updates those exact identities, and reads
    /// their current rows before committing. Literal primary-key assignments
    /// are supported, including components of a composite key. A missing key,
    /// conflicting destination, or trigger-assigned key that cannot be
    /// identified aborts the operation and rolls back its writes.
    pub async fn execute_returning<C: Connection>(
        mut self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        self.returning = true;
        if is_joined_inheritance_child::<M>() {
            if self.model.is_none() {
                if self.explicit_sets.is_empty() {
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined-table inheritance explicit update_returning requires at least one SET clause"
                            .to_string(),
                    ));
                }

                let dialect = conn.dialect();
                let (parent_table, parent_fields) = match joined_parent_meta::<M>() {
                    Ok(v) => v,
                    Err(e) => return Outcome::Err(e),
                };
                let (parent_sets, child_sets) = match split_explicit_joined_sets::<M>(
                    &self.explicit_sets,
                    parent_table,
                    parent_fields,
                ) {
                    Ok(v) => v,
                    Err(e) => return Outcome::Err(e),
                };

                let tx_out = conn.begin(cx).await;
                let tx = match tx_out {
                    Outcome::Ok(t) => t,
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                };

                let pk_values = match select_joined_pk_values_in_tx::<_, M>(
                    &tx,
                    cx,
                    dialect,
                    self.where_clause.as_ref(),
                )
                .await
                {
                    Outcome::Ok(v) => v,
                    Outcome::Err(e) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Err(e);
                    }
                    Outcome::Cancelled(r) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Cancelled(r);
                    }
                    Outcome::Panicked(p) => {
                        tx_rollback_best_effort(tx, cx).await;
                        return Outcome::Panicked(p);
                    }
                };

                let result = match write_joined_rows::<_, M>(
                    &tx,
                    cx,
                    dialect,
                    &pk_values,
                    [
                        (parent_table, JoinedWrite::Update(&parent_sets)),
                        (M::TABLE_NAME, JoinedWrite::Update(&child_sets)),
                    ],
                )
                .await
                {
                    Outcome::Ok(_) => read_joined_rows::<_, M>(&tx, cx, dialect, &pk_values).await,
                    Outcome::Err(error) => Outcome::Err(error),
                    Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => Outcome::Panicked(info),
                };
                return finish_dml_transaction(tx, cx, result).await;
            }

            let dialect = conn.dialect();
            let update = match self.build_joined_model_update(dialect) {
                Ok(update) => update,
                Err(e) => return Outcome::Err(e),
            };
            if update.statements.is_empty() {
                return Outcome::Ok(Vec::new());
            }
            let tx = match conn.begin(cx).await {
                Outcome::Ok(tx) => tx,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };
            let result = match update.apply(cx, &tx).await {
                Outcome::Ok(Some(_)) => {
                    // Preserve the public child-row shape of UPDATE RETURNING,
                    // including when only a parent column was requested.
                    let (predicate, params) = build_pk_in_where(
                        dialect,
                        M::PRIMARY_KEY,
                        std::slice::from_ref(&update.key),
                        0,
                    );
                    let sql = format!(
                        "SELECT * FROM {} WHERE {predicate}",
                        dialect.quote_table(M::TABLE_NAME)
                    );
                    tx.query(cx, &sql, &params).await
                }
                Outcome::Ok(None) => Outcome::Ok(Vec::new()),
                Outcome::Err(e) => Outcome::Err(e),
                Outcome::Cancelled(r) => Outcome::Cancelled(r),
                Outcome::Panicked(p) => Outcome::Panicked(p),
            };
            finish_dml_transaction(tx, cx, result).await
        } else if conn.dialect() == Dialect::Mysql {
            let assignments = self.assignments();
            if assignments.is_empty() {
                return Outcome::Ok(Vec::new());
            }
            let (select, params) =
                match mysql_returning_target::<M>(self.where_clause.as_ref(), self.model, false) {
                    Ok(query) => query,
                    Err(error) => return Outcome::Err(error),
                };
            let key_updates = match mysql_returning_key_updates::<M>(&assignments) {
                Ok(updates) => updates,
                Err(error) => return Outcome::Err(error),
            };
            // Repeatable-read locking reads protect both selected identities
            // and absent destination-key gaps until their writes and readback
            // have completed.
            let tx = match conn
                .begin_with(cx, sqlmodel_core::IsolationLevel::RepeatableRead)
                .await
            {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };
            let result = async {
                let keys = match tx.query(cx, &select, &params).await {
                    Outcome::Ok(rows) => match mysql_returning_keys::<M>(&rows) {
                        Ok(keys) => keys,
                        Err(error) => return Outcome::Err(error),
                    },
                    failure => return failure,
                };
                if keys.is_empty() {
                    return Outcome::Ok(Vec::new());
                }
                mysql_update_returning_rows::<_, M>(&tx, cx, &keys, &assignments, &key_updates)
                    .await
            }
            .await;
            finish_dml_transaction(tx, cx, result).await
        } else {
            let (sql, params) = self.build_with_dialect(conn.dialect());
            if sql.is_empty() {
                return Outcome::Ok(Vec::new());
            }
            conn.query(cx, &sql, &params).await
        }
    }
}

/// DELETE query builder.
///
/// # Example
///
/// ```ignore
/// // Delete by filter
/// delete!(Hero)
///     .filter(Expr::col("age").lt(18))
///     .execute(cx, &conn).await?;
///
/// // Delete a specific model instance
/// DeleteBuilder::from_model(&hero)
///     .execute(cx, &conn).await?;
///
/// // Delete with RETURNING
/// let rows = delete!(Hero)
///     .filter(Expr::col("status").eq("inactive"))
///     .returning()
///     .execute_returning(cx, &conn).await?;
/// ```
#[derive(Debug)]
pub struct DeleteBuilder<'a, M: Model> {
    model: Option<&'a M>,
    where_clause: Option<Where>,
    returning: bool,
    _marker: PhantomData<M>,
}

impl<'a, M: Model> DeleteBuilder<'a, M> {
    /// Create a new DELETE builder for the model type.
    pub fn new() -> Self {
        log_inheritance_mapping::<M>();
        Self {
            model: None,
            where_clause: None,
            returning: false,
            _marker: PhantomData,
        }
    }

    /// Create a DELETE builder for a specific model instance.
    ///
    /// This automatically adds a WHERE clause matching the primary key.
    pub fn from_model(model: &'a M) -> Self {
        log_inheritance_mapping::<M>();
        Self {
            model: Some(model),
            where_clause: None,
            returning: false,
            _marker: PhantomData,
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

    /// Add RETURNING * clause to return the deleted row(s).
    pub fn returning(mut self) -> Self {
        self.returning = true;
        self
    }

    /// Build the DELETE SQL and parameters with default dialect (Postgres).
    pub fn build(&self) -> (String, Vec<Value>) {
        self.build_with_dialect(Dialect::default())
    }

    /// Build the DELETE SQL and parameters with specific dialect.
    ///
    /// Single-table inheritance child models always carry their implicit
    /// discriminator predicate, so `delete!(Manager).filter(...)` (or an
    /// unfiltered `DeleteBuilder::<Manager>::new()`) can never remove rows of a
    /// sibling kind that shares the physical table.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        let mut sql = format!("DELETE FROM {}", dialect.quote_table(M::TABLE_NAME));
        let mut params = Vec::new();
        // Explicit filter (with the discriminator folded in), or, for STI children
        // without any filter, the discriminator alone; a model instance without a
        // filter is deleted by its primary key.
        let (where_sql, where_params) =
            dml_where_fragment::<M>(dialect, self.where_clause.as_ref(), self.model, 0);
        if !where_sql.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&where_sql);
            params = where_params;
        }

        // Add RETURNING clause if requested
        if self.returning {
            sql.push_str(" RETURNING *");
        }

        (sql, params)
    }

    async fn select_joined_keys<Tx: TransactionOps>(
        &self,
        tx: &Tx,
        cx: &Cx,
        dialect: Dialect,
    ) -> Outcome<Vec<Vec<Value>>, sqlmodel_core::Error> {
        // A parent can outlive a child, or belong to another subtype. Even a
        // supplied model ID must still exist in this child table.
        let filter = self.where_clause.clone().or_else(|| {
            self.model.map(|m| {
                Where::new(model_key_predicate(
                    M::PRIMARY_KEY,
                    m.primary_key_value(),
                    Some((M::TABLE_NAME, dialect)),
                ))
            })
        });
        select_joined_pk_values_in_tx::<_, M>(tx, cx, dialect, filter.as_ref()).await
    }

    /// Execute the DELETE and return rows affected.
    ///
    /// Joined-table inheritance semantics:
    /// - Filters select target child primary keys from a base+child join.
    /// - Deletion always removes matching child rows and their parent rows in one transaction.
    pub async fn execute<C: Connection>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        if is_joined_inheritance_child::<M>() {
            let dialect = conn.dialect();
            let (parent_table, _parent_fields) = match joined_parent_meta::<M>() {
                Ok(v) => v,
                Err(e) => return Outcome::Err(e),
            };

            let tx_out = conn.begin(cx).await;
            let tx = match tx_out {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            let pk_values = match self.select_joined_keys(&tx, cx, dialect).await {
                Outcome::Ok(keys) => keys,
                Outcome::Err(e) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(e);
                }
                Outcome::Cancelled(r) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Cancelled(r);
                }
                Outcome::Panicked(p) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Panicked(p);
                }
            };

            let result = write_joined_rows::<_, M>(
                &tx,
                cx,
                dialect,
                &pk_values,
                [
                    (M::TABLE_NAME, JoinedWrite::Delete),
                    (parent_table, JoinedWrite::Delete),
                ],
            )
            .await;
            finish_dml_transaction(tx, cx, result).await
        } else {
            let (sql, params) = self.build_with_dialect(conn.dialect());
            conn.execute(cx, &sql, &params).await
        }
    }

    /// Execute the DELETE with RETURNING and get the deleted rows.
    ///
    /// For joined-table inheritance child models, returned rows are projected with both
    /// child and parent prefixes (`table__column`) before the delete is applied.
    /// MySQL locks and snapshots matching rows, then deletes exactly their
    /// primary keys in one owned transaction. The original predicate is
    /// evaluated only for selection, and a model primary key is required.
    pub async fn execute_returning<C: Connection>(
        mut self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        self.returning = true;
        if is_joined_inheritance_child::<M>() {
            let dialect = conn.dialect();
            let (parent_table, _parent_fields) = match joined_parent_meta::<M>() {
                Ok(v) => v,
                Err(e) => return Outcome::Err(e),
            };

            let tx_out = conn.begin(cx).await;
            let tx = match tx_out {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            let pk_values = match self.select_joined_keys(&tx, cx, dialect).await {
                Outcome::Ok(keys) => keys,
                Outcome::Err(e) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Err(e);
                }
                Outcome::Cancelled(r) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Cancelled(r);
                }
                Outcome::Panicked(p) => {
                    tx_rollback_best_effort(tx, cx).await;
                    return Outcome::Panicked(p);
                }
            };

            let result = match read_joined_rows::<_, M>(&tx, cx, dialect, &pk_values).await {
                Outcome::Ok(rows) => write_joined_rows::<_, M>(
                    &tx,
                    cx,
                    dialect,
                    &pk_values,
                    [
                        (M::TABLE_NAME, JoinedWrite::Delete),
                        (parent_table, JoinedWrite::Delete),
                    ],
                )
                .await
                .map(|_| rows),
                failure => failure,
            };
            return finish_dml_transaction(tx, cx, result).await;
        }
        let dialect = conn.dialect();
        if dialect == Dialect::Mysql {
            let (select, params) =
                match mysql_returning_target::<M>(self.where_clause.as_ref(), self.model, true) {
                    Ok(query) => query,
                    Err(error) => return Outcome::Err(error),
                };
            let size = match keys_per_statement(dialect, M::PRIMARY_KEY.len(), 0) {
                Ok(size) => size,
                Err(error) => return Outcome::Err(error),
            };
            let tx = match conn
                .begin_with(cx, sqlmodel_core::IsolationLevel::RepeatableRead)
                .await
            {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };
            let result = async {
                let rows = match tx.query(cx, &select, &params).await {
                    Outcome::Ok(rows) => rows,
                    failure => return failure,
                };
                let keys = match mysql_returning_keys::<M>(&rows) {
                    Ok(keys) => keys,
                    Err(error) => return Outcome::Err(error),
                };
                for batch in keys.chunks(size) {
                    let (sql, params) = build_delete_sql_for_table_pk_in(
                        dialect,
                        M::TABLE_NAME,
                        M::PRIMARY_KEY,
                        batch,
                    );
                    match tx.execute(cx, &sql, &params).await {
                        Outcome::Ok(count) if count == batch.len() as u64 => {}
                        Outcome::Ok(_) => {
                            return Outcome::Err(sqlmodel_core::Error::Custom(
                                "MySQL DELETE RETURNING did not delete every selected row".into(),
                            ));
                        }
                        Outcome::Err(error) => return Outcome::Err(error),
                        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                        Outcome::Panicked(info) => return Outcome::Panicked(info),
                    }
                }
                Outcome::Ok(rows)
            }
            .await;
            return finish_dml_transaction(tx, cx, result).await;
        }
        let (sql, params) = self.build_with_dialect(dialect);
        conn.query(cx, &sql, &params).await
    }
}

impl<M: Model> Default for DeleteBuilder<'_, M> {
    fn default() -> Self {
        Self::new()
    }
}

/// Query builder for raw SQL with type-safe parameter binding.
#[derive(Debug)]
pub struct QueryBuilder {
    sql: String,
    params: Vec<Value>,
}

impl QueryBuilder {
    /// Create a new query builder with the given SQL.
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: Vec::new(),
        }
    }

    /// Bind a parameter value.
    pub fn bind(mut self, value: impl Into<Value>) -> Self {
        self.params.push(value.into());
        self
    }

    /// Bind multiple parameter values.
    pub fn bind_all(mut self, values: impl IntoIterator<Item = Value>) -> Self {
        self.params.extend(values);
        self
    }

    /// Get the SQL and parameters.
    pub fn build(self) -> (String, Vec<Value>) {
        (self.sql, self.params)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::Dialect;
    use sqlmodel_core::field::FieldInfo;
    use sqlmodel_core::types::SqlType;

    // Mock model for testing
    struct TestHero {
        id: Option<i64>,
        name: String,
        age: i32,
    }

    impl Model for TestHero {
        const TABLE_NAME: &'static str = "heroes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt)
                    .primary_key(true)
                    .auto_increment(true)
                    .nullable(true),
                FieldInfo::new("name", "name", SqlType::Text),
                FieldInfo::new("age", "age", SqlType::Integer),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("name", Value::Text(self.name.clone())),
                ("age", Value::Int(self.age)),
            ]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Err(sqlmodel_core::Error::Custom(
                "from_row not used in tests".to_string(),
            ))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.map_or(Value::Null, Value::BigInt)]
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    struct TestOnlyId {
        id: Option<i64>,
    }

    impl Model for TestOnlyId {
        const TABLE_NAME: &'static str = "only_ids";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[FieldInfo::new("id", "id", SqlType::BigInt)
                .primary_key(true)
                .auto_increment(true)
                .nullable(true)];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("id", self.id.map_or(Value::Null, Value::BigInt))]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Err(sqlmodel_core::Error::Custom(
                "from_row not used in tests".to_string(),
            ))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.map_or(Value::Null, Value::BigInt)]
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    struct TestDefaulted {
        id: i64,
        note: Value,
    }

    impl Model for TestDefaulted {
        const TABLE_NAME: &'static str = "defaulted";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("note", "note", SqlType::Text)
                    .nullable(true)
                    .default("'server-default'"),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![("id", Value::BigInt(self.id)), ("note", self.note.clone())]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Err(sqlmodel_core::Error::Custom(
                "from_row not used in tests".to_string(),
            ))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::BigInt(self.id)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn mysql_returning_targets_use_locking_reads_and_model_identity() {
        let hero = TestHero {
            id: Some(7),
            name: "seven".into(),
            age: 12,
        };
        let (sql, params) = mysql_returning_target::<TestHero>(None, Some(&hero), true).unwrap();
        assert_eq!(
            sql,
            "SELECT * FROM `heroes` WHERE `id` = ? ORDER BY `id` FOR UPDATE"
        );
        assert_eq!(params, vec![Value::BigInt(7)]);
        let filter = Where::new(Expr::col("age").gt(18));
        let (sql, params) = mysql_returning_target::<TestHero>(Some(&filter), None, false).unwrap();
        assert_eq!(
            sql,
            "SELECT `id` FROM `heroes` WHERE `age` > ? ORDER BY `id` FOR UPDATE"
        );
        assert_eq!(params, vec![Value::Int(18)]);
        let (sql, params) = mysql_returning_readback::<TestHero>(&[vec![Value::BigInt(7)]], true);
        assert_eq!(
            sql,
            "SELECT * FROM `heroes` WHERE `id` IN (?) ORDER BY `id` FOR UPDATE"
        );
        assert_eq!(params, vec![Value::BigInt(7)]);
    }

    #[test]
    fn mysql_returning_key_snapshots_are_named_and_complete() {
        let row = Row::new(
            vec!["name".into(), "id".into()],
            vec![Value::from("seven"), Value::BigInt(7)],
        );
        assert_eq!(
            mysql_returning_keys::<TestHero>(&[row]).unwrap(),
            vec![vec![Value::BigInt(7)]]
        );
        for value in [Value::Null, Value::Default] {
            let row = Row::new(vec!["id".into()], vec![value]);
            assert!(mysql_returning_keys::<TestHero>(&[row]).is_err());
        }
        let row = Row::new(vec!["name".into()], vec![Value::from("missing id")]);
        assert!(mysql_returning_keys::<TestHero>(&[row]).is_err());
    }

    #[test]
    fn mysql_returning_resolves_the_last_literal_key_assignment() {
        let builder = UpdateBuilder::<TestHero>::empty()
            .set("id", 1_i64)
            .set("ID", 2_i64);
        assert_eq!(
            mysql_returning_key_updates::<TestHero>(&builder.assignments()).unwrap(),
            vec![Some(Value::BigInt(2))]
        );
        let builder = UpdateBuilder::<TestHero>::empty().set("name", "unchanged key");
        assert_eq!(
            mysql_returning_key_updates::<TestHero>(&builder.assignments()).unwrap(),
            vec![None]
        );
        for value in [Value::Null, Value::Default] {
            let builder = UpdateBuilder::<TestHero>::empty().set("id", value);
            assert!(mysql_returning_key_updates::<TestHero>(&builder.assignments()).is_err());
        }
    }

    #[test]
    fn bulk_insert_keeps_explicit_null_columns_in_every_dialect() {
        let rows = [
            TestDefaulted {
                id: 1,
                note: Value::Null,
            },
            TestDefaulted {
                id: 2,
                note: Value::Null,
            },
        ];
        for (dialect, expected_sql) in [
            (
                Dialect::Postgres,
                "INSERT INTO \"defaulted\" (\"id\", \"note\") VALUES ($1, $2), ($3, $4)",
            ),
            (
                Dialect::Sqlite,
                "INSERT INTO \"defaulted\" (\"id\", \"note\") VALUES (?1, ?2), (?3, ?4)",
            ),
            (
                Dialect::Mysql,
                "INSERT INTO `defaulted` (`id`, `note`) VALUES (?, ?), (?, ?)",
            ),
        ] {
            let (sql, params) = InsertManyBuilder::new(&rows).build_with_dialect(dialect);
            assert_eq!(sql, expected_sql);
            assert_eq!(
                params,
                [Value::BigInt(1), Value::Null, Value::BigInt(2), Value::Null]
            );

            // Updating all supplied columns must also clear an existing note,
            // not silently preserve it because the input column was omitted.
            let (sql, params) = InsertManyBuilder::new(&rows)
                .on_conflict_do_update(&[])
                .build_with_dialect(dialect);
            let assignment = if dialect == Dialect::Mysql {
                "`note` = VALUES(`note`)"
            } else {
                "\"note\" = EXCLUDED.\"note\""
            };
            assert!(sql.contains(assignment), "{sql}");
            assert_eq!(
                params,
                [Value::BigInt(1), Value::Null, Value::BigInt(2), Value::Null]
            );
        }
    }

    #[test]
    fn bulk_insert_distinguishes_explicit_null_from_default() {
        let rows = [
            TestDefaulted {
                id: 1,
                note: Value::Default,
            },
            TestDefaulted {
                id: 2,
                note: Value::Null,
            },
            TestDefaulted {
                id: 3,
                note: Value::Text("given".into()),
            },
        ];
        let batches = InsertManyBuilder::new(&rows).build_batches_with_dialect(Dialect::Sqlite);
        assert_eq!(
            batches,
            [
                (
                    "INSERT INTO \"defaulted\" (\"id\") VALUES (?1)".into(),
                    vec![Value::BigInt(1)]
                ),
                (
                    "INSERT INTO \"defaulted\" (\"id\", \"note\") VALUES (?1, ?2), (?3, ?4)".into(),
                    vec![
                        Value::BigInt(2),
                        Value::Null,
                        Value::BigInt(3),
                        Value::Text("given".into())
                    ]
                ),
            ]
        );
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let (sql, params) = InsertManyBuilder::new(&rows).build_with_dialect(dialect);
            assert!(sql.contains("DEFAULT"), "{sql}");
            assert_eq!(
                params,
                [
                    Value::BigInt(1),
                    Value::BigInt(2),
                    Value::Null,
                    Value::BigInt(3),
                    Value::Text("given".into())
                ]
            );
        }
    }

    #[test]
    fn test_insert_basic() {
        let hero = TestHero {
            id: None,
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, params) = InsertBuilder::new(&hero).build();

        // Auto-increment column with None gets DEFAULT, other columns get placeholders.
        // Column names are quoted so reserved words work on every dialect.
        assert_eq!(
            sql,
            "INSERT INTO \"heroes\" (\"id\", \"name\", \"age\") VALUES (DEFAULT, $1, $2)"
        );
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_insert_returning() {
        let hero = TestHero {
            id: None,
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, _) = InsertBuilder::new(&hero).returning().build();

        assert!(sql.ends_with(" RETURNING *"));
    }

    #[test]
    fn test_insert_on_conflict_do_nothing() {
        let hero = TestHero {
            id: None,
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, _) = InsertBuilder::new(&hero).on_conflict_do_nothing().build();

        assert!(sql.contains("ON CONFLICT DO NOTHING"));
    }

    #[test]
    fn test_insert_on_conflict_do_update() {
        let hero = TestHero {
            id: None,
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, _) = InsertBuilder::new(&hero)
            .on_conflict_do_update(&["name", "age"])
            .build();

        assert!(sql.contains("ON CONFLICT (\"id\") DO UPDATE SET"));
        assert!(sql.contains("\"name\" = EXCLUDED.\"name\""));
        assert!(sql.contains("\"age\" = EXCLUDED.\"age\""));
    }

    #[test]
    fn test_insert_mysql_on_conflict_do_nothing() {
        let hero = TestHero {
            id: None,
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, _) = InsertBuilder::new(&hero)
            .on_conflict_do_nothing()
            .build_with_dialect(Dialect::Mysql);

        assert!(sql.starts_with("INSERT IGNORE INTO `heroes`"));
        assert!(!sql.contains("ON CONFLICT"));
    }

    #[test]
    fn test_insert_mysql_on_conflict_do_update() {
        let hero = TestHero {
            id: None,
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, _) = InsertBuilder::new(&hero)
            .on_conflict_do_update(&["name", "age"])
            .build_with_dialect(Dialect::Mysql);

        assert!(sql.contains("ON DUPLICATE KEY UPDATE"));
        assert!(sql.contains("`name` = VALUES(`name`)"));
        assert!(sql.contains("`age` = VALUES(`age`)"));
        assert!(!sql.contains("ON CONFLICT"));
    }

    #[test]
    fn test_insert_many_mysql_on_conflict_do_update() {
        let heroes = vec![
            TestHero {
                id: None,
                name: "Spider-Man".to_string(),
                age: 25,
            },
            TestHero {
                id: None,
                name: "Iron Man".to_string(),
                age: 45,
            },
        ];
        let (sql, params) = InsertManyBuilder::new(&heroes)
            .on_conflict_do_update(&["name"])
            .build_with_dialect(Dialect::Mysql);

        assert!(sql.contains("ON DUPLICATE KEY UPDATE"));
        assert!(sql.contains("`name` = VALUES(`name`)"));
        assert!(!sql.contains("ON CONFLICT"));
        assert_eq!(params.len(), 4);
    }

    #[test]
    fn test_insert_many() {
        let heroes = vec![
            TestHero {
                id: None,
                name: "Spider-Man".to_string(),
                age: 25,
            },
            TestHero {
                id: None,
                name: "Iron Man".to_string(),
                age: 45,
            },
        ];
        let (sql, params) = InsertManyBuilder::new(&heroes).build();

        // Auto-increment columns with None get DEFAULT, other columns get placeholders
        assert!(sql.starts_with("INSERT INTO \"heroes\" (\"id\", \"name\", \"age\") VALUES"));
        assert!(sql.contains("(DEFAULT, $1, $2), (DEFAULT, $3, $4)"));
        assert_eq!(params.len(), 4);
    }

    #[test]
    fn test_insert_sqlite_omits_default_columns() {
        let hero = TestHero {
            id: None,
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, params) = InsertBuilder::new(&hero).build_with_dialect(Dialect::Sqlite);

        assert_eq!(
            sql,
            "INSERT INTO \"heroes\" (\"name\", \"age\") VALUES (?1, ?2)"
        );
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_insert_sqlite_default_values_only() {
        let model = TestOnlyId { id: None };
        let (sql, params) = InsertBuilder::new(&model).build_with_dialect(Dialect::Sqlite);

        assert_eq!(sql, "INSERT INTO \"only_ids\" DEFAULT VALUES");
        assert!(params.is_empty());
    }

    /// A column the database owns (`skip_insert`) or that is written once
    /// (`skip_update`); the attributes parsed but did nothing until 2026-09.
    struct TestStamped {
        id: Option<i64>,
        name: String,
        created_at: i64,
    }

    impl Model for TestStamped {
        const TABLE_NAME: &'static str = "stamped";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt)
                    .primary_key(true)
                    .auto_increment(true)
                    .nullable(true),
                FieldInfo::new("name", "name", SqlType::Text),
                FieldInfo::new("created_at", "created_at", SqlType::BigInt)
                    .skip_insert(true)
                    .skip_update(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", self.id.map_or(Value::Null, Value::BigInt)),
                ("name", Value::Text(self.name.clone())),
                ("created_at", Value::BigInt(self.created_at)),
            ]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Err(sqlmodel_core::Error::Custom(
                "from_row not used in tests".to_string(),
            ))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![self.id.map_or(Value::Null, Value::BigInt)]
        }

        fn is_new(&self) -> bool {
            self.id.is_none()
        }
    }

    #[test]
    fn skip_insert_and_skip_update_columns_are_left_out() {
        let stamped = TestStamped {
            id: Some(7),
            name: "x".to_string(),
            created_at: 123,
        };
        let (sql, params) = InsertBuilder::new(&stamped).build_with_dialect(Dialect::Postgres);
        assert_eq!(
            sql,
            "INSERT INTO \"stamped\" (\"id\", \"name\") VALUES ($1, $2)"
        );
        assert_eq!(params, vec![Value::BigInt(7), Value::Text("x".into())]);

        let batches = InsertManyBuilder::new(std::slice::from_ref(&stamped))
            .build_batches_with_dialect(Dialect::Sqlite);
        assert!(
            batches[0]
                .0
                .starts_with("INSERT INTO \"stamped\" (\"id\", \"name\") VALUES"),
            "{}",
            batches[0].0
        );

        let (sql, params) = UpdateBuilder::new(&stamped).build_with_dialect(Dialect::Postgres);
        assert_eq!(
            sql,
            "UPDATE \"stamped\" SET \"name\" = $1 WHERE \"id\" = $2"
        );
        assert_eq!(params, vec![Value::Text("x".into()), Value::BigInt(7)]);
    }

    #[test]
    fn test_insert_many_sqlite_omits_auto_increment() {
        let heroes = vec![
            TestHero {
                id: None,
                name: "Spider-Man".to_string(),
                age: 25,
            },
            TestHero {
                id: None,
                name: "Iron Man".to_string(),
                age: 45,
            },
        ];
        let batches = InsertManyBuilder::new(&heroes).build_batches_with_dialect(Dialect::Sqlite);

        assert_eq!(batches.len(), 1);
        let (sql, params) = &batches[0];
        assert!(sql.starts_with("INSERT INTO \"heroes\" (\"name\", \"age\") VALUES"));
        assert!(sql.contains("(?1, ?2), (?3, ?4)"));
        assert_eq!(params.len(), 4);
    }

    #[test]
    fn test_insert_many_sqlite_mixed_defaults_split() {
        let heroes = vec![
            TestHero {
                id: Some(1),
                name: "Spider-Man".to_string(),
                age: 25,
            },
            TestHero {
                id: None,
                name: "Iron Man".to_string(),
                age: 45,
            },
        ];
        let batches = InsertManyBuilder::new(&heroes).build_batches_with_dialect(Dialect::Sqlite);

        assert_eq!(batches.len(), 2);
        assert_eq!(
            batches[0].0,
            "INSERT INTO \"heroes\" (\"id\", \"name\", \"age\") VALUES (?1, ?2, ?3)"
        );
        assert_eq!(
            batches[1].0,
            "INSERT INTO \"heroes\" (\"name\", \"age\") VALUES (?1, ?2)"
        );
        assert_eq!(batches[0].1.len(), 3);
        assert_eq!(batches[1].1.len(), 2);
    }

    #[test]
    fn bulk_inserts_split_at_the_dialect_bind_limit_and_restart_numbering() {
        let heroes: Vec<_> = (0..21_846_i64)
            .map(|id| TestHero {
                id: Some(id),
                name: id.to_string(),
                age: 26,
            })
            .collect();
        let builder = InsertManyBuilder::new(&heroes)
            .on_conflict_do_update(&["name"])
            .returning();
        for (dialect, maximum) in [
            (Dialect::Sqlite, 32_766),
            (Dialect::Postgres, 65_535),
            (Dialect::Mysql, 65_535),
        ] {
            let batches = builder.build_batches_with_dialect(dialect);
            assert_eq!(batches.len(), (heroes.len() * 3).div_ceil(maximum));
            let first_group = format!(
                "VALUES ({}, {}, {})",
                dialect.placeholder(1),
                dialect.placeholder(2),
                dialect.placeholder(3)
            );
            let mut next_id = 0_i64;
            for (sql, params) in &batches {
                assert!(params.len() <= maximum);
                assert!(sql.contains(&first_group));
                assert!(sql.ends_with("RETURNING *"));
                assert!(sql.contains(if dialect == Dialect::Mysql {
                    "ON DUPLICATE KEY UPDATE"
                } else {
                    "ON CONFLICT"
                }));
                for row in params.chunks_exact(3) {
                    assert_eq!(row[0], Value::BigInt(next_id));
                    next_id += 1;
                }
            }
            assert_eq!(next_id, 21_846);
        }
    }

    #[test]
    fn sparse_rows_do_not_turn_absent_values_into_null() {
        struct SparseNote(i64, Option<Value>);
        impl Model for SparseNote {
            const TABLE_NAME: &'static str = TestDefaulted::TABLE_NAME;
            const PRIMARY_KEY: &'static [&'static str] = TestDefaulted::PRIMARY_KEY;
            fn fields() -> &'static [FieldInfo] {
                TestDefaulted::fields()
            }
            fn to_row(&self) -> Vec<(&'static str, Value)> {
                let mut row = vec![("id", Value::BigInt(self.0))];
                if let Some(value) = &self.1 {
                    row.push(("note", value.clone()));
                }
                row
            }
            fn from_row(_: &Row) -> sqlmodel_core::Result<Self> {
                unreachable!()
            }
            fn primary_key_value(&self) -> Vec<Value> {
                vec![Value::BigInt(self.0)]
            }
            fn is_new(&self) -> bool {
                false
            }
        }

        let rows = [
            SparseNote(1, None),
            SparseNote(2, Some(Value::Null)),
            SparseNote(3, None),
        ];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let batches = InsertManyBuilder::new(&rows).build_batches_with_dialect(dialect);
            assert_eq!(batches.len(), rows.len());
            for ((sql, params), row) in batches.iter().zip(&rows) {
                let single = InsertBuilder::new(row).build_with_dialect(dialect);
                assert_eq!(sql, &single.0);
                assert_eq!(params, &single.1);
            }
        }
    }

    #[test]
    fn joined_key_batches_reserve_set_bindings_and_keep_composite_keys_whole() {
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let limit = bind_limit(dialect);
            assert_eq!(keys_per_statement(dialect, 2, 3).unwrap(), (limit - 3) / 2);
            assert!(keys_per_statement(dialect, 2, limit - 1).is_err());
            assert!(keys_per_statement(dialect, 0, 0).is_err());
        }
    }

    #[test]
    fn bulk_bind_budget_counts_bound_nulls_and_excludes_default_literals() {
        let rows = [
            TestDefaulted {
                id: 1,
                note: Value::Default,
            },
            TestDefaulted {
                id: 2,
                note: Value::Null,
            },
            TestDefaulted {
                id: 3,
                note: Value::Default,
            },
        ];
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let batches = InsertManyBuilder::new(&rows).build_batches(dialect, 3);
            assert_eq!(batches.len(), 2);
            assert_eq!(
                batches[0].1,
                [Value::BigInt(1), Value::BigInt(2), Value::Null]
            );
            assert_eq!(batches[1].1, [Value::BigInt(3)]);
            assert!(batches[0].0.contains("DEFAULT"));
        }
    }

    #[test]
    fn test_insert_many_sqlite_default_values_only() {
        let rows = vec![TestOnlyId { id: None }, TestOnlyId { id: None }];
        let batches = InsertManyBuilder::new(&rows).build_batches_with_dialect(Dialect::Sqlite);

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].0, "INSERT INTO \"only_ids\" DEFAULT VALUES");
        assert_eq!(batches[1].0, "INSERT INTO \"only_ids\" DEFAULT VALUES");
        assert!(batches[0].1.is_empty());
        assert!(batches[1].1.is_empty());
    }

    #[test]
    fn test_update_basic() {
        let hero = TestHero {
            id: Some(1),
            name: "Spider-Man".to_string(),
            age: 26,
        };
        let (sql, params) = UpdateBuilder::new(&hero).build();

        assert!(sql.starts_with("UPDATE \"heroes\" SET"));
        assert!(sql.contains("WHERE \"id\" = "));
        assert!(params.len() >= 2); // At least name, age, and id
    }

    #[test]
    fn test_update_explicit_set() {
        let (sql, params) = UpdateBuilder::<TestHero>::empty()
            .set("age", 30)
            .filter(Expr::col("id").eq(1))
            .build_with_dialect(Dialect::Postgres);

        assert_eq!(sql, "UPDATE \"heroes\" SET \"age\" = $1 WHERE \"id\" = $2");
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_update_returning() {
        let hero = TestHero {
            id: Some(1),
            name: "Spider-Man".to_string(),
            age: 26,
        };
        let (sql, _) = UpdateBuilder::new(&hero).returning().build();

        assert!(sql.ends_with(" RETURNING *"));
    }

    #[test]
    fn test_delete_basic() {
        let (sql, _) = DeleteBuilder::<TestHero>::new()
            .filter(Expr::col("age").lt(18))
            .build_with_dialect(Dialect::Postgres);

        assert_eq!(sql, "DELETE FROM \"heroes\" WHERE \"age\" < $1");
    }

    #[test]
    fn test_delete_from_model() {
        let hero = TestHero {
            id: Some(42),
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, params) = DeleteBuilder::from_model(&hero).build();

        assert!(sql.contains("WHERE \"id\" = $1"));
        assert_eq!(params.len(), 1);
    }

    #[test]
    fn test_delete_returning() {
        let (sql, _) = DeleteBuilder::<TestHero>::new()
            .filter(Expr::col("status").eq("inactive"))
            .returning()
            .build_with_dialect(Dialect::Postgres);

        assert!(sql.ends_with(" RETURNING *"));
    }

    #[test]
    fn instance_predicates_require_a_complete_key_in_every_dialect() {
        let columns = ["order", "number"];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            for values in [
                vec![],
                vec![Value::Int(1)],
                vec![Value::Int(1), Value::Null],
                vec![Value::Int(1), Value::Default],
                vec![Value::Int(1), Value::Int(2), Value::Int(3)],
            ] {
                let filter = Where::new(model_key_predicate(&columns, values, None));
                assert_eq!(
                    filter.build_with_dialect(dialect, 2),
                    ("1 = 0".into(), vec![])
                );
            }
            let values = vec![Value::Int(1), Value::Int(2)];
            let filter = Where::new(model_key_predicate(&columns, values.clone(), None));
            let (sql, params) = filter.build_with_dialect(dialect, 2);
            assert_eq!(
                sql,
                format!(
                    "{} = {} AND {} = {}",
                    dialect.quote_identifier("order"),
                    dialect.placeholder(3),
                    dialect.quote_identifier("number"),
                    dialect.placeholder(4)
                )
            );
            assert_eq!(params, values);
            let qualified = Where::new(model_key_predicate(
                &["order"],
                vec![Value::Int(1)],
                Some(("school.students", dialect)),
            ));
            let (sql, params) = qualified.build_with_dialect(dialect, 0);
            assert_eq!(
                sql,
                format!(
                    "{}.{}.{} = {}",
                    dialect.quote_identifier("school"),
                    dialect.quote_identifier("students"),
                    dialect.quote_identifier("order"),
                    dialect.placeholder(1)
                )
            );
            assert_eq!(params, [Value::Int(1)]);
        }
    }

    #[test]
    fn test_dialect_sqlite() {
        let hero = TestHero {
            id: None,
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, _) = InsertBuilder::new(&hero).build_with_dialect(Dialect::Sqlite);

        assert!(sql.contains("?1"));
        assert!(sql.contains("?2"));
    }

    #[test]
    fn test_dialect_mysql() {
        let hero = TestHero {
            id: None,
            name: "Spider-Man".to_string(),
            age: 25,
        };
        let (sql, _) = InsertBuilder::new(&hero).build_with_dialect(Dialect::Mysql);

        // MySQL uses ? without numbers
        assert!(sql.contains('?'));
        assert!(!sql.contains("$1"));
    }

    // ---- Joined-table parent upsert assembly (bd-kzp1.4) ----

    const UPSERT_INSERT: &str = "INSERT INTO \"people\" (\"name\") VALUES ($1)";

    #[test]
    fn test_parent_upsert_sqlite_do_update_returns_key() {
        let action = OnConflict::DoUpdate {
            columns: vec!["name".to_string()],
            target: vec!["name".to_string()],
        };
        let (sql, source) =
            assemble_parent_upsert(Dialect::Sqlite, "\"people\"", UPSERT_INSERT, "id", &action);
        assert_eq!(source, ParentUpsertIdSource::Returning);
        assert!(
            sql.contains(
                "ON CONFLICT (\"name\") DO UPDATE SET \"name\" = EXCLUDED.\"name\" RETURNING \"id\""
            ),
            "sqlite upsert must RETURNING the surviving key: {sql}"
        );
    }

    #[test]
    fn test_parent_upsert_sqlite_empty_columns_is_noop_with_returning() {
        let action = OnConflict::DoUpdate {
            columns: vec![],
            target: vec![],
        };
        let (sql, source) =
            assemble_parent_upsert(Dialect::Sqlite, "\"people\"", UPSERT_INSERT, "id", &action);
        assert_eq!(source, ParentUpsertIdSource::Returning);
        assert!(
            sql.contains("DO UPDATE SET \"id\" = \"people\".\"id\" RETURNING \"id\""),
            "empty update columns must degrade to a no-op assignment, not DO NOTHING: {sql}"
        );
    }

    #[test]
    fn test_parent_upsert_sqlite_do_nothing_reports_unavailable() {
        let (sql, source) = assemble_parent_upsert(
            Dialect::Sqlite,
            "\"people\"",
            UPSERT_INSERT,
            "id",
            &OnConflict::DoNothing,
        );
        assert_eq!(source, ParentUpsertIdSource::Unavailable);
        assert!(sql.ends_with("ON CONFLICT DO NOTHING"));
        assert!(!sql.contains("RETURNING"));
    }

    #[test]
    fn test_parent_upsert_mysql_do_update_uses_last_insert_id_idiom() {
        let action = OnConflict::DoUpdate {
            columns: vec!["name".to_string()],
            target: vec!["name".to_string()],
        };
        let (sql, source) = assemble_parent_upsert(
            Dialect::Mysql,
            "`people`",
            "INSERT INTO `people` (`name`) VALUES (?)",
            "id",
            &action,
        );
        assert_eq!(source, ParentUpsertIdSource::LastInsertId);
        assert!(
            sql.contains(
                "ON DUPLICATE KEY UPDATE `id` = LAST_INSERT_ID(`id`), `name` = VALUES(`name`)"
            ),
            "mysql upsert must use the LAST_INSERT_ID idiom to learn the surviving key: {sql}"
        );
        assert!(!sql.contains("RETURNING"), "MySQL has no RETURNING: {sql}");
    }

    #[test]
    fn test_parent_upsert_mysql_do_nothing_is_insert_ignore() {
        let (sql, source) = assemble_parent_upsert(
            Dialect::Mysql,
            "`people`",
            "INSERT INTO `people` (`name`) VALUES (?)",
            "id",
            &OnConflict::DoNothing,
        );
        assert_eq!(source, ParentUpsertIdSource::Unavailable);
        assert!(sql.starts_with("INSERT IGNORE"));
    }

    #[test]
    fn test_parent_upsert_postgres_do_update_returns_key() {
        let action = OnConflict::DoUpdate {
            columns: vec![],
            target: vec!["name".to_string()],
        };
        let (sql, source) = assemble_parent_upsert(
            Dialect::Postgres,
            "\"people\"",
            UPSERT_INSERT,
            "id",
            &action,
        );
        assert_eq!(source, ParentUpsertIdSource::Returning);
        assert!(
            sql.contains(
                "ON CONFLICT (\"name\") DO UPDATE SET \"id\" = \"people\".\"id\" RETURNING \"id\""
            ),
            "postgres upsert must RETURNING the surviving key: {sql}"
        );
    }
}
