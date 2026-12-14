//! Query builders for INSERT, UPDATE, DELETE operations.
//!
//! This module provides fluent builders for CRUD operations with support for:
//! - RETURNING clause (PostgreSQL)
//! - Bulk inserts
//! - UPSERT (ON CONFLICT)
//! - Explicit column SET for updates
//! - Model-based deletes

use crate::clause::Where;
use crate::expr::{Dialect, Expr, build_referenced_key_equality};
use crate::insert_select::{ConflictUpdateRef, native_conflict_clause};
use asupersync::{Cx, Outcome};
use sqlmodel_core::{
    Connection, FieldInfo, InheritanceStrategy, Model, Row, TransactionOps, Value,
};
use std::collections::HashMap;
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

    /// Execute a query and return every row, preserving complete mutation scopes.
    fn query_dml(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, sqlmodel_core::Error>> + Send;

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

    fn query_dml(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl Future<Output = Outcome<Vec<Row>, sqlmodel_core::Error>> + Send {
        TransactionOps::query(self, cx, sql, params)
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
    sqlmodel_core::validate_model_generated_columns::<M>()?;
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
    let fields = parent_fields_fn();
    sqlmodel_core::validate_generated_columns(fields, M::PRIMARY_KEY)?;
    Ok((parent_table, fields))
}

#[allow(clippy::result_large_err)]
fn classify_joined_column<M: Model>(
    dialect: Dialect,
    column: &str,
    parent_table: &'static str,
    parent_fields: &'static [FieldInfo],
) -> Result<(JoinedTableTarget, &'static str), sqlmodel_core::Error> {
    let child_fields = M::fields();

    let child_lookup = |name: &str| -> Option<&'static str> {
        child_fields
            .iter()
            .find(|f| f.column_name == name && !f.computed)
            .map(|f| f.column_name)
    };
    let parent_lookup = |name: &str| -> Option<&'static str> {
        parent_fields
            .iter()
            .find(|f| f.column_name == name && !f.computed)
            .map(|f| f.column_name)
    };

    let in_parent = parent_lookup(column);
    let in_child = child_lookup(column);
    match (in_parent, in_child) {
        (Some(c), None) => Ok((JoinedTableTarget::Parent, c)),
        (None, Some(c)) => Ok((JoinedTableTarget::Child, c)),
        (Some(_), Some(_)) => Err(sqlmodel_core::Error::Custom(format!(
            "ambiguous joined-table inheritance column '{column}' exists in both parent and child tables; qualify as '{parent_table}.{column}' or '{}.{column}'",
            M::TABLE_NAME
        ))),
        (None, None) => {
            // Match the complete known table name. Splitting at the first dot
            // mistakes the schema for a table and loses dotted quoted names.
            for (table, fields, target) in [
                (parent_table, parent_fields, JoinedTableTarget::Parent),
                (M::TABLE_NAME, child_fields, JoinedTableTarget::Child),
            ] {
                for prefix in [table.to_string(), dialect.quote_table(table)] {
                    if let Some(name) = column
                        .strip_prefix(&prefix)
                        .and_then(|s| s.strip_prefix('.'))
                    {
                        return fields
                            .iter()
                            .find(|field| {
                                !field.computed
                                    && (name == field.column_name
                                        || name == dialect.quote_identifier(field.column_name))
                            })
                            .map(|field| (target, field.column_name))
                            .ok_or_else(|| sqlmodel_core::Error::Custom(format!(
                                "unknown column '{name}' of {table} for joined-table inheritance update"
                            )));
                    }
                }
            }
            Err(sqlmodel_core::Error::Custom(format!(
                "unknown joined-table inheritance column '{column}'; qualify with '{parent_table}' or '{}'",
                M::TABLE_NAME
            )))
        }
    }
}

fn joined_key_join(dialect: Dialect, columns: &[&str], parent: &str, child: &str) -> String {
    columns
        .iter()
        .map(|column| {
            let column = dialect.quote_identifier(column);
            build_referenced_key_equality(
                dialect,
                &format!("{parent}.{column}"),
                &format!("{child}.{column}"),
            )
        })
        .collect::<Vec<_>>()
        .join(" AND ")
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
    // Retain both physical identities. Foreign-key equality can relate
    // differently spelled or typed values, so child bindings cannot identify
    // the parent under a different native collation or affinity.
    sql.push_str(
        &[&child_q, &parent_q]
            .into_iter()
            .flat_map(|table| {
                pk_cols
                    .iter()
                    .map(move |c| format!("{table}.{}", dialect.quote_identifier(c)))
            })
            .collect::<Vec<_>>()
            .join(", "),
    );
    sql.push_str(" FROM ");
    sql.push_str(&child_q);
    sql.push_str(" JOIN ");
    sql.push_str(&parent_q);
    sql.push_str(" ON ");
    sql.push_str(&joined_key_join(dialect, pk_cols, &parent_q, &child_q));

    let mut params = Vec::new();
    if let Some(w) = where_clause {
        w.expression().validate_for_query(dialect)?;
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

struct JoinedKeys {
    child: Vec<Vec<Value>>,
    parent: Vec<Vec<Value>>,
}

fn same_stored_key(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Float(left), Value::Float(right)) => left.to_bits() == right.to_bits(),
        (Value::Double(left), Value::Double(right)) => left.to_bits() == right.to_bits(),
        (Value::Array(left), Value::Array(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| same_stored_key(left, right))
        }
        _ => left == right,
    }
}

#[allow(clippy::result_large_err)]
fn extract_joined_keys(
    rows: Vec<Row>,
    pk_col_count: usize,
) -> Result<JoinedKeys, sqlmodel_core::Error> {
    let mut keys = JoinedKeys {
        child: Vec::with_capacity(rows.len()),
        parent: Vec::with_capacity(rows.len()),
    };
    let mut seen_parents = HashMap::<Vec<u8>, Vec<usize>>::with_capacity(rows.len());
    for row in rows {
        if pk_col_count == 0 || row.len() != pk_col_count * 2 {
            return Err(sqlmodel_core::Error::Custom(format!(
                "joined primary-key lookup returned {} columns; expected {}",
                row.len(),
                pk_col_count * 2
            )));
        }
        let mut values = Vec::with_capacity(row.len());
        for i in 0..row.len() {
            let Some(v) = row.get(i) else {
                return Err(sqlmodel_core::Error::Custom(format!(
                    "primary-key lookup missing column index {i}"
                )));
            };
            if matches!(v, Value::Null | Value::Default) {
                return Err(sqlmodel_core::Error::Custom(
                    "joined primary-key lookup returned an incomplete physical identity".into(),
                ));
            }
            values.push(v.clone());
        }
        let parent = values.split_off(pk_col_count);
        // Stored values from the same physical row have identical encodings.
        // Reject a non-injective inheritance mapping before writing: otherwise
        // a parent expression could run once per child, even in different batches.
        let encoded = serde_json::to_vec(&parent).map_err(|error| {
            sqlmodel_core::Error::Custom(format!("cannot identify joined parent key: {error}"))
        })?;
        // Serialization only selects a bucket: non-finite floats can share a
        // JSON encoding, so actual values decide equality within that bucket.
        let candidates = seen_parents.entry(encoded).or_default();
        if candidates.iter().any(|&index| {
            keys.parent[index]
                .iter()
                .zip(&parent)
                .all(|(left, right)| same_stored_key(left, right))
        }) {
            return Err(sqlmodel_core::Error::Custom(
                "joined mutation matched multiple children for one parent identity".into(),
            ));
        }
        candidates.push(keys.parent.len());
        keys.child.push(values);
        keys.parent.push(parent);
    }
    Ok(keys)
}

async fn select_joined_pk_values_in_tx<Tx: DmlExecutor, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    where_clause: Option<&Where>,
) -> Outcome<JoinedKeys, sqlmodel_core::Error> {
    let pk_cols = M::PRIMARY_KEY;
    let (pk_sql, pk_params) = match build_joined_pk_select_sql::<M>(dialect, where_clause, 0) {
        Ok(v) => v,
        Err(e) => return Outcome::Err(e),
    };
    match tx.query_dml(cx, &pk_sql, &pk_params).await {
        Outcome::Ok(rows) => match extract_joined_keys(rows, pk_cols.len()) {
            Ok(keys) => verify_joined_mutation_scope::<_, M>(tx, cx, dialect, &keys)
                .await
                .map(|()| keys),
            Err(e) => Outcome::Err(e),
        },
        Outcome::Err(e) => Outcome::Err(e),
        Outcome::Cancelled(r) => Outcome::Cancelled(r),
        Outcome::Panicked(p) => Outcome::Panicked(p),
    }
}

#[allow(clippy::result_large_err)]
fn split_explicit_joined_sets<M: Model>(
    dialect: Dialect,
    explicit_sets: &[SetClause],
    parent_table: &'static str,
    parent_fields: &'static [FieldInfo],
) -> Result<(Vec<SetClause>, Vec<SetClause>), sqlmodel_core::Error> {
    let mut parent_sets = Vec::new();
    let mut child_sets = Vec::new();

    for set in explicit_sets {
        let (target, col) =
            classify_joined_column::<M>(dialect, &set.column, parent_table, parent_fields)?;
        if M::PRIMARY_KEY.contains(&col) {
            return Err(sqlmodel_core::Error::Custom(format!(
                "joined-table inheritance update does not support setting primary key column '{col}'"
            )));
        }
        let (table, fields, sets) = match target {
            JoinedTableTarget::Parent => (parent_table, parent_fields, &mut parent_sets),
            JoinedTableTarget::Child => (M::TABLE_NAME, M::fields(), &mut child_sets),
        };
        if fields
            .iter()
            .any(|field| field.column_name == col && field.generated.is_some())
        {
            return Err(sqlmodel_core::Error::Custom(format!(
                "cannot assign database-generated column '{table}.{col}'"
            )));
        }
        validate_expression(&set.expression, dialect, Some((table, fields)), true)?;
        sets.push(SetClause {
            column: col.to_string(),
            expression: set.expression.clone(),
        });
    }
    // Preflight every expression and its real bind cost before opening a
    // transaction; multiple literals in one expression occupy multiple slots.
    for sets in [&parent_sets, &child_sets] {
        if !sets.is_empty() {
            let (_, params) = build_set_clauses(dialect, sets)?;
            keys_per_statement(dialect, M::PRIMARY_KEY.len(), params.len())?;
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

/// Instance identity and subtype are mandatory for all model-based mutation
/// paths, including MySQL's pre-write locking SELECT. An explicit filter can
/// narrow their intersection. A type-wide builder has no instance identity.
#[allow(clippy::result_large_err)]
fn dml_where_fragment<M: Model>(
    dialect: Dialect,
    where_clause: Option<&Where>,
    model: Option<&M>,
    param_offset: usize,
) -> sqlmodel_core::Result<(String, Vec<Value>)> {
    if let Some(filter) = where_clause {
        filter.expression().validate_for_query(dialect)?;
    }
    let identity = model.map(|m| model_key_predicate(M::PRIMARY_KEY, m.primary_key_value(), None));
    let guard = match (identity, crate::select::sti_discriminator_filter::<M>()) {
        (Some(key), Some(subtype)) => Some(key.and(subtype)),
        (key, subtype) => key.or(subtype),
    };
    let predicate = match (where_clause.cloned(), guard) {
        (Some(filter), Some(guard)) => Some(filter.and_guard(guard)),
        (None, Some(guard)) => Some(Where::new(guard)),
        (filter, None) => filter,
    };
    Ok(predicate.map_or_else(Default::default, |w| {
        w.build_with_dialect(dialect, param_offset)
    }))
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
    let (predicate, params) = dml_where_fragment::<M>(dialect, where_clause, model, 0)?;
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
fn returning_keys<M: Model>(rows: &[Row]) -> Result<Vec<Vec<Value>>, sqlmodel_core::Error> {
    rows.iter()
        .map(|row| {
            M::PRIMARY_KEY
                .iter()
                .map(|&column| match row.get_by_name(column) {
                    Some(value) if !matches!(value, Value::Null | Value::Default) => {
                        Ok(value.clone())
                    }
                    _ => Err(sqlmodel_core::Error::Custom(format!(
                        "RETURNING target has no complete primary key column {column}"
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

/// A native parent key can match several distinct child primary keys when
/// their collations or affinities differ. A filtered mutation must not write
/// their shared parent or cascade-delete children outside its selected scope.
async fn verify_joined_mutation_scope<E: DmlExecutor, M: Model>(
    executor: &E,
    cx: &Cx,
    dialect: Dialect,
    keys: &JoinedKeys,
) -> Outcome<(), sqlmodel_core::Error> {
    let (parent, _) = match joined_parent_meta::<M>() {
        Ok(metadata) => metadata,
        Err(error) => return Outcome::Err(error),
    };
    let size = match keys_per_statement(dialect, M::PRIMARY_KEY.len().saturating_mul(2), 0) {
        Ok(size) => size,
        Err(error) => return Outcome::Err(error),
    };
    let child_q = dialect.quote_table(M::TABLE_NAME);
    let parent_q = dialect.quote_table(parent);
    let join = joined_key_join(dialect, M::PRIMARY_KEY, &parent_q, &child_q);
    let lock = if dialect == Dialect::Sqlite {
        ""
    } else {
        " FOR UPDATE"
    };
    for (children, parents) in keys.child.chunks(size).zip(keys.parent.chunks(size)) {
        let (parent_where, mut params) =
            build_pk_in_where_qualified(dialect, parent, M::PRIMARY_KEY, parents, 0);
        let (child_where, child_params) = build_pk_in_where_qualified(
            dialect,
            M::TABLE_NAME,
            M::PRIMARY_KEY,
            children,
            params.len(),
        );
        params.extend(child_params);
        let sql = format!(
            "SELECT 1 FROM {child_q} JOIN {parent_q} ON {join} WHERE ({parent_where}) AND NOT ({child_where}) LIMIT 1{lock}"
        );
        match executor.query_one_dml(cx, &sql, &params).await {
            Outcome::Ok(None) => {}
            Outcome::Ok(Some(_)) => {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined mutation would affect a parent shared by an unselected child identity"
                        .into(),
                ));
            }
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
    }
    Outcome::Ok(())
}

/// Verify existence without fetching full model payloads for an UPDATE that
/// does not request RETURNING. Every complete key remains in one bind batch.
async fn verify_joined_identities<Tx: DmlExecutor, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    keys: &[Vec<Value>],
) -> Outcome<(), sqlmodel_core::Error> {
    let size = match keys_per_statement(dialect, M::PRIMARY_KEY.len(), 0) {
        Ok(size) => size,
        Err(error) => return Outcome::Err(error),
    };
    for batch in keys.chunks(size) {
        let (predicate, params) =
            build_pk_in_where_qualified(dialect, M::TABLE_NAME, M::PRIMARY_KEY, batch, 0);
        let filter = Where::new(Expr::raw(predicate));
        let (sql, _) = match build_joined_pk_select_sql::<M>(dialect, Some(&filter), 0) {
            Ok(statement) => statement,
            Err(error) => return Outcome::Err(error),
        };
        match tx.query_dml(cx, &sql, &params).await {
            Outcome::Ok(rows) if rows.len() == batch.len() => {}
            Outcome::Ok(_) => return Outcome::Err(sqlmodel_core::Error::Custom(
                "joined UPDATE could not identify every selected row; a trigger may have changed its primary key or removed a joined row".into(),
            )),
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
    }
    Outcome::Ok(())
}

fn build_update_sql_for_table_pk_in(
    dialect: Dialect,
    table: &str,
    pk_cols: &[&'static str],
    pk_values: &[Vec<Value>],
    assignments: &[SetClause],
) -> (String, Vec<Value>) {
    let (set_clauses, mut params) =
        build_set_clauses(dialect, assignments).expect("joined assignments were preflighted");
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
        set_clauses,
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

    // Computed fields remain in model metadata for serialization, but neither
    // joined table stores them. Returning readback must use physical columns.
    let child_cols: Vec<&'static str> = M::fields()
        .iter()
        .filter(|field| !field.computed)
        .map(|field| field.column_name)
        .collect();
    let parent_cols: Vec<&'static str> = parent_fields
        .iter()
        .filter(|field| !field.computed)
        .map(|field| field.column_name)
        .collect();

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
    sql.push_str(&joined_key_join(dialect, pk_cols, &parent_q, &child_q));

    let (pk_where, pk_params) =
        build_pk_in_where_qualified(dialect, M::TABLE_NAME, pk_cols, pk_values, 0);
    if pk_where.is_empty() {
        return Ok((String::new(), Vec::new()));
    }
    sql.push_str(" WHERE ");
    sql.push_str(&pk_where);

    Ok((sql, pk_params))
}

async fn read_joined_rows<Tx: DmlExecutor, M: Model>(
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
        let (mut sql, params) =
            match build_joined_child_select_sql_by_pk_in::<M>(dialect, M::PRIMARY_KEY, batch) {
                Ok(statement) => statement,
                Err(error) => return Outcome::Err(error),
            };
        // An application-owned InnoDB transaction may already have a
        // consistent-read snapshot older than our locking target capture.
        // Return the current parent and child, including untouched fields.
        if dialect == Dialect::Mysql {
            sql.push_str(" FOR UPDATE");
        }
        match tx.query_dml(cx, &sql, &params).await {
            Outcome::Ok(mut found) if found.len() == batch.len() => rows.append(&mut found),
            Outcome::Ok(_) => {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined RETURNING could not identify every selected row; a trigger may have changed its primary key or removed a joined row".into(),
                ));
            }
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
    }
    Outcome::Ok(rows)
}

enum JoinedWrite<'a> {
    Update(&'a [SetClause]),
    Delete,
}

/// Execute all batches for one physical table before starting the other.
/// Callers pass parents first for UPDATE and children first for DELETE.
async fn write_joined_rows<Tx: DmlExecutor, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    keys: &JoinedKeys,
    writes: [(&str, JoinedWrite<'_>); 2],
) -> Outcome<u64, sqlmodel_core::Error> {
    if keys.child.is_empty() {
        return Outcome::Ok(0);
    }
    let mut total = 0_u64;
    for (table, write) in writes {
        let physical_keys = if table == M::TABLE_NAME {
            &keys.child
        } else {
            &keys.parent
        };
        let (reserved, operation) = match write {
            JoinedWrite::Update(sets) if sets.is_empty() => continue,
            JoinedWrite::Update(sets) => {
                let params = match build_set_clauses(dialect, sets) {
                    Ok((_, params)) => params,
                    Err(error) => return Outcome::Err(error),
                };
                (params.len(), "update")
            }
            JoinedWrite::Delete => (0, "delete"),
        };
        let size = match keys_per_statement(dialect, M::PRIMARY_KEY.len(), reserved) {
            Ok(size) => size,
            Err(error) => return Outcome::Err(error),
        };
        for batch in physical_keys.chunks(size) {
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
            match tx.execute_dml(cx, &sql, &params).await {
                Outcome::Ok(count)
                    if count == batch.len() as u64
                        || (dialect == Dialect::Mysql
                            && matches!(write, JoinedWrite::Update(_))
                            && count < batch.len() as u64) =>
                {
                    total = total.saturating_add(count);
                }
                Outcome::Ok(_) => {
                    return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                        "joined {operation} could not identify every selected row; a trigger may have suppressed a write or removed a row"
                    )));
                }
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
    fn plan<M: Model>(model: &M) -> Result<Self, sqlmodel_core::Error> {
        let row = model.to_row();
        let builder = InsertBuilder::new(model);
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

async fn run_mysql_insert_returning<E: DmlExecutor, M: Model>(
    cx: &Cx,
    executor: &E,
    plans: Vec<MysqlReturningPlan>,
    conflict: Option<&OnConflict>,
) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
    let mut rows = Vec::with_capacity(plans.len());
    for plan in plans {
        match plan.run::<_, M>(cx, executor, conflict).await {
            Outcome::Ok(Some(row)) => rows.push(row),
            Outcome::Ok(None) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
    }
    Outcome::Ok(rows)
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
    let plans = match models
        .iter()
        .map(|model| MysqlReturningPlan::plan(model, conflict))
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
    let result = run_mysql_insert_returning::<_, M>(cx, &tx, plans, conflict).await;
    finish_dml_transaction(tx, cx, result).await
}

/// Resolve MySQL upserts by the requested constraint rather than allowing
/// ON DUPLICATE KEY UPDATE to choose an unrelated UNIQUE index. Each plan is
/// validated before BEGIN, including every input in a bulk operation.
enum MysqlReturningPlan {
    Insert(MysqlReturningInsert),
    Upsert {
        row: Vec<(&'static str, Value)>,
        columns: Vec<&'static str>,
    },
}

/// Resolve a complete declared constraint to its canonical column order.
/// `None` selects the primary key; alternate keys include every UNIQUE member.
#[allow(clippy::result_large_err)]
fn mysql_unique_conflict_target(
    fields: &[FieldInfo],
    keys: &[&str],
    target: &[String],
) -> Result<Option<Vec<&'static str>>, sqlmodel_core::Error> {
    let groups = sqlmodel_core::unique_groups(fields)?;
    if !groups.is_empty() {
        let mut physical_columns = std::collections::HashSet::new();
        if fields
            .iter()
            .filter(|field| !field.computed)
            .any(|field| !physical_columns.insert(field.column_name.to_ascii_lowercase()))
        {
            return Err(sqlmodel_core::Error::Custom(
                "MySQL upsert UNIQUE metadata repeats a physical column".into(),
            ));
        }
    }
    let mut seen = std::collections::HashSet::new();
    let mut folded = std::collections::HashSet::new();
    if target
        .iter()
        .any(|name| !seen.insert(name.as_str()) || !folded.insert(name.to_ascii_lowercase()))
    {
        return Err(sqlmodel_core::Error::Custom(
            "MySQL upsert conflict target repeats a column".into(),
        ));
    }
    if target.is_empty()
        || (target.len() == keys.len() && keys.iter().all(|key| seen.contains(key)))
    {
        return Ok(None);
    }
    if target.len() == 1
        && let Some(field) = fields
            .iter()
            .find(|field| field.unique && !field.computed && field.column_name == target[0])
    {
        return Ok(Some(vec![field.column_name]));
    }
    for group in groups {
        if group.fields.len() == target.len()
            && group
                .fields
                .iter()
                .all(|field| seen.contains(field.column_name))
        {
            return Ok(Some(
                group.fields.iter().map(|field| field.column_name).collect(),
            ));
        }
    }
    Err(sqlmodel_core::Error::Custom(
        "MySQL upsert requires a complete primary key or declared UNIQUE constraint as its conflict target".into(),
    ))
}

/// Lock the complete alternate key, or let INSERT handle an unknown/NULL key.
/// Values remain bound in canonical key order, followed by subtype ownership.
fn mysql_unique_lookup(
    table: &str,
    keys: &[&str],
    target: &[&str],
    row: &[(&str, Value)],
    ownership: Option<&Expr>,
) -> Option<(String, Vec<Value>)> {
    if target.is_empty() || keys.is_empty() {
        return None;
    }
    let values = target
        .iter()
        .map(|name| {
            row.iter()
                .find(|(column, _)| column == name)
                .map(|(_, value)| value)
                .filter(|value| !matches!(value, Value::Default | Value::Null))
                .cloned()
        })
        .collect::<Option<Vec<_>>>()?;
    let dialect = Dialect::Mysql;
    let mut filter = Where::new(model_key_predicate(target, values, None));
    if let Some(guard) = ownership {
        filter = filter.and_guard(guard.clone());
    }
    let (predicate, params) = filter.build_with_dialect(dialect, 0);
    Some((
        format!(
            "SELECT {} FROM {} WHERE {predicate} FOR UPDATE",
            quoted_list(dialect, keys),
            dialect.quote_table(table),
        ),
        params,
    ))
}

impl MysqlReturningPlan {
    #[allow(clippy::result_large_err)]
    fn plan<M: Model>(
        model: &M,
        conflict: Option<&OnConflict>,
    ) -> Result<Self, sqlmodel_core::Error> {
        let Some(OnConflict::DoUpdate { columns, target }) = conflict else {
            return MysqlReturningInsert::plan(model).map(Self::Insert);
        };
        let fields = M::fields();
        let keys = M::PRIMARY_KEY;
        let row: Vec<_> = model
            .to_row()
            .into_iter()
            .filter(|(name, _)| {
                !fields
                    .iter()
                    .any(|field| field.column_name == *name && field.skip_insert)
            })
            .collect();
        // The insertion path must also have a trustworthy key if no row
        // matches the selected conflict target.
        MysqlReturningInsert::for_table(
            M::TABLE_NAME,
            fields,
            keys,
            &row,
            (String::new(), Vec::new()),
        )?;
        mysql_unique_conflict_target(fields, keys, target)?;
        if keys.len() == 1
            && fields
                .iter()
                .any(|field| field.column_name == keys[0] && field.auto_increment)
            && row
                .iter()
                .any(|(name, value)| *name == keys[0] && value.as_i64() == Some(0))
        {
            return Err(sqlmodel_core::Error::Custom(
                "use NULL to generate a MySQL upsert key, or supply a nonzero key".into(),
            ));
        }
        for name in columns {
            if !fields.iter().any(|field| {
                field.column_name == name
                    && !keys.contains(&field.column_name)
                    && !field.skip_insert
                    && !field.skip_update
                    && row.iter().any(|(column, _)| *column == name.as_str())
            }) {
                return Err(sqlmodel_core::Error::Custom(format!(
                    "unknown or unwritable MySQL upsert column '{name}'; primary keys must remain unchanged"
                )));
            }
        }
        let selected = fields
            .iter()
            .filter(|field| {
                !keys.contains(&field.column_name)
                    && !field.skip_insert
                    && !field.skip_update
                    && row.iter().any(|(column, _)| *column == field.column_name)
                    && (columns.is_empty() || columns.iter().any(|name| name == field.column_name))
            })
            .map(|field| field.column_name)
            .collect();
        Ok(Self::Upsert {
            row,
            columns: selected,
        })
    }

    async fn run<Tx: DmlExecutor, M: Model>(
        self,
        cx: &Cx,
        tx: &Tx,
        conflict: Option<&OnConflict>,
    ) -> Outcome<Option<Row>, sqlmodel_core::Error> {
        if let Self::Insert(plan) = self {
            return plan
                .run(cx, tx, matches!(conflict, Some(OnConflict::DoNothing)))
                .await;
        }
        let Some(OnConflict::DoUpdate { target, .. }) = conflict else {
            unreachable!()
        };
        let key = match self.write_upsert::<_, M>(cx, tx, target).await {
            Outcome::Ok((key, _)) => key,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        let (sql, params) = mysql_returning_readback::<M>(&[key], true);
        match tx.query_one_dml(cx, &sql, &params).await {
            Outcome::Ok(None) => Outcome::Err(sqlmodel_core::Error::Custom(
                "MySQL upsert RETURNING could not re-read the written row".into(),
            )),
            result => result,
        }
    }

    async fn write_upsert<Tx: DmlExecutor, M: Model>(
        self,
        cx: &Cx,
        tx: &Tx,
        target: &[String],
    ) -> Outcome<(Vec<Value>, u64), sqlmodel_core::Error> {
        let Self::Upsert { row, columns } = self else {
            unreachable!()
        };
        mysql_upsert_table(
            tx,
            cx,
            M::TABLE_NAME,
            M::fields(),
            M::PRIMARY_KEY,
            &row,
            target,
            &columns,
            crate::select::sti_discriminator_filter::<M>().as_ref(),
        )
        .await
    }
}

fn requires_native_subtype_upsert<M: Model>(
    dialect: Dialect,
    conflict: Option<&OnConflict>,
) -> bool {
    dialect != Dialect::Mysql
        && matches!(conflict, Some(OnConflict::DoUpdate { .. }))
        && crate::select::sti_discriminator_filter::<M>().is_some()
}

/// A native upsert must not silently skip a sibling conflict or publish a
/// trigger-retyped row. Prepare every input before beginning an owned batch;
/// each RETURNING result identifies the row to verify inside that transaction.
struct NativeSubtypeUpsert {
    sql: String,
    params: Vec<Value>,
    discriminator: &'static str,
    expected: &'static str,
}

impl NativeSubtypeUpsert {
    #[allow(clippy::result_large_err)]
    fn plan<M: Model>(
        model: &M,
        dialect: Dialect,
        conflict: &OnConflict,
    ) -> Result<Self, sqlmodel_core::Error> {
        let inheritance = M::inheritance();
        let (Some(discriminator), Some(expected)) = (
            inheritance.discriminator_column,
            inheritance.discriminator_value,
        ) else {
            return Err(sqlmodel_core::Error::Custom(
                "subtype upsert requires a discriminator column and value".into(),
            ));
        };
        if M::PRIMARY_KEY.is_empty() {
            return Err(sqlmodel_core::Error::Custom(
                "subtype upsert requires a primary key to verify the written row".into(),
            ));
        }
        let row = model.to_row();
        let fields = M::fields();
        let discriminator_values: Vec<_> = row
            .iter()
            .filter(|(column, _)| *column == discriminator)
            .map(|(_, value)| value)
            .collect();
        if discriminator_values.len() != 1
            || discriminator_values[0].as_str() != Some(expected)
            || fields
                .iter()
                .any(|field| field.column_name == discriminator && field.skip_insert)
        {
            return Err(sqlmodel_core::Error::Custom(format!(
                "subtype upsert must insert discriminator {discriminator} = {expected:?}"
            )));
        }
        let OnConflict::DoUpdate { columns, .. } = conflict else {
            return Err(sqlmodel_core::Error::Custom(
                "subtype upsert requires a DO UPDATE conflict action".into(),
            ));
        };
        for column in columns {
            let writable = !M::PRIMARY_KEY.contains(&column.as_str())
                && fields
                    .iter()
                    .find(|field| field.column_name == column)
                    .map_or(column == discriminator, |field| {
                        !field.skip_insert && !field.skip_update && !field.computed
                    });
            if !writable || !row.iter().any(|(name, _)| *name == column.as_str()) {
                return Err(sqlmodel_core::Error::Custom(format!(
                    "unknown or unwritable subtype upsert column '{column}'"
                )));
            }
        }
        let builder = InsertBuilder {
            model,
            returning: true,
            on_conflict: Some(conflict.clone()),
            conflict_expressions: ConflictExpressions::default(),
        };
        let (sql, params) = builder.build_from_row(dialect, &row);
        if params.len() > bind_limit(dialect) {
            return Err(sqlmodel_core::Error::Custom(
                "subtype upsert exceeds the database's bind parameter limit".into(),
            ));
        }
        Ok(Self {
            sql,
            params,
            discriminator,
            expected,
        })
    }

    async fn run<E: DmlExecutor, M: Model>(
        &self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
    ) -> Outcome<Row, sqlmodel_core::Error> {
        let row = match executor.query_one_dml(cx, &self.sql, &self.params).await {
            Outcome::Ok(Some(row)) => row,
            Outcome::Ok(None) => {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "subtype upsert did not write a row; its conflict may belong to another subtype"
                        .into(),
                ));
            }
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        let keys = match returning_keys::<M>(std::slice::from_ref(&row)) {
            Ok(keys) => keys,
            Err(error) => return Outcome::Err(error),
        };
        let (predicate, mut params) = build_pk_in_where(dialect, M::PRIMARY_KEY, &keys, 0);
        let discriminator = self.discriminator;
        let expected = self.expected;
        if row.get_by_name(discriminator).and_then(Value::as_str) != Some(expected) {
            return Outcome::Err(sqlmodel_core::Error::Custom(
                "subtype upsert returned a row belonging to another subtype".into(),
            ));
        }
        params.push(Value::from(expected));
        let sql = format!(
            "SELECT * FROM {} WHERE ({predicate}) AND {} = {}",
            dialect.quote_table(M::TABLE_NAME),
            dialect.quote_identifier(discriminator),
            dialect.placeholder(params.len()),
        );
        // SQLite RETURNING precedes AFTER triggers. Re-read the actual row so
        // neither a changed key nor a discriminator redirect can be committed
        // while the caller receives an obsolete pre-trigger image.
        match executor.query_one_dml(cx, &sql, &params).await {
            Outcome::Ok(Some(row)) => Outcome::Ok(row),
            Outcome::Ok(None) => Outcome::Err(sqlmodel_core::Error::Custom(
                "subtype upsert could not verify its written row; a trigger may have changed its identity or subtype"
                    .into(),
            )),
            Outcome::Err(error) => Outcome::Err(error),
            Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
            Outcome::Panicked(info) => Outcome::Panicked(info),
        }
    }
}

async fn run_native_subtype_upsert_returning<E: DmlExecutor, M: Model>(
    cx: &Cx,
    executor: &E,
    dialect: Dialect,
    plans: Vec<NativeSubtypeUpsert>,
) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
    let mut rows = Vec::with_capacity(plans.len());
    for plan in plans {
        match plan.run::<_, M>(cx, executor, dialect).await {
            Outcome::Ok(row) => rows.push(row),
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
    }
    Outcome::Ok(rows)
}

async fn native_subtype_upsert_returning<C: Connection, M: Model>(
    cx: &Cx,
    conn: &C,
    models: &[M],
    conflict: &OnConflict,
) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
    if models.is_empty() {
        return Outcome::Ok(Vec::new());
    }
    let dialect = conn.dialect();
    let plans = match models
        .iter()
        .map(|model| NativeSubtypeUpsert::plan(model, dialect, conflict))
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(plans) => plans,
        Err(error) => return Outcome::Err(error),
    };
    let tx = match conn.begin(cx).await {
        Outcome::Ok(tx) => tx,
        Outcome::Err(error) => return Outcome::Err(error),
        Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
        Outcome::Panicked(info) => return Outcome::Panicked(info),
    };
    let result = run_native_subtype_upsert_returning::<_, M>(cx, &tx, dialect, plans).await;
    finish_dml_transaction(tx, cx, result).await
}

fn rewrite_insert_as_ignore(sql: &mut String) {
    if let Some(rest) = sql.strip_prefix("INSERT INTO ") {
        *sql = format!("INSERT IGNORE INTO {rest}");
    }
}

/// Render a column list with every name quoted for `dialect`.
pub(crate) fn quoted_list(dialect: Dialect, columns: &[&str]) -> String {
    columns
        .iter()
        .map(|c| dialect.quote_identifier(c))
        .collect::<Vec<_>>()
        .join(", ")
}

// Conflict updates copy only fields the model allows both inserting and updating.
pub(crate) fn writable_upsert_column<M: Model>(column: &str) -> bool {
    !M::PRIMARY_KEY.contains(&column)
        && M::fields()
            .iter()
            .find(|f| f.column_name == column)
            .map_or_else(
                || M::inheritance().discriminator_column == Some(column),
                |f| !f.primary_key && !f.skip_insert && !f.skip_update && !f.computed,
            )
}

#[allow(clippy::result_large_err)]
fn validate_upsert_columns<M: Model>(conflict: Option<&OnConflict>) -> sqlmodel_core::Result<()> {
    if let Some(OnConflict::DoUpdate { columns, .. }) = conflict {
        for column in columns {
            if !writable_upsert_column::<M>(column) {
                return Err(sqlmodel_core::Error::Custom(format!(
                    "unknown or unwritable upsert column '{column}'; primary keys and protected fields must remain unchanged"
                )));
            }
        }
    }
    Ok(())
}

fn append_on_conflict_clause<M: Model>(
    dialect: Dialect,
    sql: &mut String,
    params: &mut Vec<Value>,
    insert_columns: &[&'static str],
    on_conflict: &OnConflict,
) {
    let pk_cols = M::PRIMARY_KEY;
    let update_columns = |requested: &[String]| -> Vec<String> {
        if requested.is_empty() {
            insert_columns
                .iter()
                .copied()
                .filter(|c| writable_upsert_column::<M>(c))
                .map(str::to_owned)
                .collect()
        } else {
            requested
                .iter()
                .filter(|c| writable_upsert_column::<M>(c))
                .cloned()
                .collect()
        }
    };
    if dialect == Dialect::Mysql {
        match on_conflict {
            OnConflict::DoNothing => {
                rewrite_insert_as_ignore(sql);
                return;
            }
            OnConflict::DoUpdate { columns, .. } => {
                let update_cols = update_columns(columns);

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

    let inheritance = M::inheritance();
    let ownership = inheritance
        .discriminator_column
        .zip(inheritance.discriminator_value);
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

            let update_cols = update_columns(columns);

            let update = if update_cols.is_empty() {
                if let Some(key) = pk_cols.first().filter(|_| ownership.is_some()) {
                    let key = dialect.quote_identifier(key);
                    format!("{key} = {}.{key}", dialect.quote_table(M::TABLE_NAME))
                } else {
                    sql.push_str(" DO NOTHING");
                    return;
                }
            } else {
                update_cols
                    .iter()
                    .map(|c| {
                        let q = dialect.quote_identifier(c);
                        format!("{q} = EXCLUDED.{q}")
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            sql.push_str(" DO UPDATE SET ");
            sql.push_str(&update);
            if let Some((column, value)) = ownership {
                let column = dialect.quote_identifier(column);
                let owner = format!("{}.{column}", dialect.quote_table(M::TABLE_NAME));
                params.push(Value::from(value));
                let bind = dialect.placeholder(params.len());
                sql.push_str(&format!(
                    " WHERE {owner} = {bind} AND EXCLUDED.{column} = {bind}"
                ));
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

#[allow(clippy::result_large_err)]
fn build_update_sql_for_table(
    dialect: Dialect,
    table: &str,
    pk_cols: &[&'static str],
    pk_vals: &[Value],
    set_pairs: &[(&'static str, Value)],
) -> sqlmodel_core::Result<(String, Vec<Value>)> {
    let assignments: Vec<_> = set_pairs
        .iter()
        .map(|(column, value)| SetClause {
            column: (*column).to_string(),
            expression: Expr::lit(value.clone()),
        })
        .collect();
    let (set_clauses, mut params) = build_set_clauses(dialect, &assignments)?;

    if set_clauses.is_empty() {
        return Ok((String::new(), Vec::new()));
    }

    let (predicate, key_params) = Where::new(model_key_predicate(pk_cols, pk_vals.to_vec(), None))
        .build_with_dialect(dialect, params.len());
    let sql = format!(
        "UPDATE {} SET {} WHERE {predicate}",
        dialect.quote_table(table),
        set_clauses
    );
    params.extend(key_params);

    Ok((sql, params))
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
/// also matches unrelated unique indexes, which can redirect the write.
async fn mysql_write_table_by_key<Tx: DmlExecutor>(
    tx: &Tx,
    cx: &Cx,
    table: &'static str,
    fields: &[FieldInfo],
    keys: &[&'static str],
    key_values: &[Value],
    row: &[(&'static str, Value)],
    update_columns: &[&str],
    insert_only: bool,
    ownership: Option<&Expr>,
) -> Outcome<u64, sqlmodel_core::Error> {
    let dialect = Dialect::Mysql;
    let mut filter = Where::new(model_key_predicate(keys, key_values.to_vec(), None));
    if let Some(guard) = ownership {
        filter = filter.and_guard(guard.clone());
    }
    let (predicate, params) = filter.build_with_dialect(dialect, 0);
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
            "MySQL upsert primary key belongs to a different conflict target or subtype".into(),
        ));
    }
    let (sql, bindings) = if exists {
        if update_columns.is_empty() {
            return Outcome::Ok(0);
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
    let count = match tx.execute_dml(cx, &sql, &bindings).await {
        Outcome::Ok(count) => count,
        Outcome::Err(e) => return Outcome::Err(e),
        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
        Outcome::Panicked(p) => return Outcome::Panicked(p),
    };
    match tx.query_one_dml(cx, &lookup, &params).await {
        // MySQL counts a changed upsert update twice, and a no-op zero times.
        Outcome::Ok(Some(_)) => Outcome::Ok(if exists {
            count.saturating_mul(2)
        } else {
            count
        }),
        Outcome::Ok(None) => Outcome::Err(sqlmodel_core::Error::Custom(
            "MySQL upsert wrote a different primary key or subtype".into(),
        )),
        Outcome::Err(e) => Outcome::Err(e),
        Outcome::Cancelled(r) => Outcome::Cancelled(r),
        Outcome::Panicked(p) => Outcome::Panicked(p),
    }
}

async fn mysql_upsert_table<Tx: DmlExecutor>(
    tx: &Tx,
    cx: &Cx,
    table: &'static str,
    fields: &'static [FieldInfo],
    keys: &[&'static str],
    row: &[(&'static str, Value)],
    target: &[String],
    columns: &[&str],
    ownership: Option<&Expr>,
) -> Outcome<(Vec<Value>, u64), sqlmodel_core::Error> {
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
            "incomplete MySQL upsert primary key".into(),
        ));
    }
    if auto_key && explicit.as_ref().is_some_and(|v| v[0].as_i64() == Some(0)) {
        return Outcome::Err(sqlmodel_core::Error::Custom(
            "use NULL to generate a MySQL upsert key, or supply a nonzero key".into(),
        ));
    }
    let unique_target = match mysql_unique_conflict_target(fields, keys, target) {
        Ok(target) => target,
        Err(error) => return Outcome::Err(error),
    };
    let target_is_pk = unique_target.is_none();
    if let Some(target) = unique_target {
        // Ordinary UNIQUE constraints do not conflict if any component is
        // NULL. DEFAULT and omitted values are not known before insertion;
        // leave those to the database rather than choosing an unrelated row.
        if let Some((sql, params)) = mysql_unique_lookup(table, keys, &target, row, ownership) {
            match tx.query_one_dml(cx, &sql, &params).await {
                Outcome::Ok(Some(survivor)) => {
                    let Some(found) = (0..keys.len())
                        .map(|i| survivor.get(i).filter(|v| !v.is_null()).cloned())
                        .collect::<Option<Vec<_>>>()
                    else {
                        return Outcome::Err(sqlmodel_core::Error::Custom(
                            "incomplete MySQL upsert key".into(),
                        ));
                    };
                    return mysql_write_table_by_key(
                        tx, cx, table, fields, keys, &found, row, columns, false, ownership,
                    )
                    .await
                    .map(|count| (found, count));
                }
                Outcome::Ok(None) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }
    }
    if let Some(values) = explicit {
        return mysql_write_table_by_key(
            tx,
            cx,
            table,
            fields,
            keys,
            &values,
            row,
            columns,
            !target_is_pk,
            ownership,
        )
        .await
        .map(|count| (values, count));
    }
    // A trigger can assign an ID without updating LAST_INSERT_ID(). Clear the
    // register before the write so a prior insert can never identify this row.
    match tx.query_one_dml(cx, "SELECT LAST_INSERT_ID(0)", &[]).await {
        Outcome::Ok(Some(_)) => {}
        Outcome::Ok(None) => {
            return Outcome::Err(sqlmodel_core::Error::Custom(
                "could not initialize MySQL upsert key".into(),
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
    let mut lookup = format!(
        "SELECT {pk} FROM {} WHERE {pk} = LAST_INSERT_ID() AND LAST_INSERT_ID() <> 0",
        dialect.quote_table(table)
    );
    let params = if let Some(guard) = ownership {
        let (predicate, params) = Where::new(guard.clone()).build_with_dialect(dialect, 0);
        lookup.push_str(&format!(" AND ({predicate})"));
        params
    } else {
        Vec::new()
    };
    lookup.push_str(" FOR UPDATE");
    match tx.query_one_dml(cx, &lookup, &params).await {
        Outcome::Ok(row) => match row.as_ref().and_then(|r| r.get(0)) {
            Some(key) => Outcome::Ok((vec![key.clone()], 1)),
            None => Outcome::Err(sqlmodel_core::Error::Custom(
                "could not identify MySQL upserted row".into(),
            )),
        },
        Outcome::Err(e) => Outcome::Err(e),
        Outcome::Cancelled(r) => Outcome::Cancelled(r),
        Outcome::Panicked(p) => Outcome::Panicked(p),
    }
}

#[allow(clippy::result_large_err)]
fn joined_write_input<M: Model>(
    model: &M,
    inserting: bool,
) -> sqlmodel_core::Result<(JoinedSetPairs, Vec<Value>)> {
    let Some(mut parent_row) = model.joined_parent_row() else {
        return Err(sqlmodel_core::Error::Custom(
            "joined-table inheritance child missing joined_parent_row() implementation".to_string(),
        ));
    };

    let keys = M::PRIMARY_KEY;
    let mut identity = model.primary_key_value();
    if keys.is_empty() || keys.len() != identity.len() {
        return Err(sqlmodel_core::Error::Custom(
            "joined write requires complete primary key metadata".into(),
        ));
    }
    if inserting
        && keys.iter().any(|key| {
            !M::fields()
                .iter()
                .any(|f| f.column_name == *key && !f.skip_insert)
        })
    {
        return Err(sqlmodel_core::Error::Custom(
            "joined insert requires writable child key columns".into(),
        ));
    }
    // The embedded parent and its child represent the same physical identity.
    for (&key, child_key) in keys.iter().zip(&mut identity) {
        let parent_key = parent_row.iter_mut().find(|(name, _)| *name == key);
        let child_missing = matches!(child_key, Value::Null | Value::Default);
        match parent_key {
            Some((_, value)) if matches!(value, Value::Null | Value::Default) => {
                if !child_missing {
                    *value = child_key.clone();
                }
            }
            Some((_, value)) if child_missing => *child_key = value.clone(),
            Some((_, value)) if inserting && value != child_key => {
                // The two model fields can use different integer widths.
                if value.as_i64().is_none() || value.as_i64() != child_key.as_i64() {
                    return Err(sqlmodel_core::Error::Custom(format!(
                        "joined write has conflicting parent and child values for key '{key}'"
                    )));
                }
            }
            None if !child_missing => parent_row.push((key, child_key.clone())),
            _ => {}
        }
    }

    if !inserting
        && identity
            .iter()
            .any(|value| matches!(value, Value::Null | Value::Default))
    {
        return Err(sqlmodel_core::Error::Custom(
            "joined-table mutation requires complete primary key values".into(),
        ));
    }
    Ok((parent_row, identity))
}

fn joined_identity_filter<M: Model>(
    dialect: Dialect,
    key: Vec<Value>,
    filter: Option<Where>,
) -> Where {
    let identity = model_key_predicate(M::PRIMARY_KEY, key, Some((M::TABLE_NAME, dialect)));
    match filter {
        Some(filter) => filter.and_guard(identity),
        None => Where::new(identity),
    }
}

/// An instance supplies two identities. Database comparison decides whether
/// they denote the referenced pair; Rust value equality cannot model native
/// collations or affinity. Requiring both guards still rejects an embedded
/// parent that actually belongs to a different row.
fn joined_mutation_filter<M: Model>(
    dialect: Dialect,
    parent_table: &str,
    parent_row: &[(&str, Value)],
    child_key: Vec<Value>,
    filter: Option<Where>,
) -> Where {
    let parent_key = M::PRIMARY_KEY
        .iter()
        .map(|key| {
            parent_row
                .iter()
                .find(|(column, _)| column == key)
                .map_or(Value::Null, |(_, value)| value.clone())
        })
        .collect();
    joined_identity_filter::<M>(dialect, child_key, filter).and_guard(model_key_predicate(
        M::PRIMARY_KEY,
        parent_key,
        Some((parent_table, dialect)),
    ))
}

struct JoinedInsertIdentity {
    parent: Vec<Value>,
    child: Vec<Value>,
}

async fn upsert_joined_model_in_tx<Tx: DmlExecutor, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    model: &M,
    parent_table: &'static str,
    parent_fields: &'static [FieldInfo],
    conflict: &OnConflict,
) -> Outcome<(u64, Option<JoinedInsertIdentity>), sqlmodel_core::Error> {
    let keys = M::PRIMARY_KEY;
    let (parent, _) = match joined_write_input(model, true) {
        Ok(input) => input,
        Err(error) => return Outcome::Err(error),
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
                    mysql_upsert_table(
                        tx,
                        cx,
                        parent_table,
                        parent_fields,
                        keys,
                        &parent,
                        target,
                        &selected,
                        None,
                    )
                    .await
                    .map(|(key, _)| key),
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

    // Parent equality identifies the relationship. The child can have a
    // different stored key under its own collation or affinity.
    let existing_child = if matches!(conflict, OnConflict::DoUpdate { .. }) {
        let filter = Where::new(model_key_predicate(
            keys,
            parent_key.clone(),
            Some((parent_table, dialect)),
        ));
        match select_joined_pk_values_in_tx::<_, M>(tx, cx, dialect, Some(&filter)).await {
            Outcome::Ok(mut matched) => matched.child.pop(),
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
    } else {
        None
    };
    let insert_only = existing_child.is_none();
    let identity = JoinedInsertIdentity {
        child: existing_child.unwrap_or_else(|| parent_key.clone()),
        parent: parent_key,
    };
    let mut child = model.to_row();
    for (&key, stored) in keys.iter().zip(&identity.child) {
        if let Some((_, value)) = child.iter_mut().find(|(name, _)| *name == key) {
            *value = stored.clone();
        } else {
            child.push((key, stored.clone()));
        }
    }
    let (mut child_sql, child_params, child_cols) =
        build_insert_sql_for_table_with_columns(dialect, M::TABLE_NAME, M::fields(), &child, None);
    let mut preserve_existing_child = false;
    if let OnConflict::DoUpdate { columns, .. } = conflict {
        let selected = select_columns(M::fields(), &child_cols, columns);
        if dialect == Dialect::Mysql {
            return mysql_write_table_by_key(
                tx,
                cx,
                M::TABLE_NAME,
                M::fields(),
                keys,
                &identity.child,
                &child,
                &selected,
                insert_only,
                None,
            )
            .await
            .map(|_| (1, Some(identity)));
        }
        // An unrelated parent's child can have a conflicting child-table PK.
        // Only update the child that the FK join identified.
        if !insert_only {
            preserve_existing_child = selected.is_empty();
            append_joined_update(&mut child_sql, dialect, keys, &[], &selected, None);
        }
    }
    // A conflict on an unrelated child UNIQUE constraint must fail the
    // transaction rather than leave a newly inserted parent without its child.
    match tx.execute_dml(cx, &child_sql, &child_params).await {
        Outcome::Ok(1) => Outcome::Ok((1, Some(identity))),
        Outcome::Ok(0) if preserve_existing_child => {
            // A parent-only update emits DO NOTHING on the child's key.
            // Distinguish that legitimate no-op from a trigger suppressing
            // the insertion of a child that does not yet exist.
            let (predicate, params) =
                Where::new(model_key_predicate(keys, identity.child.clone(), None))
                    .build_with_dialect(dialect, 0);
            let table = dialect.quote_table(M::TABLE_NAME);
            let lock = if dialect == Dialect::Postgres {
                " FOR UPDATE"
            } else {
                ""
            };
            let sql = format!("SELECT 1 FROM {table} WHERE {predicate}{lock}");
            match tx.query_one_dml(cx, &sql, &params).await {
                Outcome::Ok(Some(_)) => Outcome::Ok((1, Some(identity))),
                Outcome::Ok(None) => Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined upsert did not write the expected child".into(),
                )),
                Outcome::Err(e) => Outcome::Err(e),
                Outcome::Cancelled(r) => Outcome::Cancelled(r),
                Outcome::Panicked(p) => Outcome::Panicked(p),
            }
        }
        Outcome::Ok(_) => Outcome::Err(sqlmodel_core::Error::Custom(
            "joined upsert did not write the expected child".into(),
        )),
        Outcome::Err(e) => Outcome::Err(e),
        Outcome::Cancelled(r) => Outcome::Cancelled(r),
        Outcome::Panicked(p) => Outcome::Panicked(p),
    }
}

async fn insert_joined_model_in_tx<Tx: DmlExecutor, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    model: &M,
    parent_table: &'static str,
    parent_fields: &'static [FieldInfo],
    conflict: Option<&OnConflict>,
) -> Outcome<(u64, Option<JoinedInsertIdentity>), sqlmodel_core::Error> {
    let (count, key) = match write_joined_model_in_tx(
        tx,
        cx,
        dialect,
        model,
        parent_table,
        parent_fields,
        conflict,
    )
    .await
    {
        Outcome::Ok(result) => result,
        failure => return failure,
    };
    let Some(identity) = key else {
        // DO NOTHING can skip the parent before attempting any child write.
        return Outcome::Ok((count, None));
    };

    // Affected-row counts and INSERT RETURNING can precede AFTER triggers.
    // Verify that both physical rows still form the same complete identity
    // before any caller can commit, including non-returning and borrowed
    // transaction paths. The parent write supplies the surviving key: an
    // upsert's alternate conflict target may select a different input ID.
    let filter = joined_identity_filter::<M>(
        dialect,
        identity.child,
        crate::select::sti_discriminator_filter::<M>().map(Where::new),
    )
    .and_guard(model_key_predicate(
        M::PRIMARY_KEY,
        identity.parent,
        Some((parent_table, dialect)),
    ));
    match select_joined_pk_values_in_tx::<_, M>(tx, cx, dialect, Some(&filter)).await {
        Outcome::Ok(mut found) if found.child.len() == 1 => Outcome::Ok((
            count,
            Some(JoinedInsertIdentity {
                parent: found.parent.swap_remove(0),
                child: found.child.swap_remove(0),
            }),
        )),
        Outcome::Ok(_) => Outcome::Err(sqlmodel_core::Error::Custom(
            "joined insert or upsert did not preserve the complete parent and child identity; a trigger may have changed or removed a row".into(),
        )),
        Outcome::Err(error) => Outcome::Err(error),
        Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
        Outcome::Panicked(info) => Outcome::Panicked(info),
    }
}

async fn write_joined_model_in_tx<Tx: DmlExecutor, M: Model>(
    tx: &Tx,
    cx: &Cx,
    dialect: Dialect,
    model: &M,
    parent_table: &'static str,
    parent_fields: &'static [FieldInfo],
    conflict: Option<&OnConflict>,
) -> Outcome<(u64, Option<JoinedInsertIdentity>), sqlmodel_core::Error> {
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
    let keys = M::PRIMARY_KEY;
    let (parent_row, mut identity) = match joined_write_input(model, true) {
        Ok(input) => input,
        Err(error) => return Outcome::Err(error),
    };

    if dialect == Dialect::Mysql {
        if identity
            .iter()
            .all(|v| !matches!(v, Value::Null | Value::Default))
        {
            // An explicit zero in an AUTO_INCREMENT column is SQL-mode dependent.
            // Require an unambiguous key for the parent and child pair.
            if keys.len() == 1
                && identity[0].as_i64() == Some(0)
                && parent_fields
                    .iter()
                    .any(|f| f.column_name == keys[0] && f.auto_increment)
            {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "use NULL to generate a MySQL joined insert key, or supply a nonzero key"
                        .into(),
                ));
            }
            match mysql_write_table_by_key(
                tx,
                cx,
                parent_table,
                parent_fields,
                keys,
                &identity,
                &parent_row,
                &[],
                true,
                None,
            )
            .await
            {
                Outcome::Ok(_) => {}
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        } else {
            // With no supplied auto key and the default PK target this helper
            // performs a plain INSERT and verifies the generated parent identity.
            match mysql_upsert_table(
                tx,
                cx,
                parent_table,
                parent_fields,
                keys,
                &parent_row,
                &[],
                &[],
                None,
            )
            .await
            {
                Outcome::Ok((key, _)) => identity = key,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }
    } else {
        let (mut sql, params, _) = build_insert_sql_for_table_with_columns(
            dialect,
            parent_table,
            parent_fields,
            &parent_row,
            None,
        );
        sql.push_str(" RETURNING ");
        sql.push_str(&quoted_list(dialect, keys));
        match tx.query_one_dml(cx, &sql, &params).await {
            Outcome::Ok(Some(row)) => {
                for (i, value) in identity.iter_mut().enumerate() {
                    let Some(key) = row.get(i).filter(|v| !v.is_null()) else {
                        return Outcome::Err(sqlmodel_core::Error::Custom(
                            "joined insert returned an incomplete parent key".into(),
                        ));
                    };
                    *value = key.clone();
                }
            }
            Outcome::Ok(None) => {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined insert returned no parent key".into(),
                ));
            }
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }
    }

    let mut child_row = model.to_row();
    for (&key, value) in keys.iter().zip(&identity) {
        if let Some((_, child_key)) = child_row.iter_mut().find(|(name, _)| *name == key) {
            *child_key = value.clone();
        } else {
            child_row.push((key, value.clone()));
        }
    }

    if dialect == Dialect::Mysql {
        return mysql_write_table_by_key(
            tx,
            cx,
            M::TABLE_NAME,
            M::fields(),
            keys,
            &identity,
            &child_row,
            &[],
            true,
            None,
        )
        .await
        .map(|_| {
            (
                1,
                Some(JoinedInsertIdentity {
                    parent: identity.clone(),
                    child: identity,
                }),
            )
        });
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
        pk_values = ?identity,
        "joined DML statement"
    );
    match tx.execute_dml(cx, &child_sql, &child_params).await {
        Outcome::Ok(1) => Outcome::Ok((
            1,
            Some(JoinedInsertIdentity {
                parent: identity.clone(),
                child: identity,
            }),
        )),
        Outcome::Ok(_) => Outcome::Err(sqlmodel_core::Error::Custom(
            "joined insert did not write one child".into(),
        )),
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

/// Additional native update semantics. Keeping this separate from OnConflict
/// leaves existing MySQL and inheritance plans on their established paths.
#[derive(Debug, Default)]
struct ConflictExpressions {
    assignments: Option<Vec<(String, Expr)>>,
    predicate: Option<Expr>,
}

impl ConflictExpressions {
    fn is_active(&self) -> bool {
        self.assignments.is_some() || self.predicate.is_some()
    }

    fn and_predicate(&mut self, predicate: Expr) {
        self.predicate = Some(match self.predicate.take() {
            Some(existing) => existing.paren().and(predicate.paren()),
            None => predicate,
        });
    }

    /// Reject unsupported execution plans before they can begin transactions,
    /// lock conflict targets, or split a model into physical inheritance rows.
    #[allow(clippy::result_large_err)]
    fn validate_mode<M: Model>(
        &self,
        dialect: Dialect,
        conflict: Option<&OnConflict>,
    ) -> sqlmodel_core::Result<()> {
        sqlmodel_core::validate_model_generated_columns::<M>()?;
        if !is_joined_inheritance_child::<M>() {
            validate_upsert_columns::<M>(conflict)?;
        }
        if !self.is_active() {
            return Ok(());
        }
        if dialect == Dialect::Mysql {
            return Err(sqlmodel_core::Error::Custom(
                "conditional or expression upserts require SQLite or PostgreSQL".into(),
            ));
        }
        let inheritance = M::inheritance();
        if is_joined_inheritance_child::<M>()
            || inheritance
                .discriminator_column
                .zip(inheritance.discriminator_value)
                .is_some()
        {
            return Err(sqlmodel_core::Error::Custom(
                "conditional or expression upserts require an ordinary destination; inherited upserts need per-row identity and ownership checks".into(),
            ));
        }
        if !matches!(conflict, Some(OnConflict::DoUpdate { .. })) {
            return Err(sqlmodel_core::Error::Custom(
                "a conflict update predicate requires an updating conflict action".into(),
            ));
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn build_clause<M: Model>(
        &self,
        dialect: Dialect,
        columns: &[&str],
        conflict: Option<&OnConflict>,
        params: &mut Vec<Value>,
    ) -> sqlmodel_core::Result<String> {
        self.validate_mode::<M>(dialect, conflict)?;
        let Some(OnConflict::DoUpdate {
            columns: copied,
            target,
        }) = conflict
        else {
            return Err(sqlmodel_core::Error::Custom(
                "conflict expressions require an updating conflict action".into(),
            ));
        };
        let primary_key;
        let target = if target.is_empty() {
            primary_key = M::PRIMARY_KEY
                .iter()
                .map(|key| (*key).to_owned())
                .collect::<Vec<_>>();
            primary_key.as_slice()
        } else {
            target.as_slice()
        };
        let update = self
            .assignments
            .as_ref()
            .map_or(ConflictUpdateRef::Columns(copied), |assignments| {
                ConflictUpdateRef::Expressions(assignments)
            });
        native_conflict_clause::<M>(
            dialect,
            columns,
            target,
            Some(update),
            self.predicate.as_ref(),
            params,
        )
    }

    /// Bindings in the suffix are repeated once per statement, not per row.
    /// Validate actual input column masks again when each statement is built.
    #[allow(clippy::result_large_err)]
    fn binding_count<M: Model>(
        &self,
        dialect: Dialect,
        conflict: Option<&OnConflict>,
    ) -> sqlmodel_core::Result<usize> {
        if !self.is_active() {
            return Ok(0);
        }
        let columns = M::fields()
            .iter()
            .filter(|field| !field.skip_insert && !field.computed)
            .map(|field| field.column_name)
            .collect::<Vec<_>>();
        let mut params = Vec::new();
        self.build_clause::<M>(dialect, &columns, conflict, &mut params)?;
        Ok(params.len())
    }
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
    conflict_expressions: ConflictExpressions,
}

impl<'a, M: Model> InsertBuilder<'a, M> {
    /// Create a new INSERT builder for the given model instance.
    pub fn new(model: &'a M) -> Self {
        log_inheritance_mapping::<M>();
        Self {
            model,
            returning: false,
            on_conflict: None,
            conflict_expressions: ConflictExpressions::default(),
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
        self.conflict_expressions.assignments = None;
        self
    }

    /// Handle conflicts by updating specified columns (UPSERT).
    ///
    /// If `columns` is empty, all inserted, update-writable non-key columns are updated.
    /// The conflict target defaults to the primary key.
    /// A subtype may update only a row with its own discriminator. Execution
    /// reports a sibling conflict as an error and rolls back its owned batch.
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
        self.conflict_expressions.assignments = None;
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
        self.conflict_expressions.assignments = None;
        self
    }

    /// Update a primary-key conflict with atomic SQL expressions.
    /// See [`Self::on_conflict_target_do_update_exprs`] for supported scopes.
    pub fn on_conflict_do_update_exprs(
        self,
        assignments: impl IntoIterator<Item = (impl Into<String>, Expr)>,
    ) -> Self {
        self.on_conflict_target_do_update_exprs(&[], assignments)
    }

    /// Update a unique-key conflict using expressions over the existing row
    /// (`Expr::qualified("insert_target", column)`) and proposed incoming row
    /// (`Expr::qualified("excluded", column)`). An empty target uses the primary
    /// key. Expressions all read the old row, not earlier assignments.
    ///
    /// Available for ordinary models on SQLite and PostgreSQL. MySQL and
    /// mapped subtypes are rejected before any statement or transaction begins;
    /// their existing copied-column methods retain their identity checks.
    /// Assignments must be nonempty and name distinct columns writable for both
    /// insert and update. Primary keys and protected columns stay unchanged.
    /// Expressions may update a writable column omitted by the input row.
    /// PostgreSQL accepts a complete `Expr::lit(Value::Default)` assignment.
    /// SQLite cannot combine an all-default input row with an upsert clause.
    ///
    /// Like other conflict actions, this replaces the previous assignments.
    /// Predicates added by [`Self::on_conflict_update_where`] remain in place.
    pub fn on_conflict_target_do_update_exprs(
        mut self,
        target: &[&str],
        assignments: impl IntoIterator<Item = (impl Into<String>, Expr)>,
    ) -> Self {
        self.on_conflict = Some(OnConflict::DoUpdate {
            columns: Vec::new(),
            target: target.iter().map(|name| (*name).to_owned()).collect(),
        });
        self.conflict_expressions.assignments = Some(
            assignments
                .into_iter()
                .map(|(column, expression)| (column.into(), expression))
                .collect(),
        );
        self
    }

    /// Apply a conflict update only when this predicate is true. New inserts
    /// are unaffected. This also works with copied-column update actions.
    /// Repeated calls group both predicates before combining them with AND.
    /// Use the `insert_target` and `excluded` scopes described above.
    ///
    /// A false predicate skips the update and RETURNING produces no row.
    /// An updating action with at least one writable assignment is required.
    /// Available for ordinary models on SQLite and PostgreSQL.
    pub fn on_conflict_update_where(mut self, predicate: Expr) -> Self {
        self.conflict_expressions.and_predicate(predicate);
        self
    }

    /// Build the INSERT SQL and parameters with default dialect (Postgres).
    pub fn build(&self) -> (String, Vec<Value>) {
        self.build_with_dialect(Dialect::default())
    }

    /// Build the INSERT SQL and parameters with specific dialect.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        self.try_build_with_dialect(dialect)
            .expect("invalid INSERT conflict policy")
    }

    /// Build without executing, reporting invalid conflict expressions,
    /// unsupported model/dialect combinations, and bind limits as errors.
    #[allow(clippy::result_large_err)]
    pub fn try_build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.try_build_from_row(dialect, &self.model.to_row())
    }

    fn build_from_row(
        &self,
        dialect: Dialect,
        row: &[(&'static str, Value)],
    ) -> (String, Vec<Value>) {
        self.try_build_from_row(dialect, row)
            .expect("invalid INSERT conflict policy")
    }

    #[allow(clippy::result_large_err)]
    fn try_build_from_row(
        &self,
        dialect: Dialect,
        row: &[(&'static str, Value)],
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.conflict_expressions
            .validate_mode::<M>(dialect, self.on_conflict.as_ref())?;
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
        let mut table_q = dialect.quote_table(M::TABLE_NAME);
        if self.conflict_expressions.is_active() {
            if columns.is_empty() && dialect == Dialect::Sqlite {
                return Err(sqlmodel_core::Error::Custom(
                    "SQLite cannot apply a conditional or expression upsert to DEFAULT VALUES; supply at least one insert column".into(),
                ));
            }
            table_q.push_str(" AS insert_target");
        }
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
        if self.conflict_expressions.is_active() {
            sql.push_str(&self.conflict_expressions.build_clause::<M>(
                dialect,
                &columns,
                self.on_conflict.as_ref(),
                &mut params,
            )?);
            if params.len() > bind_limit(dialect) {
                return Err(sqlmodel_core::Error::Custom(
                    "INSERT values and conflict expressions exceed the database's bind parameter limit".into(),
                ));
            }
        } else if let Some(on_conflict) = &self.on_conflict {
            append_on_conflict_clause::<M>(dialect, &mut sql, &mut params, &columns, on_conflict);
        }

        // Add RETURNING clause if requested
        if self.returning {
            sql.push_str(" RETURNING *");
        }

        Ok((sql, params))
    }

    /// Execute the INSERT and return the inserted ID.
    ///
    /// With a conflict clause the insert may be skipped (`DO NOTHING`) or turn
    /// into an update. For a scalar integer primary key this reports the key
    /// of the inserted or updated row. A skipped insert returns the model's
    /// supplied integer key, or zero if none was supplied. A conditional update
    /// whose predicate is false follows the same skipped-key convention; use
    /// `execute_returning()` to distinguish a skip from a write. Subtype DO UPDATE
    /// requires a connection without an active transaction. Plain SQLite and
    /// MySQL inserts report their last-insert-id as usual.
    pub async fn execute<C: Connection>(
        mut self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<i64, sqlmodel_core::Error> {
        let dialect = conn.dialect();
        if let Err(error) = self
            .conflict_expressions
            .validate_mode::<M>(dialect, self.on_conflict.as_ref())
        {
            return Outcome::Err(error);
        }
        if is_joined_inheritance_child::<M>() {
            let (parent_table, parent_fields) = match joined_parent_meta::<M>() {
                Ok(v) => v,
                Err(e) => return Outcome::Err(e),
            };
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
            let result = insert_joined_model_in_tx(
                &tx,
                cx,
                dialect,
                self.model,
                parent_table,
                parent_fields,
                self.on_conflict.as_ref(),
            )
            .await
            .map(|(_, key)| {
                let key = key.map_or_else(
                    || self.model.primary_key_value(),
                    |identity| identity.parent,
                );
                extract_single_pk_i64(&key).unwrap_or(0)
            });
            return finish_dml_transaction(tx, cx, result).await;
        }

        if dialect == Dialect::Mysql && matches!(self.on_conflict, Some(OnConflict::DoNothing)) {
            let (sql, params) = InsertBuilder::new(self.model).build_with_dialect(dialect);
            return match conn.insert(cx, &sql, &params).await {
                Outcome::Err(sqlmodel_core::Error::Query(error)) if error.is_unique_violation() => {
                    Outcome::Ok(extract_single_pk_i64(&self.model.primary_key_value()).unwrap_or(0))
                }
                result => result,
            };
        }
        if dialect == Dialect::Mysql
            && matches!(self.on_conflict, Some(OnConflict::DoUpdate { .. }))
        {
            return mysql_insert_returning(
                cx,
                conn,
                std::slice::from_ref(self.model),
                self.on_conflict.as_ref(),
            )
            .await
            .map(|rows| {
                if let [pk] = M::PRIMARY_KEY {
                    rows.first()
                        .and_then(|r| r.get_by_name(pk))
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                } else {
                    0
                }
            });
        }
        if requires_native_subtype_upsert::<M>(dialect, self.on_conflict.as_ref())
            && let Some(conflict) = self.on_conflict.as_ref()
        {
            return native_subtype_upsert_returning(
                cx,
                conn,
                std::slice::from_ref(self.model),
                conflict,
            )
            .await
            .map(|rows| {
                if let [key] = M::PRIMARY_KEY {
                    rows.first()
                        .and_then(|row| row.get_by_name(key))
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                } else {
                    0
                }
            });
        }
        // execute() returns an ID, even if returning() was also set. With
        // RETURNING * PostgreSQL would read the first physical column as the ID.
        if let Err(error) = validate_upsert_columns::<M>(self.on_conflict.as_ref()) {
            return Outcome::Err(error);
        }
        self.returning = false;
        let (mut sql, params) = match self.try_build_with_dialect(dialect) {
            Ok(statement) => statement,
            Err(error) => return Outcome::Err(error),
        };
        // SQLite's last_insert_rowid() belongs to the most recent insert on
        // the connection. Neither a conflict update nor a skip establishes it.
        if dialect == Dialect::Postgres
            || (dialect == Dialect::Sqlite && self.on_conflict.is_some())
        {
            let [pk] = M::PRIMARY_KEY else {
                return conn.execute(cx, &sql, &params).await.map(|_| 0);
            };
            sql.push_str(" RETURNING ");
            sql.push_str(&dialect.quote_identifier(pk));
            if self.on_conflict.is_some() {
                return conn
                    .query_one(cx, &sql, &params)
                    .await
                    .map(|row| match row {
                        Some(row) => row.get(0).and_then(Value::as_i64).unwrap_or(0),
                        None => self
                            .model
                            .primary_key_value()
                            .first()
                            .and_then(Value::as_i64)
                            .unwrap_or(0),
                    });
            }
        }
        conn.insert(cx, &sql, &params).await
    }

    /// Insert and return the written row inside the caller's active transaction.
    ///
    /// This supports generated keys, joined inheritance and conflict handling.
    /// A skipped DO NOTHING insert returns `None`; joined rows include both
    /// physical tables' prefixed columns. MySQL requires REPEATABLE READ or
    /// SERIALIZABLE so key lookups protect absent keys until readback finishes.
    ///
    /// The executor must use the supplied dialect and an active transaction.
    /// Returned rows describe uncommitted changes. The caller owns commit and
    /// must roll back after an error, cancellation, panic, or dropped future.
    pub async fn execute_returning_in_transaction<E: DmlExecutor>(
        mut self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
    ) -> Outcome<Option<Row>, sqlmodel_core::Error> {
        self.returning = true;
        if let Err(error) = self
            .conflict_expressions
            .validate_mode::<M>(dialect, self.on_conflict.as_ref())
        {
            return Outcome::Err(error);
        }
        if is_joined_inheritance_child::<M>()
            || dialect == Dialect::Mysql
            || requires_native_subtype_upsert::<M>(dialect, self.on_conflict.as_ref())
        {
            return InsertManyBuilder {
                models: std::slice::from_ref(self.model),
                returning: true,
                on_conflict: self.on_conflict,
                conflict_expressions: self.conflict_expressions,
            }
            .execute_returning_in_transaction(cx, executor, dialect)
            .await
            .map(|mut rows| rows.pop());
        }

        // Preserve the single-model row shape, including hand-written Model
        // implementations whose to_row() differs from bulk field metadata.
        if let Err(error) = validate_upsert_columns::<M>(self.on_conflict.as_ref()) {
            return Outcome::Err(error);
        }
        let (sql, params) = match self.try_build_with_dialect(dialect) {
            Ok(statement) => statement,
            Err(error) => return Outcome::Err(error),
        };
        executor.query_one_dml(cx, &sql, &params).await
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
        let dialect = conn.dialect();
        if let Err(error) = self
            .conflict_expressions
            .validate_mode::<M>(dialect, self.on_conflict.as_ref())
        {
            return Outcome::Err(error);
        }
        if is_joined_inheritance_child::<M>() {
            return InsertManyBuilder {
                models: std::slice::from_ref(self.model),
                returning: true,
                on_conflict: self.on_conflict,
                conflict_expressions: self.conflict_expressions,
            }
            .execute_returning(cx, conn)
            .await
            .map(|mut rows| rows.pop());
        }

        if dialect == Dialect::Mysql {
            return mysql_insert_returning(
                cx,
                conn,
                std::slice::from_ref(self.model),
                self.on_conflict.as_ref(),
            )
            .await
            .map(|mut rows| rows.pop());
        }
        if requires_native_subtype_upsert::<M>(dialect, self.on_conflict.as_ref())
            && let Some(conflict) = self.on_conflict.as_ref()
        {
            return native_subtype_upsert_returning(
                cx,
                conn,
                std::slice::from_ref(self.model),
                conflict,
            )
            .await
            .map(|mut rows| rows.pop());
        }
        if let Err(error) = validate_upsert_columns::<M>(self.on_conflict.as_ref()) {
            return Outcome::Err(error);
        }
        let (sql, params) = match self.try_build_with_dialect(dialect) {
            Ok(statement) => statement,
            Err(error) => return Outcome::Err(error),
        };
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
    conflict_expressions: ConflictExpressions,
}

impl<'a, M: Model> InsertManyBuilder<'a, M> {
    /// Create a new bulk INSERT builder for the given model instances.
    pub fn new(models: &'a [M]) -> Self {
        log_inheritance_mapping::<M>();
        Self {
            models,
            returning: false,
            on_conflict: None,
            conflict_expressions: ConflictExpressions::default(),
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
        self.conflict_expressions.assignments = None;
        self
    }

    /// Handle conflicts by updating specified columns.
    pub fn on_conflict_do_update(mut self, columns: &[&str]) -> Self {
        self.on_conflict = Some(OnConflict::DoUpdate {
            columns: columns.iter().map(|s| s.to_string()).collect(),
            target: Vec::new(),
        });
        self.conflict_expressions.assignments = None;
        self
    }

    /// Update matching rows using the specified unique key. For joined
    /// models, the target belongs to the parent and updates may span both tables.
    pub fn on_conflict_target_do_update(mut self, target: &[&str], columns: &[&str]) -> Self {
        self.on_conflict = Some(OnConflict::DoUpdate {
            columns: columns.iter().map(|s| s.to_string()).collect(),
            target: target.iter().map(|s| s.to_string()).collect(),
        });
        self.conflict_expressions.assignments = None;
        self
    }

    /// Atomically update primary-key conflicts using SQL expressions. See
    /// [`Self::on_conflict_target_do_update_exprs`] for supported scopes.
    pub fn on_conflict_do_update_exprs(
        self,
        assignments: impl IntoIterator<Item = (impl Into<String>, Expr)>,
    ) -> Self {
        self.on_conflict_target_do_update_exprs(&[], assignments)
    }

    /// Update unique-key conflicts using expressions over `insert_target`
    /// (the existing row) and `excluded` (the proposed incoming row). The same
    /// expression is evaluated separately for each conflicting input row.
    /// See [`InsertBuilder::on_conflict_target_do_update_exprs`] for field and
    /// dialect restrictions. An empty target uses the model's primary key.
    ///
    /// Statement splitting reserves all assignment and predicate bindings.
    /// Repeated keys retain native database semantics: PostgreSQL rejects a
    /// statement that updates one stored row twice. Multi-statement batches
    /// remain atomic on the connection-owned execution paths.
    pub fn on_conflict_target_do_update_exprs(
        mut self,
        target: &[&str],
        assignments: impl IntoIterator<Item = (impl Into<String>, Expr)>,
    ) -> Self {
        self.on_conflict = Some(OnConflict::DoUpdate {
            columns: Vec::new(),
            target: target.iter().map(|name| (*name).to_owned()).collect(),
        });
        self.conflict_expressions.assignments = Some(
            assignments
                .into_iter()
                .map(|(column, expression)| (column.into(), expression))
                .collect(),
        );
        self
    }

    /// Apply conflicting-row updates only when this predicate is true. This
    /// also composes with copied-column actions; new inserts are unaffected.
    /// Repeated predicates are grouped and combined with AND. Skipped rows
    /// contribute zero to affected counts and are omitted from RETURNING.
    /// Available for ordinary models on SQLite and PostgreSQL.
    pub fn on_conflict_update_where(mut self, predicate: Expr) -> Self {
        self.conflict_expressions.and_predicate(predicate);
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

    /// Build one statement without executing. Returns an error when the
    /// inputs need multiple statements; use [`Self::try_build_batches_with_dialect`]
    /// to retain their order and transaction boundaries.
    #[allow(clippy::result_large_err)]
    pub fn try_build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let mut batches = self.try_build_batches_with_dialect(dialect)?;
        match batches.len() {
            0 => Ok((String::new(), Vec::new())),
            1 => Ok(batches.pop().expect("one validated INSERT statement")),
            _ => Err(sqlmodel_core::Error::Custom(
                "bulk INSERT requires multiple statements; use try_build_batches_with_dialect or execute".into(),
            )),
        }
    }

    /// Build consecutive bulk INSERT statements in input order. A statement
    /// ends when the writable columns change or its next row would exceed
    /// the database's parameter limit. DEFAULT does not consume a bind slot.
    pub fn build_batches_with_dialect(&self, dialect: Dialect) -> Vec<(String, Vec<Value>)> {
        self.build_batches(dialect, bind_limit(dialect))
    }

    fn build_batches(&self, dialect: Dialect, max_bindings: usize) -> Vec<(String, Vec<Value>)> {
        self.try_build_batches(dialect, max_bindings)
            .expect("invalid bulk INSERT conflict policy")
    }

    /// Build every statement before dispatch, validating all column masks and
    /// reserving conflict-expression bindings inside each dialect's bind limit.
    #[allow(clippy::result_large_err)]
    pub fn try_build_batches_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<Vec<(String, Vec<Value>)>> {
        self.try_build_batches(dialect, bind_limit(dialect))
    }

    #[allow(clippy::result_large_err)]
    fn try_build_batches(
        &self,
        dialect: Dialect,
        max_bindings: usize,
    ) -> sqlmodel_core::Result<Vec<(String, Vec<Value>)>> {
        if self.models.is_empty() {
            return Ok(Vec::new());
        }
        self.conflict_expressions
            .validate_mode::<M>(dialect, self.on_conflict.as_ref())?;
        if is_joined_inheritance_child::<M>() {
            tracing::warn!(
                table = M::TABLE_NAME,
                "build_batches_with_dialect is not available for joined-table inheritance; use execute()/execute_returning()"
            );
            return Ok(Vec::new());
        }

        let fields: Vec<_> = M::fields().iter().filter(|f| !f.skip_insert).collect();
        let synthetic_discriminator = M::inheritance()
            .discriminator_column
            .filter(|column| !M::fields().iter().any(|field| field.column_name == *column));
        // Native subtype conflict predicates reuse one numbered binding after
        // VALUES, so reserve that slot before splitting the input into chunks.
        let max_bindings = max_bindings.saturating_sub(usize::from(
            requires_native_subtype_upsert::<M>(dialect, self.on_conflict.as_ref()),
        ));
        let conflict_bindings = self
            .conflict_expressions
            .binding_count::<M>(dialect, self.on_conflict.as_ref())?;
        let max_bindings = max_bindings.checked_sub(conflict_bindings).ok_or_else(|| {
            sqlmodel_core::Error::Custom(
                "conflict expressions exceed the database's bind parameter limit".into(),
            )
        })?;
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
            // Derived STI children may not have a discriminator Rust field.
            // Their to_row() supplies it; omitting it here would insert an
            // untyped row (or fail its NOT NULL constraint) only in bulk paths.
            if let Some(column) = synthetic_discriminator
                && let Some((_, value)) = row.iter().find(|(name, _)| *name == column)
            {
                if !matches!(value, Value::Default) || dialect != Dialect::Sqlite {
                    columns.push(column);
                    values.push(value.clone());
                    bindings += usize::from(!matches!(value, Value::Default));
                }
            }

            // DEFAULT VALUES is a one-row statement in PostgreSQL and SQLite.
            let single_default = columns.is_empty() && dialect != Dialect::Mysql;
            if self.conflict_expressions.is_active() && bindings > max_bindings {
                return Err(sqlmodel_core::Error::Custom(
                    "one INSERT row and its conflict expressions exceed the database's bind parameter limit".into(),
                ));
            }
            if !batch_rows.is_empty()
                && (batch_columns != columns
                    || batch_bindings + bindings > max_bindings
                    || single_default)
            {
                statements.push(self.build_values_batch_sql(
                    dialect,
                    &batch_columns,
                    &mut batch_rows,
                )?);
                batch_bindings = 0;
            }
            if batch_rows.is_empty() {
                batch_columns = columns;
            }
            batch_rows.push(values);
            batch_bindings += bindings;
        }
        if !batch_rows.is_empty() {
            statements.push(self.build_values_batch_sql(
                dialect,
                &batch_columns,
                &mut batch_rows,
            )?);
        }
        Ok(statements)
    }

    #[allow(clippy::result_large_err)]
    fn build_values_batch_sql(
        &self,
        dialect: Dialect,
        columns: &[&'static str],
        rows: &mut Vec<Vec<Value>>,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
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

        let mut table_q = dialect.quote_table(M::TABLE_NAME);
        if self.conflict_expressions.is_active() {
            if columns.is_empty() && dialect == Dialect::Sqlite {
                return Err(sqlmodel_core::Error::Custom(
                    "SQLite cannot apply a conditional or expression upsert to DEFAULT VALUES; supply at least one insert column".into(),
                ));
            }
            table_q.push_str(" AS insert_target");
        }
        let mut sql = if columns.is_empty() && dialect != Dialect::Mysql {
            default_insert(dialect, &table_q)
        } else {
            format!(
                "INSERT INTO {table_q} ({}) VALUES {}",
                quoted_list(dialect, columns),
                value_groups.join(", ")
            )
        };
        if self.conflict_expressions.is_active() {
            sql.push_str(&self.conflict_expressions.build_clause::<M>(
                dialect,
                columns,
                self.on_conflict.as_ref(),
                &mut params,
            )?);
        } else {
            self.append_on_conflict(dialect, &mut sql, &mut params, columns);
        }
        self.append_returning(&mut sql);
        Ok((sql, params))
    }

    fn append_on_conflict(
        &self,
        dialect: Dialect,
        sql: &mut String,
        params: &mut Vec<Value>,
        insert_columns: &[&'static str],
    ) {
        if let Some(on_conflict) = &self.on_conflict {
            append_on_conflict_clause::<M>(dialect, sql, params, insert_columns, on_conflict);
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
    /// all statements, including those from earlier chunks. MySQL upserts require
    /// REPEATABLE READ or SERIALIZABLE so locking reads protect absent keys. For
    /// single-table MySQL upserts, an insert counts as one affected row, a changed
    /// update as two, and an unchanged update as zero.
    /// A native subtype upsert reports an error for a sibling conflict or a
    /// trigger that changes its identity/subtype. The owner must roll back any
    /// earlier writes from this batch before reusing the transaction.
    pub async fn execute_in_transaction<E: DmlExecutor>(
        self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        if self.models.is_empty() {
            return Outcome::Ok(0);
        }
        if let Err(error) = self
            .conflict_expressions
            .validate_mode::<M>(dialect, self.on_conflict.as_ref())
        {
            return Outcome::Err(error);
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
        } else if requires_native_subtype_upsert::<M>(dialect, self.on_conflict.as_ref())
            && let Some(conflict) = self.on_conflict.as_ref()
        {
            let plans = match self
                .models
                .iter()
                .map(|model| NativeSubtypeUpsert::plan(model, dialect, conflict))
                .collect::<Result<Vec<_>, _>>()
            {
                Ok(plans) => plans,
                Err(error) => return Outcome::Err(error),
            };
            for plan in plans {
                match plan.run::<_, M>(cx, executor, dialect).await {
                    Outcome::Ok(_) => total += 1,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                }
            }
        } else if dialect == Dialect::Mysql
            && let Some(OnConflict::DoUpdate { target, .. }) = &self.on_conflict
        {
            // Validate all inputs before touching a caller-owned transaction.
            let plans = match self
                .models
                .iter()
                .map(|model| MysqlReturningPlan::plan(model, self.on_conflict.as_ref()))
                .collect::<Result<Vec<_>, _>>()
            {
                Ok(plans) => plans,
                Err(error) => return Outcome::Err(error),
            };
            for plan in plans {
                match plan.write_upsert::<_, M>(cx, executor, target).await {
                    Outcome::Ok((_, count)) => total += count,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                }
            }
        } else if dialect == Dialect::Mysql
            && matches!(self.on_conflict, Some(OnConflict::DoNothing))
        {
            // INSERT IGNORE can truncate data and suppress integrity errors.
            // A plain INSERT per input lets us skip only server duplicate errors.
            for model in self.models {
                let (sql, params) = InsertBuilder::new(model).build_with_dialect(dialect);
                match executor.execute_dml(cx, &sql, &params).await {
                    Outcome::Ok(count) => total += count,
                    Outcome::Err(sqlmodel_core::Error::Query(error))
                        if error.is_unique_violation() => {}
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                }
            }
        } else {
            if let Err(error) = validate_upsert_columns::<M>(self.on_conflict.as_ref()) {
                return Outcome::Err(error);
            }
            let batches = match self.try_build_batches_with_dialect(dialect) {
                Ok(batches) => batches,
                Err(error) => return Outcome::Err(error),
            };
            for (sql, params) in batches {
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
    /// Subtype DO UPDATE operations always own a transaction, including a
    /// single input, and a sibling conflict rolls back the complete batch.
    pub async fn execute<C: Connection>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        if self.models.is_empty() {
            return Outcome::Ok(0);
        }
        if let Err(error) = self
            .conflict_expressions
            .validate_mode::<M>(conn.dialect(), self.on_conflict.as_ref())
        {
            return Outcome::Err(error);
        }
        if requires_native_subtype_upsert::<M>(conn.dialect(), self.on_conflict.as_ref())
            && let Some(conflict) = self.on_conflict.as_ref()
        {
            return native_subtype_upsert_returning(cx, conn, self.models, conflict)
                .await
                .map(|rows| rows.len() as u64);
        }
        if is_joined_inheritance_child::<M>()
            || (conn.dialect() == Dialect::Mysql && self.on_conflict.is_some())
        {
            let dialect = conn.dialect();
            let tx_out = if dialect == Dialect::Mysql {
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

        if let Err(error) = validate_upsert_columns::<M>(self.on_conflict.as_ref()) {
            return Outcome::Err(error);
        }
        let batches = match self.try_build_batches_with_dialect(conn.dialect()) {
            Ok(batches) => batches,
            Err(error) => return Outcome::Err(error),
        };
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

    /// Insert and return rows inside the caller's active transaction.
    ///
    /// All physical INSERTs, conflict updates and readbacks use the supplied
    /// executor. Joined models return complete prefixed parent/child rows,
    /// including generated parent keys. Non-joined MySQL inserts and native
    /// subtype upserts validate every input plan before the first statement.
    /// Their post-images, and joined post-images, are captured in input order
    /// before a later input can update the same row. DO NOTHING omits skipped
    /// rows. Native bulk RETURNING retains the database's row order.
    ///
    /// The executor must use the supplied dialect and an active transaction.
    /// MySQL requires REPEATABLE READ or SERIALIZABLE for absent-key locking.
    /// Returned rows are provisional until the caller commits. On an error,
    /// cancellation, panic, or dropped future, the caller must roll back all
    /// writes, including earlier inputs and work preceding this operation.
    pub async fn execute_returning_in_transaction<E: DmlExecutor>(
        mut self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        self.returning = true;
        if self.models.is_empty() {
            return Outcome::Ok(Vec::new());
        }
        if let Err(error) = self
            .conflict_expressions
            .validate_mode::<M>(dialect, self.on_conflict.as_ref())
        {
            return Outcome::Err(error);
        }

        if is_joined_inheritance_child::<M>() {
            let (parent_table, parent_fields) = match joined_parent_meta::<M>() {
                Ok(metadata) => metadata,
                Err(error) => return Outcome::Err(error),
            };
            let pk_cols = M::PRIMARY_KEY;
            if pk_cols.is_empty() {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined-table inheritance returning requires a primary key".into(),
                ));
            }
            let mut rows = Vec::with_capacity(self.models.len());
            for model in self.models {
                let key = match insert_joined_model_in_tx::<_, M>(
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
                    Outcome::Ok((_, None)) => continue,
                    Outcome::Ok((_, Some(identity))) => identity.child,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                };
                if key.len() != pk_cols.len() || key.iter().any(Value::is_null) {
                    return Outcome::Err(sqlmodel_core::Error::Custom(
                        "joined-table inheritance bulk insert returning requires non-null primary key values"
                            .into(),
                    ));
                }
                // Capture each input's complete post-image before the next
                // input can upsert that identity. MySQL uses a current read.
                match read_joined_rows::<_, M>(executor, cx, dialect, std::slice::from_ref(&key))
                    .await
                {
                    Outcome::Ok(mut found) => rows.append(&mut found),
                    failure => return failure,
                }
            }
            return Outcome::Ok(rows);
        }

        if dialect == Dialect::Mysql {
            let plans = match self
                .models
                .iter()
                .map(|model| MysqlReturningPlan::plan(model, self.on_conflict.as_ref()))
                .collect::<Result<Vec<_>, _>>()
            {
                Ok(plans) => plans,
                Err(error) => return Outcome::Err(error),
            };
            return run_mysql_insert_returning::<_, M>(
                cx,
                executor,
                plans,
                self.on_conflict.as_ref(),
            )
            .await;
        }
        if requires_native_subtype_upsert::<M>(dialect, self.on_conflict.as_ref())
            && let Some(conflict) = self.on_conflict.as_ref()
        {
            let plans = match self
                .models
                .iter()
                .map(|model| NativeSubtypeUpsert::plan(model, dialect, conflict))
                .collect::<Result<Vec<_>, _>>()
            {
                Ok(plans) => plans,
                Err(error) => return Outcome::Err(error),
            };
            return run_native_subtype_upsert_returning::<_, M>(cx, executor, dialect, plans).await;
        }

        if let Err(error) = validate_upsert_columns::<M>(self.on_conflict.as_ref()) {
            return Outcome::Err(error);
        }
        let batches = match self.try_build_batches_with_dialect(dialect) {
            Ok(batches) => batches,
            Err(error) => return Outcome::Err(error),
        };
        query_insert_returning_batches(cx, executor, &batches).await
    }

    /// Execute the bulk INSERT with RETURNING and get the inserted rows.
    ///
    /// Multiple statements use one transaction, with the same rollback and
    /// active-transaction requirements as [`Self::execute`]. Returned rows
    /// are published to the caller only after that transaction commits.
    /// MySQL re-reads successful rows in input order inside the same transaction.
    /// DO UPDATE locks the complete requested primary key or declared UNIQUE
    /// constraint and preserves the surviving row's primary key; other unique
    /// collisions fail. Composite conflict targets may use any column order.
    /// Its update columns must be writable non-key columns. Returned images
    /// are captured before a later input can update that same row again.
    /// Joined DO NOTHING skips duplicate parent keys.
    /// Native subtype DO UPDATE returns each input's verified post-image in
    /// input order. A sibling conflict or invalid trigger result rolls back
    /// the entire owned transaction instead of silently omitting that input.
    pub async fn execute_returning<C: Connection>(
        mut self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        self.returning = true;
        if self.models.is_empty() {
            return Outcome::Ok(Vec::new());
        }
        let dialect = conn.dialect();
        if let Err(error) = self
            .conflict_expressions
            .validate_mode::<M>(dialect, self.on_conflict.as_ref())
        {
            return Outcome::Err(error);
        }
        if is_joined_inheritance_child::<M>() {
            if let Err(error) = joined_parent_meta::<M>() {
                return Outcome::Err(error);
            }
            if M::PRIMARY_KEY.is_empty() {
                return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined-table inheritance returning requires a primary key".into(),
                ));
            }
            let start = if dialect == Dialect::Mysql {
                conn.begin_with(cx, sqlmodel_core::IsolationLevel::RepeatableRead)
                    .await
            } else {
                conn.begin(cx).await
            };
            let tx = match start {
                Outcome::Ok(tx) => tx,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let result = self
                .execute_returning_in_transaction(cx, &tx, dialect)
                .await;
            return finish_dml_transaction(tx, cx, result).await;
        }
        if dialect == Dialect::Mysql {
            return mysql_insert_returning(cx, conn, self.models, self.on_conflict.as_ref()).await;
        }
        if requires_native_subtype_upsert::<M>(dialect, self.on_conflict.as_ref())
            && let Some(conflict) = self.on_conflict.as_ref()
        {
            return native_subtype_upsert_returning(cx, conn, self.models, conflict).await;
        }

        if let Err(error) = validate_upsert_columns::<M>(self.on_conflict.as_ref()) {
            return Outcome::Err(error);
        }
        let batches = match self.try_build_batches_with_dialect(dialect) {
            Ok(batches) => batches,
            Err(error) => return Outcome::Err(error),
        };
        if batches.is_empty() {
            return Outcome::Ok(Vec::new());
        }

        if let [(sql, params)] = batches.as_slice() {
            return conn.query(cx, sql, params).await;
        }

        let tx = match conn.begin(cx).await {
            Outcome::Ok(tx) => tx,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        let result = query_insert_returning_batches(cx, &tx, &batches).await;
        finish_dml_transaction(tx, cx, result).await
    }
}

async fn query_insert_returning_batches<E: DmlExecutor>(
    cx: &Cx,
    executor: &E,
    batches: &[(String, Vec<Value>)],
) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
    let mut all_rows = Vec::new();
    for (sql, params) in batches {
        match executor.query_dml(cx, sql, params).await {
            Outcome::Ok(mut rows) => all_rows.append(&mut rows),
            failure => return failure,
        }
    }
    Outcome::Ok(all_rows)
}

/// A column assignment for explicit UPDATE SET operations.
#[derive(Debug, Clone)]
pub struct SetClause {
    column: String,
    expression: Expr,
}

fn assignment_literal(expression: &Expr) -> Option<&Value> {
    match expression {
        Expr::Literal(value) => Some(value),
        Expr::Paren(inner) => assignment_literal(inner),
        _ => None,
    }
}

/// Preflight embedded typed queries before rendering or acquiring row locks.
/// A joined assignment also has to reference the receiving physical table.
/// DEFAULT is syntax only for a complete UPDATE assignment.
#[allow(clippy::result_large_err)]
pub(crate) fn validate_expression(
    expression: &Expr,
    dialect: Dialect,
    joined_table: Option<(&str, &[FieldInfo])>,
    whole_assignment: bool,
) -> sqlmodel_core::Result<()> {
    let invalid = |message: &str| sqlmodel_core::Error::Custom(message.to_string());
    let mut visit =
        |expression: &Expr| validate_expression(expression, dialect, joined_table, false);
    let column = |qualifier: Option<(&str, bool)>, name: &str| {
        let Some((table, fields)) = joined_table else {
            return Ok(());
        };
        let correct_table = qualifier.is_none_or(|(qualifier, physical)| {
            let qualifier = if physical {
                dialect.quote_table(qualifier)
            } else {
                dialect.quote_identifier(qualifier)
            };
            qualifier == dialect.quote_table(table)
        });
        if !correct_table
            || !fields
                .iter()
                .any(|field| field.column_name == name && !field.computed)
        {
            return Err(sqlmodel_core::Error::Custom(format!(
                "joined UPDATE expression must reference only stored columns of {table}; invalid reference to {name}"
            )));
        }
        Ok(())
    };
    match expression {
        Expr::Literal(Value::Default) => {
            if !whole_assignment {
                return Err(invalid("DEFAULT must be the complete UPDATE assignment"));
            }
            if dialect == Dialect::Sqlite {
                return Err(invalid(
                    "SQLite does not support UPDATE SET DEFAULT; supply an explicit value or expression",
                ));
            }
            Ok(())
        }
        Expr::Literal(_) => Ok(()),
        Expr::Column { table, name } => column(table.as_deref().map(|table| (table, false)), name),
        Expr::TableColumn { table, name } => column(Some((table, true)), name),
        Expr::Paren(inner) => validate_expression(inner, dialect, joined_table, whole_assignment),
        Expr::Binary { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
            visit(left)?;
            visit(right)
        }
        Expr::Unary { expr, .. }
        | Expr::IsNull { expr, .. }
        | Expr::Cast { expr, .. }
        | Expr::Like { expr, .. }
        | Expr::JsonExtract { expr, .. }
        | Expr::JsonExtractText { expr, .. }
        | Expr::JsonExtractPath { expr, .. }
        | Expr::JsonExtractPathText { expr, .. }
        | Expr::JsonHasKey { expr, .. }
        | Expr::JsonHasAnyKey { expr, .. }
        | Expr::JsonHasAllKeys { expr, .. }
        | Expr::JsonArrayLength { expr }
        | Expr::JsonTypeof { expr } => visit(expr),
        Expr::Aggregate(aggregate) => aggregate.operands().try_for_each(visit),
        Expr::Tuple(fields) => {
            // Expr is public, so a caller can bypass the tuple constructor.
            // Validate children before asking for their (infallible) arities.
            if fields.len() < 2 {
                return Err(invalid("row values require at least two fields"));
            }
            for field in fields {
                visit(field)?;
                if field.value_arity().is_some_and(|width| width != 1) {
                    return Err(invalid(
                        "row values must contain scalar fields, not nested tuples",
                    ));
                }
            }
            Ok(())
        }
        Expr::Function { args, .. } => args.iter().try_for_each(visit),
        Expr::Case {
            when_clauses,
            else_clause,
        } => {
            for (condition, result) in when_clauses {
                visit(condition)?;
                visit(result)?;
            }
            if let Some(otherwise) = else_clause {
                visit(otherwise)?;
            }
            Ok(())
        }
        Expr::In { expr, values, .. } => {
            visit(expr)?;
            values.iter().try_for_each(visit)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            visit(expr)?;
            visit(low)?;
            visit(high)
        }
        Expr::JsonContains { expr, other } | Expr::JsonContainedBy { expr, other } => {
            visit(expr)?;
            visit(other)
        }
        Expr::JsonSet {
            expr, path, value, parse_value, ..
        } => {
            crate::expr::validate_json_mutation_path(path).map_err(invalid)?;
            visit(expr)?;
            visit(value)?;
            if *parse_value && match assignment_literal(value) {
                Some(Value::Float(value)) => !value.is_finite(),
                Some(Value::Double(value)) => !value.is_finite(),
                _ => false,
            } {
                return Err(invalid("parsed JSON mutation values require finite numeric literals"));
            }
            if expr.value_arity().is_some_and(|width| width != 1)
                || value.value_arity().is_some_and(|width| width != 1)
            {
                return Err(invalid("JSON mutation requires a scalar document and replacement value"));
            }
            Ok(())
        }
        Expr::JsonRemove { expr, path } => {
            crate::expr::validate_json_mutation_path(path).map_err(invalid)?;
            visit(expr)?;
            if expr.value_arity().is_some_and(|width| width != 1) {
                return Err(invalid("JSON mutation requires a scalar document"));
            }
            Ok(())
        }
        Expr::Window {
            function,
            partition_by,
            order_by,
            ..
        } if joined_table.is_none() => {
            visit(function)?;
            partition_by.iter().try_for_each(visit)?;
            order_by.iter().try_for_each(|order| visit(&order.expr))
        }
        Expr::InQuery { expr, subquery, .. } if joined_table.is_none() => {
            visit(expr)?;
            subquery.validate_for_query(dialect)
        }
        Expr::InModelSelect { expr, subquery, .. } if joined_table.is_none() => {
            visit(expr)?;
            subquery.validate_for_query(dialect)
        }
        Expr::InSet { expr, subquery, .. } if joined_table.is_none() => {
            visit(expr)?;
            let width = expr.value_arity().ok_or_else(|| {
                invalid("IN requires a left operand of known width; use a column or tuple")
            })?;
            subquery.prepare(dialect, Some(width)).map(|_| ())
        }
        Expr::SetScalar(subquery) if joined_table.is_none() => {
            subquery.prepare(dialect, Some(1)).map(|_| ())
        }
        Expr::SetExists { subquery, .. } if joined_table.is_none() => {
            subquery.prepare(dialect, None).map(|_| ())
        }
        Expr::ExistsQuery { subquery, .. } if joined_table.is_none() => {
            subquery.validate_for_query(dialect)
        }
        Expr::ModelScalar(subquery) | Expr::EagerExists { subquery, .. }
            if joined_table.is_none() =>
        {
            subquery.validate_for_query(dialect)
        }
        Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::ExistsQuery { .. }
        | Expr::ModelScalar(_)
        | Expr::EagerExists { .. }
        | Expr::InQuery { .. }
        | Expr::InModelSelect { .. }
        | Expr::InSet { .. }
        | Expr::SetScalar(_)
        | Expr::SetExists { .. }
        | Expr::Raw(_)
        | Expr::Placeholder(_)
        | Expr::CountStar
        | Expr::Window { .. } => {
            if joined_table.is_some() {
                Err(invalid(
                    "joined UPDATE expressions cannot contain raw SQL, placeholders, subqueries or windows; use expressions over the receiving table's columns",
                ))
            } else {
                Ok(())
            }
        }
    }
}

#[allow(clippy::result_large_err)]
fn build_set_clauses(
    dialect: Dialect,
    assignments: &[SetClause],
) -> sqlmodel_core::Result<(String, Vec<Value>)> {
    let mut params = Vec::new();
    let mut clauses = Vec::with_capacity(assignments.len());
    for set in assignments {
        validate_expression(&set.expression, dialect, None, true)?;
        let parameter_start = params.len();
        let value = if matches!(assignment_literal(&set.expression), Some(Value::Default)) {
            "DEFAULT".to_string()
        } else {
            set.expression.build_with_dialect(dialect, &mut params, 0)
        };
        // Deferred subqueries own their parameters outside this expression's
        // visible tree. DEFAULT is syntax only, never a value to bind there.
        if params[parameter_start..]
            .iter()
            .any(|value| matches!(value, Value::Default))
        {
            return Err(sqlmodel_core::Error::Custom(
                "DEFAULT must be the complete UPDATE assignment".to_string(),
            ));
        }
        clauses.push(format!(
            "{} = {value}",
            dialect.quote_identifier(&set.column),
        ));
    }
    Ok((clauses.join(", "), params))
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
                Some(set) => match assignment_literal(&set.expression) {
                    Some(Value::Null | Value::Default) | None => {
                        Err(sqlmodel_core::Error::Custom(format!(
                            "MySQL UPDATE RETURNING requires an explicit non-null literal for primary key {column}; expression-generated keys cannot be read back safely"
                        )))
                    }
                    Some(value) => Ok(Some(value.clone())),
                },
                None => Ok(None),
            }
        })
        .collect()
}

/// Mutate exactly the identities captured by the locking read, without
/// reevaluating a potentially volatile or concurrently changing predicate.
async fn mysql_update_returning_rows<Tx: DmlExecutor, M: Model>(
    tx: &Tx,
    cx: &Cx,
    keys: &[Vec<Value>],
    assignments: &[SetClause],
    key_updates: &[Option<Value>],
) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
    let dialect = Dialect::Mysql;
    let (set_sql, set_params) = match build_set_clauses(dialect, assignments) {
        Ok(sets) => sets,
        Err(error) => return Outcome::Err(error),
    };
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
            let existing = match tx.query_dml(cx, &sql, &params).await {
                Outcome::Ok(rows) => match returning_keys::<M>(&rows) {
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
        match tx.execute_dml(cx, &sql, &params).await {
            // MySQL reports zero changed rows for a no-op update; its matched
            // row must still be returned.
            Outcome::Ok(_) => {}
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        }
        let (sql, params) = mysql_returning_readback::<M>(&new_keys, true);
        match tx.query_dml(cx, &sql, &params).await {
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
    tables: [(&'static str, JoinedSetPairs); 2],
    dialect: Dialect,
}

/// A complete explicit joined UPDATE, independent of transaction ownership.
/// Plan both physical tables before executing either one, then use the same
/// locked identity set for every write and its final acknowledgement.
struct JoinedExplicitUpdate {
    parent_table: &'static str,
    parent_sets: Vec<SetClause>,
    child_sets: Vec<SetClause>,
    filter: Option<Where>,
    dialect: Dialect,
}

/// Preflight once, then run the same RETURNING operation with either an
/// application-owned transaction or the builder's own transaction.
enum ReturningUpdate {
    Empty,
    Native {
        sql: String,
        params: Vec<Value>,
    },
    JoinedExplicit(JoinedExplicitUpdate),
    JoinedModel(JoinedModelUpdate),
    Mysql {
        select: String,
        params: Vec<Value>,
        assignments: Vec<SetClause>,
        key_updates: Vec<Option<Value>>,
    },
}

impl ReturningUpdate {
    async fn apply<E: DmlExecutor, M: Model>(
        &self,
        cx: &Cx,
        executor: &E,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        match self {
            Self::Empty => Outcome::Ok(Vec::new()),
            Self::Native { sql, params } => executor.query_dml(cx, sql, params).await,
            Self::JoinedExplicit(update) => match update.apply::<_, M>(cx, executor).await {
                Outcome::Ok((_, keys)) => {
                    read_joined_rows::<_, M>(executor, cx, update.dialect, &keys.child).await
                }
                Outcome::Err(error) => Outcome::Err(error),
                Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
                Outcome::Panicked(info) => Outcome::Panicked(info),
            },
            Self::JoinedModel(update) => match update.apply::<_, M>(cx, executor).await {
                Outcome::Ok(Some((_, key))) => {
                    read_joined_rows::<_, M>(
                        executor,
                        cx,
                        update.dialect,
                        std::slice::from_ref(&key),
                    )
                    .await
                }
                Outcome::Ok(None) => Outcome::Ok(Vec::new()),
                Outcome::Err(error) => Outcome::Err(error),
                Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
                Outcome::Panicked(info) => Outcome::Panicked(info),
            },
            Self::Mysql {
                select,
                params,
                assignments,
                key_updates,
            } => {
                let keys = match executor.query_dml(cx, select, params).await {
                    Outcome::Ok(rows) => match returning_keys::<M>(&rows) {
                        Ok(keys) => keys,
                        Err(error) => return Outcome::Err(error),
                    },
                    failure => return failure,
                };
                if keys.is_empty() {
                    return Outcome::Ok(Vec::new());
                }
                mysql_update_returning_rows::<_, M>(executor, cx, &keys, assignments, key_updates)
                    .await
            }
        }
    }
}

impl JoinedExplicitUpdate {
    async fn apply<E: DmlExecutor, M: Model>(
        &self,
        cx: &Cx,
        executor: &E,
    ) -> Outcome<(u64, JoinedKeys), sqlmodel_core::Error> {
        let keys = match select_joined_pk_values_in_tx::<_, M>(
            executor,
            cx,
            self.dialect,
            self.filter.as_ref(),
        )
        .await
        {
            Outcome::Ok(keys) => keys,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        let count = match write_joined_rows::<_, M>(
            executor,
            cx,
            self.dialect,
            &keys,
            [
                (self.parent_table, JoinedWrite::Update(&self.parent_sets)),
                (M::TABLE_NAME, JoinedWrite::Update(&self.child_sets)),
            ],
        )
        .await
        {
            Outcome::Ok(count) => count,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        verify_joined_identities::<_, M>(executor, cx, self.dialect, &keys.child)
            .await
            .map(|()| (count, keys))
    }
}

impl JoinedModelUpdate {
    fn is_empty(&self) -> bool {
        self.tables.iter().all(|(_, sets)| sets.is_empty())
    }

    /// None means that no fields were writable or the requested child did
    /// not exist. A matching but unchanged MySQL row can yield Some(0).
    async fn apply<E: DmlExecutor, M: Model>(
        &self,
        cx: &Cx,
        executor: &E,
    ) -> Outcome<Option<(u64, Vec<Value>)>, sqlmodel_core::Error> {
        if self.is_empty() {
            return Outcome::Ok(None);
        }
        let keys = match executor
            .query_one_dml(cx, &self.target.0, &self.target.1)
            .await
        {
            Outcome::Ok(Some(row)) => match extract_joined_keys(vec![row], M::PRIMARY_KEY.len()) {
                Ok(keys) => keys,
                Err(error) => return Outcome::Err(error),
            },
            Outcome::Ok(None) => return Outcome::Ok(None),
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        };
        match verify_joined_mutation_scope::<_, M>(executor, cx, self.dialect, &keys).await {
            Outcome::Ok(()) => {}
            failure => return failure.map(|()| None),
        }
        let mut total = 0_u64;
        for ((table, sets), key) in self.tables.iter().zip([&keys.parent[0], &keys.child[0]]) {
            let (sql, params) =
                match build_update_sql_for_table(self.dialect, table, M::PRIMARY_KEY, key, sets) {
                    Ok(statement) => statement,
                    Err(error) => return Outcome::Err(error),
                };
            if sql.is_empty() {
                continue;
            }
            match executor.execute_dml(cx, &sql, &params).await {
                Outcome::Ok(count)
                    if count == 1 || (self.dialect == Dialect::Mysql && count == 0) =>
                {
                    total = total.saturating_add(count);
                }
                Outcome::Ok(_) => return Outcome::Err(sqlmodel_core::Error::Custom(
                    "joined UPDATE could not identify every selected row; a trigger may have suppressed a write or removed a row".into(),
                )),
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }
        let key = keys.child[0].clone();
        let filter = joined_identity_filter::<M>(self.dialect, key.clone(), None);
        let (sql, params) = match build_joined_pk_select_sql::<M>(self.dialect, Some(&filter), 0) {
            Ok(statement) => statement,
            Err(error) => return Outcome::Err(error),
        };
        match executor.query_one_dml(cx, &sql, &params).await {
            Outcome::Ok(Some(_)) => Outcome::Ok(Some((total, key))),
            Outcome::Ok(None) => Outcome::Err(sqlmodel_core::Error::Custom(
                "joined UPDATE could not identify every selected row; a trigger may have changed its primary key or removed a joined row".into(),
            )),
            Outcome::Err(error) => Outcome::Err(error),
            Outcome::Cancelled(reason) => Outcome::Cancelled(reason),
            Outcome::Panicked(info) => Outcome::Panicked(info),
        }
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
    /// `Value::Default` renders the database DEFAULT keyword on PostgreSQL and
    /// MySQL; SQLite rejects it before execution because its UPDATE syntax has
    /// no DEFAULT assignment.
    pub fn set<V: Into<Value>>(mut self, column: &str, value: V) -> Self {
        self.explicit_sets.push(SetClause {
            column: column.to_string(),
            expression: Expr::lit(value.into()),
        });
        self
    }

    /// Assign a SQL expression, evaluated by the database for each matching row.
    ///
    /// Use this for atomic increments, column copies, CASE expressions, and
    /// database functions without reading and replacing values in application
    /// code. Expression parameters precede the WHERE parameters. Like [`Self::set`],
    /// explicit assignments override model values and retain their call order.
    /// MySQL evaluates assignments from left to right; PostgreSQL and SQLite
    /// evaluate them against the original row.
    ///
    /// For joined-table inheritance, use an empty builder and reference only
    /// stored columns of the table receiving that assignment. Cross-table
    /// references and opaque SQL/subqueries are rejected before mutation.
    /// MySQL `execute_returning` requires literal primary-key assignments so
    /// it can identify every updated row; other columns accept expressions.
    ///
    /// ```ignore
    /// UpdateBuilder::<Account>::empty()
    ///     .set_expr("balance", Expr::col("balance").add(25))
    ///     .filter(Expr::col("id").eq(7))
    ///     .execute(cx, &conn)
    ///     .await?;
    /// ```
    pub fn set_expr(mut self, column: &str, expression: Expr) -> Self {
        self.explicit_sets.push(SetClause {
            column: column.to_string(),
            expression,
        });
        self
    }

    /// Only update specific fields from the model.
    pub fn set_only(mut self, fields: &[&'static str]) -> Self {
        self.set_fields = Some(fields.to_vec());
        self
    }

    /// Add a WHERE condition. For an instance this further restricts its primary-key match.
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
    fn assignments(&self, dialect: Dialect) -> Vec<SetClause> {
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
                    if self.explicit_sets.iter().any(|set| {
                        if dialect != Dialect::Postgres {
                            set.column.eq_ignore_ascii_case(name)
                        } else {
                            set.column == *name
                        }
                    }) {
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
                    expression: Expr::lit(value.clone()),
                });
            }
        }
        assignments
    }

    /// Build the UPDATE SQL and parameters with specific dialect.
    ///
    /// # Panics
    ///
    /// Panics for a DEFAULT assignment on SQLite or DEFAULT nested inside an
    /// expression. Execution methods report these as errors before SQL.
    pub fn build_with_dialect(&self, dialect: Dialect) -> (String, Vec<Value>) {
        self.try_build_with_dialect(dialect)
            .expect("invalid UPDATE assignment")
    }

    /// Build an UPDATE and report invalid assignments or nested queries before SQL.
    #[allow(clippy::result_large_err)]
    pub fn try_build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        self.validate_generated_assignments(dialect)?;
        let assignments = self.assignments(dialect);
        let (set_clauses, mut params) = build_set_clauses(dialect, &assignments)?;

        if set_clauses.is_empty() {
            // Nothing to update - return empty SQL
            return Ok((String::new(), Vec::new()));
        }

        let mut sql = format!(
            "UPDATE {} SET {}",
            dialect.quote_table(M::TABLE_NAME),
            set_clauses
        );

        // Keep the instance key and subtype alongside the caller's filter.
        let (where_sql, where_params) = dml_where_fragment::<M>(
            dialect,
            self.where_clause.as_ref(),
            self.model,
            params.len(),
        )?;
        if !where_sql.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&where_sql);
            params.extend(where_params);
        }

        // Add RETURNING clause if requested
        if self.returning {
            sql.push_str(" RETURNING *");
        }

        Ok((sql, params))
    }

    #[allow(clippy::result_large_err)]
    fn validate_generated_assignments(&self, dialect: Dialect) -> sqlmodel_core::Result<()> {
        sqlmodel_core::validate_model_generated_columns::<M>()?;
        for set in &self.explicit_sets {
            if M::fields().iter().any(|field| {
                field.generated.is_some()
                    && if dialect == Dialect::Postgres {
                        field.column_name == set.column
                    } else {
                        field.column_name.eq_ignore_ascii_case(&set.column)
                    }
            }) {
                return Err(sqlmodel_core::Error::Custom(format!(
                    "cannot assign database-generated column '{}'",
                    set.column
                )));
            }
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn build_joined_explicit_update(
        &self,
        dialect: Dialect,
    ) -> Result<JoinedExplicitUpdate, sqlmodel_core::Error> {
        self.validate_generated_assignments(dialect)?;
        if self.explicit_sets.is_empty() {
            return Err(sqlmodel_core::Error::Custom(
                "joined-table inheritance explicit update requires at least one SET clause"
                    .to_string(),
            ));
        }
        if let Some(filter) = &self.where_clause {
            filter.expression().validate_for_query(dialect)?;
        }
        let (parent_table, parent_fields) = joined_parent_meta::<M>()?;
        let (parent_sets, child_sets) = split_explicit_joined_sets::<M>(
            dialect,
            &self.explicit_sets,
            parent_table,
            parent_fields,
        )?;
        Ok(JoinedExplicitUpdate {
            parent_table,
            parent_sets,
            child_sets,
            filter: self.where_clause.clone(),
            dialect,
        })
    }

    #[allow(clippy::result_large_err)]
    fn build_joined_model_update(
        &self,
        dialect: Dialect,
    ) -> Result<JoinedModelUpdate, sqlmodel_core::Error> {
        self.validate_generated_assignments(dialect)?;
        if !self.explicit_sets.is_empty() {
            return Err(sqlmodel_core::Error::Custom(
                "joined-table inheritance update with a model supports model-based updates only; use UpdateBuilder::empty().set(...).filter(...) for explicit assignments"
                    .to_string(),
            ));
        }
        let model = self.model.ok_or_else(|| {
            sqlmodel_core::Error::Custom(
                "transactional joined-table update requires a model instance".to_string(),
            )
        })?;
        let (parent_table, parent_fields) = joined_parent_meta::<M>()?;
        let (parent_row, pk_vals) = joined_write_input(model, false)?;
        let pk_cols = M::PRIMARY_KEY;
        let filter = joined_mutation_filter::<M>(
            dialect,
            parent_table,
            &parent_row,
            pk_vals.clone(),
            self.where_clause.clone(),
        );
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

        let tables = [(parent_table, parent_sets), (M::TABLE_NAME, child_sets)];
        for (table, sets) in &tables {
            // Validate every assignment before beginning the transaction.
            build_update_sql_for_table(dialect, table, pk_cols, &pk_vals, sets)?;
        }
        Ok(JoinedModelUpdate {
            target: build_joined_pk_select_sql::<M>(dialect, Some(&filter), 0)?,
            tables,
            dialect,
        })
    }

    /// Execute an update inside a transaction owned by the caller.
    ///
    /// Normal models support the same filters and assignments as the builder.
    /// Joined-table models support both model-based and explicit WHERE/SET
    /// updates, including SQL expressions. Their complete matching identities
    /// are locked once and writable columns are routed to the parent and child
    /// tables. The final identity check includes trigger effects.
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
            if self.model.is_none() {
                return match self.build_joined_explicit_update(dialect) {
                    Ok(update) => update
                        .apply::<_, M>(cx, executor)
                        .await
                        .map(|(count, _)| count),
                    Err(error) => Outcome::Err(error),
                };
            }
            return match self.build_joined_model_update(dialect) {
                Ok(update) => update
                    .apply::<_, M>(cx, executor)
                    .await
                    .map(|result| result.map_or(0, |(count, _)| count)),
                Err(error) => Outcome::Err(error),
            };
        }
        let (sql, params) = match self.try_build_with_dialect(dialect) {
            Ok(statement) => statement,
            Err(error) => return Outcome::Err(error),
        };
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
                let dialect = conn.dialect();
                let update = match self.build_joined_explicit_update(dialect) {
                    Ok(update) => update,
                    Err(error) => return Outcome::Err(error),
                };
                let tx = match conn.begin(cx).await {
                    Outcome::Ok(t) => t,
                    Outcome::Err(e) => return Outcome::Err(e),
                    Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                    Outcome::Panicked(p) => return Outcome::Panicked(p),
                };
                let result = update.apply::<_, M>(cx, &tx).await.map(|(count, _)| count);
                return finish_dml_transaction(tx, cx, result).await;
            }

            let dialect = conn.dialect();
            let update = match self.build_joined_model_update(dialect) {
                Ok(update) => update,
                Err(error) => return Outcome::Err(error),
            };
            if update.is_empty() {
                return Outcome::Ok(0);
            }
            let tx = match conn.begin(cx).await {
                Outcome::Ok(tx) => tx,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            };
            let result = update
                .apply::<_, M>(cx, &tx)
                .await
                .map(|result| result.map_or(0, |(count, _)| count));
            finish_dml_transaction(tx, cx, result).await
        } else {
            let (sql, params) = match self.try_build_with_dialect(conn.dialect()) {
                Ok(statement) => statement,
                Err(error) => return Outcome::Err(error),
            };
            if sql.is_empty() {
                return Outcome::Ok(0);
            }
            conn.execute(cx, &sql, &params).await
        }
    }

    #[allow(clippy::result_large_err)]
    fn plan_returning(mut self, dialect: Dialect) -> Result<ReturningUpdate, sqlmodel_core::Error> {
        self.validate_generated_assignments(dialect)?;
        if is_joined_inheritance_child::<M>() {
            if self.model.is_none() {
                return self
                    .build_joined_explicit_update(dialect)
                    .map(ReturningUpdate::JoinedExplicit);
            }
            let update = self.build_joined_model_update(dialect)?;
            return Ok(if update.is_empty() {
                ReturningUpdate::Empty
            } else {
                ReturningUpdate::JoinedModel(update)
            });
        }
        if dialect == Dialect::Mysql {
            let assignments = self.assignments(dialect);
            if assignments.is_empty() {
                return Ok(ReturningUpdate::Empty);
            }
            // Reserve every SET binding before any target lookup or write.
            // This also rejects nested DEFAULTs and unresolvable key moves.
            let (_, set_params) = build_set_clauses(dialect, &assignments)?;
            keys_per_statement(dialect, M::PRIMARY_KEY.len(), set_params.len())?;
            let (select, params) =
                mysql_returning_target::<M>(self.where_clause.as_ref(), self.model, false)?;
            let key_updates = mysql_returning_key_updates::<M>(&assignments)?;
            return Ok(ReturningUpdate::Mysql {
                select,
                params,
                assignments,
                key_updates,
            });
        }
        self.returning = true;
        let (sql, params) = self.try_build_with_dialect(dialect)?;
        Ok(if sql.is_empty() {
            ReturningUpdate::Empty
        } else {
            ReturningUpdate::Native { sql, params }
        })
    }

    /// Update matching rows and return them inside the caller's active transaction.
    ///
    /// Ordinary PostgreSQL and SQLite models use native RETURNING semantics.
    /// Joined models support both model-based and explicit WHERE/SET updates,
    /// including expressions and `set_only`; their complete parent/child rows
    /// are read back after all writes and identity checks. Empty scopes and
    /// model updates without writable fields return an empty vector.
    ///
    /// MySQL locks the complete matching identities once and returns current
    /// rows after updating those identities. Literal primary-key assignments
    /// are supported for ordinary models; expression-generated keys are
    /// rejected before SQL. Use REPEATABLE READ or SERIALIZABLE on MySQL so
    /// locking reads also protect absent destination keys and joined aliases.
    ///
    /// The executor must refer to an active transaction in the supplied
    /// dialect. This method never begins, commits, or rolls back a transaction.
    /// After an error or cancellation, the caller must roll back all writes,
    /// including any successful prefix of this operation, before reusing it.
    pub async fn execute_returning_in_transaction<E: DmlExecutor>(
        self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        match self.plan_returning(dialect) {
            Ok(plan) => plan.apply::<_, M>(cx, executor).await,
            Err(error) => Outcome::Err(error),
        }
    }

    /// Execute the UPDATE with RETURNING and get the updated rows.
    ///
    /// Joined-table models return both child and parent fields with their
    /// `table__column` prefixes, as in joined SELECT and INSERT RETURNING.
    /// The rows reflect the database after all writes and trigger effects,
    /// including when `set_only` selects fields from just one table. If a
    /// selected joined identity disappears, the owned transaction rolls back.
    ///
    /// MySQL emulates RETURNING in an owned repeatable-read transaction: it
    /// locks matching primary keys, updates those exact identities, and reads
    /// their current rows before committing. Literal primary-key assignments
    /// are supported, including components of a composite key. A missing key,
    /// conflicting destination, or trigger-assigned key that cannot be
    /// identified aborts the operation and rolls back its writes.
    pub async fn execute_returning<C: Connection>(
        self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        let dialect = conn.dialect();
        let plan = match self.plan_returning(dialect) {
            Ok(plan) => plan,
            Err(error) => return Outcome::Err(error),
        };
        match plan {
            ReturningUpdate::Empty => Outcome::Ok(Vec::new()),
            ReturningUpdate::Native { sql, params } => conn.query(cx, &sql, &params).await,
            plan => {
                // InnoDB's current locking reads must protect both selected
                // identities and absent destination keys or joined aliases.
                let start = if dialect == Dialect::Mysql {
                    conn.begin_with(cx, sqlmodel_core::IsolationLevel::RepeatableRead)
                        .await
                } else {
                    conn.begin(cx).await
                };
                let tx = match start {
                    Outcome::Ok(tx) => tx,
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                };
                let result = plan.apply::<_, M>(cx, &tx).await;
                finish_dml_transaction(tx, cx, result).await
            }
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

/// A locking read must protect the complete selection until its deletion.
/// InnoDB also needs gap locks to exclude new aliases of joined parents.
async fn begin_delete_transaction<'conn, C: Connection>(
    cx: &Cx,
    conn: &'conn C,
) -> Outcome<C::Tx<'conn>, sqlmodel_core::Error> {
    if conn.dialect() == Dialect::Mysql {
        conn.begin_with(cx, sqlmodel_core::IsolationLevel::RepeatableRead)
            .await
    } else {
        conn.begin(cx).await
    }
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
    /// This always requires a matching primary key, including when filters are added.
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
        self.try_build_with_dialect(dialect)
            .expect("invalid DELETE predicate")
    }

    /// Build a DELETE and report invalid embedded queries before SQL.
    #[allow(clippy::result_large_err)]
    pub fn try_build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let mut sql = format!("DELETE FROM {}", dialect.quote_table(M::TABLE_NAME));
        let mut params = Vec::new();
        // A filter never widens the instance identity or the selected subtype.
        let (where_sql, where_params) =
            dml_where_fragment::<M>(dialect, self.where_clause.as_ref(), self.model, 0)?;
        if !where_sql.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&where_sql);
            params = where_params;
        }

        // Add RETURNING clause if requested
        if self.returning {
            sql.push_str(" RETURNING *");
        }

        Ok((sql, params))
    }

    async fn select_joined_keys<Tx: DmlExecutor>(
        &self,
        tx: &Tx,
        cx: &Cx,
        dialect: Dialect,
        parent_table: &'static str,
    ) -> Outcome<JoinedKeys, sqlmodel_core::Error> {
        // A parent can outlive a child, or belong to another subtype. Even a
        // supplied model ID must still exist in this child table.
        let filter = if let Some(model) = self.model {
            let (parent, key) = match joined_write_input(model, false) {
                Ok(input) => input,
                Err(error) => return Outcome::Err(error),
            };
            Some(joined_mutation_filter::<M>(
                dialect,
                parent_table,
                &parent,
                key,
                self.where_clause.clone(),
            ))
        } else {
            self.where_clause.clone()
        };
        select_joined_pk_values_in_tx::<_, M>(tx, cx, dialect, filter.as_ref()).await
    }

    async fn delete_joined<E: DmlExecutor>(
        &self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
        parent_table: &'static str,
        return_rows: bool,
    ) -> Outcome<(u64, Vec<Row>), sqlmodel_core::Error> {
        let keys = match self
            .select_joined_keys(executor, cx, dialect, parent_table)
            .await
        {
            Outcome::Ok(keys) => keys,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        let rows = if return_rows {
            match read_joined_rows::<_, M>(executor, cx, dialect, &keys.child).await {
                Outcome::Ok(rows) => rows,
                Outcome::Err(error) => return Outcome::Err(error),
                Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                Outcome::Panicked(info) => return Outcome::Panicked(info),
            }
        } else {
            Vec::new()
        };
        let count = match write_joined_rows::<_, M>(
            executor,
            cx,
            dialect,
            &keys,
            [
                (M::TABLE_NAME, JoinedWrite::Delete),
                (parent_table, JoinedWrite::Delete),
            ],
        )
        .await
        {
            Outcome::Ok(count) => count,
            Outcome::Err(error) => return Outcome::Err(error),
            Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
            Outcome::Panicked(info) => return Outcome::Panicked(info),
        };
        // An AFTER DELETE trigger can restore an identity even when the driver
        // reports the expected count. Check both physical tables separately:
        // a joined read would hide a restored parent whose child is gone.
        let size = match keys_per_statement(dialect, M::PRIMARY_KEY.len(), 0) {
            Ok(size) => size,
            Err(error) => return Outcome::Err(error),
        };
        let lock = if dialect == Dialect::Mysql {
            " FOR UPDATE"
        } else {
            ""
        };
        for (table, identities) in [(M::TABLE_NAME, &keys.child), (parent_table, &keys.parent)] {
            let table_q = dialect.quote_table(table);
            for batch in identities.chunks(size) {
                let (predicate, params) = build_pk_in_where(dialect, M::PRIMARY_KEY, batch, 0);
                let sql = format!("SELECT 1 FROM {table_q} WHERE {predicate} LIMIT 1{lock}");
                match executor.query_one_dml(cx, &sql, &params).await {
                    Outcome::Ok(None) => {}
                    Outcome::Ok(Some(_)) => {
                        return Outcome::Err(sqlmodel_core::Error::Custom(format!(
                            "joined delete left a selected identity in {table}"
                        )));
                    }
                    Outcome::Err(error) => return Outcome::Err(error),
                    Outcome::Cancelled(reason) => return Outcome::Cancelled(reason),
                    Outcome::Panicked(info) => return Outcome::Panicked(info),
                }
            }
        }
        Outcome::Ok((count, rows))
    }

    /// Delete matching rows in the caller's active transaction. For joined
    /// inheritance, the count includes physical child and parent rows.
    /// On MySQL, joined deletes require REPEATABLE READ or SERIALIZABLE so
    /// locking reads protect the selected parents from new child aliases.
    /// Roll back the caller's transaction after an error or cancellation.
    pub async fn execute_in_transaction<E: DmlExecutor>(
        mut self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
    ) -> Outcome<u64, sqlmodel_core::Error> {
        if is_joined_inheritance_child::<M>() {
            let (parent, _) = match joined_parent_meta::<M>() {
                Ok(metadata) => metadata,
                Err(error) => return Outcome::Err(error),
            };
            return self
                .delete_joined(cx, executor, dialect, parent, false)
                .await
                .map(|(count, _)| count);
        }
        self.returning = false;
        let (sql, params) = match self.try_build_with_dialect(dialect) {
            Ok(query) => query,
            Err(error) => return Outcome::Err(error),
        };
        executor.execute_dml(cx, &sql, &params).await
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

            let tx_out = begin_delete_transaction(cx, conn).await;
            let tx = match tx_out {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            let result = self
                .delete_joined(cx, &tx, dialect, parent_table, false)
                .await
                .map(|(count, _)| count);
            finish_dml_transaction(tx, cx, result).await
        } else {
            let (sql, params) = match self.try_build_with_dialect(conn.dialect()) {
                Ok(query) => query,
                Err(error) => return Outcome::Err(error),
            };
            conn.execute(cx, &sql, &params).await
        }
    }

    /// Return the deleted rows inside the caller's active transaction. Joined
    /// children return complete parent/child preimages. MySQL emulates
    /// RETURNING by locking, snapshotting and deleting the selected identities.
    /// Use a repeatable-read or serializable transaction on MySQL. The caller
    /// owns rollback after an error or cancellation.
    pub async fn execute_returning_in_transaction<E: DmlExecutor>(
        mut self,
        cx: &Cx,
        executor: &E,
        dialect: Dialect,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        if is_joined_inheritance_child::<M>() {
            let (parent, _) = match joined_parent_meta::<M>() {
                Ok(metadata) => metadata,
                Err(error) => return Outcome::Err(error),
            };
            return self
                .delete_joined(cx, executor, dialect, parent, true)
                .await
                .map(|(_, rows)| rows);
        }
        if dialect == Dialect::Mysql {
            return match MysqlDeleteReturning::plan(&self) {
                Ok(plan) => plan.run::<_, M>(cx, executor).await,
                Err(error) => Outcome::Err(error),
            };
        }
        self.returning = true;
        let (sql, params) = match self.try_build_with_dialect(dialect) {
            Ok(query) => query,
            Err(error) => return Outcome::Err(error),
        };
        executor.query_dml(cx, &sql, &params).await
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

            let tx_out = begin_delete_transaction(cx, conn).await;
            let tx = match tx_out {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };

            let result = self
                .delete_joined(cx, &tx, dialect, parent_table, true)
                .await
                .map(|(_, rows)| rows);
            return finish_dml_transaction(tx, cx, result).await;
        }
        let dialect = conn.dialect();
        if dialect == Dialect::Mysql {
            let plan = match MysqlDeleteReturning::plan(&self) {
                Ok(plan) => plan,
                Err(error) => return Outcome::Err(error),
            };
            let tx = match begin_delete_transaction(cx, conn).await {
                Outcome::Ok(t) => t,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            };
            let result = plan.run::<_, M>(cx, &tx).await;
            return finish_dml_transaction(tx, cx, result).await;
        }
        let (sql, params) = match self.try_build_with_dialect(dialect) {
            Ok(query) => query,
            Err(error) => return Outcome::Err(error),
        };
        conn.query(cx, &sql, &params).await
    }
}

struct MysqlDeleteReturning {
    select: String,
    params: Vec<Value>,
    batch_size: usize,
}

impl MysqlDeleteReturning {
    #[allow(clippy::result_large_err)]
    fn plan<M: Model>(delete: &DeleteBuilder<'_, M>) -> Result<Self, sqlmodel_core::Error> {
        let (select, params) =
            mysql_returning_target::<M>(delete.where_clause.as_ref(), delete.model, true)?;
        let batch_size = keys_per_statement(Dialect::Mysql, M::PRIMARY_KEY.len(), 0)?;
        Ok(Self {
            select,
            params,
            batch_size,
        })
    }

    async fn run<E: DmlExecutor, M: Model>(
        self,
        cx: &Cx,
        executor: &E,
    ) -> Outcome<Vec<Row>, sqlmodel_core::Error> {
        let rows = match executor.query_dml(cx, &self.select, &self.params).await {
            Outcome::Ok(rows) => rows,
            failure => return failure,
        };
        let keys = match returning_keys::<M>(&rows) {
            Ok(keys) => keys,
            Err(error) => return Outcome::Err(error),
        };
        for batch in keys.chunks(self.batch_size) {
            let (sql, params) = build_delete_sql_for_table_pk_in(
                Dialect::Mysql,
                M::TABLE_NAME,
                M::PRIMARY_KEY,
                batch,
            );
            match executor.execute_dml(cx, &sql, &params).await {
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

    enum DmlResponse {
        Rows(Outcome<Vec<Row>, sqlmodel_core::Error>),
        Count(Outcome<u64, sqlmodel_core::Error>),
    }

    struct RecordingDml {
        calls: std::sync::Mutex<Vec<(&'static str, String, Vec<Value>)>>,
        responses: std::sync::Mutex<std::collections::VecDeque<DmlResponse>>,
    }

    impl RecordingDml {
        fn new(responses: impl IntoIterator<Item = DmlResponse>) -> Self {
            Self {
                calls: std::sync::Mutex::new(Vec::new()),
                responses: std::sync::Mutex::new(responses.into_iter().collect()),
            }
        }

        fn respond(&self, kind: &'static str, sql: &str, params: &[Value]) -> DmlResponse {
            self.calls
                .lock()
                .unwrap()
                .push((kind, sql.to_string(), params.to_vec()));
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected DML statement after the scripted outcome")
        }
    }

    impl DmlExecutor for RecordingDml {
        fn execute_dml(
            &self,
            _cx: &Cx,
            sql: &str,
            params: &[Value],
        ) -> impl Future<Output = Outcome<u64, sqlmodel_core::Error>> + Send {
            match self.respond("execute", sql, params) {
                DmlResponse::Count(result) => std::future::ready(result),
                DmlResponse::Rows(_) => panic!("expected a query, got execute: {sql}"),
            }
        }

        fn query_dml(
            &self,
            _cx: &Cx,
            sql: &str,
            params: &[Value],
        ) -> impl Future<Output = Outcome<Vec<Row>, sqlmodel_core::Error>> + Send {
            match self.respond("query", sql, params) {
                DmlResponse::Rows(result) => std::future::ready(result),
                DmlResponse::Count(_) => panic!("expected execute, got a query: {sql}"),
            }
        }

        fn query_one_dml(
            &self,
            _cx: &Cx,
            sql: &str,
            params: &[Value],
        ) -> impl Future<Output = Outcome<Option<Row>, sqlmodel_core::Error>> + Send {
            match self.respond("query_one", sql, params) {
                DmlResponse::Rows(result) => std::future::ready(result.map(|mut rows| {
                    assert!(
                        rows.len() <= 1,
                        "scripted singleton query returned multiple rows"
                    );
                    rows.pop()
                })),
                DmlResponse::Count(_) => panic!("expected execute, got a singleton query: {sql}"),
            }
        }
    }

    fn ready_dml<T>(future: impl Future<Output = T>) -> T {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        match future.as_mut().poll(&mut context) {
            std::task::Poll::Ready(result) => result,
            std::task::Poll::Pending => panic!("scripted DML unexpectedly suspended"),
        }
    }

    struct GeneratedWrite;

    impl Model for GeneratedWrite {
        const TABLE_NAME: &'static str = "generated_writes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("units", "units", SqlType::BigInt),
                FieldInfo::new("total", "total", SqlType::BigInt).generated_stored("units * 2"),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", 1_i64.into()),
                ("units", 2_i64.into()),
                ("total", (-999_i64).into()),
            ]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Err(sqlmodel_core::Error::Custom(
                "not decoded in preflight tests".into(),
            ))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![1_i64.into()]
        }
        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn generated_write_protection_rejects_every_borrowed_terminal_before_io() {
        use crate::set_ops::SetQuery;
        let cx = Cx::for_testing();
        let models = [GeneratedWrite];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let executor = RecordingDml::new([]);
            for result in [
                ready_dml(
                    UpdateBuilder::<GeneratedWrite>::empty()
                        .set("total", 9_i64)
                        .execute_in_transaction(&cx, &executor, dialect),
                )
                .map(|_| ()),
                ready_dml(
                    UpdateBuilder::<GeneratedWrite>::empty()
                        .set_expr("total", Expr::col("units").add(1_i64))
                        .execute_returning_in_transaction(&cx, &executor, dialect),
                )
                .map(|_| ()),
                ready_dml(
                    InsertBuilder::new(&models[0])
                        .on_conflict_do_update(&["total"])
                        .execute_returning_in_transaction(&cx, &executor, dialect),
                )
                .map(|_| ()),
                ready_dml(
                    InsertManyBuilder::new(&models)
                        .on_conflict_do_update(&["total"])
                        .execute_in_transaction(&cx, &executor, dialect),
                )
                .map(|_| ()),
                ready_dml(
                    InsertManyBuilder::new(&models)
                        .on_conflict_do_update(&["total"])
                        .execute_returning_in_transaction(&cx, &executor, dialect),
                )
                .map(|_| ()),
                ready_dml(
                    crate::Select::<GeneratedWrite>::new()
                        .project("total", Expr::lit(9_i64))
                        .insert_into::<GeneratedWrite>(&["total"])
                        .execute_in_transaction(&cx, &executor, dialect),
                )
                .map(|_| ()),
            ] {
                assert!(matches!(result, Outcome::Err(_)), "{dialect:?}: {result:?}");
            }
            assert!(executor.calls.lock().unwrap().is_empty());
            for (sql, params) in [
                InsertBuilder::new(&models[0])
                    .try_build_with_dialect(dialect)
                    .unwrap(),
                UpdateBuilder::new(&models[0])
                    .try_build_with_dialect(dialect)
                    .unwrap(),
            ] {
                assert!(!sql.contains("total"), "{sql}");
                assert!(!params.contains(&Value::BigInt(-999)), "{params:?}");
            }
            if dialect != Dialect::Postgres {
                assert!(
                    UpdateBuilder::<GeneratedWrite>::empty()
                        .set("TOTAL", 9_i64)
                        .try_build_with_dialect(dialect)
                        .is_err()
                );
            }
        }
    }

    #[test]
    fn joined_key_capture_retains_both_complete_physical_tuples() {
        let row = |values: Vec<Value>| {
            Row::new(
                (0..values.len()).map(|i| format!("key{i}")).collect(),
                values,
            )
        };
        let values = vec![
            Value::from("north"),
            Value::from("01"),
            Value::from("North"),
            Value::BigInt(1),
        ];
        let keys = extract_joined_keys(vec![row(values.clone())], 2).unwrap();
        assert_eq!(keys.child, [vec![Value::from("north"), Value::from("01")]]);
        assert_eq!(keys.parent, [vec![Value::from("North"), Value::BigInt(1)]]);
        assert!(extract_joined_keys(vec![row(values[..3].to_vec())], 2).is_err());
        for invalid in [Value::Null, Value::Default] {
            let mut incomplete = values.clone();
            incomplete[3] = invalid;
            assert!(extract_joined_keys(vec![row(incomplete)], 2).is_err());
        }
        let mut same_parent = values.clone();
        same_parent[0] = Value::from("NORTH");
        assert!(extract_joined_keys(vec![row(values), row(same_parent)], 2).is_err());
        let floats = [f64::INFINITY, f64::NEG_INFINITY]
            .into_iter()
            .enumerate()
            .map(|(index, value)| row(vec![Value::from(index.to_string()), Value::Double(value)]))
            .collect();
        assert!(extract_joined_keys(floats, 1).is_ok());
        let nan_parent = (0..2)
            .map(|index| row(vec![Value::Int(index), Value::Double(f64::NAN)]))
            .collect();
        assert!(extract_joined_keys(nan_parent, 1).is_err());
    }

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

    struct TestSubtype {
        id: i64,
        name: String,
        kind: Value,
    }

    impl Model for TestSubtype {
        const TABLE_NAME: &'static str = "tenant.records";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];
        const INHERITANCE: sqlmodel_core::InheritanceInfo =
            sqlmodel_core::InheritanceInfo::single_table()
                .with_discriminator_column("kind")
                .with_discriminator_value("owner's kind");

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("name", "name", SqlType::Text).unique(true),
                FieldInfo::new("managed", "managed", SqlType::Integer).skip_update(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", Value::from(self.id)),
                ("name", Value::from(self.name.clone())),
                ("managed", Value::Int(7)),
                // Like a derived child, the discriminator is not in fields().
                ("kind", self.kind.clone()),
            ]
        }

        fn from_row(_row: &Row) -> sqlmodel_core::Result<Self> {
            Err(sqlmodel_core::Error::Custom("unused decoder".into()))
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::from(self.id)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    fn subtype(id: i64, name: &str) -> TestSubtype {
        TestSubtype {
            id,
            name: name.into(),
            kind: Value::from("owner's kind"),
        }
    }

    #[test]
    fn subtype_insert_batches_keep_the_synthetic_discriminator() {
        let values = [subtype(1, "first"), subtype(2, "second")];
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = InsertManyBuilder::new(&values).build_with_dialect(dialect);
            let column = dialect.quote_identifier("kind");
            assert!(sql.contains(&format!(", {column}) VALUES")), "{sql}");
            assert_eq!(
                params,
                [
                    Value::BigInt(1),
                    Value::from("first"),
                    Value::Int(7),
                    Value::from("owner's kind"),
                    Value::BigInt(2),
                    Value::from("second"),
                    Value::Int(7),
                    Value::from("owner's kind"),
                ]
            );
        }
    }

    #[test]
    fn native_subtype_conflicts_bind_both_discriminator_checks_after_values() {
        let values = [subtype(1, "first"), subtype(2, "second")];
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            let (single, params) = InsertBuilder::new(&values[0])
                .on_conflict_do_update(&[])
                .returning()
                .build_with_dialect(dialect);
            let bind = dialect.placeholder(5);
            let guard = format!(
                " WHERE \"tenant\".\"records\".\"kind\" = {bind} AND EXCLUDED.\"kind\" = {bind} RETURNING *"
            );
            assert!(single.ends_with(&guard), "{single}");
            assert!(!single.contains("owner's kind"), "{single}");
            assert!(!single.contains("\"managed\" = EXCLUDED"), "{single}");
            assert!(single.contains("\"name\" = EXCLUDED.\"name\""), "{single}");
            assert_eq!(params.len(), 5);
            assert_eq!(params.last(), Some(&Value::from("owner's kind")));

            let (bulk, params) = InsertManyBuilder::new(&values)
                .on_conflict_target_do_update(&["name"], &["name"])
                .build_with_dialect(dialect);
            let bind = dialect.placeholder(9);
            assert!(
                bulk.ends_with(&format!(
                    " WHERE \"tenant\".\"records\".\"kind\" = {bind} AND EXCLUDED.\"kind\" = {bind}"
                )),
                "{bulk}"
            );
            assert_eq!(params.len(), 9);
            assert_eq!(params.last(), Some(&Value::from("owner's kind")));

            let batches = InsertManyBuilder::new(&values)
                .on_conflict_do_update(&[])
                .build_batches(dialect, 8);
            assert_eq!(
                batches.len(),
                2,
                "reserve one binding for each statement's guard"
            );
            assert!(batches.iter().all(|(_, params)| params.len() == 5));
        }
    }

    #[test]
    fn native_subtype_upsert_preflights_discriminator_and_writable_columns() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            let conflict = OnConflict::DoUpdate {
                columns: vec!["name".into()],
                target: vec!["name".into()],
            };
            let mut model = subtype(1, "first");
            assert!(NativeSubtypeUpsert::plan(&model, dialect, &conflict).is_ok());
            for kind in [Value::Null, Value::Default, Value::from("sibling")] {
                model.kind = kind;
                assert!(NativeSubtypeUpsert::plan(&model, dialect, &conflict).is_err());
            }
            model.kind = Value::from("owner's kind");
            for name in ["managed", "unknown"] {
                let invalid = OnConflict::DoUpdate {
                    columns: vec![name.into()],
                    target: vec![],
                };
                assert!(NativeSubtypeUpsert::plan(&model, dialect, &invalid).is_err());
            }
        }
    }

    #[test]
    fn mysql_unique_targets_require_complete_declared_keys() {
        let fields = [
            FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
            FieldInfo::new("tenant", "tenant_id", SqlType::BigInt).unique_group("uq_tenant_email"),
            FieldInfo::new("email", "email_address", SqlType::Text).unique_group("uq_tenant_email"),
            FieldInfo::new("external", "external_key", SqlType::Text).unique(true),
        ];
        let resolve = |names: &[&str]| {
            let target = names
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>();
            mysql_unique_conflict_target(&fields, &["id"], &target)
        };
        assert_eq!(resolve(&[]).unwrap(), None);
        assert_eq!(resolve(&["id"]).unwrap(), None);
        assert_eq!(
            resolve(&["external_key"]).unwrap(),
            Some(vec!["external_key"])
        );
        for target in [
            ["tenant_id", "email_address"],
            ["email_address", "tenant_id"],
        ] {
            assert_eq!(
                resolve(&target).unwrap(),
                Some(vec!["tenant_id", "email_address"])
            );
        }
        for target in [
            &["tenant_id"][..],
            &["email_address"][..],
            &["tenant", "email"][..],
            &["tenant_id", "email_address", "id"][..],
            &["tenant_id", "email_address", "tenant_id"][..],
            &["id", "ID"][..],
        ] {
            assert!(resolve(target).is_err(), "{target:?}");
        }
        let composite = ["external_key".to_owned(), "id".to_owned()];
        assert_eq!(
            mysql_unique_conflict_target(&fields, &["id", "external_key"], &composite).unwrap(),
            None
        );
    }

    #[test]
    fn mysql_unique_targets_reject_case_ambiguous_physical_metadata() {
        let fields = [
            FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
            FieldInfo::new("lower", "code", SqlType::Text).unique_group("uq_key"),
            FieldInfo::new("upper", "CODE", SqlType::Text).unique_group("uq_key"),
        ];
        let error =
            mysql_unique_conflict_target(&fields, &["id"], &["code".to_owned(), "CODE".to_owned()])
                .unwrap_err();
        assert!(error.to_string().contains("physical column"), "{error}");
    }

    #[test]
    fn mysql_unique_lookup_locks_whole_tuple_and_binds_ownership_last() {
        let row = [
            ("email_address", Value::from("a'quoted@example.test")),
            ("tenant_id", Value::BigInt(7)),
        ];
        let guard = Expr::col("kind").eq("member");
        let (sql, params) = mysql_unique_lookup(
            "billing.contacts",
            &["region", "id"],
            &["tenant_id", "email_address"],
            &row,
            Some(&guard),
        )
        .unwrap();
        assert!(
            sql.starts_with("SELECT `region`, `id` FROM `billing`.`contacts` WHERE "),
            "{sql}"
        );
        assert!(sql.contains("`tenant_id` = ?"), "{sql}");
        assert!(sql.contains("`email_address` = ?"), "{sql}");
        assert!(sql.contains("`kind` = ?"), "{sql}");
        assert!(sql.ends_with(" FOR UPDATE"), "{sql}");
        assert!(!sql.contains("quoted@example.test"), "{sql}");
        assert_eq!(
            params,
            [
                Value::BigInt(7),
                Value::from("a'quoted@example.test"),
                Value::from("member")
            ]
        );
    }

    #[test]
    fn mysql_unique_lookup_never_matches_a_partial_or_null_tuple() {
        for values in [
            [Value::BigInt(7), Value::Null],
            [Value::Null, Value::from("email")],
            [Value::BigInt(7), Value::Default],
        ] {
            let row = [("tenant", values[0].clone()), ("email", values[1].clone())];
            assert!(
                mysql_unique_lookup("contacts", &["id"], &["tenant", "email"], &row, None)
                    .is_none()
            );
        }
        assert!(
            mysql_unique_lookup(
                "contacts",
                &["id"],
                &["tenant", "email"],
                &[("tenant", Value::BigInt(7))],
                None,
            )
            .is_none()
        );
        let row = [
            ("tenant", Value::BigInt(7)),
            ("email", Value::from("email")),
        ];
        assert!(mysql_unique_lookup("contacts", &[], &["tenant", "email"], &row, None).is_none());
        assert!(mysql_unique_lookup("contacts", &["id"], &[], &row, None).is_none());
    }

    #[test]
    fn mysql_upsert_returning_validates_keys_targets_and_writable_columns() {
        let conflict = |target: &[&str], columns: &[&str]| OnConflict::DoUpdate {
            target: target.iter().map(|s| (*s).to_owned()).collect(),
            columns: columns.iter().map(|s| (*s).to_owned()).collect(),
        };
        let hero = TestHero {
            id: None,
            name: "generated".into(),
            age: 20,
        };
        assert!(MysqlReturningPlan::plan(&hero, Some(&conflict(&[], &["age"]))).is_ok());
        for invalid in [
            conflict(&["name"], &["age"]), // name is not declared UNIQUE
            conflict(&["id", "id"], &["age"]),
            conflict(&[], &["id"]),
            conflict(&[], &["missing"]),
        ] {
            assert!(MysqlReturningPlan::plan(&hero, Some(&invalid)).is_err());
        }
        let zero = TestHero {
            id: Some(0),
            ..hero
        };
        assert!(MysqlReturningPlan::plan(&zero, Some(&conflict(&[], &["age"]))).is_err());

        let stamped = TestStamped {
            id: Some(7),
            name: "updated".into(),
            created_at: 999,
        };
        assert!(MysqlReturningPlan::plan(&stamped, Some(&conflict(&[], &["created_at"]))).is_err());
        let MysqlReturningPlan::Upsert { row, columns } =
            MysqlReturningPlan::plan(&stamped, Some(&conflict(&[], &[]))).unwrap()
        else {
            panic!("expected upsert plan")
        };
        assert_eq!(columns, ["name"]);
        assert_eq!(
            row,
            [("id", Value::BigInt(7)), ("name", Value::from("updated"))]
        );
    }

    #[test]
    fn mysql_upsert_returning_keeps_explicit_null_and_default_distinct() {
        let conflict = OnConflict::DoUpdate {
            columns: vec!["note".into()],
            target: vec!["id".into()],
        };
        for note in [Value::Null, Value::Default] {
            let model = TestDefaulted {
                id: 11,
                note: note.clone(),
            };
            let MysqlReturningPlan::Upsert { row, columns } =
                MysqlReturningPlan::plan(&model, Some(&conflict)).unwrap()
            else {
                panic!("expected upsert plan")
            };
            assert_eq!(columns, ["note"]);
            assert_eq!(row, [("id", Value::BigInt(11)), ("note", note)]);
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
        for full_rows in [false, true] {
            let (sql, params) =
                mysql_returning_target::<TestHero>(Some(&filter), Some(&hero), full_rows).unwrap();
            assert!(sql.contains("WHERE (`age` > ?) AND `id` = ? ORDER BY `id` FOR UPDATE"));
            assert_eq!(params, vec![Value::Int(18), Value::BigInt(7)]);
        }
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
            returning_keys::<TestHero>(&[row]).unwrap(),
            vec![vec![Value::BigInt(7)]]
        );
        for value in [Value::Null, Value::Default] {
            let row = Row::new(vec!["id".into()], vec![value]);
            assert!(returning_keys::<TestHero>(&[row]).is_err());
        }
        let row = Row::new(vec!["name".into()], vec![Value::from("missing id")]);
        assert!(returning_keys::<TestHero>(&[row]).is_err());
    }

    #[test]
    fn mysql_returning_resolves_the_last_literal_key_assignment() {
        let builder = UpdateBuilder::<TestHero>::empty()
            .set("id", 1_i64)
            .set("ID", 2_i64);
        assert_eq!(
            mysql_returning_key_updates::<TestHero>(&builder.assignments(Dialect::Mysql)).unwrap(),
            vec![Some(Value::BigInt(2))]
        );
        let builder = UpdateBuilder::<TestHero>::empty().set("name", "unchanged key");
        assert_eq!(
            mysql_returning_key_updates::<TestHero>(&builder.assignments(Dialect::Mysql)).unwrap(),
            vec![None]
        );
        for value in [Value::Null, Value::Default] {
            let builder = UpdateBuilder::<TestHero>::empty().set("id", value);
            assert!(
                mysql_returning_key_updates::<TestHero>(&builder.assignments(Dialect::Mysql))
                    .is_err()
            );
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

    struct TestWritePolicy;

    impl Model for TestWritePolicy {
        const TABLE_NAME: &'static str = "write_policy";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: &[FieldInfo] = &[
                FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
                FieldInfo::new("label", "stored_label", SqlType::Text),
                FieldInfo::new("creator", "created_by", SqlType::Text).skip_update(true),
                FieldInfo::new("server", "server", SqlType::Integer).skip_insert(true),
                FieldInfo::new("display", "display", SqlType::Text).computed(true),
            ];
            FIELDS
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![
                ("id", Value::BigInt(7)),
                ("stored_label", Value::from("new label")),
                ("created_by", Value::from("new creator")),
                ("server", Value::Int(99)),
            ]
        }

        fn from_row(_: &Row) -> sqlmodel_core::Result<Self> {
            Ok(Self)
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![Value::BigInt(7)]
        }

        fn is_new(&self) -> bool {
            false
        }
    }

    #[test]
    fn ordinary_upserts_preserve_write_once_columns_in_every_dialect() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let single = InsertBuilder::new(&TestWritePolicy)
                .on_conflict_do_update(&[])
                .build_with_dialect(dialect);
            let batches = InsertManyBuilder::new(&[TestWritePolicy, TestWritePolicy])
                .on_conflict_do_update(&[])
                .build_batches_with_dialect(dialect);
            for (sql, params) in std::iter::once(&single).chain(&batches) {
                let update = sql.split_once(" UPDATE ").unwrap().1;
                let column = dialect.quote_identifier("stored_label");
                assert!(update.contains(&format!("{column} =")), "{sql}");
                assert!(!update.contains("created_by"), "{sql}");
                assert!(!update.contains("server"), "{sql}");
                assert!(!update.contains("display"), "{sql}");
                assert!(
                    sql.contains(&dialect.quote_identifier("created_by")),
                    "{sql}"
                );
                assert!(params.contains(&Value::from("new creator")));
                assert!(!params.contains(&Value::Int(99)));
            }
        }
    }

    #[test]
    fn native_upsert_write_policy_fails_before_caller_owned_statements() {
        let cx = Cx::for_testing();
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            for column in ["id", "created_by", "server", "display", "label", "missing"] {
                let executor = RecordingDml::new([]);
                let result = ready_dml(
                    InsertBuilder::new(&TestWritePolicy)
                        .on_conflict_do_update(&[column])
                        .execute_returning_in_transaction(&cx, &executor, dialect),
                );
                assert!(matches!(result, Outcome::Err(_)), "{result:?}");
                let models = [TestWritePolicy, TestWritePolicy];
                let result = ready_dml(
                    InsertManyBuilder::new(&models)
                        .on_conflict_do_update(&[column])
                        .execute_in_transaction(&cx, &executor, dialect),
                );
                assert!(matches!(result, Outcome::Err(_)), "{result:?}");
                let result = ready_dml(
                    InsertManyBuilder::new(&models)
                        .on_conflict_do_update(&[column])
                        .execute_returning_in_transaction(&cx, &executor, dialect),
                );
                assert!(matches!(result, Outcome::Err(_)), "{result:?}");
                assert!(executor.calls.lock().unwrap().is_empty());
            }
            let conflict = OnConflict::DoUpdate {
                columns: vec!["stored_label".into()],
                target: Vec::new(),
            };
            assert!(validate_upsert_columns::<TestWritePolicy>(Some(&conflict)).is_ok());
        }
    }

    #[test]
    fn ordinary_conflict_expressions_rebase_nested_queries_after_values() {
        use crate::SetQuery;

        let model = TestHero {
            id: Some(7),
            name: "incoming".into(),
            age: 20,
        };
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            let bonus = crate::Select::<TestHero>::new()
                .filter(Expr::col("id").eq(9_i64))
                .project("bonus", Expr::lit(3_i64))
                .into_scalar();
            let (sql, params) = InsertBuilder::new(&model)
                .on_conflict_target_do_update_exprs(
                    &["name"],
                    [(
                        "age",
                        Expr::qualified("insert_target", "age")
                            .add(Expr::qualified("excluded", "age"))
                            .add(bonus),
                    )],
                )
                .on_conflict_update_where(Expr::qualified("excluded", "age").gt(18))
                .returning()
                .try_build_with_dialect(dialect)
                .unwrap();
            assert!(
                sql.starts_with("INSERT INTO \"heroes\" AS insert_target"),
                "{sql}"
            );
            assert!(
                sql.contains("ON CONFLICT (\"name\") DO UPDATE SET \"age\" ="),
                "{sql}"
            );
            assert!(
                sql.contains(&format!("SELECT {} AS \"bonus\"", dialect.placeholder(4))),
                "{sql}"
            );
            assert!(
                sql.ends_with(&format!(
                    "WHERE \"excluded\".\"age\" > {} RETURNING *",
                    dialect.placeholder(6)
                )),
                "{sql}"
            );
            assert_eq!(
                params,
                [
                    Value::BigInt(7),
                    Value::from("incoming"),
                    Value::Int(20),
                    Value::BigInt(3),
                    Value::BigInt(9),
                    Value::Int(18)
                ]
            );
        }
    }

    #[test]
    fn conditional_bulk_upserts_reserve_suffix_bindings_for_every_batch() {
        let models = [
            TestHero {
                id: Some(1),
                name: "first".into(),
                age: 21,
            },
            TestHero {
                id: Some(2),
                name: "second".into(),
                age: 22,
            },
            TestHero {
                id: Some(3),
                name: "third".into(),
                age: 23,
            },
        ];
        let builder = InsertManyBuilder::new(&models)
            .on_conflict_do_update_exprs([(
                "age",
                Expr::qualified("insert_target", "age")
                    .add(Expr::qualified("excluded", "age"))
                    .add(5),
            )])
            .on_conflict_update_where(Expr::raw("1 = 1 OR 1 = 0"))
            .on_conflict_update_where(Expr::qualified("excluded", "age").gt(18));
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            let batches = builder.try_build_batches(dialect, 8).unwrap();
            assert_eq!(batches.len(), 2);
            assert_eq!(batches[0].1.len(), 8);
            assert_eq!(batches[1].1.len(), 5);
            for (sql, params) in batches {
                assert_eq!(&params[params.len() - 2..], [Value::Int(5), Value::Int(18)]);
                assert!(
                    sql.contains(&format!("+ {}", dialect.placeholder(params.len() - 1))),
                    "{sql}"
                );
                assert!(
                    sql.ends_with(&format!(
                        "WHERE (1 = 1 OR 1 = 0) AND (\"excluded\".\"age\" > {})",
                        dialect.placeholder(params.len())
                    )),
                    "{sql}"
                );
            }
            assert!(
                builder.try_build_batches(dialect, 4).is_err(),
                "one row plus suffix cannot fit"
            );
            assert!(
                builder.try_build_batches(dialect, 1).is_err(),
                "suffix alone cannot fit"
            );
            let copied = InsertManyBuilder::new(&models)
                .on_conflict_do_update(&["age"])
                .on_conflict_update_where(Expr::qualified("excluded", "age").gt(18))
                .try_build_batches(dialect, 7)
                .unwrap();
            assert_eq!(
                copied
                    .iter()
                    .map(|(_, params)| params.len())
                    .collect::<Vec<_>>(),
                [7, 4]
            );
        }
    }

    #[test]
    fn new_conflict_actions_replace_assignments_but_keep_explicit_predicates() {
        let model = TestHero {
            id: Some(1),
            name: "first".into(),
            age: 21,
        };
        let expressions =
            || InsertBuilder::new(&model).on_conflict_do_update_exprs([("age", Expr::lit(999))]);
        let (sql, params) = expressions()
            .on_conflict_do_nothing()
            .try_build_with_dialect(Dialect::Sqlite)
            .unwrap();
        assert!(sql.ends_with(" ON CONFLICT DO NOTHING"));
        assert!(!sql.contains("insert_target"));
        assert!(!params.contains(&Value::Int(999)));
        let (sql, params) = expressions()
            .on_conflict_do_update(&["name"])
            .try_build_with_dialect(Dialect::Postgres)
            .unwrap();
        assert!(sql.ends_with("DO UPDATE SET \"name\" = EXCLUDED.\"name\""));
        assert!(!params.contains(&Value::Int(999)));
        assert!(
            expressions()
                .on_conflict_update_where(Expr::lit(false))
                .on_conflict_do_nothing()
                .try_build_with_dialect(Dialect::Postgres)
                .is_err()
        );
        let (sql, params) = expressions()
            .on_conflict_update_where(Expr::lit(false))
            .on_conflict_do_update(&["name"])
            .try_build_with_dialect(Dialect::Postgres)
            .unwrap();
        assert!(sql.ends_with("DO UPDATE SET \"name\" = EXCLUDED.\"name\" WHERE $4"));
        assert_eq!(params.last(), Some(&Value::Bool(false)));
        assert!(!params.contains(&Value::Int(999)));
    }

    #[test]
    fn expression_upserts_reject_invalid_modes_and_masks_before_borrowed_writes() {
        let cx = Cx::for_testing();
        let executor = RecordingDml::new([]);
        let model = TestWritePolicy;
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            for column in ["id", "created_by", "server", "display", "missing"] {
                let result = ready_dml(
                    InsertBuilder::new(&model)
                        .on_conflict_do_update_exprs([(column, Expr::lit(1))])
                        .execute_returning_in_transaction(&cx, &executor, dialect),
                );
                assert!(
                    matches!(result, Outcome::Err(_)),
                    "{dialect:?}, {column}: {result:?}"
                );
            }
            let inherited = [subtype(1, "old"), subtype(2, "new")];
            assert!(matches!(
                ready_dml(
                    InsertBuilder::new(&inherited[0])
                        .on_conflict_do_update(&["name"])
                        .on_conflict_update_where(Expr::lit(true))
                        .execute_returning_in_transaction(&cx, &executor, dialect)
                ),
                Outcome::Err(_)
            ));
            assert!(matches!(
                ready_dml(
                    InsertManyBuilder::new(&inherited)
                        .on_conflict_do_update_exprs([("name", Expr::lit("changed"))])
                        .execute_in_transaction(&cx, &executor, dialect)
                ),
                Outcome::Err(_)
            ));
            assert!(matches!(
                ready_dml(
                    InsertManyBuilder::new(&inherited)
                        .on_conflict_do_update(&["name"])
                        .on_conflict_update_where(Expr::lit(true))
                        .execute_returning_in_transaction(&cx, &executor, dialect)
                ),
                Outcome::Err(_)
            ));
        }
        let masks = [
            TestDefaulted {
                id: 1,
                note: Value::from("valid prefix"),
            },
            TestDefaulted {
                id: 2,
                note: Value::Default,
            },
        ];
        let invalid_mask = || {
            InsertManyBuilder::new(&masks)
                .on_conflict_do_update(&["note"])
                .on_conflict_update_where(Expr::lit(true))
        };
        assert!(matches!(
            ready_dml(invalid_mask().execute_in_transaction(&cx, &executor, Dialect::Sqlite)),
            Outcome::Err(_)
        ));
        assert!(matches!(
            ready_dml(invalid_mask().execute_returning_in_transaction(
                &cx,
                &executor,
                Dialect::Sqlite
            )),
            Outcome::Err(_)
        ));
        assert!(
            executor.calls.lock().unwrap().is_empty(),
            "a later invalid shape cannot dispatch the valid prefix"
        );
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let empty = || {
                InsertManyBuilder::<TestHero>::new(&[])
                    .on_conflict_do_update_exprs([("age", Expr::lit(1))])
            };
            assert!(
                empty()
                    .try_build_batches_with_dialect(dialect)
                    .unwrap()
                    .is_empty()
            );
            assert!(matches!(
                ready_dml(empty().execute_in_transaction(&cx, &executor, dialect)),
                Outcome::Ok(0)
            ));
            assert!(
                matches!(ready_dml(empty().execute_returning_in_transaction(&cx, &executor, dialect)), Outcome::Ok(rows) if rows.is_empty())
            );
        }
        assert!(executor.calls.lock().unwrap().is_empty());
    }

    #[test]
    fn expression_upserts_validate_nested_queries_and_default_assignments() {
        use crate::SetQuery;

        let model = TestDefaulted {
            id: 1,
            note: Value::Default,
        };
        let defaults = InsertBuilder::new(&model)
            .on_conflict_do_update_exprs([("note", Expr::lit(Value::Default).paren())]);
        let (sql, params) = defaults.try_build_with_dialect(Dialect::Postgres).unwrap();
        assert!(sql.contains("VALUES ($1, DEFAULT)"), "{sql}");
        assert!(sql.ends_with("DO UPDATE SET \"note\" = DEFAULT"), "{sql}");
        assert_eq!(params, [Value::BigInt(1)]);
        assert!(defaults.try_build_with_dialect(Dialect::Sqlite).is_err());
        let all_default = TestOnlyId { id: None };
        let error = InsertBuilder::new(&all_default)
            .on_conflict_do_update(&[])
            .on_conflict_update_where(Expr::lit(false))
            .try_build_with_dialect(Dialect::Sqlite)
            .unwrap_err();
        assert!(error.to_string().contains("DEFAULT VALUES"));
        for expr in [
            Expr::lit(Value::Default).add(1),
            Expr::exists("SELECT $1", vec![Value::Default]),
            Expr::tuple([Expr::lit(1), Expr::lit(2)]),
            crate::Select::<TestHero>::new()
                .project("id", Expr::col("id"))
                .project("name", Expr::col("name"))
                .into_scalar(),
        ] {
            assert!(
                InsertBuilder::new(&model)
                    .on_conflict_do_update_exprs([("note", expr)])
                    .try_build_with_dialect(Dialect::Postgres)
                    .is_err()
            );
        }
        assert!(
            InsertBuilder::new(&model)
                .on_conflict_do_update_exprs([("note", Expr::lit("safe"))])
                .on_conflict_update_where(Expr::exists_query(
                    crate::Select::<TestHero>::new().for_update().into_query()
                ))
                .try_build_with_dialect(Dialect::Sqlite)
                .is_err()
        );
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
    fn update_expressions_preserve_model_overrides_and_binding_order() {
        let hero = TestHero {
            id: Some(7),
            name: "stale".into(),
            age: 99,
        };
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let (sql, params) = UpdateBuilder::new(&hero)
                .set_expr("age", Expr::col("age").add(2).mul(3))
                .set_expr(
                    "name",
                    Expr::case()
                        .when(Expr::col("id").eq(7), Expr::lit("updated").upper())
                        .otherwise(Expr::col("name")),
                )
                .filter(Expr::col("age").lt(50))
                .build_with_dialect(dialect);
            let quote = |name| dialect.quote_identifier(name);
            let bind = |index| dialect.placeholder(index);
            assert_eq!(
                sql,
                format!(
                    "UPDATE {} SET {} = ({} + {}) * {}, {} = CASE WHEN {} = {} THEN UPPER({}) ELSE {} END WHERE ({} < {}) AND {} = {}",
                    quote("heroes"),
                    quote("age"),
                    quote("age"),
                    bind(1),
                    bind(2),
                    quote("name"),
                    quote("id"),
                    bind(3),
                    bind(4),
                    quote("name"),
                    quote("age"),
                    bind(5),
                    quote("id"),
                    bind(6),
                )
            );
            assert_eq!(
                params,
                [
                    Value::Int(2),
                    Value::Int(3),
                    Value::Int(7),
                    Value::from("updated"),
                    Value::Int(50),
                    Value::BigInt(7)
                ]
            );
        }
        for dialect in [Dialect::Sqlite, Dialect::Mysql] {
            let (sql, params) = UpdateBuilder::new(&hero)
                .set_expr("AGE", Expr::col("age").add(2))
                .set_only(&["age"])
                .build_with_dialect(dialect);
            assert_eq!(
                sql,
                format!(
                    "UPDATE {} SET {} = {} + {} WHERE {} = {}",
                    dialect.quote_identifier("heroes"),
                    dialect.quote_identifier("AGE"),
                    dialect.quote_identifier("age"),
                    dialect.placeholder(1),
                    dialect.quote_identifier("id"),
                    dialect.placeholder(2)
                )
            );
            assert_eq!(params, [Value::Int(2), Value::BigInt(7)]);
        }
    }

    #[test]
    fn update_default_is_sql_syntax_and_invalid_placement_is_rejected() {
        for dialect in [Dialect::Postgres, Dialect::Mysql] {
            let (sql, params) = UpdateBuilder::<TestHero>::empty()
                .set("name", Value::Default)
                .set_expr("age", Expr::col("age").add(4))
                .filter(Expr::col("id").eq(9_i64))
                .try_build_with_dialect(dialect)
                .unwrap();
            assert!(sql.contains(&format!("{} = DEFAULT", dialect.quote_identifier("name"))));
            assert_eq!(params, [Value::Int(4), Value::BigInt(9)]);
        }
        assert!(
            UpdateBuilder::<TestHero>::empty()
                .set("name", Value::Default)
                .try_build_with_dialect(Dialect::Sqlite)
                .is_err()
        );
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            assert!(
                UpdateBuilder::<TestHero>::empty()
                    .set_expr("age", Expr::lit(Value::Default).add(1))
                    .try_build_with_dialect(dialect)
                    .is_err()
            );
            assert!(
                UpdateBuilder::<TestHero>::empty()
                    .set_expr(
                        "age",
                        Expr::exists(
                            format!("SELECT 1 WHERE 1 = {}", dialect.placeholder(1)),
                            vec![Value::Default],
                        ),
                    )
                    .try_build_with_dialect(dialect)
                    .is_err()
            );
        }
    }

    #[test]
    fn mysql_returning_allows_value_expressions_but_requires_resolvable_keys() {
        let ordinary = UpdateBuilder::<TestHero>::empty().set_expr("age", Expr::col("age").add(2));
        assert_eq!(
            mysql_returning_key_updates::<TestHero>(&ordinary.assignments(Dialect::Mysql)).unwrap(),
            [None]
        );
        let expression_key =
            UpdateBuilder::<TestHero>::empty().set_expr("ID", Expr::col("id").add(10));
        assert!(
            mysql_returning_key_updates::<TestHero>(&expression_key.assignments(Dialect::Mysql))
                .is_err()
        );
        let literal_key = expression_key.set_expr("id", Expr::lit(42_i64).paren());
        assert_eq!(
            mysql_returning_key_updates::<TestHero>(&literal_key.assignments(Dialect::Mysql))
                .unwrap(),
            [Some(Value::BigInt(42))]
        );
    }

    #[test]
    fn transaction_update_returning_uses_native_rows_without_lifecycle_operations() {
        let cx = Cx::for_testing();
        for dialect in [Dialect::Sqlite, Dialect::Postgres] {
            let executor = RecordingDml::new([DmlResponse::Rows(Outcome::Ok(vec![Row::new(
                vec!["id".into(), "age".into()],
                vec![Value::BigInt(7), Value::Int(27)],
            )]))]);
            let result = ready_dml(
                UpdateBuilder::<TestHero>::empty()
                    .set_expr("age", Expr::col("age").add(2))
                    .filter(Expr::col("id").eq(7_i64))
                    .execute_returning_in_transaction(&cx, &executor, dialect),
            );
            let Outcome::Ok(rows) = result else {
                panic!("native UPDATE RETURNING failed: {result:?}");
            };
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get_by_name("age"), Some(&Value::Int(27)));
            let calls = executor.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, "query");
            assert!(calls[0].1.ends_with(" RETURNING *"));
            assert_eq!(calls[0].2, [Value::Int(2), Value::BigInt(7)]);
            assert!(executor.responses.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn transaction_update_returning_preflights_failures_and_empty_writes() {
        let cx = Cx::for_testing();
        let invalid = [
            (
                Dialect::Sqlite,
                UpdateBuilder::<TestHero>::empty().set("age", Value::Default),
            ),
            (
                Dialect::Mysql,
                UpdateBuilder::<TestHero>::empty().set_expr("id", Expr::col("id").add(1)),
            ),
            (
                Dialect::Mysql,
                UpdateBuilder::<TestHero>::empty().set("id", Value::Null),
            ),
        ];
        for (dialect, builder) in invalid {
            let executor = RecordingDml::new([]);
            assert!(matches!(
                ready_dml(builder.execute_returning_in_transaction(&cx, &executor, dialect)),
                Outcome::Err(_)
            ));
            assert!(executor.calls.lock().unwrap().is_empty());
        }
        let hero = TestHero {
            id: Some(7),
            name: "unchanged".into(),
            age: 25,
        };
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let executor = RecordingDml::new([]);
            assert!(matches!(
                ready_dml(
                    UpdateBuilder::new(&hero)
                        .set_only(&[])
                        .execute_returning_in_transaction(&cx, &executor, dialect)
                ),
                Outcome::Ok(rows) if rows.is_empty()
            ));
            assert!(executor.calls.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn transaction_mysql_update_returning_freezes_scope_and_checks_current_rows() {
        let cx = Cx::for_testing();
        for survives in [true, false] {
            let returned = if survives {
                vec![Row::new(
                    vec!["id".into(), "age".into()],
                    vec![Value::BigInt(7), Value::Int(25)],
                )]
            } else {
                Vec::new()
            };
            let executor = RecordingDml::new([
                DmlResponse::Rows(Outcome::Ok(vec![Row::new(
                    vec!["id".into()],
                    vec![Value::BigInt(7)],
                )])),
                DmlResponse::Count(Outcome::Ok(u64::from(!survives))),
                DmlResponse::Rows(Outcome::Ok(returned)),
            ]);
            let result = ready_dml(
                UpdateBuilder::<TestHero>::empty()
                    .set("age", 25)
                    .filter(Expr::col("age").eq(25))
                    .execute_returning_in_transaction(&cx, &executor, Dialect::Mysql),
            );
            if survives {
                // MySQL's zero changed-row count must still return the
                // selected row when its values were already equal.
                assert!(matches!(result, Outcome::Ok(rows) if rows.len() == 1));
            } else {
                // A successful write count does not acknowledge a row
                // whose identity disappeared before current readback.
                assert!(matches!(result, Outcome::Err(_)));
            }
            let calls = executor.calls.lock().unwrap();
            assert_eq!(calls.len(), 3);
            assert_eq!(calls[0].0, "query");
            assert!(calls[0].1.ends_with(" FOR UPDATE"));
            assert_eq!(calls[0].2, [Value::Int(25)]);
            assert_eq!(calls[1].0, "execute");
            assert_eq!(
                calls[1].1,
                "UPDATE `heroes` SET `age` = ? WHERE `id` IN (?)"
            );
            assert_eq!(calls[1].2, [Value::Int(25), Value::BigInt(7)]);
            assert_eq!(calls[2].0, "query");
            assert!(calls[2].1.ends_with(" FOR UPDATE"));
            assert_eq!(calls[2].2, [Value::BigInt(7)]);
            assert!(executor.responses.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn update_defaults_inside_deferred_queries_are_rejected_before_rendering() {
        use crate::clause::OrderBy;
        use crate::join::{Join, JoinType};
        use crate::select::Select;

        let default = || Expr::lit(Value::Default);
        let nested = Select::<TestHero>::new()
            .filter(Expr::col("age").eq(default()))
            .into_query();
        let expressions = [
            Select::<TestHero>::new().into_scalar(default()),
            Select::<TestHero>::new()
                .filter(Expr::col("age").eq(default()))
                .into_scalar(Expr::col("age")),
            Expr::col("age").in_select(Select::<TestHero>::new(), default()),
            Expr::EagerExists {
                subquery: Box::new(
                    Select::<TestHero>::new()
                        .having(Expr::col("age").eq(default()))
                        .model_subquery(None),
                ),
                negated: false,
            },
            Select::<TestHero>::new()
                .filter(Expr::col("age").eq(default()))
                .into_exists(),
            Expr::col("age").in_query(nested.clone()),
            Select::<TestHero>::new()
                .order_by(OrderBy::asc(default()))
                .into_scalar(Expr::col("age")),
            Select::<TestHero>::new()
                .join(Join::inner("other", Expr::col("id").eq(default())))
                .into_scalar(Expr::col("age")),
            Select::<TestHero>::new()
                .join(Join::lateral_query(
                    JoinType::Inner,
                    nested,
                    "nested",
                    Expr::lit(true),
                ))
                .into_scalar(Expr::col("age")),
        ];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            for expression in &expressions {
                let error = UpdateBuilder::<TestHero>::empty()
                    .set_expr("age", expression.clone())
                    .try_build_with_dialect(dialect)
                    .expect_err("nested DEFAULT must be rejected before subquery rendering");
                assert!(error.to_string().contains("complete UPDATE assignment"));
            }
        }
        // Identifiers and raw SQL escape hatches are not searched as text.
        assert!(
            UpdateBuilder::<TestHero>::empty()
                .set_expr("name", Expr::lit("DEFAULT"))
                .try_build_with_dialect(Dialect::Sqlite)
                .is_ok()
        );
    }

    #[test]
    fn joined_expression_assignments_route_native_names_and_reserve_every_binding() {
        static PARENT: &[FieldInfo] = &[
            FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
            FieldInfo::new("points", "points", SqlType::Integer),
        ];
        for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
            let builder = UpdateBuilder::<TestSubtype>::empty()
                .set_expr(
                    "tenant.people.points",
                    Expr::table_column("tenant.people", "points").add(2).mul(3),
                )
                .set_expr("tenant.records.name", Expr::col("name").concat("!"));
            let (parent, child) = split_explicit_joined_sets::<TestSubtype>(
                dialect,
                &builder.explicit_sets,
                "tenant.people",
                PARENT,
            )
            .unwrap();
            let (parent_sql, params) = build_update_sql_for_table_pk_in(
                dialect,
                "tenant.people",
                &["id"],
                &[vec![Value::BigInt(7)]],
                &parent,
            );
            assert!(parent_sql.contains(&format!(
                "({}.{} + {}) * {}",
                dialect.quote_table("tenant.people"),
                dialect.quote_identifier("points"),
                dialect.placeholder(1),
                dialect.placeholder(2)
            )));
            assert_eq!(params, [Value::Int(2), Value::Int(3), Value::BigInt(7)]);
            let (_, child_params) = build_set_clauses(dialect, &child).unwrap();
            assert_eq!(child_params, [Value::from("!")]);
            assert_eq!(
                keys_per_statement(dialect, 2, params.len() - 1).unwrap(),
                (bind_limit(dialect) - 2) / 2
            );
            let qualified = format!(
                "{}.{}",
                dialect.quote_table("tenant.people"),
                dialect.quote_identifier("points")
            );
            assert_eq!(
                classify_joined_column::<TestSubtype>(dialect, &qualified, "tenant.people", PARENT)
                    .unwrap(),
                (JoinedTableTarget::Parent, "points")
            );
        }
    }

    #[test]
    fn joined_expressions_reject_cross_table_and_opaque_references_before_writes() {
        static PARENT: &[FieldInfo] = &[
            FieldInfo::new("id", "id", SqlType::BigInt).primary_key(true),
            FieldInfo::new("points", "points", SqlType::Integer),
            FieldInfo::new("display", "display", SqlType::Text).computed(true),
        ];
        for expression in [
            Expr::col("name"),
            Expr::table_column("tenant.records", "name"),
            Expr::qualified("tenant.people", "points"),
            Expr::raw("points + 1"),
            Expr::subquery("SELECT 1"),
            Expr::case()
                .when(Expr::lit(true), Expr::lit(1))
                .otherwise(Expr::col("name")),
            Expr::col("name").json_set(&[crate::JsonPath::Key("x".into())], Expr::col("points")),
            Expr::col("points").json_set(&[crate::JsonPath::Key("x".into())], Expr::col("name")),
            Expr::table_column("tenant.records", "name").json_remove(&[crate::JsonPath::Key("x".into())]),
        ] {
            let builder =
                UpdateBuilder::<TestSubtype>::empty().set_expr("tenant.people.points", expression);
            for dialect in [Dialect::Sqlite, Dialect::Postgres, Dialect::Mysql] {
                assert!(
                    split_explicit_joined_sets::<TestSubtype>(
                        dialect,
                        &builder.explicit_sets,
                        "tenant.people",
                        PARENT
                    )
                    .is_err()
                );
            }
        }
        let key = UpdateBuilder::<TestSubtype>::empty()
            .set_expr("tenant.records.id", Expr::col("id").add(1));
        assert!(
            split_explicit_joined_sets::<TestSubtype>(
                Dialect::Sqlite,
                &key.explicit_sets,
                "tenant.people",
                PARENT
            )
            .is_err()
        );
        for column in ["display", "tenant.people.display"] {
            let computed = UpdateBuilder::<TestSubtype>::empty().set(column, "never stored");
            assert!(
                split_explicit_joined_sets::<TestSubtype>(
                    Dialect::Sqlite,
                    &computed.explicit_sets,
                    "tenant.people",
                    PARENT
                )
                .is_err()
            );
        }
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

    fn insert_returned_row(id: i64) -> Row {
        Row::new(vec!["id".into()], vec![Value::BigInt(id)])
    }

    #[test]
    fn caller_owned_insert_returning_keeps_native_single_row_semantics() {
        let model = TestHero {
            id: None,
            name: "native".into(),
            age: 7,
        };
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            let cx = Cx::for_testing();
            let executor =
                RecordingDml::new([DmlResponse::Rows(Outcome::Ok(vec![insert_returned_row(
                    41,
                )]))]);
            let result = ready_dml(
                InsertBuilder::new(&model)
                    .execute_returning_in_transaction(&cx, &executor, dialect),
            );
            let Outcome::Ok(Some(row)) = result else {
                panic!("expected the inserted row, got {result:?}");
            };
            assert_eq!(row.get_named::<i64>("id").unwrap(), 41);
            let calls = executor.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, "query_one");
            assert!(calls[0].1.ends_with(" RETURNING *"));
            assert_eq!(calls[0].2, [Value::from("native"), Value::Int(7)]);
            drop(calls);

            let skipped = RecordingDml::new([DmlResponse::Rows(Outcome::Ok(Vec::new()))]);
            assert!(matches!(
                ready_dml(
                    InsertBuilder::new(&model)
                        .on_conflict_do_nothing()
                        .execute_returning_in_transaction(&cx, &skipped, dialect),
                ),
                Outcome::Ok(None)
            ));
            let calls = skipped.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert!(calls[0].1.ends_with(" ON CONFLICT DO NOTHING RETURNING *"));
        }
    }

    #[test]
    fn caller_owned_insert_returning_empty_batch_never_dispatches() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            let cx = Cx::for_testing();
            let executor = RecordingDml::new([]);
            let result = ready_dml(
                InsertManyBuilder::<TestHero>::new(&[])
                    .execute_returning_in_transaction(&cx, &executor, dialect),
            );
            assert!(matches!(result, Outcome::Ok(rows) if rows.is_empty()));
            assert!(executor.calls.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn caller_owned_insert_returning_collects_distinct_native_shapes() {
        let models = [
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
        let executor = RecordingDml::new(
            [101, 202, 303].map(|id| DmlResponse::Rows(Outcome::Ok(vec![insert_returned_row(id)]))),
        );
        let cx = Cx::for_testing();
        let result = ready_dml(
            InsertManyBuilder::new(&models).execute_returning_in_transaction(
                &cx,
                &executor,
                Dialect::Sqlite,
            ),
        );
        let Outcome::Ok(rows) = result else {
            panic!("expected all returned batches, got {result:?}");
        };
        assert_eq!(
            rows.iter()
                .map(|row| row.get_named::<i64>("id").unwrap())
                .collect::<Vec<_>>(),
            [101, 202, 303]
        );
        let calls = executor.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(
            calls
                .iter()
                .all(|(kind, sql, _)| *kind == "query" && sql.ends_with(" RETURNING *"))
        );
        assert_eq!(calls[0].2, [Value::BigInt(1)]);
        assert_eq!(calls[1].2, [Value::BigInt(2), Value::Null]);
        assert_eq!(calls[2].2, [Value::BigInt(3)]);
        assert!(executor.responses.lock().unwrap().is_empty());
    }

    #[test]
    fn caller_owned_insert_returning_stops_after_failure_without_partial_results() {
        let models = [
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
        for cancelled in [false, true] {
            let failure = if cancelled {
                let cancelled_cx = Cx::for_testing();
                cancelled_cx.set_cancel_requested(true);
                Outcome::Cancelled(
                    sqlmodel_core::cancel_requested(&cancelled_cx).expect("cancel reason"),
                )
            } else {
                Outcome::Err(sqlmodel_core::Error::Custom("second batch failed".into()))
            };
            let executor = RecordingDml::new([
                DmlResponse::Rows(Outcome::Ok(vec![insert_returned_row(1)])),
                DmlResponse::Rows(failure),
                DmlResponse::Rows(Outcome::Ok(vec![insert_returned_row(3)])),
            ]);
            let cx = Cx::for_testing();
            let result = ready_dml(
                InsertManyBuilder::new(&models).execute_returning_in_transaction(
                    &cx,
                    &executor,
                    Dialect::Sqlite,
                ),
            );
            if cancelled {
                assert!(matches!(result, Outcome::Cancelled(_)));
            } else {
                assert!(matches!(result, Outcome::Err(_)));
            }
            assert_eq!(executor.calls.lock().unwrap().len(), 2);
            assert_eq!(executor.responses.lock().unwrap().len(), 1);
        }
    }

    #[test]
    fn caller_owned_insert_returning_preflights_every_upsert_input() {
        let models = [
            TestHero {
                id: Some(9),
                name: "valid first".into(),
                age: 7,
            },
            TestHero {
                id: Some(0),
                name: "ambiguous auto key".into(),
                age: 8,
            },
        ];
        let cx = Cx::for_testing();
        let executor = RecordingDml::new([]);
        assert!(matches!(
            ready_dml(
                InsertManyBuilder::new(&models)
                    .on_conflict_do_update(&["age"])
                    .execute_returning_in_transaction(&cx, &executor, Dialect::Mysql),
            ),
            Outcome::Err(_)
        ));
        assert!(executor.calls.lock().unwrap().is_empty());

        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            let mut invalid = subtype(2, "invalid second");
            invalid.kind = Value::from("another subtype");
            let models = [subtype(1, "valid first"), invalid];
            let executor = RecordingDml::new([]);
            assert!(matches!(
                ready_dml(
                    InsertManyBuilder::new(&models)
                        .on_conflict_do_update(&["name"])
                        .execute_returning_in_transaction(&cx, &executor, dialect),
                ),
                Outcome::Err(_)
            ));
            assert!(executor.calls.lock().unwrap().is_empty());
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
}
