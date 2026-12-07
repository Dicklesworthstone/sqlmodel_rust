//! Flush operation ordering and batching for SQLModel Session.
//!
//! This module handles writing pending changes to the database in the correct order:
//! - DELETE child-first (to respect FK constraints)
//! - INSERT parent-first (to respect FK constraints)
//! - UPDATE any order (no circular FK assumed)
//!
//! Operations are batched by table for performance.

use crate::ObjectKey;
use asupersync::{Cx, Outcome};
use sqlmodel_core::{Connection, Dialect, Error, Model, TransactionOps, Value, quote_ident};
use std::collections::HashMap;

/// Stable topological ranks shared by table plans and Session's concrete rows.
/// Each edge runs from the operation that must execute first to its dependent.
#[allow(clippy::result_large_err)]
pub(crate) fn dependency_ranks(
    tables: &[&str],
    outgoing: &[Vec<usize>],
) -> Result<Vec<usize>, Error> {
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;

    let mut incoming = vec![0usize; tables.len()];
    for edges in outgoing {
        for &after in edges {
            incoming[after] += 1;
        }
    }
    let mut ready: BinaryHeap<_> = incoming
        .iter()
        .enumerate()
        .filter_map(|(index, &count)| (count == 0).then_some(Reverse(index)))
        .collect();
    let mut ranks = vec![usize::MAX; tables.len()];
    let mut emitted = 0;
    while let Some(Reverse(next)) = ready.pop() {
        ranks[next] = emitted;
        emitted += 1;
        for &after in &outgoing[next] {
            incoming[after] -= 1;
            if incoming[after] == 0 {
                ready.push(Reverse(after));
            }
        }
    }
    if emitted != tables.len() {
        let mut blocked = Vec::new();
        for (index, &table) in tables.iter().enumerate() {
            if ranks[index] == usize::MAX && !blocked.contains(&table) {
                blocked.push(table);
            }
        }
        return Err(Error::Custom(format!(
            "dependency cycle prevents flush ordering for tables: {}",
            blocked.join(", ")
        )));
    }
    Ok(ranks)
}

/// Order DELETEs while preserving dependencies around database-managed cycles.
///
/// Condensing the complete graph keeps every external child before every member
/// of its dependent component. Only CASCADE/nullable SET NULL edges within one
/// component may be relaxed; required internal edges must still form a DAG.
#[allow(clippy::result_large_err)]
pub(crate) fn delete_dependency_ranks(
    tables: &[&str],
    outgoing: &[Vec<usize>],
    required: &[Vec<usize>],
    cascading: &[Vec<usize>],
) -> Result<Vec<usize>, Error> {
    if let Ok(ranks) = dependency_ranks(tables, outgoing) {
        return Ok(ranks);
    }

    // Iterative Kosaraju avoids overflowing the stack for large pending graphs.
    let mut visited = vec![false; tables.len()];
    let mut finished = Vec::with_capacity(tables.len());
    for start in 0..tables.len() {
        if visited[start] {
            continue;
        }
        visited[start] = true;
        let mut stack = vec![(start, 0)];
        while let Some((node, next_edge)) = stack.last_mut() {
            if *next_edge == outgoing[*node].len() {
                finished.push(*node);
                stack.pop();
                continue;
            }
            let next = outgoing[*node][*next_edge];
            *next_edge += 1;
            if !visited[next] {
                visited[next] = true;
                stack.push((next, 0));
            }
        }
    }
    let mut reverse = vec![Vec::new(); tables.len()];
    for (before, edges) in outgoing.iter().enumerate() {
        for &after in edges {
            reverse[after].push(before);
        }
    }
    let mut component = vec![usize::MAX; tables.len()];
    let mut groups = Vec::new();
    for start in finished.into_iter().rev() {
        if component[start] != usize::MAX {
            continue;
        }
        let group = groups.len();
        let mut nodes = Vec::new();
        let mut stack = vec![start];
        component[start] = group;
        while let Some(node) = stack.pop() {
            nodes.push(node);
            for &next in &reverse[node] {
                if component[next] == usize::MAX {
                    component[next] = group;
                    stack.push(next);
                }
            }
        }
        nodes.sort_unstable();
        groups.push(nodes);
    }

    // Components, and rows within each component, retain first-seen priority.
    groups.sort_by_key(|nodes| nodes[0]);
    let mut local_position = vec![0; tables.len()];
    for (group, nodes) in groups.iter().enumerate() {
        for (position, &node) in nodes.iter().enumerate() {
            component[node] = group;
            local_position[node] = position;
        }
    }
    let mut group_edges = vec![Vec::new(); groups.len()];
    for (before, edges) in outgoing.iter().enumerate() {
        for &after in edges {
            let from = component[before];
            let to = component[after];
            if from != to && !group_edges[from].contains(&to) {
                group_edges[from].push(to);
            }
        }
    }
    let group_tables: Vec<_> = groups.iter().map(|nodes| tables[nodes[0]]).collect();
    let group_ranks = dependency_ranks(&group_tables, &group_edges)?;
    let mut group_order: Vec<_> = (0..groups.len()).collect();
    group_order.sort_by_key(|&group| group_ranks[group]);

    let mut ranks = vec![usize::MAX; tables.len()];
    let mut emitted = 0;
    for group in group_order {
        let nodes = &groups[group];
        let local_tables: Vec<_> = nodes.iter().map(|&node| tables[node]).collect();
        let mut local_edges = vec![Vec::new(); nodes.len()];
        for (position, &node) in nodes.iter().enumerate() {
            // If removing A cascades into B, every required predecessor of B
            // must precede A too. Otherwise pruning the optional B -> A edge
            // could cascade-delete B while its restrictive children remain.
            // Reaching the prerequisite itself ends that path: deleting it
            // already removes its outgoing reference before its own cascade.
            let mut seen = vec![false; nodes.len()];
            let mut stack = required[node].clone();
            while let Some(after) = stack.pop() {
                if component[after] != group || after == node {
                    continue;
                }
                let target = local_position[after];
                if std::mem::replace(&mut seen[target], true) {
                    continue;
                }
                local_edges[position].push(target);
                stack.extend(cascading[after].iter().copied());
            }
        }
        let local_ranks = dependency_ranks(&local_tables, &local_edges)?;
        let mut local_order = nodes.clone();
        local_order.sort_by_key(|&node| local_ranks[local_position[node]]);
        for node in local_order {
            ranks[node] = emitted;
            emitted += 1;
        }
    }
    Ok(ranks)
}

/// The statement operations shared by a connection and an acquired transaction.
trait FlushExecutor {
    fn dialect(&self) -> Dialect;
    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl std::future::Future<Output = Outcome<u64, Error>> + Send;
}

struct ConnectionExecutor<'a, C>(&'a C);

impl<C: Connection> FlushExecutor for ConnectionExecutor<'_, C> {
    fn dialect(&self) -> Dialect {
        self.0.dialect()
    }

    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl std::future::Future<Output = Outcome<u64, Error>> + Send {
        self.0.execute(cx, sql, params)
    }
}

struct TransactionExecutor<'a, T> {
    transaction: &'a T,
    dialect: Dialect,
}

impl<T: TransactionOps> FlushExecutor for TransactionExecutor<'_, T> {
    fn dialect(&self) -> Dialect {
        self.dialect
    }

    fn execute(
        &self,
        cx: &Cx,
        sql: &str,
        params: &[Value],
    ) -> impl std::future::Future<Output = Outcome<u64, Error>> + Send {
        self.transaction.execute(cx, sql, params)
    }
}

/// A pending database operation.
#[derive(Debug, Clone)]
pub enum PendingOp {
    /// Insert a new row.
    Insert {
        /// Object key for identity map.
        key: ObjectKey,
        /// Table name.
        table: &'static str,
        /// Column names.
        columns: Vec<&'static str>,
        /// Values to insert.
        values: Vec<Value>,
    },
    /// Update an existing row.
    Update {
        /// Object key for identity map.
        key: ObjectKey,
        /// Table name.
        table: &'static str,
        /// Primary key column names.
        pk_columns: Vec<&'static str>,
        /// Primary key values.
        pk_values: Vec<Value>,
        /// Columns to update (only dirty ones).
        set_columns: Vec<&'static str>,
        /// New values for dirty columns.
        set_values: Vec<Value>,
    },
    /// Delete an existing row.
    Delete {
        /// Object key for identity map.
        key: ObjectKey,
        /// Table name.
        table: &'static str,
        /// Primary key column names.
        pk_columns: Vec<&'static str>,
        /// Primary key values.
        pk_values: Vec<Value>,
    },
}

/// A pending link table operation (for many-to-many relationships).
#[derive(Debug, Clone)]
pub enum LinkTableOp {
    /// Insert a link (relationship).
    Link {
        /// Link table name.
        table: String,
        /// Local (parent) column names.
        local_columns: Vec<String>,
        /// Local (parent) PK values (must match local_columns).
        local_values: Vec<Value>,
        /// Remote (child) column names.
        remote_columns: Vec<String>,
        /// Remote (child) PK values (must match remote_columns).
        remote_values: Vec<Value>,
    },
    /// Delete a link (relationship).
    Unlink {
        /// Link table name.
        table: String,
        /// Local (parent) column names.
        local_columns: Vec<String>,
        /// Local (parent) PK values (must match local_columns).
        local_values: Vec<Value>,
        /// Remote (child) column names.
        remote_columns: Vec<String>,
        /// Remote (child) PK values (must match remote_columns).
        remote_values: Vec<Value>,
    },
}

impl LinkTableOp {
    /// Create a link operation.
    pub fn link(
        table: impl Into<String>,
        local_column: impl Into<String>,
        local_value: Value,
        remote_column: impl Into<String>,
        remote_value: Value,
    ) -> Self {
        Self::link_multi(
            table,
            vec![local_column.into()],
            vec![local_value],
            vec![remote_column.into()],
            vec![remote_value],
        )
    }

    /// Create an unlink operation.
    pub fn unlink(
        table: impl Into<String>,
        local_column: impl Into<String>,
        local_value: Value,
        remote_column: impl Into<String>,
        remote_value: Value,
    ) -> Self {
        Self::unlink_multi(
            table,
            vec![local_column.into()],
            vec![local_value],
            vec![remote_column.into()],
            vec![remote_value],
        )
    }

    /// Create a link operation for composite keys.
    pub fn link_multi(
        table: impl Into<String>,
        local_columns: Vec<String>,
        local_values: Vec<Value>,
        remote_columns: Vec<String>,
        remote_values: Vec<Value>,
    ) -> Self {
        Self::Link {
            table: table.into(),
            local_columns,
            local_values,
            remote_columns,
            remote_values,
        }
    }

    /// Create an unlink operation for composite keys.
    pub fn unlink_multi(
        table: impl Into<String>,
        local_columns: Vec<String>,
        local_values: Vec<Value>,
        remote_columns: Vec<String>,
        remote_values: Vec<Value>,
    ) -> Self {
        Self::Unlink {
            table: table.into(),
            local_columns,
            local_values,
            remote_columns,
            remote_values,
        }
    }

    /// Get the table name.
    pub fn table(&self) -> &str {
        match self {
            LinkTableOp::Link { table, .. } => table,
            LinkTableOp::Unlink { table, .. } => table,
        }
    }

    /// Check if this is a link (insert) operation.
    pub fn is_link(&self) -> bool {
        matches!(self, LinkTableOp::Link { .. })
    }

    /// Check if this is an unlink (delete) operation.
    pub fn is_unlink(&self) -> bool {
        matches!(self, LinkTableOp::Unlink { .. })
    }

    /// Generate the SQL that would be executed for this operation.
    ///
    /// Useful for testing and debugging.
    pub fn to_sql(&self) -> String {
        match self {
            LinkTableOp::Link {
                table,
                local_columns,
                remote_columns,
                ..
            } => format!(
                "INSERT INTO {} ({}) VALUES ({})",
                quote_ident(table),
                local_columns
                    .iter()
                    .chain(remote_columns.iter())
                    .map(|c| quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", "),
                (1..=(local_columns.len() + remote_columns.len()))
                    .map(|i| format!("${}", i))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            LinkTableOp::Unlink {
                table,
                local_columns,
                remote_columns,
                ..
            } => format!(
                "DELETE FROM {} WHERE {}",
                quote_ident(table),
                local_columns
                    .iter()
                    .chain(remote_columns.iter())
                    .enumerate()
                    .map(|(i, c)| format!("{} = ${}", quote_ident(c), i + 1))
                    .collect::<Vec<_>>()
                    .join(" AND ")
            ),
        }
    }

    /// Execute this operation and verify the stored membership. An absent
    /// unlink and an ignored insert of an existing association are idempotent.
    #[tracing::instrument(level = "debug", skip(cx, conn))]
    pub async fn execute<C: Connection>(&self, cx: &Cx, conn: &C) -> Outcome<(), Error> {
        let (table, local_columns, local_values, remote_columns, remote_values) = match self {
            Self::Link {
                table,
                local_columns,
                local_values,
                remote_columns,
                remote_values,
            }
            | Self::Unlink {
                table,
                local_columns,
                local_values,
                remote_columns,
                remote_values,
            } => (table, local_columns, local_values, remote_columns, remote_values),
        };
        if local_columns.len() != local_values.len() || remote_columns.len() != remote_values.len() {
            return Outcome::Err(Error::Custom("link table columns/values length mismatch".into()));
        }
        let params: Vec<_> = local_values.iter().chain(remote_values).cloned().collect();
        if params.is_empty() || params.iter().any(|value| matches!(value, Value::Null | Value::Default)) {
            return Outcome::Err(Error::Custom("link table operation requires a complete association key".into()));
        }

        let dialect = conn.dialect();
        let table_sql = dialect.quote_table(table);
        let columns: Vec<_> = local_columns
            .iter()
            .chain(remote_columns)
            .map(|column| dialect.quote_identifier(column))
            .collect();
        let placeholders: Vec<_> = (1..=params.len()).map(|i| dialect.placeholder(i)).collect();
        let predicate = columns
            .iter()
            .zip(&placeholders)
            .map(|(column, parameter)| format!("{column} = {parameter}"))
            .collect::<Vec<_>>()
            .join(" AND ");
        let linking = self.is_link();
        let sql = if linking {
            format!(
                "INSERT INTO {table_sql} ({}) VALUES ({})",
                columns.join(", "),
                placeholders.join(", ")
            )
        } else {
            format!("DELETE FROM {table_sql} WHERE {predicate}")
        };
        tracing::trace!(sql = %sql, "Executing link table operation");
        let affected = match conn.execute(cx, &sql, &params).await {
            Outcome::Ok(count) => count,
            failure => return failure.map(|_| ()),
        };
        if linking && affected > 1 {
            return Outcome::Err(Error::Custom(format!(
                "single association INSERT into {table} affected {affected} rows"
            )));
        }

        // AFTER triggers can change the membership after the reported row
        // count. Use native equality and a current read under MySQL repeatable read.
        if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = crate::enforce_budget(cx) {
            return outcome;
        }
        let lock = if dialect == Dialect::Sqlite { "" } else { " FOR UPDATE" };
        let query = format!(
            "SELECT 1 AS __sqlmodel_association FROM {table_sql} WHERE {predicate} LIMIT 1{lock}"
        );
        match conn.query_one(cx, &query, &params).await {
            Outcome::Ok(row) if row.is_some() == linking => Outcome::Ok(()),
            Outcome::Ok(_) if linking => Outcome::Err(Error::Custom(format!(
                "association in {table} was absent after INSERT (affected {affected} rows)"
            ))),
            Outcome::Ok(_) => Outcome::Err(Error::Custom(format!(
                "association in {table} was still present after DELETE (affected {affected} rows)"
            ))),
            failure => failure.map(|_| ()),
        }
    }
}

/// Execute a batch of link table operations.
#[tracing::instrument(level = "debug", skip(cx, conn, ops))]
pub async fn execute_link_table_ops<C: Connection>(
    cx: &Cx,
    conn: &C,
    ops: &[LinkTableOp],
) -> Outcome<usize, Error> {
    if ops.is_empty() {
        return Outcome::Ok(0);
    }

    tracing::info!(count = ops.len(), "Executing link table operations");

    let mut count = 0;
    for op in ops {
        match op.execute(cx, conn).await {
            Outcome::Ok(()) => count += 1,
            Outcome::Err(e) => return Outcome::Err(e),
            Outcome::Cancelled(r) => return Outcome::Cancelled(r),
            Outcome::Panicked(p) => return Outcome::Panicked(p),
        }
    }

    tracing::debug!(executed = count, "Link table operations complete");
    Outcome::Ok(count)
}

impl PendingOp {
    /// Get the table name for this operation.
    pub fn table(&self) -> &'static str {
        match self {
            PendingOp::Insert { table, .. } => table,
            PendingOp::Update { table, .. } => table,
            PendingOp::Delete { table, .. } => table,
        }
    }

    /// Get the object key for this operation.
    pub fn key(&self) -> ObjectKey {
        match self {
            PendingOp::Insert { key, .. } => *key,
            PendingOp::Update { key, .. } => *key,
            PendingOp::Delete { key, .. } => *key,
        }
    }

    /// Check if this is an insert operation.
    pub fn is_insert(&self) -> bool {
        matches!(self, PendingOp::Insert { .. })
    }

    /// Check if this is an update operation.
    pub fn is_update(&self) -> bool {
        matches!(self, PendingOp::Update { .. })
    }

    /// Check if this is a delete operation.
    pub fn is_delete(&self) -> bool {
        matches!(self, PendingOp::Delete { .. })
    }

    /// Generate the SQL that would be executed for this operation.
    ///
    /// This is useful for testing and debugging. For INSERT, this generates
    /// a single-row insert. For DELETE/UPDATE, the SQL matches what would be
    /// executed for a single operation.
    ///
    /// Returns a descriptive error string for invalid operations (e.g., empty
    /// pk_columns for DELETE/UPDATE, empty set_columns for UPDATE).
    pub fn to_sql(&self) -> String {
        match self {
            PendingOp::Insert {
                table,
                columns,
                values,
                ..
            } => {
                if columns.is_empty() {
                    return format!(
                        "-- ERROR: INSERT INTO {} with no columns",
                        quote_ident(table)
                    );
                }
                let col_list: String = columns
                    .iter()
                    .map(|c| quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let placeholders: Vec<String> =
                    (1..=values.len()).map(|i| format!("${}", i)).collect();
                format!(
                    "INSERT INTO {} ({}) VALUES ({})",
                    quote_ident(table),
                    col_list,
                    placeholders.join(", ")
                )
            }
            PendingOp::Delete {
                table, pk_columns, ..
            } => {
                if pk_columns.is_empty() {
                    return format!(
                        "-- ERROR: DELETE FROM {} with no pk_columns",
                        quote_ident(table)
                    );
                }
                if pk_columns.len() == 1 {
                    format!(
                        "DELETE FROM {} WHERE {} IN ($1)",
                        quote_ident(table),
                        quote_ident(pk_columns[0])
                    )
                } else {
                    let where_clause: String = pk_columns
                        .iter()
                        .enumerate()
                        .map(|(i, col)| format!("{} = ${}", quote_ident(col), i + 1))
                        .collect::<Vec<_>>()
                        .join(" AND ");
                    format!("DELETE FROM {} WHERE {}", quote_ident(table), where_clause)
                }
            }
            PendingOp::Update {
                table,
                pk_columns,
                set_columns,
                ..
            } => {
                if pk_columns.is_empty() {
                    return format!("-- ERROR: UPDATE {} with no pk_columns", quote_ident(table));
                }
                if set_columns.is_empty() {
                    return format!(
                        "-- ERROR: UPDATE {} with no set_columns",
                        quote_ident(table)
                    );
                }
                let mut param_idx = 1;
                let set_clause: String = set_columns
                    .iter()
                    .map(|col| {
                        let s = format!("{} = ${}", quote_ident(col), param_idx);
                        param_idx += 1;
                        s
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let where_clause: String = pk_columns
                    .iter()
                    .map(|col| {
                        let s = format!("{} = ${}", quote_ident(col), param_idx);
                        param_idx += 1;
                        s
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ");
                format!(
                    "UPDATE {} SET {} WHERE {}",
                    quote_ident(table),
                    set_clause,
                    where_clause
                )
            }
        }
    }
}

/// Builds a dependency graph and orders operations for flush.
///
/// Uses table foreign key relationships to determine correct ordering:
/// - Parents must be inserted before children
/// - Children must be deleted before parents
#[derive(Debug, Default)]
pub struct FlushOrderer {
    /// Table -> tables it depends on (has FK to).
    dependencies: HashMap<&'static str, Vec<&'static str>>,
}

impl FlushOrderer {
    /// Create a new flush orderer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a model type's dependencies.
    ///
    /// Extracts foreign key relationships from the model's field metadata.
    pub fn register_model<T: Model>(&mut self) {
        let table = T::TABLE_NAME;
        let deps: Vec<&'static str> = T::fields()
            .iter()
            .filter_map(|f| f.foreign_key)
            .filter_map(|fk| fk.split('.').next())
            .collect();
        self.dependencies.insert(table, deps);
    }

    /// Register a table's dependencies directly.
    pub fn register_table(&mut self, table: &'static str, depends_on: Vec<&'static str>) {
        self.dependencies.insert(table, depends_on);
    }

    /// Order operations into a flush plan.
    ///
    /// Returns operations grouped and sorted:
    /// - Deletes: child-first, following the complete dependency graph
    /// - Inserts: parent-first, following the complete dependency graph
    /// - Updates: in their original order
    ///
    /// Independent tables keep their first-seen priority. Rows for the same
    /// table retain their order and remain adjacent for batching. Dependencies
    /// on tables without operations in that group do not require ordering.
    /// A cycle among active tables returns an error before any SQL is executed.
    #[allow(clippy::result_large_err)]
    pub fn order(&self, ops: Vec<PendingOp>) -> Result<FlushPlan, Error> {
        let mut deletes = Vec::new();
        let mut inserts = Vec::new();
        let mut updates = Vec::new();

        for op in ops {
            match op {
                PendingOp::Delete { .. } => deletes.push(op),
                PendingOp::Insert { .. } => inserts.push(op),
                PendingOp::Update { .. } => updates.push(op),
            }
        }

        self.order_by_dependencies(&mut deletes, true)?;
        self.order_by_dependencies(&mut inserts, false)?;

        Ok(FlushPlan {
            deletes,
            inserts,
            updates,
        })
    }

    #[allow(clippy::result_large_err)]
    fn order_by_dependencies(
        &self,
        ops: &mut [PendingOp],
        children_first: bool,
    ) -> Result<(), Error> {
        let mut tables = Vec::new();
        let mut positions = HashMap::new();
        for op in ops.iter() {
            let table = op.table();
            if !positions.contains_key(table) {
                positions.insert(table, tables.len());
                tables.push(table);
            }
        }

        let mut outgoing = vec![Vec::new(); tables.len()];
        for (child, &table) in tables.iter().enumerate() {
            if let Some(parents) = self.dependencies.get(table) {
                for &parent in parents {
                    let Some(&parent_index) = positions.get(parent) else {
                        continue;
                    };
                    let (before, after) = if children_first {
                        (child, parent_index)
                    } else {
                        (parent_index, child)
                    };
                    // Several FK columns can point at the same parent table.
                    // They represent one ordering edge, not several blockers.
                    if !outgoing[before].contains(&after) {
                        outgoing[before].push(after);
                    }
                }
            }
        }

        let ranks = dependency_ranks(&tables, &outgoing)?;

        // Stable sorting preserves row order within each table, including
        // heterogeneous INSERT column shapes that will form separate batches.
        ops.sort_by_key(|op| ranks[positions[op.table()]]);
        Ok(())
    }
}

/// A plan for executing writes whose primary keys are already known.
///
/// The caller owns the transaction and must roll it back after an execution
/// error or cancellation. This low-level plan does not hydrate generated keys;
/// use [`crate::Session`] for generated identities and automatic recovery.
#[derive(Debug, Default)]
pub struct FlushPlan {
    /// Delete operations (ordered child-first).
    pub deletes: Vec<PendingOp>,
    /// Insert operations (ordered parent-first).
    pub inserts: Vec<PendingOp>,
    /// Update operations (any order).
    pub updates: Vec<PendingOp>,
}

impl FlushPlan {
    /// Create an empty flush plan.
    pub fn new() -> Self {
        Self::default()
    }

    /// Check if the plan has any operations.
    pub fn is_empty(&self) -> bool {
        self.deletes.is_empty() && self.inserts.is_empty() && self.updates.is_empty()
    }

    /// Total number of operations in the plan.
    pub fn len(&self) -> usize {
        self.deletes.len() + self.inserts.len() + self.updates.len()
    }

    /// Validate every operation before any database statement is executed.
    ///
    /// Rejects transient identities, incomplete WHERE keys, inconsistent column
    /// shapes, and DEFAULT values that must be represented by omitted INSERT
    /// columns instead of bound parameters.
    #[allow(clippy::result_large_err)]
    pub fn validate(&self) -> Result<(), Error> {
        if self.deletes.iter().any(|op| !op.is_delete())
            || self.inserts.iter().any(|op| !op.is_insert())
            || self.updates.iter().any(|op| !op.is_update())
        {
            return Err(Error::Custom(
                "operation is in the wrong flush-plan group".to_string(),
            ));
        }
        for op in self
            .deletes
            .iter()
            .chain(&self.inserts)
            .chain(&self.updates)
        {
            op.key().require_persistent()?;
            if let PendingOp::Delete {
                pk_columns,
                pk_values,
                ..
            }
            | PendingOp::Update {
                pk_columns,
                pk_values,
                ..
            } = op
            {
                if pk_columns.is_empty()
                    || pk_columns.len() != pk_values.len()
                    || pk_values
                        .iter()
                        .any(|value| matches!(value, Value::Null | Value::Default))
                {
                    return Err(Error::Custom(format!(
                        "flush operation on {} requires a complete primary key",
                        op.table()
                    )));
                }
            }
            if let PendingOp::Insert {
                columns, values, ..
            }
            | PendingOp::Update {
                set_columns: columns,
                set_values: values,
                ..
            } = op
            {
                if columns.is_empty() || columns.len() != values.len() {
                    return Err(Error::Custom(format!(
                        "flush operation on {} has an invalid column/value shape",
                        op.table()
                    )));
                }
                if values.iter().any(|value| matches!(value, Value::Default)) {
                    return Err(Error::Custom(format!(
                        "DEFAULT cannot be bound in a flush operation on {}; omit defaulted INSERT columns",
                        op.table()
                    )));
                }
            }
            if let PendingOp::Update {
                pk_columns,
                set_columns,
                ..
            } = op
                && set_columns.iter().any(|column| pk_columns.contains(column))
            {
                return Err(Error::Custom(format!(
                    "flush UPDATE cannot change the primary key of {}",
                    op.table()
                )));
            }
        }
        Ok(())
    }

    /// Execute the flush plan directly on a connection.
    ///
    /// Validation completes before the first statement. For an acquired
    /// transaction, use [`Self::execute_in_transaction`] so statements use its
    /// guard instead of trying to reacquire the underlying connection lock.
    #[tracing::instrument(level = "info", skip(self, cx, conn))]
    pub async fn execute<C: Connection>(&self, cx: &Cx, conn: &C) -> Outcome<FlushResult, Error> {
        let executor = ConnectionExecutor(conn);
        self.execute_with(cx, &executor).await
    }

    /// Execute a plan through an existing transaction's statement interface.
    ///
    /// Obtain `dialect` from the connection before beginning the transaction.
    /// The caller commits after success or rolls back after any error or
    /// cancellation; this method never commits or releases the transaction.
    #[tracing::instrument(level = "info", skip(self, cx, transaction))]
    pub async fn execute_in_transaction<T: TransactionOps>(
        &self,
        cx: &Cx,
        dialect: Dialect,
        transaction: &T,
    ) -> Outcome<FlushResult, Error> {
        let executor = TransactionExecutor {
            transaction,
            dialect,
        };
        self.execute_with(cx, &executor).await
    }

    async fn execute_with<C: FlushExecutor>(
        &self,
        cx: &Cx,
        conn: &C,
    ) -> Outcome<FlushResult, Error> {
        if let Err(error) = self.validate() {
            return Outcome::Err(error);
        }
        tracing::info!(
            deletes = self.deletes.len(),
            inserts = self.inserts.len(),
            updates = self.updates.len(),
            "Executing flush plan"
        );

        let start = std::time::Instant::now();
        let mut result = FlushResult::default();

        // 1. Execute deletes (batched by table)
        for batch in Self::batch_by_table(&self.deletes) {
            match Self::execute_delete_batch(cx, conn, &batch).await {
                Outcome::Ok(count) => result.deleted += count,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }

        // 2. Execute inserts (batched by table)
        for batch in Self::batch_by_table(&self.inserts) {
            match Self::execute_insert_batch(cx, conn, &batch).await {
                Outcome::Ok(count) => result.inserted += count,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }

        // 3. Execute updates (one at a time - different columns may be dirty)
        for op in &self.updates {
            match Self::execute_update(cx, conn, op).await {
                Outcome::Ok(()) => result.updated += 1,
                Outcome::Err(e) => return Outcome::Err(e),
                Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                Outcome::Panicked(p) => return Outcome::Panicked(p),
            }
        }

        tracing::info!(
            elapsed_ms = start.elapsed().as_millis(),
            inserted = result.inserted,
            updated = result.updated,
            deleted = result.deleted,
            "Flush complete"
        );

        Outcome::Ok(result)
    }

    /// Group adjacent operations with the same table and writable column shape.
    /// Defaulted INSERT columns can differ between rows in the same table.
    fn batch_by_table(ops: &[PendingOp]) -> Vec<Vec<&PendingOp>> {
        if ops.is_empty() {
            return Vec::new();
        }

        let mut batches: Vec<Vec<&PendingOp>> = Vec::new();
        let mut current_table: Option<&'static str> = None;
        let mut current_batch: Vec<&PendingOp> = Vec::new();

        for op in ops {
            let table = op.table();
            let same_shape = match (current_batch.last().copied(), op) {
                (
                    Some(PendingOp::Insert { columns, .. }),
                    PendingOp::Insert { columns: next, .. },
                ) => columns == next,
                (
                    Some(PendingOp::Delete { pk_columns, .. }),
                    PendingOp::Delete {
                        pk_columns: next, ..
                    },
                ) => pk_columns == next,
                (Some(PendingOp::Update { .. }), PendingOp::Update { .. }) => true,
                _ => false,
            };
            if current_table == Some(table) && same_shape {
                current_batch.push(op);
            } else {
                if !current_batch.is_empty() {
                    batches.push(current_batch);
                }
                current_batch = vec![op];
                current_table = Some(table);
            }
        }

        if !current_batch.is_empty() {
            batches.push(current_batch);
        }

        batches
    }

    #[allow(clippy::result_large_err)]
    fn build_insert_batch_sql(
        dialect: sqlmodel_core::Dialect,
        ops: &[&PendingOp],
    ) -> Result<(String, Vec<Value>), Error> {
        let table = ops[0].table();
        let PendingOp::Insert { columns, .. } = ops[0] else {
            return Err(Error::Custom("expected insert operation".to_string()));
        };

        let col_list: String = columns
            .iter()
            .map(|c| dialect.quote_identifier(c))
            .collect::<Vec<_>>()
            .join(", ");

        let mut sql = format!(
            "INSERT INTO {} ({}) VALUES ",
            dialect.quote_identifier(table),
            col_list
        );
        let mut params: Vec<Value> = Vec::new();
        let mut param_idx = 1;

        for (i, op) in ops.iter().enumerate() {
            let PendingOp::Insert {
                columns: row_columns,
                values,
                ..
            } = op
            else {
                return Err(Error::Custom(
                    "mixed operation kinds in insert batch".to_string(),
                ));
            };

            if row_columns != columns {
                return Err(Error::Custom(format!(
                    "inconsistent insert columns in flush batch for table {table}"
                )));
            }
            if values.len() != columns.len() {
                return Err(Error::Custom(format!(
                    "insert column/value length mismatch for table {table}: {} columns vs {} values",
                    columns.len(),
                    values.len()
                )));
            }

            if i > 0 {
                sql.push_str(", ");
            }
            let placeholders: Vec<String> = (0..values.len())
                .map(|_| {
                    let p = dialect.placeholder(param_idx);
                    param_idx += 1;
                    p
                })
                .collect();
            sql.push('(');
            sql.push_str(&placeholders.join(", "));
            sql.push(')');
            params.extend(values.iter().cloned());
        }

        Ok((sql, params))
    }

    #[allow(clippy::result_large_err)]
    fn build_delete_batch_sql(
        dialect: sqlmodel_core::Dialect,
        ops: &[&PendingOp],
    ) -> Result<Option<(String, Vec<Value>, usize)>, Error> {
        let table = ops[0].table();
        let PendingOp::Delete { pk_columns, .. } = ops[0] else {
            return Err(Error::Custom("expected delete operation".to_string()));
        };

        // No PK means no safe WHERE clause.
        if pk_columns.is_empty() {
            tracing::warn!(
                table = table,
                count = ops.len(),
                "Skipping DELETE batch for table without primary key - cannot identify rows"
            );
            return Ok(None);
        }

        if pk_columns.len() == 1 {
            let pk_col = pk_columns[0];
            let mut params: Vec<Value> = Vec::new();
            let placeholders: Vec<String> = ops
                .iter()
                .filter_map(|op| {
                    if let PendingOp::Delete {
                        pk_columns: row_pk_columns,
                        pk_values,
                        ..
                    } = op
                    {
                        if row_pk_columns != pk_columns {
                            return None;
                        }
                        if pk_values.len() != 1 {
                            return None;
                        }
                        params.push(pk_values[0].clone());
                        return Some(dialect.placeholder(params.len()));
                    }
                    None
                })
                .collect();

            if placeholders.is_empty() {
                return Ok(None);
            }

            let actual_count = params.len();
            let sql = format!(
                "DELETE FROM {} WHERE {} IN ({})",
                dialect.quote_identifier(table),
                dialect.quote_identifier(pk_col),
                placeholders.join(", ")
            );
            return Ok(Some((sql, params, actual_count)));
        }

        Err(Error::Custom(
            "composite delete batch must be handled per-row".to_string(),
        ))
    }

    #[allow(clippy::result_large_err)]
    fn build_update_sql(
        dialect: sqlmodel_core::Dialect,
        op: &PendingOp,
    ) -> Result<Option<(String, Vec<Value>)>, Error> {
        let PendingOp::Update {
            table,
            pk_columns,
            pk_values,
            set_columns,
            set_values,
            ..
        } = op
        else {
            return Ok(None);
        };

        // No PK means no safe WHERE clause.
        if pk_columns.is_empty() || pk_values.is_empty() {
            tracing::warn!(
                table = *table,
                "Skipping UPDATE for row without primary key - cannot identify row"
            );
            return Ok(None);
        }
        if set_columns.is_empty() {
            return Ok(None);
        }

        if pk_columns.len() != pk_values.len() {
            return Err(Error::Custom(format!(
                "update primary key column/value length mismatch for table {table}: {} columns vs {} values",
                pk_columns.len(),
                pk_values.len()
            )));
        }
        if set_columns.len() != set_values.len() {
            return Err(Error::Custom(format!(
                "update set column/value length mismatch for table {table}: {} columns vs {} values",
                set_columns.len(),
                set_values.len()
            )));
        }

        let mut param_idx = 1;
        let set_clause: String = set_columns
            .iter()
            .map(|col| {
                let clause = format!(
                    "{} = {}",
                    dialect.quote_identifier(col),
                    dialect.placeholder(param_idx)
                );
                param_idx += 1;
                clause
            })
            .collect::<Vec<_>>()
            .join(", ");

        let where_clause: String = pk_columns
            .iter()
            .map(|col| {
                let clause = format!(
                    "{} = {}",
                    dialect.quote_identifier(col),
                    dialect.placeholder(param_idx)
                );
                param_idx += 1;
                clause
            })
            .collect::<Vec<_>>()
            .join(" AND ");

        let sql = format!(
            "UPDATE {} SET {} WHERE {}",
            dialect.quote_identifier(table),
            set_clause,
            where_clause
        );

        let mut params: Vec<Value> = set_values.clone();
        params.extend(pk_values.iter().cloned());

        Ok(Some((sql, params)))
    }

    /// Execute a batch of insert operations.
    #[tracing::instrument(level = "debug", skip(cx, conn, ops))]
    async fn execute_insert_batch<C: FlushExecutor>(
        cx: &Cx,
        conn: &C,
        ops: &[&PendingOp],
    ) -> Outcome<usize, Error> {
        if ops.is_empty() {
            return Outcome::Ok(0);
        }

        let table = ops[0].table();
        let PendingOp::Insert { .. } = ops[0] else {
            return Outcome::Ok(0);
        };

        tracing::debug!(table = table, count = ops.len(), "Executing insert batch");
        let dialect = conn.dialect();
        let (sql, params) = match Self::build_insert_batch_sql(dialect, ops) {
            Ok(v) => v,
            Err(e) => return Outcome::Err(e),
        };

        match conn.execute(cx, &sql, &params).await {
            Outcome::Ok(_) => Outcome::Ok(ops.len()),
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }

    /// Execute a batch of delete operations.
    #[tracing::instrument(level = "debug", skip(cx, conn, ops))]
    async fn execute_delete_batch<C: FlushExecutor>(
        cx: &Cx,
        conn: &C,
        ops: &[&PendingOp],
    ) -> Outcome<usize, Error> {
        if ops.is_empty() {
            return Outcome::Ok(0);
        }

        let table = ops[0].table();
        let PendingOp::Delete { pk_columns, .. } = ops[0] else {
            return Outcome::Ok(0);
        };

        // Skip if no primary key columns - cannot safely DELETE without WHERE clause
        if pk_columns.is_empty() {
            tracing::warn!(
                table = table,
                count = ops.len(),
                "Skipping DELETE batch for table without primary key - cannot identify rows"
            );
            return Outcome::Ok(0);
        }

        tracing::debug!(table = table, count = ops.len(), "Executing delete batch");
        let dialect = conn.dialect();

        // For simple single-column PK, use IN clause
        // DELETE FROM table WHERE pk IN ($1, $2, $3, ...)
        if pk_columns.len() == 1 {
            let (sql, params, actual_count) = match Self::build_delete_batch_sql(dialect, ops) {
                Ok(Some(v)) => v,
                Ok(None) => return Outcome::Ok(0),
                Err(e) => return Outcome::Err(e),
            };

            match conn.execute(cx, &sql, &params).await {
                // Return actual count of items in IN clause, not ops.len()
                // (some ops may have been filtered out due to empty pk_values)
                Outcome::Ok(_) => Outcome::Ok(actual_count),
                Outcome::Err(e) => Outcome::Err(e),
                Outcome::Cancelled(r) => Outcome::Cancelled(r),
                Outcome::Panicked(p) => Outcome::Panicked(p),
            }
        } else {
            // Composite PK: execute individual deletes
            let mut deleted = 0;
            for op in ops {
                if let PendingOp::Delete {
                    pk_columns,
                    pk_values,
                    ..
                } = op
                {
                    // Skip if pk_values is empty - would cause parameter mismatch
                    if pk_values.is_empty() {
                        tracing::warn!(
                            table = table,
                            "Skipping DELETE for row with empty primary key values"
                        );
                        continue;
                    }
                    if pk_values.len() != pk_columns.len() {
                        return Outcome::Err(Error::Custom(format!(
                            "delete primary key column/value length mismatch for table {table}: {} columns vs {} values",
                            pk_columns.len(),
                            pk_values.len()
                        )));
                    }

                    let where_clause: String = pk_columns
                        .iter()
                        .enumerate()
                        .map(|(i, col)| {
                            format!(
                                "{} = {}",
                                dialect.quote_identifier(col),
                                dialect.placeholder(i + 1)
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(" AND ");

                    let sql = format!(
                        "DELETE FROM {} WHERE {}",
                        dialect.quote_identifier(table),
                        where_clause
                    );

                    match conn.execute(cx, &sql, pk_values).await {
                        Outcome::Ok(_) => deleted += 1,
                        Outcome::Err(e) => return Outcome::Err(e),
                        Outcome::Cancelled(r) => return Outcome::Cancelled(r),
                        Outcome::Panicked(p) => return Outcome::Panicked(p),
                    }
                }
            }
            Outcome::Ok(deleted)
        }
    }

    /// Execute a single update operation.
    #[tracing::instrument(level = "debug", skip(cx, conn, op))]
    async fn execute_update<C: FlushExecutor>(
        cx: &Cx,
        conn: &C,
        op: &PendingOp,
    ) -> Outcome<(), Error> {
        let PendingOp::Update { table, .. } = op else {
            return Outcome::Ok(());
        };

        tracing::debug!(table = *table, "Executing update");
        let dialect = conn.dialect();
        let (sql, params) = match Self::build_update_sql(dialect, op) {
            Ok(Some(v)) => v,
            Ok(None) => return Outcome::Ok(()),
            Err(e) => return Outcome::Err(e),
        };

        match conn.execute(cx, &sql, &params).await {
            Outcome::Ok(_) => Outcome::Ok(()),
            Outcome::Err(e) => Outcome::Err(e),
            Outcome::Cancelled(r) => Outcome::Cancelled(r),
            Outcome::Panicked(p) => Outcome::Panicked(p),
        }
    }
}

/// Result of a flush operation.
#[derive(Debug, Default, Clone, Copy)]
pub struct FlushResult {
    /// Number of rows inserted.
    pub inserted: usize,
    /// Number of rows updated.
    pub updated: usize,
    /// Number of rows deleted.
    pub deleted: usize,
}

impl FlushResult {
    /// Create a new empty result.
    pub fn new() -> Self {
        Self::default()
    }

    /// Total number of operations performed.
    pub fn total(&self) -> usize {
        self.inserted + self.updated + self.deleted
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlmodel_core::{FieldInfo, Row};
    use std::any::TypeId;

    // Mock models for testing
    struct Team;
    struct Hero;

    impl Model for Team {
        const TABLE_NAME: &'static str = "teams";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: [FieldInfo; 1] =
                [FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true)
                    .auto_increment(true)];
            &FIELDS
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn from_row(_row: &Row) -> Result<Self, sqlmodel_core::Error> {
            Ok(Team)
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    impl Model for Hero {
        const TABLE_NAME: &'static str = "heroes";
        const PRIMARY_KEY: &'static [&'static str] = &["id"];

        fn fields() -> &'static [FieldInfo] {
            static FIELDS: [FieldInfo; 2] = [
                FieldInfo::new("id", "id", sqlmodel_core::SqlType::BigInt)
                    .primary_key(true)
                    .auto_increment(true),
                FieldInfo::new("team_id", "team_id", sqlmodel_core::SqlType::BigInt)
                    .nullable(true)
                    .foreign_key("teams.id"),
            ];
            &FIELDS
        }

        fn primary_key_value(&self) -> Vec<Value> {
            vec![]
        }

        fn from_row(_row: &Row) -> Result<Self, sqlmodel_core::Error> {
            Ok(Hero)
        }

        fn to_row(&self) -> Vec<(&'static str, Value)> {
            vec![]
        }

        fn is_new(&self) -> bool {
            true
        }
    }

    fn make_insert(table: &'static str, pk: i64) -> PendingOp {
        PendingOp::Insert {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: pk as u64,
                transient: false,
            },
            table,
            columns: vec!["id", "name"],
            values: vec![Value::BigInt(pk), Value::Text("Test".to_string())],
        }
    }

    fn make_delete(table: &'static str, pk: i64) -> PendingOp {
        PendingOp::Delete {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: pk as u64,
                transient: false,
            },
            table,
            pk_columns: vec!["id"],
            pk_values: vec![Value::BigInt(pk)],
        }
    }

    fn make_update(table: &'static str, pk: i64) -> PendingOp {
        PendingOp::Update {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: pk as u64,
                transient: false,
            },
            table,
            pk_columns: vec!["id"],
            pk_values: vec![Value::BigInt(pk)],
            set_columns: vec!["name"],
            set_values: vec![Value::Text("Updated".to_string())],
        }
    }

    #[test]
    fn test_pending_op_table_accessor() {
        let insert = make_insert("teams", 1);
        assert_eq!(insert.table(), "teams");

        let delete = make_delete("heroes", 2);
        assert_eq!(delete.table(), "heroes");

        let update = make_update("teams", 3);
        assert_eq!(update.table(), "teams");
    }

    #[test]
    fn test_pending_op_type_checks() {
        let insert = make_insert("teams", 1);
        assert!(insert.is_insert());
        assert!(!insert.is_update());
        assert!(!insert.is_delete());

        let update = make_update("teams", 1);
        assert!(update.is_update());
        assert!(!update.is_insert());
        assert!(!update.is_delete());

        let delete = make_delete("teams", 1);
        assert!(delete.is_delete());
        assert!(!delete.is_insert());
        assert!(!delete.is_update());
    }

    #[test]
    fn test_orderer_simple_no_deps() {
        let orderer = FlushOrderer::new();
        let ops = vec![
            make_insert("teams", 1),
            make_insert("teams", 2),
            make_delete("teams", 3),
        ];

        let plan = orderer.order(ops).unwrap();
        assert_eq!(plan.inserts.len(), 2);
        assert_eq!(plan.deletes.len(), 1);
        assert_eq!(plan.updates.len(), 0);
    }

    #[test]
    fn test_orderer_parent_child_inserts() {
        let mut orderer = FlushOrderer::new();
        orderer.register_model::<Team>();
        orderer.register_model::<Hero>();

        // Add child insert first, then parent
        let ops = vec![
            make_insert("heroes", 1), // Has FK to teams
            make_insert("teams", 1),  // No FK
        ];

        let plan = orderer.order(ops).unwrap();

        // Teams must precede the referencing heroes.
        assert_eq!(plan.inserts[0].table(), "teams");
        assert_eq!(plan.inserts[1].table(), "heroes");
    }

    #[test]
    fn test_orderer_parent_child_deletes() {
        let mut orderer = FlushOrderer::new();
        orderer.register_model::<Team>();
        orderer.register_model::<Hero>();

        // Add parent delete first, then child
        let ops = vec![
            make_delete("teams", 1),  // No FK
            make_delete("heroes", 1), // Has FK to teams
        ];

        let plan = orderer.order(ops).unwrap();

        // Referencing heroes must be deleted before teams.
        assert_eq!(plan.deletes[0].table(), "heroes");
        assert_eq!(plan.deletes[1].table(), "teams");
    }

    #[test]
    fn topological_order_handles_reversed_three_level_dependencies() {
        let mut orderer = FlushOrderer::new();
        orderer.register_table("roots", vec![]);
        orderer.register_table("branches", vec!["roots"]);
        orderer.register_table("leaves", vec!["branches"]);
        let plan = orderer
            .order(vec![
                make_insert("leaves", 3),
                make_insert("branches", 2),
                make_insert("roots", 1),
                make_delete("roots", 4),
                make_delete("branches", 5),
                make_delete("leaves", 6),
                make_update("leaves", 7),
                make_update("roots", 8),
            ])
            .unwrap();
        assert_eq!(
            plan.inserts
                .iter()
                .map(PendingOp::table)
                .collect::<Vec<_>>(),
            ["roots", "branches", "leaves"]
        );
        assert_eq!(
            plan.deletes
                .iter()
                .map(PendingOp::table)
                .collect::<Vec<_>>(),
            ["leaves", "branches", "roots"]
        );
        assert_eq!(
            plan.updates
                .iter()
                .map(PendingOp::table)
                .collect::<Vec<_>>(),
            ["leaves", "roots"]
        );
    }

    #[test]
    fn diamond_dependencies_preserve_same_table_rows_and_stable_ready_priority() {
        let mut orderer = FlushOrderer::new();
        orderer.register_table("roots", vec![]);
        orderer.register_table("left", vec!["roots"]);
        orderer.register_table("right", vec!["roots"]);
        orderer.register_table("leaves", vec!["left", "right", "left"]);
        let ops = vec![
            make_insert("leaves", 11),
            make_insert("left", 12),
            make_insert("roots", 13),
            make_insert("right", 14),
            make_insert("leaves", 21),
            make_insert("left", 22),
            make_insert("roots", 23),
            make_insert("right", 24),
            make_delete("roots", 31),
            make_delete("right", 32),
            make_delete("left", 33),
            make_delete("leaves", 34),
            make_delete("roots", 41),
            make_delete("right", 42),
            make_delete("left", 43),
            make_delete("leaves", 44),
        ];
        let plan = orderer.order(ops).unwrap();
        assert_eq!(
            plan.inserts
                .iter()
                .map(|op| (op.table(), op.key().pk_hash()))
                .collect::<Vec<_>>(),
            [
                ("roots", 13),
                ("roots", 23),
                ("left", 12),
                ("left", 22),
                ("right", 14),
                ("right", 24),
                ("leaves", 11),
                ("leaves", 21),
            ]
        );
        assert_eq!(
            plan.deletes
                .iter()
                .map(|op| (op.table(), op.key().pk_hash()))
                .collect::<Vec<_>>(),
            [
                ("leaves", 34),
                ("leaves", 44),
                ("right", 32),
                ("right", 42),
                ("left", 33),
                ("left", 43),
                ("roots", 31),
                ("roots", 41),
            ]
        );
        assert_eq!(FlushPlan::batch_by_table(&plan.inserts).len(), 4);
        assert_eq!(FlushPlan::batch_by_table(&plan.deletes).len(), 4);
    }

    #[test]
    fn database_managed_delete_cycles_keep_external_dependencies() {
        // The two cycle rows may cascade-delete one another. Their restrictive
        // child must still be deleted before either one, not merely before row 0.
        let ranks = delete_dependency_ranks(
            &["cycle_a", "cycle_b", "restrictive_child"],
            &[vec![1], vec![0], vec![0]],
            &[vec![], vec![], vec![0]],
            &[vec![1], vec![0], vec![]],
        )
        .unwrap();
        assert_eq!(ranks, [1, 2, 0]);
    }

    #[test]
    fn acyclic_cascades_keep_restrictive_grandchildren_before_parents() {
        // Root deletion cascades to the middle row, whose child is RESTRICT.
        // Omitting managed edges globally would incorrectly put root first.
        let ranks = delete_dependency_ranks(
            &["root", "cascade_child", "restrictive_grandchild"],
            &[vec![], vec![0], vec![1]],
            &[vec![], vec![], vec![1]],
            &[vec![], vec![0], vec![]],
        )
        .unwrap();
        assert_eq!(ranks, [2, 1, 0]);
    }

    #[test]
    fn delete_cycle_relaxation_preserves_required_internal_order() {
        let tables = ["first", "second"];
        let edges = [vec![1], vec![0]];
        let ranks =
            delete_dependency_ranks(&tables, &edges, &[vec![1], vec![]], &[vec![], vec![0]])
                .unwrap();
        assert_eq!(ranks, [0, 1]);
        assert!(delete_dependency_ranks(&tables, &edges, &edges, &[vec![], vec![]]).is_err());
    }

    #[test]
    fn delete_cycle_cascades_wait_for_internal_restrictive_predecessors() {
        // Removing A cascades to B. B also references the prerequisite with
        // CASCADE, making all three one component. The prerequisite's RESTRICT
        // reference to B must disappear before A can trigger that cascade.
        let ranks = delete_dependency_ranks(
            &["a", "b", "prerequisite"],
            &[vec![1], vec![0, 2], vec![1]],
            &[vec![], vec![], vec![1]],
            &[vec![1], vec![0, 2], vec![]],
        )
        .unwrap();
        assert_eq!(ranks, [1, 2, 0]);
    }

    #[test]
    fn active_dependency_cycles_fail_before_producing_a_flush_plan() {
        let mut orderer = FlushOrderer::new();
        orderer.register_table("a", vec!["b"]);
        orderer.register_table("b", vec!["a"]);
        for ops in [
            vec![make_insert("b", 1), make_insert("a", 2)],
            vec![make_delete("a", 1), make_delete("b", 2)],
        ] {
            let error = orderer.order(ops).unwrap_err().to_string();
            assert!(error.contains("cycle"), "{error}");
            assert!(
                error.ends_with("a, b") || error.ends_with("b, a"),
                "{error}"
            );
        }
        orderer.register_table("self_ref", vec!["self_ref"]);
        assert!(orderer.order(vec![make_insert("self_ref", 3)]).is_err());

        // Existing referenced rows need no pending INSERT. Registered cycles
        // outside the active group and update-only work do not block this plan.
        let plan = orderer
            .order(vec![
                make_insert("independent", 4),
                make_insert("a", 5),
                make_update("a", 6),
                make_update("b", 7),
            ])
            .unwrap();
        assert_eq!(
            plan.inserts
                .iter()
                .map(PendingOp::table)
                .collect::<Vec<_>>(),
            ["independent", "a"]
        );
        assert_eq!(plan.updates.len(), 2);
    }

    #[test]
    fn test_batch_by_table_groups_correctly() {
        let ops = vec![
            make_insert("teams", 1),
            make_insert("teams", 2),
            make_insert("heroes", 1),
            make_insert("heroes", 2),
            make_insert("teams", 3),
        ];

        let batches = FlushPlan::batch_by_table(&ops);

        // Should group consecutive same-table ops
        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0].len(), 2); // teams 1, 2
        assert_eq!(batches[1].len(), 2); // heroes 1, 2
        assert_eq!(batches[2].len(), 1); // teams 3
    }

    #[test]
    fn test_batch_empty_returns_empty() {
        let ops: Vec<PendingOp> = vec![];
        let batches = FlushPlan::batch_by_table(&ops);
        assert!(batches.is_empty());
    }

    #[test]
    fn insert_batches_split_when_database_default_columns_differ() {
        let first = make_insert("teams", 1);
        let mut defaulted = make_insert("teams", 2);
        if let PendingOp::Insert {
            columns, values, ..
        } = &mut defaulted
        {
            columns.pop();
            values.pop();
        }
        let third = make_insert("teams", 3);
        let ops = vec![first, defaulted, third];
        let batches = FlushPlan::batch_by_table(&ops);
        assert_eq!(batches.len(), 3);
        for dialect in [
            sqlmodel_core::Dialect::Postgres,
            sqlmodel_core::Dialect::Sqlite,
            sqlmodel_core::Dialect::Mysql,
        ] {
            let statements: Vec<_> = batches
                .iter()
                .map(|batch| FlushPlan::build_insert_batch_sql(dialect, batch).unwrap())
                .collect();
            assert_eq!(statements[0].1.len(), 2);
            assert_eq!(statements[1].1, vec![Value::BigInt(2)]);
            assert!(!statements[1].0.contains("name"));
            assert_eq!(statements[2].1.len(), 2);
        }
    }

    #[test]
    fn plan_validation_rejects_incomplete_and_generated_identities() {
        let valid_delete = make_delete("teams", 1);
        let mut unsaved = make_insert("teams", 2);
        if let PendingOp::Insert { key, .. } = &mut unsaved {
            *key = ObjectKey::from_pk::<Team>(&[Value::Null]);
        }
        let plan = FlushPlan {
            deletes: vec![valid_delete.clone()],
            inserts: vec![unsaved],
            updates: vec![],
        };
        assert!(plan.validate().is_err());

        for value in [Value::Null, Value::Default] {
            let mut invalid = make_delete("teams", 2);
            if let PendingOp::Delete { pk_values, .. } = &mut invalid {
                pk_values[0] = value;
            }
            assert!(
                FlushPlan {
                    deletes: vec![valid_delete.clone(), invalid],
                    inserts: vec![],
                    updates: vec![]
                }
                .validate()
                .is_err()
            );
        }
        let mut invalid = make_insert("teams", 2);
        if let PendingOp::Insert { values, .. } = &mut invalid {
            values[1] = Value::Default;
        }
        assert!(
            FlushPlan {
                deletes: vec![],
                inserts: vec![invalid],
                updates: vec![]
            }
            .validate()
            .is_err()
        );
        let mut invalid = make_update("teams", 2);
        if let PendingOp::Update { set_columns, .. } = &mut invalid {
            set_columns[0] = "id";
        }
        assert!(
            FlushPlan {
                deletes: vec![],
                inserts: vec![],
                updates: vec![invalid]
            }
            .validate()
            .is_err()
        );
        assert!(
            FlushPlan {
                deletes: vec![valid_delete],
                inserts: vec![make_insert("teams", 2)],
                updates: vec![make_update("teams", 3)]
            }
            .validate()
            .is_ok()
        );
    }

    #[derive(Default)]
    struct RecordingTransaction {
        statements: std::sync::Mutex<Vec<(String, Vec<Value>)>>,
    }

    impl TransactionOps for RecordingTransaction {
        async fn query(&self, _cx: &Cx, _sql: &str, _params: &[Value]) -> Outcome<Vec<Row>, Error> {
            Outcome::Err(Error::Custom("unexpected transaction query".to_string()))
        }
        async fn query_one(
            &self,
            _cx: &Cx,
            _sql: &str,
            _params: &[Value],
        ) -> Outcome<Option<Row>, Error> {
            Outcome::Err(Error::Custom(
                "unexpected transaction query_one".to_string(),
            ))
        }
        async fn execute(&self, _cx: &Cx, sql: &str, params: &[Value]) -> Outcome<u64, Error> {
            self.statements
                .lock()
                .unwrap()
                .push((sql.to_string(), params.to_vec()));
            Outcome::Ok(1)
        }
        async fn savepoint(&self, _cx: &Cx, _name: &str) -> Outcome<(), Error> {
            Outcome::Err(Error::Custom(
                "unexpected transaction savepoint".to_string(),
            ))
        }
        async fn rollback_to(&self, _cx: &Cx, _name: &str) -> Outcome<(), Error> {
            Outcome::Err(Error::Custom(
                "unexpected transaction rollback_to".to_string(),
            ))
        }
        async fn release(&self, _cx: &Cx, _name: &str) -> Outcome<(), Error> {
            Outcome::Err(Error::Custom("unexpected transaction release".to_string()))
        }
        async fn commit(self, _cx: &Cx) -> Outcome<(), Error> {
            Outcome::Err(Error::Custom(
                "flush must not commit its caller's transaction".to_string(),
            ))
        }
        async fn rollback(self, _cx: &Cx) -> Outcome<(), Error> {
            Outcome::Err(Error::Custom(
                "flush must not roll back its caller's transaction".to_string(),
            ))
        }
    }

    #[test]
    fn transaction_execution_uses_guard_and_validates_before_writing() {
        fn complete<F: std::future::Future + Send>(future: F) -> F::Output {
            let mut future = std::pin::pin!(future);
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            match std::future::Future::poll(future.as_mut(), &mut context) {
                std::task::Poll::Ready(value) => value,
                std::task::Poll::Pending => {
                    panic!("recording transaction should complete immediately")
                }
            }
        }

        let cx = Cx::for_testing();
        for dialect in [Dialect::Postgres, Dialect::Sqlite, Dialect::Mysql] {
            // This type implements TransactionOps only: no connection API can
            // be reacquired while the caller's transaction guard is held.
            let tx = RecordingTransaction::default();
            let mut defaulted = make_insert("teams", 2);
            if let PendingOp::Insert {
                columns, values, ..
            } = &mut defaulted
            {
                columns.pop();
                values.pop();
            }
            let plan = FlushPlan {
                deletes: vec![make_delete("teams", 10)],
                inserts: vec![make_insert("teams", 1), defaulted],
                updates: vec![make_update("teams", 3)],
            };
            let Outcome::Ok(result) = complete(plan.execute_in_transaction(&cx, dialect, &tx))
            else {
                panic!("valid transaction plan failed");
            };
            assert_eq!((result.deleted, result.inserted, result.updated), (1, 2, 1));
            {
                let statements = tx.statements.lock().unwrap();
                assert_eq!(statements.len(), 4);
                assert!(statements[0].0.starts_with("DELETE"));
                assert!(statements[1].0.starts_with("INSERT"));
                assert_eq!(statements[2].1, vec![Value::BigInt(2)]);
                assert!(statements[3].0.starts_with("UPDATE"));
                assert!(
                    statements
                        .iter()
                        .all(|(sql, _)| sql.contains(&dialect.placeholder(1)))
                );
            }
            tx.statements.lock().unwrap().clear();
            let mut invalid = make_insert("teams", 4);
            if let PendingOp::Insert { key, .. } = &mut invalid {
                *key = ObjectKey::from_pk::<Team>(&[Value::Null]);
            }
            let invalid = FlushPlan {
                deletes: vec![make_delete("teams", 10)],
                inserts: vec![invalid],
                updates: vec![],
            };
            assert!(matches!(
                complete(invalid.execute_in_transaction(&cx, dialect, &tx)),
                Outcome::Err(_)
            ));
            assert!(tx.statements.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn test_flush_plan_is_empty() {
        let plan = FlushPlan::new();
        assert!(plan.is_empty());
        assert_eq!(plan.len(), 0);
    }

    #[test]
    fn test_flush_plan_len() {
        let plan = FlushPlan {
            deletes: vec![make_delete("teams", 1)],
            inserts: vec![make_insert("teams", 1), make_insert("teams", 2)],
            updates: vec![make_update("teams", 1)],
        };
        assert!(!plan.is_empty());
        assert_eq!(plan.len(), 4);
    }

    #[test]
    fn test_flush_result_total() {
        let result = FlushResult {
            inserted: 5,
            updated: 3,
            deleted: 2,
        };
        assert_eq!(result.total(), 10);
    }

    #[test]
    fn test_flush_result_default() {
        let result = FlushResult::new();
        assert_eq!(result.inserted, 0);
        assert_eq!(result.updated, 0);
        assert_eq!(result.deleted, 0);
        assert_eq!(result.total(), 0);
    }

    // ========================================================================
    // Link Table Operation Tests
    // ========================================================================

    #[test]
    fn test_link_table_op_link_constructor() {
        let op = LinkTableOp::link(
            "hero_powers".to_string(),
            "hero_id".to_string(),
            Value::BigInt(1),
            "power_id".to_string(),
            Value::BigInt(5),
        );

        match op {
            LinkTableOp::Link {
                table,
                local_columns,
                local_values,
                remote_columns,
                remote_values,
            } => {
                assert_eq!(table, "hero_powers");
                assert_eq!(local_columns, vec!["hero_id".to_string()]);
                assert_eq!(local_values, vec![Value::BigInt(1)]);
                assert_eq!(remote_columns, vec!["power_id".to_string()]);
                assert_eq!(remote_values, vec![Value::BigInt(5)]);
            }
            LinkTableOp::Unlink { .. } => std::panic::panic_any("Expected Link variant"),
        }
    }

    #[test]
    fn test_link_table_op_unlink_constructor() {
        let op = LinkTableOp::unlink(
            "hero_powers".to_string(),
            "hero_id".to_string(),
            Value::BigInt(1),
            "power_id".to_string(),
            Value::BigInt(5),
        );

        match op {
            LinkTableOp::Unlink {
                table,
                local_columns,
                local_values,
                remote_columns,
                remote_values,
            } => {
                assert_eq!(table, "hero_powers");
                assert_eq!(local_columns, vec!["hero_id".to_string()]);
                assert_eq!(local_values, vec![Value::BigInt(1)]);
                assert_eq!(remote_columns, vec!["power_id".to_string()]);
                assert_eq!(remote_values, vec![Value::BigInt(5)]);
            }
            LinkTableOp::Link { .. } => std::panic::panic_any("Expected Unlink variant"),
        }
    }

    #[test]
    fn test_link_table_op_is_link() {
        let link = LinkTableOp::link(
            "t".to_string(),
            "a".to_string(),
            Value::BigInt(1),
            "b".to_string(),
            Value::BigInt(2),
        );
        let unlink = LinkTableOp::unlink(
            "t".to_string(),
            "a".to_string(),
            Value::BigInt(1),
            "b".to_string(),
            Value::BigInt(2),
        );

        assert!(matches!(link, LinkTableOp::Link { .. }));
        assert!(matches!(unlink, LinkTableOp::Unlink { .. }));
    }

    #[test]
    fn test_link_table_op_debug_format() {
        let link = LinkTableOp::link(
            "hero_powers".to_string(),
            "hero_id".to_string(),
            Value::BigInt(1),
            "power_id".to_string(),
            Value::BigInt(5),
        );
        let debug_str = format!("{:?}", link);
        assert!(debug_str.contains("Link"));
        assert!(debug_str.contains("hero_powers"));
    }

    #[test]
    fn test_link_table_op_clone() {
        let op = LinkTableOp::link(
            "hero_powers".to_string(),
            "hero_id".to_string(),
            Value::BigInt(1),
            "power_id".to_string(),
            Value::BigInt(5),
        );
        let cloned = op.clone();

        match (op, cloned) {
            (
                LinkTableOp::Link {
                    table: t1,
                    local_values: lv1,
                    remote_values: rv1,
                    ..
                },
                LinkTableOp::Link {
                    table: t2,
                    local_values: lv2,
                    remote_values: rv2,
                    ..
                },
            ) => {
                assert_eq!(t1, t2);
                assert_eq!(lv1, lv2);
                assert_eq!(rv1, rv2);
            }
            _ => std::panic::panic_any("Clone should preserve variant"),
        }
    }

    #[test]
    fn test_link_table_ops_empty_vec() {
        // Test that an empty ops vec handles correctly
        let ops: Vec<LinkTableOp> = vec![];
        assert!(ops.is_empty());
    }

    #[test]
    fn test_link_table_ops_multiple_operations() {
        let ops = [
            LinkTableOp::link(
                "hero_powers".to_string(),
                "hero_id".to_string(),
                Value::BigInt(1),
                "power_id".to_string(),
                Value::BigInt(1),
            ),
            LinkTableOp::link(
                "hero_powers".to_string(),
                "hero_id".to_string(),
                Value::BigInt(1),
                "power_id".to_string(),
                Value::BigInt(2),
            ),
            LinkTableOp::unlink(
                "hero_powers".to_string(),
                "hero_id".to_string(),
                Value::BigInt(1),
                "power_id".to_string(),
                Value::BigInt(3),
            ),
        ];

        let links: Vec<_> = ops
            .iter()
            .filter(|o| matches!(o, LinkTableOp::Link { .. }))
            .collect();
        let unlinks: Vec<_> = ops
            .iter()
            .filter(|o| matches!(o, LinkTableOp::Unlink { .. }))
            .collect();

        assert_eq!(links.len(), 2);
        assert_eq!(unlinks.len(), 1);
    }

    #[test]
    fn test_link_table_op_with_different_value_types() {
        // Test with string values
        let op_str = LinkTableOp::link(
            "tag_items".to_string(),
            "tag_id".to_string(),
            Value::Text("tag-uuid-123".to_string()),
            "item_id".to_string(),
            Value::Text("item-uuid-456".to_string()),
        );

        match op_str {
            LinkTableOp::Link {
                local_values,
                remote_values,
                ..
            } => {
                assert!(matches!(local_values.first(), Some(Value::Text(_))));
                assert!(matches!(remote_values.first(), Some(Value::Text(_))));
            }
            LinkTableOp::Unlink { .. } => std::panic::panic_any("Expected Link"),
        }

        // Test with integer values
        let op_int = LinkTableOp::link(
            "user_roles".to_string(),
            "user_id".to_string(),
            Value::Int(42),
            "role_id".to_string(),
            Value::Int(7),
        );

        match op_int {
            LinkTableOp::Link {
                local_values,
                remote_values,
                ..
            } => {
                assert!(matches!(local_values.first(), Some(Value::Int(_))));
                assert!(matches!(remote_values.first(), Some(Value::Int(_))));
            }
            LinkTableOp::Unlink { .. } => std::panic::panic_any("Expected Link"),
        }
    }

    // ================================================================================
    // DML Identifier Quoting Integration Tests
    // ================================================================================

    // Helper to create PendingOp::Insert with custom names
    fn make_custom_insert(table: &'static str, columns: Vec<&'static str>, pk: i64) -> PendingOp {
        PendingOp::Insert {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: pk as u64,
                transient: false,
            },
            table,
            columns,
            values: vec![Value::BigInt(pk), Value::Text("Test".to_string())],
        }
    }

    // Helper to create PendingOp::Delete with custom pk columns
    fn make_custom_delete(
        table: &'static str,
        pk_columns: Vec<&'static str>,
        pk: i64,
    ) -> PendingOp {
        PendingOp::Delete {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: pk as u64,
                transient: false,
            },
            table,
            pk_columns,
            pk_values: vec![Value::BigInt(pk)],
        }
    }

    // Helper to create PendingOp::Update with custom column names
    fn make_custom_update(
        table: &'static str,
        pk_columns: Vec<&'static str>,
        set_columns: Vec<&'static str>,
        pk: i64,
    ) -> PendingOp {
        PendingOp::Update {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: pk as u64,
                transient: false,
            },
            table,
            pk_columns,
            pk_values: vec![Value::BigInt(pk)],
            set_columns,
            set_values: vec![Value::Text("Updated".to_string())],
        }
    }

    // ------ LinkTableOp SQL Generation Tests ------

    #[test]
    fn test_link_table_op_to_sql_simple() {
        let op = LinkTableOp::link(
            "hero_powers".to_string(),
            "hero_id".to_string(),
            Value::BigInt(1),
            "power_id".to_string(),
            Value::BigInt(5),
        );
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "INSERT INTO \"hero_powers\" (\"hero_id\", \"power_id\") VALUES ($1, $2)"
        );
    }

    #[test]
    fn test_link_table_op_to_sql_with_keywords() {
        let op = LinkTableOp::link(
            "order".to_string(),  // SQL keyword table
            "select".to_string(), // SQL keyword column
            Value::BigInt(1),
            "from".to_string(), // SQL keyword column
            Value::BigInt(2),
        );
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "INSERT INTO \"order\" (\"select\", \"from\") VALUES ($1, $2)"
        );
    }

    #[test]
    fn test_link_table_op_to_sql_with_embedded_quotes() {
        let op = LinkTableOp::link(
            "my\"table".to_string(),
            "col\"a".to_string(),
            Value::BigInt(1),
            "col\"b".to_string(),
            Value::BigInt(2),
        );
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "INSERT INTO \"my\"\"table\" (\"col\"\"a\", \"col\"\"b\") VALUES ($1, $2)"
        );
    }

    #[test]
    fn test_link_table_op_unlink_to_sql_with_keywords() {
        let op = LinkTableOp::unlink(
            "user".to_string(),
            "index".to_string(),
            Value::BigInt(1),
            "key".to_string(),
            Value::BigInt(2),
        );
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "DELETE FROM \"user\" WHERE \"index\" = $1 AND \"key\" = $2"
        );
    }

    #[test]
    fn test_link_table_op_to_sql_with_unicode() {
        let op = LinkTableOp::link(
            "用户表".to_string(),
            "用户id".to_string(),
            Value::BigInt(1),
            "角色id".to_string(),
            Value::BigInt(2),
        );
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "INSERT INTO \"用户表\" (\"用户id\", \"角色id\") VALUES ($1, $2)"
        );
    }

    #[test]
    fn test_link_table_op_to_sql_with_spaces() {
        let op = LinkTableOp::link(
            "link table".to_string(),
            "local id".to_string(),
            Value::BigInt(1),
            "remote id".to_string(),
            Value::BigInt(2),
        );
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "INSERT INTO \"link table\" (\"local id\", \"remote id\") VALUES ($1, $2)"
        );
    }

    // ------ PendingOp::Insert SQL Generation Tests ------

    #[test]
    fn test_pending_op_insert_to_sql_simple() {
        let op = make_insert("teams", 1);
        let sql = op.to_sql();
        assert!(sql.starts_with("INSERT INTO \"teams\""));
        assert!(sql.contains("(\"id\", \"name\")"));
        assert!(sql.contains("VALUES ($1, $2)"));
    }

    #[test]
    fn test_pending_op_insert_to_sql_with_keyword_table() {
        let op = make_custom_insert("order", vec!["id", "select"], 1);
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "INSERT INTO \"order\" (\"id\", \"select\") VALUES ($1, $2)"
        );
    }

    #[test]
    fn test_pending_op_insert_to_sql_with_quoted_names() {
        let op = make_custom_insert("my\"table", vec!["pk\"id", "data\"col"], 1);
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "INSERT INTO \"my\"\"table\" (\"pk\"\"id\", \"data\"\"col\") VALUES ($1, $2)"
        );
    }

    // ------ PendingOp::Delete SQL Generation Tests ------

    #[test]
    fn test_pending_op_delete_to_sql_single_pk() {
        let op = make_delete("teams", 1);
        let sql = op.to_sql();
        assert_eq!(sql, "DELETE FROM \"teams\" WHERE \"id\" IN ($1)");
    }

    #[test]
    fn test_pending_op_delete_to_sql_with_keyword_table() {
        let op = make_custom_delete("order", vec!["id"], 1);
        let sql = op.to_sql();
        assert_eq!(sql, "DELETE FROM \"order\" WHERE \"id\" IN ($1)");
    }

    #[test]
    fn test_pending_op_delete_to_sql_composite_pk() {
        let op = PendingOp::Delete {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "order_items",
            pk_columns: vec!["order_id", "item_id"],
            pk_values: vec![Value::BigInt(1), Value::BigInt(2)],
        };
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "DELETE FROM \"order_items\" WHERE \"order_id\" = $1 AND \"item_id\" = $2"
        );
    }

    #[test]
    fn test_pending_op_delete_to_sql_with_keyword_pk_columns() {
        let op = PendingOp::Delete {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "user",
            pk_columns: vec!["select", "from"],
            pk_values: vec![Value::BigInt(1), Value::BigInt(2)],
        };
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "DELETE FROM \"user\" WHERE \"select\" = $1 AND \"from\" = $2"
        );
    }

    // ------ PendingOp::Update SQL Generation Tests ------

    #[test]
    fn test_pending_op_update_to_sql_simple() {
        let op = make_update("teams", 1);
        let sql = op.to_sql();
        assert_eq!(sql, "UPDATE \"teams\" SET \"name\" = $1 WHERE \"id\" = $2");
    }

    #[test]
    fn test_pending_op_update_to_sql_with_keyword_names() {
        let op = make_custom_update("order", vec!["id"], vec!["select", "from"], 1);
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "UPDATE \"order\" SET \"select\" = $1, \"from\" = $2 WHERE \"id\" = $3"
        );
    }

    #[test]
    fn test_pending_op_update_to_sql_with_quoted_names() {
        let op = make_custom_update("my\"table", vec!["pk\"id"], vec!["data\"col"], 1);
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "UPDATE \"my\"\"table\" SET \"data\"\"col\" = $1 WHERE \"pk\"\"id\" = $2"
        );
    }

    #[test]
    fn test_pending_op_update_to_sql_composite_pk() {
        let op = PendingOp::Update {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "order_items",
            pk_columns: vec!["order_id", "item_id"],
            pk_values: vec![Value::BigInt(1), Value::BigInt(2)],
            set_columns: vec!["quantity"],
            set_values: vec![Value::Int(5)],
        };
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "UPDATE \"order_items\" SET \"quantity\" = $1 WHERE \"order_id\" = $2 AND \"item_id\" = $3"
        );
    }

    // ------ SQL Injection Neutralization Tests ------

    #[test]
    fn test_link_op_sql_injection_neutralized() {
        // Attempt SQL injection through table name
        let op = LinkTableOp::link(
            "links\"; DROP TABLE users; --".to_string(),
            "col1".to_string(),
            Value::BigInt(1),
            "col2".to_string(),
            Value::BigInt(2),
        );
        let sql = op.to_sql();
        // The embedded quote should be doubled, keeping everything as an identifier
        assert!(sql.contains("\"links\"\"; DROP TABLE users; --\""));
        // Count quotes - injection is neutralized
        assert!(sql.starts_with("INSERT INTO \""));
    }

    #[test]
    fn test_pending_op_insert_sql_injection_neutralized() {
        let op = make_custom_insert("users\"; DROP TABLE secrets; --", vec!["id", "name"], 1);
        let sql = op.to_sql();
        // Injection attempt should be contained within quotes
        assert!(sql.contains("\"users\"\"; DROP TABLE secrets; --\""));
        assert!(sql.starts_with("INSERT INTO \""));
    }

    #[test]
    fn test_pending_op_update_sql_injection_neutralized() {
        let op = make_custom_update("data", vec!["id"], vec!["col\"; DROP TABLE data; --"], 1);
        let sql = op.to_sql();
        // The malicious column name is safely quoted
        assert!(sql.contains("\"col\"\"; DROP TABLE data; --\""));
    }

    // ------ Edge Cases ------

    #[test]
    fn test_pending_op_insert_many_columns() {
        let op = PendingOp::Insert {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "wide_table",
            columns: vec!["a", "b", "c", "d", "e"],
            values: vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(3),
                Value::Int(4),
                Value::Int(5),
            ],
        };
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "INSERT INTO \"wide_table\" (\"a\", \"b\", \"c\", \"d\", \"e\") VALUES ($1, $2, $3, $4, $5)"
        );
    }

    #[test]
    fn test_pending_op_update_many_set_columns() {
        let op = PendingOp::Update {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "items",
            pk_columns: vec!["id"],
            pk_values: vec![Value::BigInt(1)],
            set_columns: vec!["a", "b", "c"],
            set_values: vec![Value::Int(1), Value::Int(2), Value::Int(3)],
        };
        let sql = op.to_sql();
        assert_eq!(
            sql,
            "UPDATE \"items\" SET \"a\" = $1, \"b\" = $2, \"c\" = $3 WHERE \"id\" = $4"
        );
    }

    #[test]
    fn test_link_table_op_empty_strings() {
        // Edge case: empty identifiers (unusual but should still be quoted)
        let op = LinkTableOp::link(
            String::new(),
            String::new(),
            Value::BigInt(1),
            String::new(),
            Value::BigInt(2),
        );
        let sql = op.to_sql();
        assert_eq!(sql, "INSERT INTO \"\" (\"\", \"\") VALUES ($1, $2)");
    }

    // ------ Invalid Operation Edge Cases ------

    #[test]
    fn test_pending_op_delete_empty_pk_columns() {
        let op = PendingOp::Delete {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "orphan_table",
            pk_columns: vec![], // No PK columns - invalid!
            pk_values: vec![],
        };
        let sql = op.to_sql();
        // Should return error indicator, not invalid SQL
        assert!(sql.starts_with("-- ERROR:"));
        assert!(sql.contains("DELETE"));
        assert!(sql.contains("no pk_columns"));
    }

    #[test]
    fn test_pending_op_update_empty_pk_columns() {
        let op = PendingOp::Update {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "orphan_table",
            pk_columns: vec![], // No PK columns - invalid!
            pk_values: vec![],
            set_columns: vec!["name"],
            set_values: vec![Value::Text("test".to_string())],
        };
        let sql = op.to_sql();
        // Should return error indicator, not invalid SQL
        assert!(sql.starts_with("-- ERROR:"));
        assert!(sql.contains("UPDATE"));
        assert!(sql.contains("no pk_columns"));
    }

    #[test]
    fn test_pending_op_update_empty_set_columns() {
        let op = PendingOp::Update {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "nothing_to_update",
            pk_columns: vec!["id"],
            pk_values: vec![Value::BigInt(1)],
            set_columns: vec![], // No columns to set - invalid!
            set_values: vec![],
        };
        let sql = op.to_sql();
        // Should return error indicator, not invalid SQL
        assert!(sql.starts_with("-- ERROR:"));
        assert!(sql.contains("UPDATE"));
        assert!(sql.contains("no set_columns"));
    }

    #[test]
    fn test_pending_op_insert_empty_columns() {
        let op = PendingOp::Insert {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "empty_insert",
            columns: vec![], // No columns - invalid!
            values: vec![],
        };
        let sql = op.to_sql();
        // Should return error indicator, not invalid SQL
        assert!(sql.starts_with("-- ERROR:"));
        assert!(sql.contains("INSERT"));
        assert!(sql.contains("no columns"));
    }

    #[test]
    fn test_build_insert_batch_sql_mysql_dialect() {
        let ops = [make_insert("teams", 1), make_insert("teams", 2)];
        let refs: Vec<&PendingOp> = ops.iter().collect();
        let (sql, params) = FlushPlan::build_insert_batch_sql(sqlmodel_core::Dialect::Mysql, &refs)
            .expect("build insert batch sql");

        assert_eq!(
            sql,
            "INSERT INTO `teams` (`id`, `name`) VALUES (?, ?), (?, ?)"
        );
        assert_eq!(params.len(), 4);
    }

    #[test]
    fn test_build_delete_batch_sql_sqlite_dialect() {
        let ops = [make_delete("heroes", 1), make_delete("heroes", 2)];
        let refs: Vec<&PendingOp> = ops.iter().collect();
        let built = FlushPlan::build_delete_batch_sql(sqlmodel_core::Dialect::Sqlite, &refs)
            .expect("build delete batch sql")
            .expect("non-empty delete sql");

        assert_eq!(built.0, "DELETE FROM \"heroes\" WHERE \"id\" IN (?1, ?2)");
        assert_eq!(built.1.len(), 2);
        assert_eq!(built.2, 2);
    }

    #[test]
    fn test_build_update_sql_mysql_dialect() {
        let op = make_update("teams", 42);
        let (sql, params) = FlushPlan::build_update_sql(sqlmodel_core::Dialect::Mysql, &op)
            .expect("build update sql")
            .expect("non-empty update sql");

        assert_eq!(sql, "UPDATE `teams` SET `name` = ? WHERE `id` = ?");
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn test_build_update_sql_rejects_set_mismatch() {
        let op = PendingOp::Update {
            key: ObjectKey {
                type_id: TypeId::of::<()>(),
                pk_hash: 1,
                transient: false,
            },
            table: "teams",
            pk_columns: vec!["id"],
            pk_values: vec![Value::BigInt(1)],
            set_columns: vec!["name", "active"],
            set_values: vec![Value::Text("A".to_string())],
        };

        let err = FlushPlan::build_update_sql(sqlmodel_core::Dialect::Postgres, &op)
            .expect_err("expected set mismatch error");
        assert!(
            err.to_string()
                .contains("update set column/value length mismatch")
        );
    }
}
