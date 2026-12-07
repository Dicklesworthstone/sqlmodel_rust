//! Server-side INSERT from a typed projection, compound SELECT or CTE.

use crate::builder::{DmlExecutor, quoted_list, writable_upsert_column};
use crate::expr::{Dialect, adjust_placeholder_indices};
use crate::set_ops::SetQuery;
use asupersync::{Cx, Outcome};
use sqlmodel_core::{Connection, Error, InheritanceStrategy, Model, Row, Value};
use std::collections::HashSet;
use std::marker::PhantomData;

/// Insert query results directly into a mapped table. Source expressions
/// correspond positionally to the destination's physical column names.
/// Omitted columns receive their database defaults.
pub struct InsertSelect<M, Q> {
    columns: Vec<String>,
    source: Q,
    conflict: Option<SelectConflict>,
    target: PhantomData<fn() -> M>,
}

struct SelectConflict {
    target: Vec<String>,
    /// None skips the conflicting row. An empty column list updates the
    /// writable input columns outside the conflict target.
    update: Option<Vec<String>>,
}

impl<M: Model, Q: SetQuery<Output = Row>> InsertSelect<M, Q> {
    /// Map the result columns of `source` to writable destination columns.
    pub fn new(columns: &[&str], source: Q) -> Self {
        Self {
            columns: columns.iter().map(|s| (*s).to_owned()).collect(),
            source,
            conflict: None,
            target: PhantomData,
        }
    }

    /// Skip rows that violate a unique constraint on SQLite or PostgreSQL.
    /// Other constraint failures abort the statement. RETURNING omits skipped rows.
    pub fn on_conflict_do_nothing(self) -> Self {
        self.on_conflict_target_do_nothing(&[])
    }

    /// Skip conflicts on the specified physical key columns. The database
    /// must have a matching unique constraint or index. Other unique conflicts
    /// abort the statement. An empty target skips conflicts on any unique key.
    pub fn on_conflict_target_do_nothing(mut self, target: &[&str]) -> Self {
        self.conflict = Some(SelectConflict {
            target: target.iter().map(|name| (*name).to_owned()).collect(),
            update: None,
        });
        self
    }

    /// Update an existing row when its model primary key conflicts.
    /// See [`Self::on_conflict_target_do_update`] for column selection.
    pub fn on_conflict_do_update(self, columns: &[&str]) -> Self {
        self.on_conflict_target_do_update(M::PRIMARY_KEY, columns)
    }

    /// Update an existing row on a specific unique key using values from the
    /// incoming projection. An empty update list copies all supplied writable
    /// columns outside the key. If none qualify, the conflicting row is skipped.
    /// Database defaults and insert-only fields of existing rows are preserved.
    ///
    /// Available for ordinary destinations on SQLite and PostgreSQL. A mapped
    /// subtype needs per-row ownership checks when updating an existing row.
    pub fn on_conflict_target_do_update(mut self, target: &[&str], columns: &[&str]) -> Self {
        self.conflict = Some(SelectConflict {
            target: target.iter().map(|name| (*name).to_owned()).collect(),
            update: Some(columns.iter().map(|name| (*name).to_owned()).collect()),
        });
        self
    }

    #[allow(clippy::result_large_err)]
    fn conflict_clause(
        &self,
        dialect: Dialect,
        conflict: &SelectConflict,
    ) -> sqlmodel_core::Result<String> {
        if dialect == Dialect::Mysql {
            return Err(Error::Custom(
                "INSERT from SELECT conflict policies require SQLite or PostgreSQL".into(),
            ));
        }
        let mut target = Vec::new();
        for name in &conflict.target {
            if target.contains(&name.as_str())
                || !M::fields()
                    .iter()
                    .any(|f| f.column_name == name && !f.computed)
            {
                return Err(Error::Custom(format!(
                    "duplicate or unmapped conflict target column '{name}'"
                )));
            }
            target.push(name.as_str());
        }
        let mut sql = " ON CONFLICT".to_owned();
        if !target.is_empty() {
            sql.push_str(&format!(" ({})", quoted_list(dialect, &target)));
        }
        if let Some(requested) = &conflict.update {
            if target.is_empty() {
                return Err(Error::Custom("INSERT from SELECT conflict updates require a primary key or explicit unique target".into()));
            }
            let inheritance = M::inheritance();
            if inheritance
                .discriminator_column
                .zip(inheritance.discriminator_value)
                .is_some()
            {
                return Err(Error::Custom("INSERT from SELECT conflict updates require an ordinary destination without subtype ownership checks".into()));
            }
            let mut columns = Vec::new();
            if requested.is_empty() {
                columns.extend(
                    self.columns
                        .iter()
                        .map(String::as_str)
                        .filter(|name| !target.contains(name) && writable_upsert_column::<M>(name)),
                );
            } else {
                for name in requested {
                    if !self.columns.contains(name)
                        || !writable_upsert_column::<M>(name)
                        || columns.contains(&name.as_str())
                    {
                        return Err(Error::Custom(format!(
                            "conflict update column '{name}' must be a distinct, writable column supplied by the projection"
                        )));
                    }
                    columns.push(name.as_str());
                }
            }
            if !columns.is_empty() {
                let assignments: Vec<_> = columns
                    .into_iter()
                    .map(|name| {
                        let column = dialect.quote_identifier(name);
                        format!("{column} = EXCLUDED.{column}")
                    })
                    .collect();
                sql.push_str(" DO UPDATE SET ");
                sql.push_str(&assignments.join(", "));
                return Ok(sql);
            }
        }
        sql.push_str(" DO NOTHING");
        Ok(sql)
    }

    /// Build the single INSERT statement in the destination connection's dialect.
    #[allow(clippy::result_large_err)]
    pub fn build_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        let inheritance = M::inheritance();
        if inheritance.strategy == InheritanceStrategy::Joined && inheritance.parent.is_some() {
            return Err(Error::Custom(
                "INSERT from SELECT requires a single physical destination table".into(),
            ));
        }
        if self.columns.is_empty() || self.source.projection_width() != Some(self.columns.len()) {
            return Err(Error::Custom(
                "INSERT from SELECT requires one destination column for each projected expression"
                    .into(),
            ));
        }
        let discriminator = inheritance
            .discriminator_column
            .zip(inheritance.discriminator_value);
        if let Some((name, _)) = discriminator
            && M::fields()
                .iter()
                .any(|f| f.column_name == name && (f.skip_insert || f.computed))
        {
            return Err(Error::Custom(format!(
                "subtype discriminator '{name}' must be insertable"
            )));
        }
        let mut seen = HashSet::new();
        for column in &self.columns {
            if !seen.insert(column) {
                return Err(Error::Custom(format!(
                    "duplicate INSERT destination column '{column}'"
                )));
            }
            if discriminator.is_some_and(|(name, _)| name == column) {
                return Err(Error::Custom(format!(
                    "INSERT supplies the mapped subtype discriminator '{column}' automatically"
                )));
            }
            if !M::fields()
                .iter()
                .any(|f| f.column_name == column && !f.computed && !f.skip_insert)
            {
                return Err(Error::Custom(format!(
                    "unknown or non-insertable destination column '{column}'"
                )));
            }
        }
        let mut columns: Vec<_> = self
            .columns
            .iter()
            .map(|c| dialect.quote_identifier(c))
            .collect();
        let (source, source_params) = self.source.render_operand(dialect)?;
        let (select, params) = if let Some((column, value)) = discriminator {
            // The fixed discriminator precedes source bindings in the SQL text,
            // including on MySQL's positional protocol.
            columns.push(dialect.quote_identifier(column));
            let source = adjust_placeholder_indices(&source, 1, dialect);
            let select = format!(
                "SELECT insert_rows.*, {} FROM ({source}) AS insert_rows",
                dialect.placeholder(1)
            );
            let mut params = vec![Value::from(value)];
            params.extend(source_params);
            (select, params)
        } else {
            (source, source_params)
        };
        let mut destination = dialect.quote_table(M::TABLE_NAME);
        let select = if let Some(conflict) = &self.conflict {
            let clause = self.conflict_clause(dialect, conflict)?;
            // PostgreSQL reserves EXCLUDED for the incoming row. Alias the
            // destination so a physical table named "excluded" also works.
            destination.push_str(" AS insert_target");
            if dialect == Dialect::Sqlite {
                // Disambiguate UPSERT from a SELECT join constraint.
                format!("SELECT * FROM ({select}) AS insert_source WHERE 1 = 1{clause}")
            } else {
                // An intervening subquery makes PostgreSQL resolve unknown
                // NULLs to TEXT before the destination can supply their type.
                format!("{select}{clause}")
            }
        } else {
            select
        };
        Ok((
            format!(
                "INSERT INTO {destination} ({}) {select}",
                columns.join(", ")
            ),
            params,
        ))
    }

    /// Execute the INSERT and return the number of inserted or updated rows.
    pub async fn execute(&self, cx: &Cx, conn: &impl Connection) -> Outcome<u64, Error> {
        match self.build_with_dialect(conn.dialect()) {
            Ok((sql, params)) => conn.execute(cx, &sql, &params).await,
            Err(e) => Outcome::Err(e),
        }
    }

    /// Execute inside the caller's transaction. The caller owns its commit or rollback.
    pub async fn execute_in_transaction(
        &self,
        cx: &Cx,
        tx: &impl DmlExecutor,
        dialect: Dialect,
    ) -> Outcome<u64, Error> {
        match self.build_with_dialect(dialect) {
            Ok((sql, params)) => tx.execute_dml(cx, &sql, &params).await,
            Err(e) => Outcome::Err(e),
        }
    }

    /// Build an INSERT with a native RETURNING clause on SQLite or PostgreSQL.
    #[allow(clippy::result_large_err)]
    pub fn build_returning_with_dialect(
        &self,
        dialect: Dialect,
    ) -> sqlmodel_core::Result<(String, Vec<Value>)> {
        if dialect == Dialect::Mysql {
            return Err(Error::Custom(
                "MySQL does not support INSERT from SELECT with RETURNING".into(),
            ));
        }
        let (mut sql, params) = self.build_with_dialect(dialect)?;
        sql.push_str(" RETURNING *");
        Ok((sql, params))
    }

    /// Insert and return the native row images on SQLite or PostgreSQL.
    pub async fn execute_returning(
        &self,
        cx: &Cx,
        conn: &impl Connection,
    ) -> Outcome<Vec<Row>, Error> {
        match self.build_returning_with_dialect(conn.dialect()) {
            Ok((sql, params)) => conn.query(cx, &sql, &params).await,
            Err(e) => Outcome::Err(e),
        }
    }

    /// Insert and return row images within a caller-owned SQLite or PostgreSQL transaction.
    pub async fn execute_returning_in_transaction(
        &self,
        cx: &Cx,
        tx: &impl DmlExecutor,
        dialect: Dialect,
    ) -> Outcome<Vec<Row>, Error> {
        match self.build_returning_with_dialect(dialect) {
            Ok((sql, params)) => tx.query_dml(cx, &sql, &params).await,
            Err(e) => Outcome::Err(e),
        }
    }
}
