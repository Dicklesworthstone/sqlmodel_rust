//! Server-side INSERT from a typed projection, compound SELECT or CTE.

use crate::builder::DmlExecutor;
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
    target: PhantomData<fn() -> M>,
}

impl<M: Model, Q: SetQuery<Output = Row>> InsertSelect<M, Q> {
    /// Map the result columns of `source` to writable destination columns.
    pub fn new(columns: &[&str], source: Q) -> Self {
        Self {
            columns: columns.iter().map(|s| (*s).to_owned()).collect(),
            source,
            target: PhantomData,
        }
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
        Ok((
            format!(
                "INSERT INTO {} ({}) {select}",
                dialect.quote_table(M::TABLE_NAME),
                columns.join(", ")
            ),
            params,
        ))
    }

    /// Execute the INSERT and return the number of inserted rows.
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
