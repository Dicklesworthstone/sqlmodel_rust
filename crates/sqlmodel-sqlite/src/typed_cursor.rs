//! Incremental execution of typed query operands on a native SQLite statement.

use crate::{SqliteConnection, SqliteReadCursor, SqliteTransaction};
use asupersync::{Cx, Outcome};
use sqlmodel_core::{Dialect, Error, Value, cancel_requested};
use sqlmodel_query::SetQuery;
use std::num::NonZeroUsize;

/// A bounded SQLite reader that keeps the original query's row decoder.
///
/// Each fetch steps the same prepared statement in the same read snapshot.
/// The cursor reserves its connection until exhausted, closed, or dropped. A
/// short batch signals exhaustion. When a batch is exactly full, another fetch
/// is needed to distinguish exhaustion from an unread row.
pub struct SqliteTypedCursor<'conn, Q: SetQuery> {
    native: SqliteReadCursor<'conn>,
    query: Q,
}

impl<Q: SetQuery> SqliteTypedCursor<'_, Q> {
    /// Read and decode up to `limit` rows. If a row cannot be decoded or the
    /// context is cancelled, discard this batch and release the connection.
    pub async fn fetch_many(
        &mut self,
        cx: &Cx,
        limit: NonZeroUsize,
    ) -> Outcome<Vec<Q::Output>, Error> {
        self.native.fetch_many(cx, limit).await.and_then(|rows| {
            let mut batch = Vec::with_capacity(rows.len());
            for row in rows {
                if let Some(reason) = cancel_requested(cx) {
                    self.close();
                    return Outcome::Cancelled(reason);
                }
                match self.query.decode_operand_row(row) {
                    Ok(value) => batch.push(value),
                    Err(error) => {
                        self.close();
                        return Outcome::Err(error);
                    }
                }
            }
            if let Some(reason) = cancel_requested(cx) {
                self.close();
                return Outcome::Cancelled(reason);
            }
            Outcome::Ok(batch)
        })
    }

    /// Release this cursor immediately. Subsequent fetches return an empty batch.
    pub fn close(&mut self) {
        self.native.close();
    }
}

impl SqliteConnection {
    /// Open one read statement for a model, projection, CTE, set query, or
    /// typed join. Each batch uses the output type of the supplied query.
    ///
    /// ```ignore
    /// let query = select!(Account).order_by(Expr::col("id").asc());
    /// let mut cursor = db.select_cursor(cx, query).await?;
    /// let size = std::num::NonZeroUsize::new(128).unwrap();
    /// loop {
    ///     let accounts = cursor.fetch_many(cx, size).await?;
    ///     if accounts.is_empty() { break; }
    ///     for account in accounts { process(account); }
    /// }
    /// ```
    pub async fn select_cursor<Q: SetQuery>(
        &self,
        cx: &Cx,
        query: Q,
    ) -> Outcome<SqliteTypedCursor<'_, Q>, Error> {
        open_typed(cx, query, async |sql, params| {
            self.query_cursor(cx, &sql, &params).await
        })
        .await
    }
}

impl SqliteTransaction<'_> {
    /// Open a typed query cursor under this transaction's ownership. The
    /// reader includes uncommitted changes made through this handle.
    pub async fn select_cursor<Q: SetQuery>(
        &self,
        cx: &Cx,
        query: Q,
    ) -> Outcome<SqliteTypedCursor<'_, Q>, Error> {
        open_typed(cx, query, async |sql, params| {
            self.query_cursor(cx, &sql, &params).await
        })
        .await
    }
}

async fn open_typed<'conn, Q: SetQuery>(
    cx: &Cx,
    query: Q,
    open: impl AsyncFnOnce(String, Vec<Value>) -> Outcome<SqliteReadCursor<'conn>, Error>,
) -> Outcome<SqliteTypedCursor<'conn, Q>, Error> {
    if let Some(reason) = cancel_requested(cx) {
        return Outcome::Cancelled(reason);
    }
    let (sql, params) = match query.render_operand(Dialect::Sqlite) {
        Ok(statement) => statement,
        Err(error) => return Outcome::Err(error),
    };
    open(sql, params)
        .await
        .map(|native| SqliteTypedCursor { native, query })
}
