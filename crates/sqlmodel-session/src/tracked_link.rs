//! Session-owned many-to-many changes may depend on two generated identities.

use super::{
    ObjectKey, ObjectState, Session, TrackedObject, arm_flush_write, enforce_budget,
    relationship_key_columns,
};
use asupersync::{Cx, Outcome};
use sqlmodel_core::relationship::LinkAction;
use sqlmodel_core::{Connection, Dialect, Error, LinkTableInfo, Model, RelationshipKind, Value};
use std::any::TypeId;

#[derive(Clone)]
pub(super) struct PendingLink {
    owner: ObjectKey,
    target: ObjectKey,
    relationship: &'static str,
    action: LinkAction,
    link: LinkTableInfo,
    owner_columns: Vec<&'static str>,
    target_columns: Vec<&'static str>,
}

struct LinkStatements {
    write: String,
    verify: String,
    preflight: Option<String>,
    capture: Option<String>,
    params: Vec<Value>,
}

#[derive(Clone, Copy)]
enum UnlinkKeyKind {
    Integer,
    Text,
}

impl UnlinkKeyKind {
    fn accepts(self, value: &Value) -> bool {
        match self {
            Self::Integer => matches!(
                value,
                Value::TinyInt(_) | Value::SmallInt(_) | Value::Int(_) | Value::BigInt(_)
            ),
            Self::Text => matches!(value, Value::Text(_)),
        }
    }

    fn sqlite_type(self) -> &'static str {
        match self {
            Self::Integer => "INTEGER",
            Self::Text => "TEXT",
        }
    }
}

/// A membership proof must outlive the endpoints intentionally removed by
/// this flush. The immutable values are captured from their stored rows;
/// zero-row catalog projections retain their native comparison domains.
pub(super) struct UnlinkProof {
    sql: String,
    params: Vec<Value>,
    key_kinds: Vec<UnlinkKeyKind>,
    relationship: &'static str,
}

#[allow(clippy::result_large_err)]
fn unlink_key_kind(endpoint: &TrackedObject, column: &str) -> Result<UnlinkKeyKind, Error> {
    let unsupported = || {
        Error::Custom(
            "unlinking and deleting an endpoint in one flush requires plain integer or text primary-key columns; flush the unlink separately for other key domains".into(),
        )
    };
    let field = endpoint
        .fields
        .iter()
        .find(|field| field.column_name == column)
        .filter(|field| field.sql_type_override.is_none())
        .ok_or_else(unsupported)?;
    if matches!(
        field.sql_type,
        sqlmodel_core::SqlType::TinyInt
            | sqlmodel_core::SqlType::SmallInt
            | sqlmodel_core::SqlType::Integer
            | sqlmodel_core::SqlType::BigInt
    ) {
        Ok(UnlinkKeyKind::Integer)
    } else if field.sql_type.is_text() {
        Ok(UnlinkKeyKind::Text)
    } else {
        Err(unsupported())
    }
}

impl PendingLink {
    pub(super) fn involves(&self, token: &ObjectKey) -> bool {
        self.owner == *token || self.target == *token
    }

    pub(super) fn is_unlink(&self) -> bool {
        matches!(self.action, LinkAction::Unlink)
    }

    #[allow(clippy::result_large_err)]
    fn validate_before_delete(
        &self,
        owner: &TrackedObject,
        target: &TrackedObject,
    ) -> Result<(), Error> {
        for (endpoint, columns) in [(owner, &self.owner_columns), (target, &self.target_columns)] {
            if !matches!(
                endpoint.state,
                ObjectState::Persistent | ObjectState::Expired | ObjectState::Deleted
            ) {
                return Err(Error::Custom(
                    "unlinking before an endpoint deletion requires both endpoints to be stored; flush new endpoints first".into(),
                ));
            }
            for column in columns {
                let kind = unlink_key_kind(endpoint, column)?;
                let value = endpoint
                    .pk_columns
                    .iter()
                    .position(|name| name == column)
                    .and_then(|index| endpoint.pk_values.get(index));
                if !value.is_some_and(|value| kind.accepts(value)) {
                    return Err(Error::Custom(
                        "unlinking before an endpoint deletion requires complete integer or text primary-key values".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn absence_proof(
        &self,
        dialect: Dialect,
        owner: &TrackedObject,
        target: &TrackedObject,
    ) -> Result<UnlinkProof, Error> {
        let mut key_kinds = Vec::new();
        let mut seeds = Vec::new();
        let mut predicates = Vec::new();
        for (alias, endpoint, columns, link_columns) in [
            ("p", owner, &self.owner_columns, self.link.local_cols()),
            ("q", target, &self.target_columns, self.link.remote_cols()),
        ] {
            let mut catalog = Vec::new();
            let mut captured = Vec::new();
            for (column, link_column) in columns.iter().zip(link_columns) {
                let kind = unlink_key_kind(endpoint, column)?;
                key_kinds.push(kind);
                let column = dialect.quote_identifier(column);
                let placeholder = dialect.placeholder(key_kinds.len());
                if dialect == Dialect::Sqlite {
                    // Both compound arms need the same affinity. A bare bound
                    // parameter has no affinity; mixing it with a catalog column
                    // would let SQLite choose a different comparison domain.
                    // CAST preserves the seed column's native collation.
                    let ty = kind.sqlite_type();
                    catalog.push(format!("CAST({column} AS {ty}) AS {column}"));
                    captured.push(format!("CAST({placeholder} AS {ty})"));
                } else {
                    catalog.push(column.clone());
                    captured.push(placeholder);
                }
                let rhs = if dialect == Dialect::Sqlite { "+" } else { "" };
                predicates.push(format!(
                    "{alias}.{column} = {rhs}l.{}",
                    dialect.quote_identifier(link_column),
                ));
            }
            seeds.push(format!(
                "(SELECT {} FROM {} WHERE 1 = 0 UNION ALL SELECT {}) AS {alias}",
                catalog.join(", "),
                dialect.quote_table(endpoint.table_name),
                captured.join(", "),
            ));
        }
        // Only the link table contains live rows. In particular, MySQL must
        // read it in the locking query block, not through an old MVCC snapshot.
        let lock = match dialect {
            Dialect::Sqlite => "",
            Dialect::Postgres => " FOR UPDATE OF l",
            Dialect::Mysql => " FOR UPDATE",
        };
        Ok(UnlinkProof {
            sql: format!(
                "SELECT 1 FROM {} AS l CROSS JOIN {} WHERE {} LIMIT 1{lock}",
                dialect.quote_table(self.link.table_name),
                seeds.join(" CROSS JOIN "),
                predicates.join(" AND "),
            ),
            params: Vec::new(),
            key_kinds,
            relationship: self.relationship,
        })
    }

    fn statements(
        &self,
        dialect: Dialect,
        owner: &TrackedObject,
        target: &TrackedObject,
    ) -> LinkStatements {
        let sqlite = dialect == Dialect::Sqlite;
        let mut params = Vec::new();
        let mut filters = Vec::new();
        let mut values = Vec::new();
        let mut columns = Vec::new();
        let mut joins = Vec::new();
        let mut resolved_endpoints = Vec::new();
        for (alias, endpoint, keys, link_keys) in [
            ("p", owner, &self.owner_columns, self.link.local_cols()),
            ("q", target, &self.target_columns, self.link.remote_cols()),
        ] {
            for (column, value) in endpoint.pk_columns.iter().zip(&endpoint.pk_values) {
                params.push(value.clone());
                // A column can have a different collation than its unique PK index.
                let exact = if sqlite { " COLLATE BINARY" } else { "" };
                filters.push(format!(
                    "{alias}.{}{exact} = {}",
                    dialect.quote_identifier(column),
                    dialect.placeholder(params.len()),
                ));
            }
            if let Some((column, discriminator)) = endpoint.discriminator() {
                params.push(Value::from(discriminator));
                filters.push(format!(
                    "{alias}.{} = {}",
                    dialect.quote_identifier(column),
                    dialect.placeholder(params.len()),
                ));
            }
            let mut references = Vec::new();
            for (key, link_key) in keys.iter().zip(link_keys) {
                let key = dialect.quote_identifier(key);
                let destination = dialect.quote_identifier(link_key);
                // SQLite applies the referenced endpoint's affinity and collation.
                let rhs = if sqlite { "+" } else { "" };
                let reference = format!("{key} = {rhs}l.{destination}");
                joins.push(format!("{alias}.{reference}"));
                references.push(format!("resolved_{alias}.{reference}"));
                values.push(format!("{alias}.{key}"));
                columns.push(destination);
            }
            resolved_endpoints.push(format!(
                "JOIN {} AS resolved_{alias} ON {}",
                dialect.quote_table(endpoint.table_name),
                references.join(" AND "),
            ));
        }
        let table = dialect.quote_table(self.link.table_name);
        let endpoints = format!(
            "{} AS p CROSS JOIN {} AS q",
            dialect.quote_table(owner.table_name),
            dialect.quote_table(target.table_name),
        );
        let filter = filters.join(" AND ");
        let membership = joins.join(" AND ");
        // Anchor each candidate link to the requested stored identities. Then
        // resolve that link without identity filters. Each ambiguous native match
        // contributes a second row. Keep all endpoint aliases in one query block
        // so a MySQL locking read uses current rows for every comparison.
        let resolution = resolved_endpoints.join(" ");
        let lock = if sqlite { "" } else { " FOR UPDATE" };
        let present = format!(
            "SELECT 1 FROM {endpoints} JOIN {table} AS l ON {membership} {resolution} WHERE {filter} LIMIT 2{lock}"
        );
        match self.action {
            LinkAction::Link => LinkStatements {
                write: format!(
                    "INSERT INTO {table} ({}) SELECT {} FROM {endpoints} LEFT JOIN {table} AS l ON {membership} WHERE {filter} AND l.{} IS NULL",
                    columns.join(", "),
                    values.join(", "),
                    columns[0],
                ),
                verify: present,
                preflight: None,
                capture: None,
                params,
            },
            LinkAction::Unlink => {
                let write = if dialect == Dialect::Mysql {
                    format!(
                        "DELETE l FROM {table} AS l CROSS JOIN {endpoints} WHERE {filter} AND {membership}"
                    )
                } else {
                    format!(
                        "DELETE FROM {table} AS l WHERE EXISTS (SELECT 1 FROM {endpoints} WHERE {filter} AND {membership})"
                    )
                };
                // Both endpoints must still exist. Keep the link lookup in the
                // outer query so MySQL uses current rows rather than a repeatable-
                // read snapshot inside NOT EXISTS. PostgreSQL can only lock the
                // non-nullable sides of this outer join.
                let lock = match dialect {
                    Dialect::Sqlite => "",
                    Dialect::Postgres => " FOR UPDATE OF p, q",
                    Dialect::Mysql => " FOR UPDATE",
                };
                LinkStatements {
                    write,
                    verify: format!(
                        "SELECT 1 FROM {endpoints} LEFT JOIN {table} AS l ON {membership} WHERE {filter} AND l.{} IS NULL LIMIT 2{lock}",
                        columns[0],
                    ),
                    // Refuse to remove an association that also resolves to
                    // another physical identity under the endpoint's collation.
                    // An absent membership is already a valid unlink target.
                    preflight: Some(present),
                    capture: Some(format!(
                        "SELECT {} FROM {endpoints} WHERE {filter} LIMIT 2{}",
                        values.join(", "),
                        if sqlite { "" } else { " FOR UPDATE" },
                    )),
                    params,
                }
            }
        }
    }
}

#[allow(clippy::result_large_err)]
fn primary_mapping<M: Model>(
    mapped: &[&str],
    link: &[&str],
    dialect: Dialect,
) -> Result<Vec<&'static str>, Error> {
    let keys = relationship_key_columns::<M>(
        if mapped.is_empty() {
            M::PRIMARY_KEY
        } else {
            mapped
        },
        dialect,
    )?;
    if keys.len() != link.len()
        || keys.len() != M::PRIMARY_KEY.len()
        || !M::PRIMARY_KEY.iter().all(|column| keys.contains(column))
    {
        return Err(Error::Custom(format!(
            "tracked links require the complete primary key of {}",
            M::TABLE_NAME
        )));
    }
    Ok(keys)
}

impl<C: Connection> Session<C> {
    /// Queue membership in a declared many-to-many relationship using tracked
    /// endpoints. Either endpoint may be new with a database-generated key.
    /// Flush saves both rows and inserts the association in the same transaction.
    /// Repeated requests and an existing unique membership are idempotent.
    /// For the same tracked endpoints and relationship, the most recent
    /// [`Self::link_tracked`] or [`Self::unlink_tracked`] request wins.
    ///
    /// Supply tokens from [`Session::add`] or [`ObjectKey::from_model`] for a
    /// loaded row. The model mapping may reorder a composite primary key.
    /// Both endpoints must map their complete primary keys to disjoint link
    /// columns on ordinary or single-table models. Additional association data
    /// must be supplied by database defaults. Use a UNIQUE constraint on the
    /// association tuple for concurrent writers. A conflicting concurrent insert
    /// may require rollback and retry. On MySQL, use permanent tables.
    ///
    /// Deleting an endpoint withdraws queued links. Explicit unlinks of stored
    /// endpoints run before their deletion; expunging withdraws both actions.
    /// Savepoints restore the graph and generated keys. This operation writes
    /// the association table. Call [`sqlmodel_core::RelatedMany::reset`] before
    /// loading a previously cached collection again.
    #[allow(clippy::result_large_err)]
    pub fn link_tracked<Owner: Model + 'static, Target: Model + 'static>(
        &mut self,
        owner: &ObjectKey,
        relationship_name: &str,
        target: &ObjectKey,
    ) -> Result<(), Error> {
        self.queue_tracked_link::<Owner, Target>(owner, relationship_name, target, LinkAction::Link)
    }

    /// Queue removal of a declared many-to-many membership using tracked
    /// endpoints. Flush removes only the association; both endpoint models
    /// remain stored. An absent membership is a successful no-op.
    ///
    /// Uses the same complete primary-key mapping and endpoint restrictions as
    /// [`Self::link_tracked`]. Native endpoint equality resolves stored link
    /// values, including normalized spellings and reordered composite keys.
    /// An existing association must uniquely resolve to the requested pair;
    /// duplicate or ambiguous associations are rejected before deletion.
    ///
    /// The latest link/unlink request for the same endpoints and relationship
    /// replaces earlier intent. New endpoints are still inserted by flush, even
    /// when the last request is an unlink. Savepoints preserve the intent and
    /// restore it after rollback. A full transaction rollback discards queued
    /// changes, and a failed or interrupted flush requires rollback before retry.
    /// Every requested membership is checked after all queued changes, so a
    /// later trigger cannot silently restore an earlier removed association.
    ///
    /// An unlink and deletion of either stored endpoint can share one flush:
    /// membership removal is verified before deletes, then checked again after
    /// all writes using captured stored keys even when the endpoints are gone.
    /// This composition requires both endpoints already stored and plain integer
    /// or text primary-key fields without SQL type overrides. Unsupported keys
    /// or a still-new counterpart are rejected before DML; flush the unlink
    /// separately in those cases. Deleting a new endpoint or expunging either
    /// endpoint withdraws its requests. Reset previously cached collections
    /// before loading their current contents.
    #[allow(clippy::result_large_err)]
    pub fn unlink_tracked<Owner: Model + 'static, Target: Model + 'static>(
        &mut self,
        owner: &ObjectKey,
        relationship_name: &str,
        target: &ObjectKey,
    ) -> Result<(), Error> {
        self.queue_tracked_link::<Owner, Target>(
            owner,
            relationship_name,
            target,
            LinkAction::Unlink,
        )
    }

    #[allow(clippy::result_large_err)]
    fn queue_tracked_link<Owner: Model + 'static, Target: Model + 'static>(
        &mut self,
        owner: &ObjectKey,
        relationship_name: &str,
        target: &ObjectKey,
        action: LinkAction,
    ) -> Result<(), Error> {
        if let Some(error) = self.rollback_required_error() {
            return Err(error);
        }
        let relationship = Owner::RELATIONSHIPS
            .iter()
            .find(|rel| {
                rel.name == relationship_name
                    && rel.kind == RelationshipKind::ManyToMany
                    && rel.related_table == Target::TABLE_NAME
            })
            .ok_or_else(|| {
                Error::Custom(format!(
                    "unknown many-to-many relationship {}.{relationship_name} to {}",
                    Owner::TABLE_NAME,
                    Target::TABLE_NAME
                ))
            })?;
        let declared = (relationship.related_inheritance_fn)();
        let requested = Target::inheritance();
        let declared_pk = (relationship.related_primary_key_fn)();
        if !declared_pk.is_empty() && declared_pk != Target::PRIMARY_KEY {
            return Err(Error::Custom(
                "tracked link target primary key disagrees with its relationship".into(),
            ));
        }
        if declared.discriminator_value != requested.discriminator_value
            || declared.discriminator_column != requested.discriminator_column
        {
            return Err(Error::Custom(
                "tracked link target discriminator disagrees with its relationship".into(),
            ));
        }
        let link = relationship.link_table.ok_or_else(|| {
            Error::Custom("tracked links require a declared association table".into())
        })?;
        let dialect = self.connection.dialect();
        let owner_columns =
            primary_mapping::<Owner>(relationship.local_key_cols(), link.local_cols(), dialect)?;
        let target_columns =
            primary_mapping::<Target>(relationship.remote_key_cols(), link.remote_cols(), dialect)?;
        let mut seen = Vec::<&str>::new();
        for column in link.local_cols().iter().chain(link.remote_cols()) {
            if column.is_empty()
                || seen.iter().any(|previous| match dialect {
                    Dialect::Postgres => previous == column,
                    _ => previous.eq_ignore_ascii_case(column),
                })
            {
                return Err(Error::Custom(
                    "tracked link columns must be named, distinct and disjoint".into(),
                ));
            }
            seen.push(column);
        }
        if link.table_name.is_empty() {
            return Err(Error::Custom(
                "tracked links require a named association table".into(),
            ));
        }
        let endpoint = |token: &ObjectKey, expected_type| {
            let (key, tracked) = self
                .resolve_tracked_key(token)
                .and_then(|key| self.identity_map.get(&key).map(|tracked| (key, tracked)))
                .filter(|(_, tracked)| {
                    token.type_id == expected_type
                        && (matches!(
                            tracked.state,
                            ObjectState::New | ObjectState::Persistent | ObjectState::Expired
                        ) || (action == LinkAction::Unlink
                            && tracked.state == ObjectState::Deleted))
                })
                .ok_or_else(|| {
                    Error::Custom(
                        "tracked link requires two live tokens of the declared model types".into(),
                    )
                })?;
            if tracked.inheritance.strategy.requires_join() && tracked.inheritance.parent.is_some()
            {
                return Err(Error::Custom(
                    "tracked links do not support joined-table endpoints".into(),
                ));
            }
            if tracked.pk_values.len() != tracked.pk_columns.len() {
                return Err(Error::Custom(
                    "tracked link endpoint has an incomplete primary key".into(),
                ));
            }
            if tracked
                .pk_values
                .iter()
                .any(|value| matches!(value, Value::Null | Value::Default))
            {
                let insert = tracked.insert_statement(dialect)?;
                if tracked.state != ObjectState::New
                    || tracked
                        .pk_columns
                        .iter()
                        .zip(&tracked.pk_values)
                        .any(|(column, value)| {
                            matches!(value, Value::Null | Value::Default)
                                && insert.generated_column != Some(*column)
                        })
                {
                    return Err(Error::Custom("tracked link endpoint requires a complete or database-generated primary key".into()));
                }
            }
            Ok(tracked.insert_tracking.map_or(key, |insert| insert.key))
        };
        let owner = endpoint(owner, TypeId::of::<Owner>())?;
        let target = endpoint(target, TypeId::of::<Target>())?;
        // All validation precedes replacement, so a rejected request cannot
        // withdraw earlier valid intent. Moving the surviving request to the
        // end also preserves request order between distinct memberships.
        self.pending_links.retain(|entry| {
            entry.owner != owner
                || entry.target != target
                || entry.relationship != relationship.name
        });
        self.pending_links.push(PendingLink {
            owner,
            target,
            relationship: relationship.name,
            action,
            link,
            owner_columns,
            target_columns,
        });
        Ok(())
    }

    /// Select the removals that must precede DELETE. Validation happens before
    /// any flush DML, and the indices stay stable until the whole flush succeeds.
    #[allow(clippy::result_large_err)]
    pub(super) fn tracked_unlinks_before_deletes(&self) -> Result<Vec<usize>, Error> {
        let mut selected = Vec::new();
        for (index, entry) in self.pending_links.iter().enumerate() {
            if !entry.is_unlink() {
                continue;
            }
            let endpoint = |token| {
                self.resolve_tracked_key(token)
                    .and_then(|key| self.identity_map.get(&key))
            };
            let owner = endpoint(&entry.owner);
            let target = endpoint(&entry.target);
            if ![owner, target]
                .into_iter()
                .flatten()
                .any(|endpoint| endpoint.state == ObjectState::Deleted)
            {
                continue;
            }
            let (Some(owner), Some(target)) = (owner, target) else {
                return Err(Error::Custom(
                    "unlinking before an endpoint deletion requires two tracked endpoints".into(),
                ));
            };
            entry.validate_before_delete(owner, target)?;
            selected.push(index);
        }
        Ok(selected)
    }

    pub(super) async fn flush_tracked_unlinks_before_deletes(
        &mut self,
        cx: &Cx,
        selected: &[usize],
    ) -> Outcome<Vec<UnlinkProof>, Error> {
        self.flush_tracked_link_batch(cx, selected, true).await
    }

    pub(super) async fn flush_tracked_links(
        &mut self,
        cx: &Cx,
        already_removed: &[usize],
    ) -> Outcome<(), Error> {
        self.flush_tracked_link_batch(cx, already_removed, false)
            .await
            .map(|_| ())
    }

    async fn flush_tracked_link_batch(
        &mut self,
        cx: &Cx,
        pre_delete_unlinks: &[usize],
        before_deletes: bool,
    ) -> Outcome<Vec<UnlinkProof>, Error> {
        let mut proofs = Vec::with_capacity(self.pending_links.len());
        let mut captured = Vec::with_capacity(pre_delete_unlinks.len());
        for (index, entry) in self.pending_links.iter().enumerate() {
            if pre_delete_unlinks.binary_search(&index).is_ok() != before_deletes {
                continue;
            }
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome.map(|_| Vec::new());
            }
            let (statements, mut captured_proof) = {
                let endpoint = |token| {
                    self.resolve_tracked_key(token)
                        .and_then(|key| self.identity_map.get(&key))
                        .filter(|tracked| {
                            matches!(
                                tracked.state,
                                ObjectState::Persistent | ObjectState::Expired
                            ) || (before_deletes && tracked.state == ObjectState::Deleted)
                        })
                };
                let (Some(owner), Some(target)) = (endpoint(&entry.owner), endpoint(&entry.target))
                else {
                    return Outcome::Err(Error::Custom(
                        "flush did not acknowledge both tracked link endpoints".into(),
                    ));
                };
                let proof = if before_deletes {
                    match entry.absence_proof(self.connection.dialect(), owner, target) {
                        Ok(proof) => Some(proof),
                        Err(error) => return Outcome::Err(error),
                    }
                } else {
                    None
                };
                (
                    entry.statements(self.connection.dialect(), owner, target),
                    proof,
                )
            };
            if let Some(preflight) = &statements.preflight {
                // These reads lock rows on PostgreSQL/MySQL. A dropped query
                // must require rollback just as an interrupted DELETE does.
                if let Some(error) =
                    arm_flush_write(self.in_transaction, &mut self.rollback_required)
                {
                    return Outcome::Err(error);
                }
                if let Some(proof) = &mut captured_proof {
                    let rows = match self
                        .connection
                        .query(
                            cx,
                            statements
                                .capture
                                .as_deref()
                                .expect("unlink captures endpoint keys"),
                            &statements.params,
                        )
                        .await
                    {
                        Outcome::Ok(rows) => rows,
                        failure => return failure.map(|_| Vec::new()),
                    };
                    let [row] = rows.as_slice() else {
                        return Outcome::Err(Error::Custom(format!(
                            "stored unlink for {} requires both endpoints before deletion",
                            entry.relationship,
                        )));
                    };
                    if row.len() != proof.key_kinds.len() {
                        return Outcome::Err(Error::Custom(
                            "stored unlink endpoint capture returned an incomplete key tuple"
                                .into(),
                        ));
                    }
                    for (index, kind) in proof.key_kinds.iter().enumerate() {
                        let value = row.get(index).expect("validated captured tuple width");
                        if !kind.accepts(value) {
                            return Outcome::Err(Error::Custom(
                                "stored unlink endpoint capture requires native integer or text keys".into(),
                            ));
                        }
                        proof.params.push(value.clone());
                    }
                }
                match self
                    .connection
                    .query(cx, preflight, &statements.params)
                    .await
                {
                    Outcome::Ok(rows) if rows.len() <= 1 => {}
                    Outcome::Ok(_) => {
                        return Outcome::Err(Error::Custom(format!(
                            "stored unlink for {} matched more than one association or endpoint",
                            entry.relationship,
                        )));
                    }
                    failure => return failure.map(|_| Vec::new()),
                }
                if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                    return outcome.map(|_| Vec::new());
                }
            }
            if let Some(error) = arm_flush_write(self.in_transaction, &mut self.rollback_required) {
                return Outcome::Err(error);
            }
            match self
                .connection
                .execute(cx, &statements.write, &statements.params)
                .await
            {
                Outcome::Ok(_) => proofs.push((
                    statements.verify,
                    statements.params,
                    entry.relationship,
                    entry.action,
                )),
                failure => return failure.map(|_| Vec::new()),
            }
            if let Some(proof) = captured_proof {
                captured.push(proof);
            }
        }
        for (verify, params, relationship, action) in proofs {
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome.map(|_| Vec::new());
            }
            match self.connection.query(cx, &verify, &params).await {
                Outcome::Ok(rows) if rows.len() == 1 => {}
                Outcome::Ok(_) => {
                    let message = match action {
                        LinkAction::Link => format!(
                            "stored link for {relationship} did not uniquely connect its tracked endpoints"
                        ),
                        LinkAction::Unlink => format!(
                            "stored unlink for {relationship} did not preserve both endpoints with no matching association"
                        ),
                    };
                    return Outcome::Err(Error::Custom(message));
                }
                failure => return failure.map(|_| Vec::new()),
            }
        }
        Outcome::Ok(captured)
    }

    pub(super) async fn verify_tracked_unlinks(
        &self,
        cx: &Cx,
        proofs: &[UnlinkProof],
    ) -> Outcome<(), Error> {
        for proof in proofs {
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            match self.connection.query(cx, &proof.sql, &proof.params).await {
                Outcome::Ok(rows) if rows.is_empty() => {}
                Outcome::Ok(_) => {
                    return Outcome::Err(Error::Custom(format!(
                        "stored unlink for {} was restored after its endpoint deletion",
                        proof.relationship,
                    )));
                }
                failure => return failure.map(|_| ()),
            }
        }
        Outcome::Ok(())
    }
}
