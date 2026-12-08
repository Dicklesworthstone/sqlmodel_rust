//! Session-owned many-to-many inserts may depend on two generated identities.

use super::{
    ObjectKey, ObjectState, Session, TrackedObject, arm_flush_write, enforce_budget,
    relationship_key_columns,
};
use asupersync::{Cx, Outcome};
use sqlmodel_core::{Connection, Dialect, Error, LinkTableInfo, Model, RelationshipKind, Value};
use std::any::TypeId;

#[derive(Clone)]
pub(super) struct PendingLink {
    owner: ObjectKey,
    target: ObjectKey,
    relationship: &'static str,
    link: LinkTableInfo,
    owner_columns: Vec<&'static str>,
    target_columns: Vec<&'static str>,
}

impl PendingLink {
    pub(super) fn involves(&self, token: &ObjectKey) -> bool {
        self.owner == *token || self.target == *token
    }

    fn statements(
        &self,
        dialect: Dialect,
        owner: &TrackedObject,
        target: &TrackedObject,
    ) -> (String, String, Vec<Value>) {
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
        let insert = format!(
            "INSERT INTO {table} ({}) SELECT {} FROM {endpoints} LEFT JOIN {table} AS l ON {membership} WHERE {filter} AND l.{} IS NULL",
            columns.join(", "),
            values.join(", "),
            columns[0],
        );
        // Anchor each candidate link to the requested stored identities. Then
        // resolve that link without identity filters. Each ambiguous native match
        // contributes a second row. Keep all endpoint aliases in one query block
        // so a MySQL locking read uses current rows for every comparison.
        let resolution = resolved_endpoints.join(" ");
        let lock = if sqlite { "" } else { " FOR UPDATE" };
        let verify = format!(
            "SELECT 1 FROM {endpoints} JOIN {table} AS l ON {membership} {resolution} WHERE {filter} LIMIT 2{lock}"
        );
        (insert, verify, params)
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
    ///
    /// Supply tokens from [`Session::add`] or [`ObjectKey::from_model`] for a
    /// loaded row. The model mapping may reorder a composite primary key.
    /// Both endpoints must map their complete primary keys to disjoint link
    /// columns on ordinary or single-table models. Additional association data
    /// must be supplied by database defaults. Use a UNIQUE constraint on the
    /// association tuple for concurrent writers. A conflicting concurrent insert
    /// may require rollback and retry. On MySQL, use permanent tables.
    ///
    /// Deleting or expunging an endpoint withdraws its queued memberships.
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
                        && matches!(
                            tracked.state,
                            ObjectState::New | ObjectState::Persistent | ObjectState::Expired
                        )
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
        if !self.pending_links.iter().any(|entry| {
            entry.owner == owner
                && entry.target == target
                && entry.relationship == relationship.name
        }) {
            self.pending_links.push(PendingLink {
                owner,
                target,
                relationship: relationship.name,
                link,
                owner_columns,
                target_columns,
            });
        }
        Ok(())
    }

    pub(super) async fn flush_tracked_links(&mut self, cx: &Cx) -> Outcome<(), Error> {
        let mut proofs = Vec::with_capacity(self.pending_links.len());
        for entry in &self.pending_links {
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            let (insert, verify, params) = {
                let endpoint = |token| {
                    self.resolve_tracked_key(token)
                        .and_then(|key| self.identity_map.get(&key))
                        .filter(|tracked| {
                            matches!(
                                tracked.state,
                                ObjectState::Persistent | ObjectState::Expired
                            )
                        })
                };
                let (Some(owner), Some(target)) = (endpoint(&entry.owner), endpoint(&entry.target))
                else {
                    return Outcome::Err(Error::Custom(
                        "flush did not acknowledge both tracked link endpoints".into(),
                    ));
                };
                entry.statements(self.connection.dialect(), owner, target)
            };
            if let Some(error) = arm_flush_write(self.in_transaction, &mut self.rollback_required) {
                return Outcome::Err(error);
            }
            match self.connection.execute(cx, &insert, &params).await {
                Outcome::Ok(_) => proofs.push((verify, params, entry.relationship)),
                failure => return failure.map(|_| ()),
            }
        }
        for (verify, params, relationship) in proofs {
            if let outcome @ (Outcome::Err(_) | Outcome::Cancelled(_)) = enforce_budget(cx) {
                return outcome;
            }
            match self.connection.query(cx, &verify, &params).await {
                Outcome::Ok(rows) if rows.len() == 1 => {}
                Outcome::Ok(_) => {
                    return Outcome::Err(Error::Custom(format!(
                        "stored link for {relationship} did not uniquely connect its tracked endpoints"
                    )));
                }
                failure => return failure.map(|_| ()),
            }
        }
        Outcome::Ok(())
    }
}
